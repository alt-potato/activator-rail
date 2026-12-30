mod common;

use std::fs::{self, Permissions};
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use activator_rail::config::{BlueMapConfig, Config, DiscordConfig, Paths, ServerConfig};
use activator_rail::control;
use activator_rail::daemon::{Daemon, DiscordInbound, Timing, termination};
use activator_rail::discord::{Destinations, GameMessage, Messages, ServerStatus, StatusTexts};
use activator_rail::lifecycle::State;
use activator_rail::notice::Event;
use activator_rail::protocol::PlayerCount;
use activator_rail::schedule::Times;
use activator_rail::session::{BLUEMAP_SESSION, SERVER_SESSION, Session};
use common::{DEADLINE, Tmux, command, wait_for_file};
use nix::sys::signal::{Signal, kill, raise};
use nix::unistd::Pid;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SILENT: bool = false;
const NOTIFYING: bool = true;

// Logs what happens to it and runs until told to exit, or until SIGTERM if
// it is not stubborn. Once its directory is deleted, it ends in any case.
const SERVER_SCRIPT: &str = r#"
printf %s "$ACTIVATOR_RAIL_BRIDGE" > tmp && mv tmp bridge-path
trap 'echo terminated >> log; [ -e stubborn ] || exit' TERM
[ -e immune ] && trap '' HUP
echo started >> log
while [ ! -e exit ]; do [ -e log ] || exit; sleep 0.02; done
rm exit
echo exited >> log
"#;

// Ends with SIGTERM or once its directory is deleted, but not with its session.
const BLUEMAP_SCRIPT: &str =
    "trap '' HUP; echo started >> bluemap-log; while [ -e bluemap-log ]; do sleep 0.02; done";

/// Everything outside the daemon. Dropping it ends the tmux server.
struct World {
    tmux: Tmux,
    web: MockServer,
    paths: Paths,
    server_directory: PathBuf,
    slow_stop_minutes: u64,
    map_url: String,
    presence: bool,
    reconnect_limit: Duration,
    tmux_limit: Duration,
}

impl World {
    async fn new() -> World {
        let tmux = Tmux::new();
        let server_directory = tmux.path("server");
        fs::create_dir(&server_directory).unwrap();
        let web = MockServer::start().await;
        let world = World {
            paths: Paths {
                config_dir: tmux.path("config"),
                runtime_dir: tmux.path("xdg/activator-rail"),
            },
            map_url: format!("{}/map", web.uri()),
            tmux,
            web,
            server_directory,
            slow_stop_minutes: 5,
            presence: true,
            reconnect_limit: Duration::from_secs(30),
            tmux_limit: Duration::from_secs(30),
        };
        world.accept_posts(ResponseTemplate::new(204)).await;
        world
    }

    async fn accept_posts(&self, response: ResponseTemplate) {
        Mock::given(method("POST"))
            .respond_with(response)
            .mount(&self.web)
            .await;
    }

    fn open(&self) -> anyhow::Result<Daemon> {
        let config = Config {
            server: ServerConfig {
                directory: self.server_directory.clone(),
                command: command(&["sh", "-c", SERVER_SCRIPT]),
                slow_stop_minutes: self.slow_stop_minutes,
                restart_times: Times::default(),
            },
            bluemap: BlueMapConfig {
                directory: self.tmux.dir.path().into(),
                command: command(&["sh", "-c", BLUEMAP_SCRIPT]),
                health_url: self.map_url.clone(),
            },
            discord: DiscordConfig {
                channel_id: 42,
                avatar_url: "https://avatars.invalid/{uuid}".into(),
                presence: self.presence,
                notify: vec![Event::Chat, Event::StoppedUnexpectedly, Event::SlowStop],
                status: StatusTexts::default(),
                messages: Messages {
                    restarting_scheduled: Some(vec!["Daily restart".into()].try_into().unwrap()),
                    ..Messages::default()
                },
            },
        };
        let timing = Timing {
            exit_poll: Duration::from_millis(20),
            query_limit: Duration::from_millis(500),
            reconnect_limit: self.reconnect_limit,
            tmux_limit: self.tmux_limit,
        };
        let destinations = Destinations {
            webhook_url: format!("{}/webhook-secret", self.web.uri()),
            bot_url: format!("{}/bot", self.web.uri()),
            bot_token: "bot-secret".into(),
        };
        Daemon::open(config, destinations, &self.paths, &self.tmux.label, timing)
    }

    fn daemon(&self) -> Running {
        let (stop, stopped) = oneshot::channel();
        self.daemon_until(async {
            let _ = stopped.await;
        })
        .stopped_by(stop)
    }

    fn daemon_until(&self, shutdown: impl Future<Output = ()> + Send + 'static) -> Running {
        let (messages, received) = mpsc::channel(8);
        let (connected, is_connected) = watch::channel(false);
        let shown = watch::Sender::new(None);
        let inbound = DiscordInbound {
            messages: received,
            connected: is_connected,
            shown: shown.clone(),
        };
        Running {
            messages,
            connected,
            shown: shown.subscribe(),
            stop: None,
            task: tokio::spawn(self.open().unwrap().serve(inbound, shutdown)),
        }
    }

    async fn msg(&self, text: &str) -> anyhow::Result<String> {
        control::send(&self.paths.control_socket(), text).await
    }

    async fn ok(&self, text: &str) -> String {
        self.msg(text).await.unwrap()
    }

    async fn error(&self, text: &str) -> String {
        format!("{:#}", self.msg(text).await.unwrap_err())
    }

    async fn status(&self, part: &str) -> String {
        let status = self.ok("status").await;
        let line = status.lines().find(|line| line.starts_with(part));
        line.unwrap()[part.len()..].trim().into()
    }

    async fn status_becomes(&self, part: &str, expected: &str) {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let found = self.status(part).await;
            if found == expected {
                return;
            }
            assert!(Instant::now() < deadline, "{part} {found}, not {expected}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// Starts the server and its mod, and discards the notices about that.
    async fn started(&self) -> Mod {
        self.ok("server-start").await;
        self.server_log_becomes(&["started"]).await;
        let server = self.connect_mod().await;
        self.status_becomes("server:", "running").await;
        self.posts_become(&[("Server is starting", SILENT), ("Server is online", SILENT)])
            .await;
        self.web.reset().await;
        self.accept_posts(ResponseTemplate::new(204)).await;
        server
    }

    async fn connect_mod(&self) -> Mod {
        let path = wait_for_file(&self.server_directory.join("bridge-path")).await;
        assert_eq!(Path::new(&path), self.paths.bridge_socket());
        self.connect_mod_with(true, false).await
    }

    async fn connect_mod_with(&self, ready: bool, stopping: bool) -> Mod {
        let stream = UnixStream::connect(self.paths.bridge_socket()).await;
        let server = Mod::new(stream.unwrap());
        let hello = json!({"type": "hello", "version": 1, "ready": ready, "stopping": stopping});
        server.send(hello);
        self.status_becomes("bridge:", "connected").await;
        server
    }

    fn tmux(&self, arguments: &[&str]) {
        let status = Command::new("tmux")
            .args(["-L", &self.tmux.label])
            .args(arguments)
            .status()
            .unwrap();
        assert!(status.success(), "{arguments:?}");
    }

    /// Makes tmux hang until the result is dropped.
    fn hung_tmux(&self) -> HungTmux {
        let output = Command::new("tmux")
            .args(["-L", &self.tmux.label, "display-message", "-p", "#{pid}"])
            .output()
            .unwrap();
        let pid = String::from_utf8(output.stdout).unwrap();
        let pid = Pid::from_raw(pid.trim().parse().unwrap());
        assert!(pid.as_raw() > 0);
        kill(pid, Signal::SIGSTOP).unwrap();
        HungTmux(pid)
    }

    /// Lets the server survive the end of its tmux session, as Java does while saving.
    fn server_is_immune(&self) {
        fs::write(self.server_directory.join("immune"), "").unwrap();
    }

    fn server_exits(&self) {
        fs::write(self.server_directory.join("exit"), "").unwrap();
    }

    fn server_log(&self) -> Vec<String> {
        let log = fs::read_to_string(self.server_directory.join("log")).unwrap_or_default();
        log.lines().map(String::from).collect()
    }

    async fn server_log_becomes(&self, expected: &[&str]) {
        let deadline = Instant::now() + DEADLINE;
        while self.server_log() != expected {
            assert!(Instant::now() < deadline, "{:?}", self.server_log());
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// The text of each Discord message, and whether it notifies.
    async fn posts(&self) -> Vec<(String, bool)> {
        let requests = self.web.received_requests().await.unwrap();
        requests
            .iter()
            .filter(|request| request.url.path() != "/map")
            .map(|request| {
                let body: Value = request.body_json().unwrap();
                let is_chat = body.get("avatar_url").is_some();
                let expected = if is_chat { "/webhook-secret" } else { "/bot" };
                assert_eq!(request.url.path(), expected, "{body}");
                let content = body["content"].as_str().unwrap().into();
                (content, body.get("flags").is_none())
            })
            .collect()
    }

    async fn posts_become(&self, expected: &[(&str, bool)]) {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let posts = self.posts().await;
            let posts: Vec<_> = posts.iter().map(|(text, loud)| (&**text, *loud)).collect();
            if posts == expected {
                return;
            }
            assert!(Instant::now() < deadline, "{posts:?}, not {expected:?}");
            sleep(Duration::from_millis(10)).await;
        }
    }

    async fn serve_map(&self, response: ResponseTemplate) {
        Mock::given(method("GET"))
            .and(path("/map"))
            .respond_with(response)
            .mount(&self.web)
            .await;
    }

    async fn cli(&self, arguments: &[&str]) -> Output {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_activator-rail"))
            .args(arguments)
            .env("XDG_RUNTIME_DIR", self.tmux.path("xdg"))
            .env("XDG_CONFIG_HOME", self.tmux.path("config"))
            .env_remove("RUST_LOG")
            .output()
            .await
            .unwrap()
    }
}

struct HungTmux(Pid);

impl Drop for HungTmux {
    fn drop(&mut self) {
        let _ = kill(self.0, Signal::SIGCONT);
    }
}

/// A daemon, which ends with the test's runtime at the latest.
struct Running {
    messages: mpsc::Sender<GameMessage>,
    connected: watch::Sender<bool>,
    shown: watch::Receiver<Option<ServerStatus>>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Running {
    fn stopped_by(mut self, stop: oneshot::Sender<()>) -> Running {
        self.stop = Some(stop);
        self
    }

    /// Waits until Discord is to show `state`, with `players` as the count and maximum.
    async fn shows(&mut self, state: State, players: Option<(i32, i32)>) {
        let players = players.map(|(online, max)| PlayerCount { online, max });
        let expected = Some(ServerStatus { state, players });
        let shown = self.shown.wait_for(|shown| *shown == expected);
        timeout(DEADLINE, shown).await.unwrap().unwrap();
    }

    async fn stop(self) {
        self.stop.unwrap().send(()).unwrap();
        timeout(DEADLINE, self.task).await.unwrap().unwrap();
    }
}

/// Stands in for the bridge mod. Dropping it closes the connection.
struct Mod {
    outgoing: mpsc::UnboundedSender<Value>,
    received: mpsc::UnboundedReceiver<Value>,
    online: Online,
    _reading: JoinSet<()>,
}

/// The players online, or `None` to leave the question unanswered.
type Online = Arc<Mutex<Option<Vec<&'static str>>>>;

impl Mod {
    fn new(stream: UnixStream) -> Mod {
        let (read, mut write) = stream.into_split();
        let (outgoing, mut queued) = mpsc::unbounded_channel::<Value>();
        let (forward, received) = mpsc::unbounded_channel();
        let online = Online::new(Mutex::new(Some(Vec::new())));
        tokio::spawn(async move {
            while let Some(message) = queued.recv().await {
                let line = format!("{message}\n");
                write.write_all(line.as_bytes()).await.unwrap();
            }
        });
        let (answers, players) = (outgoing.clone(), online.clone());
        let mut reading = JoinSet::new();
        reading.spawn(async move {
            let mut lines = BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                let message: Value = serde_json::from_str(&line).unwrap();
                match &*players.lock().unwrap() {
                    Some(names) if message["type"] == "players" => {
                        answers.send(reply(&message, names)).unwrap();
                    }
                    _ => forward.send(message).unwrap(),
                }
            }
        });
        Mod {
            outgoing,
            received,
            online,
            _reading: reading,
        }
    }

    fn online(&self, players: Option<Vec<&'static str>>) {
        *self.online.lock().unwrap() = players;
    }

    fn send(&self, message: Value) {
        self.outgoing.send(message).unwrap();
    }

    async fn receive(&mut self) -> Value {
        timeout(DEADLINE, self.received.recv())
            .await
            .unwrap()
            .unwrap()
    }

    /// Answers a console command, which is returned.
    async fn run_command(&mut self, output: &[&str]) -> Value {
        let request = self.receive().await;
        assert_eq!(request["type"], "command");
        self.send(reply(&request, output));
        request["command"].clone()
    }
}

fn reply(request: &Value, lines: &[&str]) -> Value {
    json!({"type": "reply", "id": request["id"], "lines": lines})
}

#[tokio::test]
async fn start_ready_stop_reports_each_step() {
    let world = World::new().await;
    let _daemon = world.daemon();
    assert_eq!(world.status("server:").await, "stopped");

    assert_eq!(world.ok("server-start").await, "server is starting");
    world.server_log_becomes(&["started"]).await;
    assert_eq!(world.status("server:").await, "starting");
    assert_eq!(
        world.error("server-start").await,
        "server is already starting"
    );
    let mut server = world.connect_mod_with(false, false).await;
    assert_eq!(world.status("server:").await, "starting");
    server.send(json!({"type": "ready"}));
    world.status_becomes("server:", "running").await;

    assert_eq!(world.ok("server-stop").await, "server is stopping");
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    drop(server);
    assert_eq!(world.status("server:").await, "stopping");
    assert_eq!(
        world.error("server-stop").await,
        "server is already stopping"
    );
    world.server_exits();
    world.status_becomes("server:", "stopped").await;
    assert_eq!(world.server_log(), ["started", "exited"]);
    world
        .posts_become(&[
            ("Server is starting", SILENT),
            ("Server is online", SILENT),
            ("Server is stopping", SILENT),
            ("Server stopped", SILENT),
        ])
        .await;
}

#[tokio::test]
async fn stop_without_bridge_sends_sigterm() {
    let world = World::new().await;
    let _daemon = world.daemon();
    world.ok("server-start").await;
    world.server_log_becomes(&["started"]).await;
    world.ok("server-stop").await;
    world.server_log_becomes(&["started", "terminated"]).await;
    world
        .posts_become(&[
            ("Server is starting", SILENT),
            ("Server is stopping", SILENT),
            ("Server stopped", SILENT),
        ])
        .await;
}

#[tokio::test]
async fn restart_waits_for_a_slow_exit() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut server = world.started().await;

    assert_eq!(world.ok("server-restart").await, "server is restarting");
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    drop(server);
    assert_eq!(world.status("server:").await, "restarting");
    // Several polls go by.
    sleep(Duration::from_millis(200)).await;
    assert_eq!(world.server_log(), ["started"]);

    world.server_exits();
    world
        .server_log_becomes(&["started", "exited", "started"])
        .await;
    let _server = world.connect_mod().await;
    world
        .posts_become(&[
            ("Server is restarting", SILENT),
            ("Server is online", SILENT),
        ])
        .await;
}

#[tokio::test]
async fn stop_and_wait_answers_once_the_process_has_exited() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut server = world.started().await;

    let mut waiting = pin!(world.msg("server-stop-and-wait"));
    let early = timeout(Duration::from_millis(300), &mut waiting).await;
    assert!(early.is_err(), "{early:?}");
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    // Saved, but the process is not done.
    drop(server);
    let early = timeout(Duration::from_millis(200), &mut waiting).await;
    assert!(early.is_err(), "{early:?}");

    world.server_exits();
    let reply = timeout(DEADLINE, waiting).await.unwrap().unwrap();
    assert_eq!(reply, "server is stopped");
    assert_eq!(world.server_log(), ["started", "exited"]);
    world
        .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
        .await;
}

#[tokio::test]
async fn stop_and_wait_accepts_a_server_that_is_stopped_or_stopping() {
    let world = World::new().await;
    let _daemon = world.daemon();
    assert_eq!(world.ok("server-stop-and-wait").await, "server is stopped");

    let server = world.started().await;
    world.ok("server-stop").await;
    drop(server);
    world.server_exits();
    assert_eq!(world.ok("server-stop-and-wait").await, "server is stopped");
}

#[tokio::test]
async fn stop_and_wait_outlasts_a_restart() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let server = world.started().await;
    world.ok("server-restart").await;

    let mut waiting = pin!(world.msg("server-stop-and-wait"));
    let early = timeout(Duration::from_millis(200), &mut waiting).await;
    assert!(early.is_err(), "{early:?}");
    drop(server);
    world.server_exits();

    let reply = timeout(DEADLINE, waiting).await.unwrap().unwrap();
    assert_eq!(reply, "server is stopped");
    assert_eq!(world.status("server:").await, "stopped");
    let session = Session::new(&world.tmux.label, SERVER_SESSION);
    assert!(!session.exists().await.unwrap());
}

#[tokio::test]
async fn stop_and_wait_fails_if_an_unknown_server_is_connected() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let _server = world.connect_mod_with(true, false).await;
    let error = world.error("server-stop-and-wait").await;
    assert!(error.contains("server-command stop"), "{error}");
}

#[tokio::test]
async fn restart_if_empty_restarts_an_empty_server() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut server = world.started().await;
    assert_eq!(
        world.ok("server-restart-if-empty").await,
        "server is restarting"
    );
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    world.posts_become(&[("Daily restart", SILENT)]).await;
}

#[tokio::test]
async fn restart_if_empty_skips_when_players_are_online() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut server = world.started().await;
    server.online(Some(vec!["Steve"]));
    assert_eq!(
        world.ok("server-restart-if-empty").await,
        "restart skipped, players online: Steve"
    );
    let notice = json!({
        "type": "broadcast",
        "text": "Restart skipped because players are online",
    });
    assert_eq!(server.receive().await, notice);
    drop(server);
    assert_eq!(world.status("server:").await, "running");
    // A later message would come after anything the restart had posted.
    world.ok("say done").await;
    world
        .posts_become(&[
            ("Restart skipped because players are online", SILENT),
            ("done", NOTIFYING),
        ])
        .await;
}

#[tokio::test]
async fn restart_if_empty_errors_without_bridge() {
    let world = World::new().await;
    let _daemon = world.daemon();
    assert_eq!(
        world.error("server-restart-if-empty").await,
        "server is already stopped"
    );
    drop(world.started().await);
    world.status_becomes("bridge:", "not connected").await;
    let error = world.error("server-restart-if-empty").await;
    assert!(error.contains("not connected"), "{error}");
    assert_eq!(world.status("server:").await, "running");
}

#[tokio::test]
async fn restart_if_empty_errors_if_the_state_changes_meanwhile() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut server = world.started().await;
    server.online(None);
    let changes = async {
        let request = server.receive().await;
        server.send(json!({"type": "stop_requested"}));
        world.posts_become(&[("Server is stopping", SILENT)]).await;
        server.send(reply(&request, &[]));
    };
    let (error, ()) = tokio::join!(world.error("server-restart-if-empty"), changes);
    assert!(error.contains("changed"), "{error}");
}

#[tokio::test]
async fn killed_process_posts_a_notifying_message() {
    let world = World::new().await;
    let _daemon = world.daemon();
    drop(world.started().await);
    world.tmux(&["kill-session", "-t", "minecraft"]);
    world
        .posts_become(&[("Server stopped unexpectedly", NOTIFYING)])
        .await;
    world.status_becomes("server:", "stopped").await;
}

#[tokio::test]
async fn restart_waits_for_a_process_that_outlives_its_session() {
    let world = World::new().await;
    world.server_is_immune();
    let _daemon = world.daemon();
    let mut server = world.started().await;
    world.tmux(&["kill-session", "-t", "minecraft"]);
    world
        .status_becomes("server:", "running, but its console is gone")
        .await;
    assert_eq!(
        world.error("server-start").await,
        "server is already running"
    );
    assert!(world.posts().await.is_empty());

    world.ok("server-restart").await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    // Several polls go by.
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        world.status("server:").await,
        "restarting, but its console is gone"
    );
    assert_eq!(world.server_log(), ["started"]);

    drop(server);
    world.server_exits();
    world
        .server_log_becomes(&["started", "exited", "started"])
        .await;
    world.status_becomes("server:", "starting").await;
    world
        .posts_become(&[("Server is restarting", SILENT)])
        .await;
}

#[tokio::test]
async fn sigterm_reaches_a_process_that_outlives_the_tmux_server() {
    let world = World::new().await;
    world.server_is_immune();
    let _daemon = world.daemon();
    drop(world.started().await);
    world.status_becomes("bridge:", "not connected").await;
    world.tmux(&["kill-server"]);
    world
        .status_becomes("server:", "running, but its console is gone")
        .await;
    world.ok("server-stop").await;
    world.server_log_becomes(&["started", "terminated"]).await;
    world
        .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
        .await;
}

#[tokio::test]
async fn start_is_refused_while_an_unknown_server_is_connected() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let server = world.connect_mod_with(true, false).await;
    assert_eq!(world.status("server:").await, "stopped");
    let error = world.error("server-start").await;
    assert!(error.contains("server-command stop"), "{error}");
    assert_eq!(world.status("server:").await, "stopped");
    drop(server);
    world.status_becomes("bridge:", "not connected").await;
    world.ok("server-start").await;
    world.server_log_becomes(&["started"]).await;
    world.posts_become(&[("Server is starting", SILENT)]).await;
}

#[tokio::test]
async fn second_bluemap_is_refused_while_the_first_outlives_its_session() {
    let world = World::new().await;
    let _daemon = world.daemon();
    world.ok("bluemap-start").await;
    let log = world.tmux.path("bluemap-log");
    wait_for_file(&log).await;
    world.tmux(&["kill-session", "-t", "bluemap"]);
    world
        .status_becomes("bluemap:", "running, but its console is gone")
        .await;
    assert_eq!(
        world.error("bluemap-start").await,
        "BlueMap is already running"
    );
    world.ok("bluemap-stop").await;
    world.status_becomes("bluemap:", "stopped").await;
    assert_eq!(wait_for_file(&log).await, "started\n");
}

#[tokio::test]
async fn processes_without_a_session_are_found_again_after_a_daemon_restart() {
    let world = World::new().await;
    world.server_is_immune();
    let daemon = world.daemon();
    drop(world.started().await);
    world.ok("bluemap-start").await;
    let bluemap_log = world.tmux.path("bluemap-log");
    wait_for_file(&bluemap_log).await;
    daemon.stop().await;
    world.tmux(&["kill-server"]);

    let _daemon = world.daemon();
    world
        .status_becomes("bluemap:", "running, but its console is gone")
        .await;
    world
        .status_becomes("server:", "starting, but its console is gone")
        .await;
    assert_eq!(
        world.error("bluemap-start").await,
        "BlueMap is already running"
    );
    assert_eq!(
        world.error("server-start").await,
        "server is already starting"
    );

    world.ok("bluemap-stop").await;
    world.status_becomes("bluemap:", "stopped").await;
    world.ok("server-stop-and-wait").await;
    assert_eq!(world.server_log(), ["started", "terminated"]);
    assert_eq!(wait_for_file(&bluemap_log).await, "started\n");
}

#[tokio::test]
async fn hung_tmux_delays_neither_status_nor_shutdown() {
    let world = World::new().await;
    let daemon = world.daemon();
    drop(world.started().await);
    let hung = world.hung_tmux();
    // The next poll is under way.
    sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    let status = world.ok("status").await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(status.contains("server:   running\n"), "{status}");
    assert!(status.contains("bluemap:  unknown: no answer"), "{status}");

    let started = Instant::now();
    daemon.stop().await;
    assert!(started.elapsed() < Duration::from_secs(3));
    drop(hung);
    let server = Session::new(&world.tmux.label, SERVER_SESSION);
    assert!(server.exists().await.unwrap());
}

#[tokio::test]
async fn hung_tmux_is_given_up_on() {
    let mut world = World::new().await;
    world.tmux_limit = Duration::from_millis(300);
    let _daemon = world.daemon();
    drop(world.started().await);
    world.status_becomes("bridge:", "not connected").await;
    let hung = world.hung_tmux();
    let started = Instant::now();
    world.ok("server-stop").await;
    assert!(started.elapsed() < Duration::from_secs(3));
    world.server_log_becomes(&["started", "terminated"]).await;
    assert_eq!(world.status("server:").await, "stopping");
    drop(hung);
    world.status_becomes("server:", "stopped").await;
}

#[tokio::test]
async fn abandoned_request_is_not_carried_out_later() {
    let world = World::new().await;
    let _daemon = world.daemon();
    drop(world.started().await);
    let hung = world.hung_tmux();
    // The next poll is under way and holds up the request.
    sleep(Duration::from_millis(200)).await;
    let reply = timeout(Duration::from_millis(200), world.msg("server-stop")).await;
    assert!(reply.is_err(), "{reply:?}");
    sleep(Duration::from_millis(300)).await;
    drop(hung);
    // Answered after the earlier request.
    assert_eq!(
        world.error("server-start").await,
        "server is already running"
    );
    assert_eq!(world.server_log(), ["started"]);
    assert!(world.posts().await.is_empty());
}

/// A world where starting the server was attempted while tmux was hanging.
async fn start_with_hung_tmux() -> (World, Running) {
    let mut world = World::new().await;
    world.tmux_limit = Duration::from_millis(300);
    let daemon = world.daemon();
    // Keeps a tmux server running.
    world.ok("bluemap-start").await;
    let hung = world.hung_tmux();
    let error = world.error("server-start").await;
    assert!(error.contains("cannot tell"), "{error}");
    assert_eq!(world.status("server:").await, "starting");
    assert_eq!(
        world.error("server-start").await,
        "server is already starting"
    );
    drop(hung);
    (world, daemon)
}

#[tokio::test]
async fn server_that_starts_late_is_not_started_twice() {
    let (world, _daemon) = start_with_hung_tmux().await;
    world.server_log_becomes(&["started"]).await;
    let _server = world.connect_mod().await;
    world.status_becomes("server:", "running").await;
    assert_eq!(world.server_log(), ["started"]);
    world
        .posts_become(&[("Server is starting", SILENT), ("Server is online", SILENT)])
        .await;
}

#[tokio::test]
async fn stop_reaches_a_server_that_starts_late() {
    let (world, _daemon) = start_with_hung_tmux().await;
    world.ok("server-stop").await;
    world.status_becomes("server:", "stopped").await;
    let server = Session::new(&world.tmux.label, SERVER_SESSION);
    assert!(!server.exists().await.unwrap());
}

#[tokio::test]
async fn console_stop_right_before_the_exit_is_expected() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let server = world.started().await;
    // The process is gone, but its last words have not arrived yet.
    world.server_exits();
    world.server_log_becomes(&["started", "exited"]).await;
    sleep(Duration::from_millis(200)).await;
    server.send(json!({"type": "stop_requested"}));
    drop(server);
    world
        .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
        .await;
}

#[tokio::test]
async fn failing_to_ask_tmux_is_not_taken_for_an_exit() {
    let world = World::new().await;
    let _daemon = world.daemon();
    drop(world.started().await);
    let tmux_socket = world.tmux.socket();
    let set_mode = |mode| fs::set_permissions(&tmux_socket, Permissions::from_mode(mode)).unwrap();
    set_mode(0o000);
    let bluemap = world.status("bluemap:").await;
    assert!(bluemap.starts_with("unknown: "), "{bluemap}");
    // Several polls go by.
    sleep(Duration::from_millis(200)).await;
    assert_eq!(world.status("server:").await, "running");

    // The process can be told to stop without tmux.
    world.status_becomes("bridge:", "not connected").await;
    world.ok("server-stop").await;
    world.server_log_becomes(&["started", "terminated"]).await;
    set_mode(0o600);
    world
        .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
        .await;
}

#[tokio::test]
async fn stop_is_requested_again_if_the_mod_reconnects_without_having_seen_it() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let server = world.started().await;
    world.ok("server-restart").await;
    drop(server);
    let mut server = world.connect_mod_with(true, false).await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    assert_eq!(world.status("server:").await, "restarting");
    drop(server);
    world.server_exits();
    world
        .server_log_becomes(&["started", "exited", "started"])
        .await;
    world
        .posts_become(&[("Server is restarting", SILENT)])
        .await;
}

#[tokio::test]
async fn stop_sends_sigterm_once_if_the_mod_stays_away() {
    let mut world = World::new().await;
    world.reconnect_limit = Duration::from_millis(100);
    fs::write(world.server_directory.join("stubborn"), "").unwrap();
    let _daemon = world.daemon();
    let mut server = world.started().await;
    world.ok("server-stop").await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    // Nothing happens for as long as the mod is there.
    sleep(Duration::from_millis(300)).await;
    assert_eq!(world.server_log(), ["started"]);

    drop(server);
    world.server_log_becomes(&["started", "terminated"]).await;
    let mut server = world.connect_mod_with(true, false).await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    drop(server);
    world.status_becomes("bridge:", "not connected").await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(world.server_log(), ["started", "terminated"]);
    assert_eq!(world.status("server:").await, "stopping");

    world.server_exits();
    world
        .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
        .await;
}

#[tokio::test]
async fn restart_continues_if_the_process_lingers_after_the_mod_has_left() {
    let mut world = World::new().await;
    world.reconnect_limit = Duration::from_millis(300);
    let _daemon = world.daemon();
    let mut server = world.started().await;
    world.ok("server-restart").await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    drop(server);
    world
        .server_log_becomes(&["started", "terminated", "started"])
        .await;
    let _server = world.connect_mod().await;
    world.status_becomes("server:", "running").await;
    world
        .posts_become(&[
            ("Server is restarting", SILENT),
            ("Server is online", SILENT),
        ])
        .await;
}

#[tokio::test]
async fn slow_stop_is_reported_once_and_never_killed() {
    let mut world = World::new().await;
    world.slow_stop_minutes = 0;
    let _daemon = world.daemon();
    let mut server = world.started().await;
    world.ok("server-stop").await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    world
        .posts_become(&[
            ("Server is stopping", SILENT),
            ("Server is taking a long time to stop", NOTIFYING),
        ])
        .await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(world.server_log(), ["started"]);
    assert_eq!(world.posts().await.len(), 2);
}

#[tokio::test]
async fn failed_start_is_reported_and_leaves_the_server_stopped() {
    let world = World::new().await;
    fs::remove_dir(&world.server_directory).unwrap();
    let _daemon = world.daemon();
    let error = world.error("server-start").await;
    assert!(error.contains("is not a directory"), "{error}");
    assert_eq!(world.status("server:").await, "stopped");
    world.ok("say done").await;
    world.posts_become(&[("done", NOTIFYING)]).await;
}

#[tokio::test]
async fn failed_restart_posts_a_notifying_message() {
    let world = World::new().await;
    let _daemon = world.daemon();
    drop(world.started().await);
    world.status_becomes("bridge:", "not connected").await;
    fs::rename(&world.server_directory, world.tmux.path("moved")).unwrap();
    world.ok("server-restart").await;
    world
        .posts_become(&[
            ("Server is restarting", SILENT),
            ("Server stopped unexpectedly", NOTIFYING),
        ])
        .await;
    assert_eq!(world.status("server:").await, "stopped");
}

#[tokio::test]
async fn shown_status_follows_the_server_and_its_players() {
    let world = World::new().await;
    let mut daemon = world.daemon();
    daemon.shows(State::Stopped, None).await;
    world.ok("server-start").await;
    daemon.shows(State::Starting, None).await;
    let server = world.connect_mod().await;
    daemon.shows(State::Running, None).await;
    server.send(json!({"type": "player_count", "online": 1, "max": 10}));
    daemon.shows(State::Running, Some((1, 10))).await;
    drop(server);
    world.status_becomes("bridge:", "not connected").await;
    daemon.stop().await;

    // The count of a server that was already running comes with the hello.
    let mut daemon = world.daemon();
    daemon.shows(State::Starting, None).await;
    let stream = UnixStream::connect(world.paths.bridge_socket()).await;
    let server = Mod::new(stream.unwrap());
    server.send(json!({
        "type": "hello", "version": 1, "ready": true, "stopping": false,
        "players": {"online": 2, "max": 10},
    }));
    daemon.shows(State::Running, Some((2, 10))).await;
    drop(server);
    world.server_exits();
    daemon.shows(State::Stopped, None).await;
}

#[tokio::test]
async fn nothing_is_shown_if_presence_is_turned_off() {
    let mut world = World::new().await;
    world.presence = false;
    let daemon = world.daemon();
    let _server = world.started().await;
    assert_eq!(*daemon.shown.borrow(), None);
}

#[tokio::test]
async fn sessions_survive_a_daemon_restart() {
    let world = World::new().await;
    let daemon = world.daemon();
    world.ok("bluemap-start").await;
    drop(world.started().await);
    daemon.stop().await;
    assert!(!world.paths.control_socket().exists());
    assert!(!world.paths.bridge_socket().exists());
    for name in [SERVER_SESSION, BLUEMAP_SESSION] {
        let session = Session::new(&world.tmux.label, name);
        assert!(session.exists().await.unwrap(), "{name}");
    }

    let _daemon = world.daemon();
    assert_eq!(world.status("server:").await, "starting");
    assert_eq!(world.status("bluemap:").await, "running");
    let mut server = world.connect_mod().await;
    world.status_becomes("server:", "running").await;
    world.ok("server-stop").await;
    assert_eq!(server.receive().await, json!({"type": "stop"}));
    drop(server);
    world.server_exits();
    world
        .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
        .await;
    assert_eq!(world.server_log(), ["started", "exited"]);
}

#[tokio::test]
async fn sigterm_sends_what_is_queued_and_leaves_the_server_running() {
    let world = World::new().await;
    world.web.reset().await;
    let slow = ResponseTemplate::new(204).set_delay(Duration::from_millis(20));
    world.accept_posts(slow).await;
    let shutdown = termination().unwrap();
    let daemon = world.daemon_until(shutdown);
    world.ok("server-start").await;
    for index in 0..20 {
        world.ok(&format!("say {index}")).await;
    }
    assert!(world.posts().await.len() < 21);
    raise(Signal::SIGTERM).unwrap();
    timeout(DEADLINE, daemon.task).await.unwrap().unwrap();
    assert_eq!(world.posts().await.len(), 21);
    let server = Session::new(&world.tmux.label, SERVER_SESSION);
    assert!(server.exists().await.unwrap());
    assert!(world.error("status").await.contains("not running"));
}

#[tokio::test]
async fn say_notifies_and_say_silent_does_not() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let reply = world.ok("say anyone there?").await;
    assert_eq!(
        reply,
        "sent to Discord, but not to the game: the bridge mod is not connected"
    );
    let mut server = world.connect_mod_with(true, false).await;
    assert_eq!(world.ok("say hello all").await, "sent");
    assert_eq!(world.ok("say-silent psst").await, "sent");
    for text in ["hello all", "psst"] {
        assert_eq!(
            server.receive().await,
            json!({"type": "broadcast", "text": text})
        );
    }
    world
        .posts_become(&[
            ("anyone there?", NOTIFYING),
            ("hello all", NOTIFYING),
            ("psst", SILENT),
        ])
        .await;
}

#[tokio::test]
async fn game_events_reach_discord_and_messages_reach_the_game() {
    let world = World::new().await;
    let daemon = world.daemon();
    let message = |text: &str| GameMessage {
        author: "Alex".into(),
        text: text.into(),
    };
    // Dropped, as the game is not there.
    daemon.messages.send(message("early")).await.unwrap();
    while daemon.messages.capacity() < daemon.messages.max_capacity() {
        sleep(Duration::from_millis(5)).await;
    }
    let mut server = world.started().await;
    for event in [
        json!({"type": "chat", "name": "Steve", "uuid": "1-2", "text": "hi"}),
        json!({"type": "join", "name": "Steve"}),
        json!({"type": "death", "text": "Steve fell"}),
        json!({"type": "advancement", "text": "Steve did it"}),
        json!({"type": "leave", "name": "Steve"}),
    ] {
        server.send(event);
    }
    world
        .posts_become(&[
            ("hi", NOTIFYING),
            ("Steve joined the game", SILENT),
            ("Steve fell", SILENT),
            ("Steve did it", SILENT),
            ("Steve left the game", SILENT),
        ])
        .await;
    daemon.messages.send(message("hello")).await.unwrap();
    assert_eq!(
        server.receive().await,
        json!({"type": "broadcast", "author": "Alex", "text": "hello"})
    );
}

#[tokio::test]
async fn server_command_prints_its_output() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let error = world.error("server-command seed").await;
    assert_eq!(error, "the bridge mod is not connected");

    let mut server = world.started().await;
    let (reply, request) = tokio::join!(
        world.msg("server-command time query day"),
        server.run_command(&["The time is 4", "or 5"])
    );
    assert_eq!(reply.unwrap(), "The time is 4\nor 5");
    assert_eq!(request, "time query day");
    let (reply, _) = tokio::join!(
        world.msg("server-command save-all"),
        server.run_command(&[])
    );
    assert_eq!(reply.unwrap(), "(no output)");
}

#[tokio::test]
async fn unanswered_requests_do_not_delay_other_commands() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut server = world.started().await;
    let others = async {
        assert_eq!(server.receive().await["type"], "command");
        let started = Instant::now();
        world.ok("server-stop").await;
        world.server_exits();
        world
            .posts_become(&[("Server is stopping", SILENT), ("Server stopped", SILENT)])
            .await;
        assert!(started.elapsed() < Duration::from_secs(5));
    };
    tokio::select! {
        reply = world.msg("server-command hang") => panic!("{reply:?}"),
        () = others => {}
    }
}

#[tokio::test]
async fn status_reports_each_part() {
    let world = World::new().await;
    let daemon = world.daemon();
    let status = world.ok("status").await;
    assert_eq!(
        status,
        "server:   stopped\n\
         players:  unknown\n\
         bridge:   not connected\n\
         discord:  not connected\n\
         bluemap:  stopped\n\
         map url:  HTTP 404 Not Found"
    );

    let server = world.started().await;
    server.online(Some(vec!["Steve", "Alex"]));
    world.serve_map(ResponseTemplate::new(200)).await;
    world.ok("bluemap-start").await;
    daemon.connected.send_replace(true);
    assert_eq!(
        world.ok("status").await,
        "server:   running\n\
         players:  2 online: Steve, Alex\n\
         bridge:   connected\n\
         discord:  connected\n\
         bluemap:  running\n\
         map url:  ok"
    );
    server.online(Some(Vec::new()));
    assert_eq!(world.status("players:").await, "nobody online");
}

#[tokio::test]
async fn status_answers_quickly_when_nothing_else_does() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let slow = ResponseTemplate::new(200).set_delay(DEADLINE * 2);
    world.serve_map(slow).await;
    let server = world.connect_mod_with(true, false).await;
    server.online(None);
    let started = Instant::now();
    let status = world.ok("status").await;
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(status.contains("players:  unknown: no answer"), "{status}");
    assert!(status.ends_with("map url:  no answer"), "{status}");
}

#[tokio::test]
async fn status_does_not_show_a_password_in_the_map_url() {
    let mut world = World::new().await;
    // Nothing listens on port 1.
    world.map_url = "http://admin:hunter2@127.0.0.1:1/map".into();
    let _daemon = world.daemon();
    let map = world.status("map url:").await;
    assert!(map.starts_with("failed: "), "{map}");
    assert!(!map.contains("hunter2"), "{map}");
}

#[tokio::test]
async fn status_reports_a_refused_mod() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let mut client = UnixStream::connect(world.paths.bridge_socket())
        .await
        .unwrap();
    client
        .write_all(b"{\"type\":\"hello\",\"version\":2}\n")
        .await
        .unwrap();
    world
        .status_becomes("bridge:", "refused, the mod speaks protocol 2 instead of 1")
        .await;
}

#[tokio::test]
async fn bluemap_starts_and_stops_without_a_word_to_discord() {
    let world = World::new().await;
    let _daemon = world.daemon();
    assert_eq!(world.error("bluemap-stop").await, "BlueMap is not running");
    assert_eq!(world.ok("bluemap-start").await, "BlueMap is starting");
    wait_for_file(&world.tmux.path("bluemap-log")).await;
    assert_eq!(
        world.error("bluemap-start").await,
        "BlueMap is already running"
    );
    assert_eq!(world.ok("bluemap-stop").await, "BlueMap is stopping");
    world.status_becomes("bluemap:", "stopped").await;
    world.ok("say done").await;
    world.posts_become(&[("done", NOTIFYING)]).await;
}

#[tokio::test]
async fn second_daemon_is_refused() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let error = world.open().err().unwrap().to_string();
    assert_eq!(error, "another daemon is already running");
    world.ok("status").await;
}

#[tokio::test]
async fn runtime_directory_open_to_others_is_refused() {
    let world = World::new().await;
    let runtime = &world.paths.runtime_dir;
    fs::create_dir_all(runtime).unwrap();
    fs::set_permissions(runtime, Permissions::from_mode(0o755)).unwrap();
    let error = world.open().err().unwrap().to_string();
    assert!(error.contains("other users"), "{error}");
    assert_eq!(fs::read_dir(runtime).unwrap().count(), 0);

    fs::set_permissions(runtime, Permissions::from_mode(0o700)).unwrap();
    let _daemon = world.daemon();
    for socket in [world.paths.bridge_socket(), world.paths.control_socket()] {
        let mode = fs::metadata(socket).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[tokio::test]
async fn client_reports_daemon_not_running() {
    let world = World::new().await;
    let output = world.cli(&["msg", "status"]).await;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "error: the daemon is not running\n"
    );
    assert!(output.stdout.is_empty());
}

#[tokio::test]
async fn client_passes_arguments_on_and_prints_the_outcome() {
    let world = World::new().await;
    let _daemon = world.daemon();
    let output = world
        .cli(&["msg", "say", "--help", "-x", "--", "two  \"words\""])
        .await;
    assert_eq!(output.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("sent to Discord"));
    world
        .posts_become(&[("--help -x -- two  \"words\"", NOTIFYING)])
        .await;

    let output = world.cli(&["msg", "server-stop"]).await;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "error: server is already stopped\n"
    );
}

#[tokio::test]
async fn help_lists_the_commands_without_a_daemon() {
    let world = World::new().await;
    for arguments in [
        &["msg"][..],
        &["msg", "--help"],
        &["msg", "-h"],
        &["help", "msg"],
    ] {
        let output = world.cli(arguments).await;
        assert_eq!(output.status.code(), Some(0), "{arguments:?}");
        let help = String::from_utf8(output.stdout).unwrap();
        for (signature, summary) in control::COMMANDS {
            assert!(help.contains(signature), "{help}");
            assert!(help.contains(summary), "{help}");
        }
    }
}

#[tokio::test]
async fn daemon_without_configuration_reports_an_error() {
    let world = World::new().await;
    let output = world.cli(&["daemon"]).await;
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.starts_with("error: cannot read"), "{error}");
}
