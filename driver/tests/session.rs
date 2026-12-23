use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use activator_rail::session::Session;
use nix::pty::{Winsize, openpty};
use tempfile::TempDir;
use tokio::time::{Instant, sleep};

const DEADLINE: Duration = Duration::from_secs(10);

/// A private tmux server, killed when dropped.
struct Tmux {
    label: String,
    dir: TempDir,
}

impl Tmux {
    fn new() -> Tmux {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        let count = COUNT.fetch_add(1, Ordering::Relaxed);
        Tmux {
            label: format!("activator-rail-test-{}-{count}", std::process::id()),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn session(&self, name: &str) -> Session {
        Session::new(&self.label, name)
    }

    fn path(&self, file: &str) -> PathBuf {
        self.dir.path().join(file)
    }

    fn run(&self, arguments: &[&str]) -> String {
        let output = Command::new("tmux")
            .args(["-L", &self.label])
            .args(arguments)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    async fn spawn_script(&self, session: &Session, script: &str) {
        session
            .spawn(self.dir.path(), &command(&["sh", "-c", script]), &[])
            .await
            .unwrap();
    }
}

impl Drop for Tmux {
    fn drop(&mut self) {
        let _ = Command::new("tmux")
            .args(["-L", &self.label, "kill-server"])
            .output();
        let tmp = std::env::var_os("TMUX_TMPDIR").unwrap_or_else(|| "/tmp".into());
        let uid = self.dir.path().metadata().unwrap().uid();
        let socket = Path::new(&tmp)
            .join(format!("tmux-{uid}"))
            .join(&self.label);
        let _ = fs::remove_file(socket);
    }
}

fn command(arguments: &[&str]) -> Vec<String> {
    arguments.iter().map(|&argument| argument.into()).collect()
}

async fn wait_for_file(path: &Path) -> String {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Ok(contents) = fs::read_to_string(path) {
            return contents;
        }
        assert!(Instant::now() < deadline, "no {}", path.display());
        sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_until_gone(session: &Session) {
    let deadline = Instant::now() + DEADLINE;
    while session.exists().await.unwrap() {
        assert!(Instant::now() < deadline, "session did not end");
        sleep(Duration::from_millis(20)).await;
    }
}

const RUN_UNTIL_RELEASED: &str = "while [ ! -e release ]; do sleep 0.05; done";

#[tokio::test]
async fn spawned_session_exists_until_process_exits() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    assert!(!session.exists().await.unwrap());

    tmux.spawn_script(&session, RUN_UNTIL_RELEASED).await;
    assert!(session.exists().await.unwrap());

    fs::write(tmux.path("release"), "").unwrap();
    wait_until_gone(&session).await;
}

#[tokio::test]
async fn polling_while_the_tmux_server_shuts_down_is_not_an_error() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    // tmux exits with its last session, and a query can land while it is doing so.
    for _ in 0..50 {
        tmux.spawn_script(&session, "exit").await;
        wait_until_gone(&session).await;
        session.terminate().await.unwrap();
    }
}

#[tokio::test]
async fn session_names_match_exactly() {
    let tmux = Tmux::new();
    let other = tmux.session("minecraft-old");
    tmux.spawn_script(&other, RUN_UNTIL_RELEASED).await;

    let session = tmux.session("minecraft");
    assert!(!session.exists().await.unwrap());
    session.terminate().await.unwrap();
    assert!(other.exists().await.unwrap());
}

#[tokio::test]
async fn tmux_failure_is_not_reported_as_a_missing_session() {
    // The socket path exceeds what the system allows, so tmux cannot run.
    let session = Session::new(&"x".repeat(200), "minecraft");
    assert!(session.exists().await.is_err());
    assert!(session.terminate().await.is_err());
}

#[tokio::test]
async fn spawn_sets_directory_and_environment() {
    let tmux = Tmux::new();
    let directory = tmux.path("world #S #{pid};");
    fs::create_dir(&directory).unwrap();
    let env = [("GREETING".to_string(), "hello there;".to_string())];
    let script = r#"printf '%s\n%s' "$(pwd -P)" "$GREETING" > tmp && mv tmp out"#;

    tmux.session("minecraft")
        .spawn(&directory, &command(&["sh", "-c", script]), &env)
        .await
        .unwrap();

    let expected = format!(
        "{}\nhello there;",
        directory.canonicalize().unwrap().display()
    );
    assert_eq!(wait_for_file(&directory.join("out")).await, expected);
}

#[tokio::test]
async fn spawn_rejects_a_missing_directory() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");

    let result = session
        .spawn(&tmux.path("missing"), &command(&["sleep", "30"]), &[])
        .await;

    assert!(result.unwrap_err().to_string().contains("missing"));
    assert!(!session.exists().await.unwrap());
}

#[tokio::test]
async fn arguments_are_not_shell_expanded() {
    let tmux = Tmux::new();
    let arguments = [
        "two words",
        "$HOME",
        "~",
        "#S",
        ";",
        "trailing;",
        r"escaped\;",
        "",
        "last;",
    ];
    let script = r#"printf '%s\n' "$@" > tmp && mv tmp out"#;
    let mut full = command(&["sh", "-c", script, "sh"]);
    full.extend(command(&arguments));

    tmux.session("minecraft")
        .spawn(tmux.dir.path(), &full, &[])
        .await
        .unwrap();

    let expected: String = arguments.iter().map(|a| format!("{a}\n")).collect();
    assert_eq!(wait_for_file(&tmux.path("out")).await, expected);
}

#[tokio::test]
async fn terminate_sends_sigterm() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    let script = "trap 'echo TERM > signal; exit' TERM; : > ready; \
                  while :; do sleep 0.05; done";
    tmux.spawn_script(&session, script).await;
    wait_for_file(&tmux.path("ready")).await;

    session.terminate().await.unwrap();

    wait_until_gone(&session).await;
    assert_eq!(wait_for_file(&tmux.path("signal")).await, "TERM\n");
}

#[tokio::test]
async fn terminate_signals_the_spawned_process_whichever_window_is_active() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    let script = "trap 'echo TERM > signal; exit' TERM; : > ready; \
                  while :; do sleep 0.05; done";
    tmux.spawn_script(&session, script).await;
    wait_for_file(&tmux.path("ready")).await;
    tmux.run(&["new-window", "-t", "=minecraft:", "sleep 30"]);

    session.terminate().await.unwrap();

    assert_eq!(wait_for_file(&tmux.path("signal")).await, "TERM\n");
}

#[tokio::test]
async fn attached_consoles_can_only_detach_and_scroll() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    tmux.spawn_script(&session, RUN_UNTIL_RELEASED).await;

    let listing = tmux.run(&["list-keys", "-T", "prefix"]);
    let mut bindings: Vec<String> = listing
        .lines()
        .map(|line| {
            let words: Vec<&str> = line.split_whitespace().collect();
            let table = words.iter().position(|&word| word == "prefix").unwrap();
            words[table + 1..].join(" ")
        })
        .collect();
    bindings.sort();

    assert_eq!(
        bindings,
        ["PPage copy-mode -u", "[ copy-mode", "d detach-client"]
    );
    // Mouse menus can split and kill panes, and some tmux versions enable the mouse.
    assert_eq!(tmux.run(&["show-options", "-gv", "mouse"]), "off\n");
}

#[tokio::test]
async fn attached_client_cannot_open_a_window() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    tmux.spawn_script(&session, RUN_UNTIL_RELEASED).await;

    let size = Winsize {
        ws_row: 24,
        ws_col: 80,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let pty = openpty(&size, None).unwrap();
    let mut keyboard = File::from(pty.master);
    let mut screen = keyboard.try_clone().unwrap();
    std::thread::spawn(move || io::copy(&mut screen, &mut io::sink()));
    let mut client = session
        .attach_command()
        .env("TERM", "xterm")
        .stdin(pty.slave.try_clone().unwrap())
        .stdout(pty.slave.try_clone().unwrap())
        .stderr(pty.slave)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + DEADLINE;
    while tmux.run(&["list-clients"]).is_empty() {
        assert!(Instant::now() < deadline, "client did not attach");
        sleep(Duration::from_millis(20)).await;
    }

    // Ctrl-b c, then Ctrl-b d: once detached, the first has been handled.
    keyboard.write_all(b"\x02c\x02d").unwrap();
    while client.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "client did not detach");
        sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(tmux.run(&["list-windows", "-a"]).lines().count(), 1);
}

#[tokio::test]
async fn terminating_a_finished_session_is_not_an_error() {
    let tmux = Tmux::new();
    let session = tmux.session("minecraft");
    session.terminate().await.unwrap();

    tmux.spawn_script(&session, "exit").await;
    wait_until_gone(&session).await;
    session.terminate().await.unwrap();
}

#[test]
fn attach_without_a_server_session_is_an_error() {
    let tmp = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_activator-rail"))
        .arg("attach")
        .env("TMUX_TMPDIR", tmp.path())
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "error: the server is not running\n"
    );
}
