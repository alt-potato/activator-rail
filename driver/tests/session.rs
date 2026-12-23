use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use activator_rail::session::Session;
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
