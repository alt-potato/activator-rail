//! The commands and the Unix socket they arrive on.
//!
//! A client writes the command, closes its writing side and reads the reply.

use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use tokio::io::{AsyncReadExt, AsyncWriteExt, Interest};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::{sleep, timeout};
use tracing::debug;

use crate::socket;

/// The signature and summary of each command.
pub const COMMANDS: &[(&str, &str)] = &[
    (
        "status",
        "Show the state of the server and everything around it",
    ),
    ("server-start", "Start the server"),
    ("server-stop", "Stop the server"),
    (
        "server-stop-and-wait",
        "Stop the server if it is running, and wait until it has exited",
    ),
    ("server-restart", "Restart the server"),
    (
        "server-restart-if-empty",
        "Restart the server unless players are online",
    ),
    (
        "server-command <command>",
        "Run a console command and print its output",
    ),
    ("say <text>", "Post to the game and Discord"),
    (
        "say-silent <text>",
        "The same, without a Discord notification",
    ),
    ("bluemap-start", "Start BlueMap"),
    ("bluemap-stop", "Stop BlueMap"),
];

const REQUEST_LIMIT: usize = 64 * 1024;
// For the client to send its command, and again to take the reply.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(5);
// Longer than the bridge mod may take to answer a console command.
const REPLY_TIMEOUT: Duration = Duration::from_secs(15);
const DEPARTURE_POLL: Duration = Duration::from_millis(100);
const ERROR_PREFIX: &str = "error: ";

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Status,
    ServerStart,
    ServerStop,
    ServerStopAndWait,
    ServerRestart,
    ServerRestartIfEmpty,
    ServerCommand(String),
    Say { text: String, silent: bool },
    BlueMapStart,
    BlueMapStop,
}

impl Command {
    pub fn parse(line: &str) -> Result<Command, String> {
        let line = line.trim();
        let (name, text) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
        let text = text.trim_start();
        let alone = |command| {
            if text.is_empty() {
                Ok(command)
            } else {
                Err(format!("{name} takes no arguments"))
            }
        };
        let required = |placeholder| {
            if text.is_empty() {
                Err(format!("missing argument, usage: {name} <{placeholder}>"))
            } else {
                Ok(text.to_string())
            }
        };
        match name {
            "status" => alone(Command::Status),
            "server-start" => alone(Command::ServerStart),
            "server-stop" => alone(Command::ServerStop),
            "server-stop-and-wait" => alone(Command::ServerStopAndWait),
            "server-restart" => alone(Command::ServerRestart),
            "server-restart-if-empty" => alone(Command::ServerRestartIfEmpty),
            "server-command" => required("command").map(Command::ServerCommand),
            "say" | "say-silent" => Ok(Command::Say {
                text: required("text")?,
                silent: name == "say-silent",
            }),
            "bluemap-start" => alone(Command::BlueMapStart),
            "bluemap-stop" => alone(Command::BlueMapStop),
            _ => Err(format!(
                "unknown command {name:?}, see activator-rail msg --help"
            )),
        }
    }
}

/// What `msg --help` prints.
pub fn help() -> String {
    let width = COMMANDS
        .iter()
        .map(|(signature, _)| signature.len())
        .max()
        .unwrap_or_default();
    let mut help = String::from(
        "Send a command to the daemon and print its reply\n\n\
         Usage: activator-rail msg <command>\n\n\
         Commands:",
    );
    for (signature, summary) in COMMANDS {
        help.push_str(&format!("\n  {signature:width$}  {summary}"));
    }
    help
}

/// Sends `command` to the daemon listening at `path` and returns its reply.
pub async fn send(path: &Path, command: &str) -> Result<String> {
    let mut stream = match UnixStream::connect(path).await {
        Ok(stream) => stream,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) =>
        {
            bail!("the daemon is not running")
        }
        Err(error) => {
            return Err(error).with_context(|| format!("cannot connect to {}", path.display()));
        }
    };
    let mut reply = Vec::new();
    let exchange = async {
        // The daemon may refuse a command before all of it is written, so an
        // error does not mean that there is no reply.
        let _ = stream.write_all(command.as_bytes()).await;
        let _ = stream.shutdown().await;
        let _ = stream.read_to_end(&mut reply).await;
    };
    if Command::parse(command) == Ok(Command::ServerStopAndWait) {
        exchange.await;
    } else {
        timeout(REPLY_TIMEOUT, exchange)
            .await
            .context("the daemon did not answer in time")?;
    }
    ensure!(
        !reply.is_empty(),
        "the daemon closed the connection without answering"
    );
    let reply = String::from_utf8_lossy(&reply).into_owned();
    match reply.strip_prefix(ERROR_PREFIX) {
        Some(error) => bail!("{error}"),
        None => Ok(reply),
    }
}

/// Answers every client that connects to `listener`, several at a time.
pub async fn serve<F>(listener: &UnixListener, answer: impl Fn(String) -> F)
where
    F: Future<Output = Result<String>>,
{
    let mut conversations = FuturesUnordered::new();
    loop {
        tokio::select! {
            stream = socket::accept(listener) => conversations.push(converse(stream, &answer)),
            Some(()) = conversations.next() => {}
        }
    }
}

async fn converse<F>(mut stream: UnixStream, answer: impl Fn(String) -> F)
where
    F: Future<Output = Result<String>>,
{
    let request = timeout(CLIENT_TIMEOUT, read_request(&mut stream))
        .await
        .unwrap_or_else(|_| Err(anyhow!("the command did not arrive in time")));
    let outcome = match request {
        Ok(request) => tokio::select! {
            // In this order, so that nothing runs for a client that has given up.
            biased;
            () = departure(&stream) => {
                debug!("a client left before its command was done");
                return;
            }
            outcome = async { answer(request).await } => outcome,
        },
        Err(error) => Err(error),
    };
    let reply = outcome.unwrap_or_else(|error| format!("{ERROR_PREFIX}{error:#}"));
    // Closes the connection by dropping it. A client may have left without waiting.
    match timeout(CLIENT_TIMEOUT, stream.write_all(reply.as_bytes())).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => debug!("cannot reply to a command: {error}"),
        Err(_) => debug!("a client did not take its reply"),
    }
}

/// Completes when the client has closed both sides of the connection.
async fn departure(stream: &UnixStream) {
    // A closed connection counts as writable, so there is no waiting for it.
    while !matches!(stream.ready(Interest::WRITABLE).await, Ok(ready) if ready.is_write_closed()) {
        sleep(DEPARTURE_POLL).await;
    }
}

async fn read_request(stream: &mut UnixStream) -> Result<String> {
    let mut request = Vec::new();
    // One byte more than the limit, to notice when there is more.
    stream
        .take(REQUEST_LIMIT as u64 + 1)
        .read_to_end(&mut request)
        .await
        .context("cannot read the command")?;
    ensure!(
        request.len() <= REQUEST_LIMIT,
        "the command is too long, the limit is {REQUEST_LIMIT} bytes"
    );
    String::from_utf8(request).context("the command is not valid UTF-8")
}

#[cfg(test)]
mod tests {
    use std::net::Shutdown;
    use std::os::unix::net::UnixStream as StdUnixStream;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;
    use tokio::sync::mpsc;
    use tokio::time::Instant;

    use super::*;

    fn error(line: &str) -> String {
        Command::parse(line).unwrap_err()
    }

    #[test]
    fn every_listed_command_parses() {
        assert_eq!(COMMANDS.len(), 11);
        for (signature, _) in COMMANDS {
            Command::parse(signature).unwrap();
        }
        assert_eq!(Command::parse(" status\n"), Ok(Command::Status));
        let silent = Command::Say {
            text: "hi".into(),
            silent: true,
        };
        assert_eq!(Command::parse("say-silent hi"), Ok(silent));
    }

    #[test]
    fn unknown_command_suggests_help() {
        for line in ["", "reboot", "reboot now", "Status", "say-loud hi"] {
            assert!(error(line).contains("activator-rail msg --help"), "{line}");
        }
        assert!(error("reboot now").contains("reboot"));
    }

    #[test]
    fn commands_missing_text_are_rejected() {
        for (line, signature) in [
            ("say", "say <text>"),
            ("say-silent  ", "say-silent <text>"),
            ("server-command", "server-command <command>"),
        ] {
            assert!(error(line).contains(signature), "{line}");
        }
    }

    #[test]
    fn unexpected_text_is_rejected() {
        assert!(error("server-stop now").contains("server-stop"));
    }

    #[test]
    fn arguments_keep_their_inner_text() {
        for text in [
            r#"--loud "two  words" it's"#,
            "-5",
            "a\nb",
            r"\n $HOME",
            "say hi",
        ] {
            assert_eq!(
                Command::parse(&format!("say  {text} \n")),
                Ok(Command::Say {
                    text: text.into(),
                    silent: false
                })
            );
            assert_eq!(
                Command::parse(&format!("server-command {text}")),
                Ok(Command::ServerCommand(text.into()))
            );
        }
    }

    /// Runs `client` against a server that repeats what it is told.
    async fn with_server<T>(client: impl AsyncFnOnce(&Path) -> T) -> T {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let echo = |text: String| async move {
            if text == "hang" {
                std::future::pending::<()>().await;
            }
            if text == "server-stop-and-wait" {
                sleep(Duration::from_secs(600)).await;
            }
            anyhow::ensure!(text != "fail", "it failed");
            Ok(text)
        };
        tokio::select! {
            () = serve(&listener, echo) => unreachable!(),
            outcome = client(&path) => outcome,
        }
    }

    #[tokio::test]
    async fn replies_and_errors_reach_the_client() {
        with_server(async |path| {
            assert_eq!(send(path, "two\nlines").await.unwrap(), "two\nlines");
            let error = send(path, "fail").await.unwrap_err();
            assert_eq!(error.to_string(), "it failed");
        })
        .await;
    }

    #[tokio::test]
    async fn requests_over_64_kib_are_refused() {
        with_server(async |path| {
            let largest = "a".repeat(64 * 1024);
            assert_eq!(send(path, &largest).await.unwrap(), largest);
            for excess in [1, 1 << 20] {
                let error = send(path, &"a".repeat(64 * 1024 + excess)).await;
                let error = error.unwrap_err().to_string();
                assert!(error.contains("too long"), "{error}");
            }
        })
        .await;
    }

    #[tokio::test]
    async fn silent_client_is_given_up_after_five_seconds_without_blocking_others() {
        with_server(async |path| {
            let mut silent = UnixStream::connect(path).await.unwrap();
            assert_eq!(send(path, "hi").await.unwrap(), "hi");
            tokio::time::pause();
            let started = Instant::now();
            silent.write_all(b"sta").await.unwrap();
            let mut reply = String::new();
            silent.read_to_string(&mut reply).await.unwrap();
            assert!(reply.starts_with("error: "), "{reply}");
            assert_eq!(started.elapsed().as_secs(), 5);
        })
        .await;
    }

    #[tokio::test]
    async fn client_waits_longer_than_a_console_command_may_take() {
        with_server(async |path| {
            tokio::time::pause();
            let started = Instant::now();
            let error = send(path, "hang").await.unwrap_err().to_string();
            assert!(error.contains("did not answer"), "{error}");
            assert!(started.elapsed().as_secs() > 10);
        })
        .await;
    }

    #[tokio::test]
    async fn client_waits_for_a_stop_however_long_it_takes() {
        with_server(async |path| {
            tokio::time::pause();
            let reply = send(path, "server-stop-and-wait").await.unwrap();
            assert_eq!(reply, "server-stop-and-wait");
        })
        .await;
    }

    #[tokio::test]
    async fn a_client_that_leaves_takes_its_command_with_it() {
        struct OnDrop(mpsc::UnboundedSender<()>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (dropped, mut drops) = mpsc::unbounded_channel();
        let answer = |_| {
            let guard = OnDrop(dropped.clone());
            async move {
                let _guard = guard;
                std::future::pending().await
            }
        };
        let client = async {
            let patience = Duration::from_millis(100);
            assert!(timeout(patience, send(&path, "hang")).await.is_err());
            timeout(Duration::from_secs(5), drops.recv()).await.unwrap()
        };
        tokio::select! {
            () = serve(&listener, answer) => unreachable!(),
            _ = client => {}
        }
    }

    #[tokio::test]
    async fn a_command_whose_client_has_left_is_not_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let mut early = StdUnixStream::connect(&path).unwrap();
        std::io::Write::write_all(&mut early, b"early").unwrap();
        drop(early);
        let (ran, mut runs) = mpsc::unbounded_channel();
        let answer = |command| {
            ran.send(command).unwrap();
            async { Ok("done".into()) }
        };
        tokio::select! {
            () = serve(&listener, answer) => unreachable!(),
            reply = send(&path, "late") => assert_eq!(reply.unwrap(), "done"),
        }
        assert_eq!(runs.try_recv().unwrap(), "late");
    }

    #[tokio::test]
    async fn client_tells_a_missing_daemon_from_one_that_quits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let missing = "the daemon is not running";
        assert_eq!(send(&path, "hi").await.unwrap_err().to_string(), missing);

        let listener = UnixListener::bind(&path).unwrap();
        let quits = async { drop(listener.accept().await.unwrap()) };
        let (outcome, ()) = tokio::join!(send(&path, "hi"), quits);
        let error = outcome.unwrap_err().to_string();
        assert!(error.contains("without answering"), "{error}");

        drop(listener);
        assert_eq!(send(&path, "hi").await.unwrap_err().to_string(), missing);
    }

    #[tokio::test]
    async fn request_that_is_not_text_is_refused() {
        with_server(async |path| {
            let mut client = StdUnixStream::connect(path).unwrap();
            std::io::Write::write_all(&mut client, b"say \xff").unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            client.set_nonblocking(true).unwrap();
            let mut client = UnixStream::from_std(client).unwrap();
            let mut reply = String::new();
            client.read_to_string(&mut reply).await.unwrap();
            assert!(reply.starts_with("error: "), "{reply}");
        })
        .await;
    }
}
