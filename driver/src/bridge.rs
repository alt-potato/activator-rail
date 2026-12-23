//! The Unix socket that the bridge mod connects to.

use std::collections::HashMap;
use std::fs::{self, DirBuilder, Permissions};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};
use tracing::{debug, info, warn};

use crate::protocol::{FromMod, PROTOCOL_VERSION, ToMod};

const LINE_LIMIT: usize = 1 << 20;
const OUTGOING_CAPACITY: usize = 64;
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);
// How long to go on reading once nothing more can be written.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);
const NOT_CONNECTED: &str = "the bridge mod is not connected";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BridgeStatus {
    Disconnected,
    Connected,
    VersionMismatch(u32),
}

/// Listens for the bridge mod, one connection at a time.
pub struct Bridge {
    path: PathBuf,
    // Tells this bridge's socket file from a later one at the same path.
    socket: FileId,
    shared: Arc<Shared>,
    accepting: JoinHandle<()>,
}

/// Device and inode.
type FileId = (u64, u64);

struct Shared {
    state: Mutex<State>,
    // Unbounded, so that reading replies never waits for the receiver of events.
    events: mpsc::UnboundedSender<FromMod>,
}

#[derive(Default)]
struct State {
    connection: Option<Connection>,
    mismatch: Option<u32>,
    last_serial: u64,
    last_request: u64,
}

/// Dropping this closes the connection and fails its pending requests.
struct Connection {
    serial: u64,
    outgoing: mpsc::Sender<ToMod>,
    pending: HashMap<u64, oneshot::Sender<Result<Vec<String>, String>>>,
    _close: oneshot::Sender<()>,
}

impl Bridge {
    /// Forwards every message but replies to `events`, starting with each hello.
    pub fn listen(path: &Path, events: mpsc::Sender<FromMod>) -> Result<Bridge> {
        let (listener, socket) =
            bind(path).with_context(|| format!("cannot listen on {}", path.display()))?;
        let (backlog, queued) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            state: Mutex::default(),
            events: backlog,
        });
        tokio::spawn(forward(queued, events));
        Ok(Bridge {
            path: path.into(),
            socket,
            accepting: tokio::spawn(accept(listener, shared.clone())),
            shared,
        })
    }

    pub fn status(&self) -> BridgeStatus {
        let state = self.shared.state();
        match (&state.connection, state.mismatch) {
            (Some(_), _) => BridgeStatus::Connected,
            (None, Some(version)) => BridgeStatus::VersionMismatch(version),
            (None, None) => BridgeStatus::Disconnected,
        }
    }

    /// Queues `message` without waiting for it to be written.
    pub fn send(&self, message: ToMod) -> Result<()> {
        let state = self.shared.state();
        let connection = state.connection.as_ref().context(NOT_CONNECTED)?;
        connection.send(message)
    }

    pub async fn players(&self) -> Result<Vec<String>> {
        self.request(|id| ToMod::Players { id }).await
    }

    /// Runs a console command and returns its output.
    pub async fn command(&self, command: &str) -> Result<Vec<String>> {
        let command = command.into();
        self.request(|id| ToMod::Command { id, command }).await
    }

    async fn request(&self, message: impl FnOnce(u64) -> ToMod) -> Result<Vec<String>> {
        let (answer, answered) = oneshot::channel();
        let id = {
            let mut state = self.shared.state();
            state.last_request += 1;
            let id = state.last_request;
            let connection = state.connection.as_mut().context(NOT_CONNECTED)?;
            connection.send(message(id))?;
            connection.pending.insert(id, answer);
            id
        };
        match timeout(REPLY_TIMEOUT, answered).await {
            Ok(Ok(reply)) => reply.map_err(|error| anyhow!(error)),
            Ok(Err(_)) => bail!("the bridge mod disconnected before replying"),
            Err(_) => {
                if let Some(connection) = self.shared.state().connection.as_mut() {
                    connection.pending.remove(&id);
                }
                bail!(
                    "the bridge mod did not reply within {} seconds",
                    REPLY_TIMEOUT.as_secs()
                )
            }
        }
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        // While this bridge still listens, no other socket can have its inode.
        if file_id(&self.path).is_ok_and(|found| found == self.socket)
            && let Err(error) = fs::remove_file(&self.path)
        {
            warn!("cannot remove {}: {error}", self.path.display());
        }
        self.accepting.abort();
    }
}

impl Connection {
    fn send(&self, message: ToMod) -> Result<()> {
        self.outgoing
            .try_send(message)
            .map_err(|error| match error {
                TrySendError::Full(_) => anyhow!("the bridge mod is not keeping up"),
                TrySendError::Closed(_) => anyhow!(NOT_CONNECTED),
            })
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics while holding the lock.
        self.state.lock().expect("bridge state is poisoned")
    }
}

impl State {
    /// The connection with `serial`, unless it has been replaced or closed.
    fn current(&mut self, serial: u64) -> Option<&mut Connection> {
        self.connection
            .as_mut()
            .filter(|connection| connection.serial == serial)
    }
}

fn file_id(path: &Path) -> io::Result<FileId> {
    let metadata = fs::symlink_metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

fn bind(path: &Path) -> Result<(UnixListener, FileId)> {
    let parent = path.parent().context("the path has no directory")?;
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)
        .with_context(|| format!("cannot create {}", parent.display()))?;
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(
                metadata.file_type().is_socket(),
                "a file that is not a socket is in the way"
            );
            match StdUnixStream::connect(path) {
                Ok(_) => bail!("another process is already listening there"),
                Err(error) if error.kind() == ErrorKind::ConnectionRefused => {}
                Err(error) => return Err(error).context("cannot tell whether it is in use"),
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }

    // A new socket is open to whoever the umask allows, so it is restricted
    // inside a private directory and only then moved into place.
    let staging = parent.join(format!(".{}", std::process::id()));
    let staged = staging.join("s");
    let clear_staging = || {
        let _ = fs::remove_file(&staged);
        let _ = fs::remove_dir(&staging);
    };
    // A crash may have left one behind under the same process ID.
    clear_staging();
    DirBuilder::new()
        .mode(0o700)
        .create(&staging)
        .with_context(|| format!("cannot create {}", staging.display()))?;
    let bound = StdUnixListener::bind(&staged).and_then(|listener| {
        fs::set_permissions(&staged, Permissions::from_mode(0o600))?;
        let socket = file_id(&staged)?;
        fs::rename(&staged, path)?;
        listener.set_nonblocking(true)?;
        Ok((listener, socket))
    });
    clear_staging();
    let (listener, socket) = bound?;
    Ok((UnixListener::from_std(listener)?, socket))
}

async fn forward(mut queued: mpsc::UnboundedReceiver<FromMod>, events: mpsc::Sender<FromMod>) {
    while let Some(message) = queued.recv().await {
        if events.send(message).await.is_err() {
            break;
        }
    }
}

async fn accept(listener: UnixListener, shared: Arc<Shared>) {
    // Dropped with this task, which closes every connection.
    let mut connections = JoinSet::new();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                connections.spawn(serve(stream, shared.clone()));
            }
            Err(error) => {
                warn!("cannot accept a bridge connection: {error}");
                sleep(ACCEPT_RETRY_DELAY).await;
            }
        }
        while connections.try_join_next().is_some() {}
    }
}

async fn serve(stream: UnixStream, shared: Arc<Shared>) {
    let (read, write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let Some(hello) = handshake(&mut reader, &shared).await else {
        return;
    };

    let (outgoing, queued) = mpsc::channel(OUTGOING_CAPACITY);
    let (close, closed) = oneshot::channel();
    let serial = {
        let mut state = shared.state();
        state.last_serial += 1;
        let serial = state.last_serial;
        // Queued under the lock, so it precedes anything from a later connection.
        let _ = shared.events.send(hello);
        state.mismatch = None;
        state.connection = Some(Connection {
            serial,
            outgoing,
            pending: HashMap::new(),
            _close: close,
        });
        serial
    };
    info!("the bridge mod connected");

    let mut writer = JoinSet::new();
    writer.spawn(write_messages(write, queued));
    let mut closed = closed;
    let mut reading = pin!(read_messages(&mut reader, serial, &shared));
    tokio::select! {
        _ = &mut closed => {}
        () = &mut reading => {}
        _ = writer.join_next() => {
            // What the mod sent before writing failed may still be unread.
            tokio::select! {
                _ = closed => {}
                _ = timeout(DRAIN_TIMEOUT, reading) => {}
            }
        }
    }

    let mut state = shared.state();
    if state.current(serial).is_some() {
        state.connection = None;
        info!("the bridge mod disconnected");
    }
}

/// The hello that opens an acceptable connection.
async fn handshake(reader: &mut BufReader<OwnedReadHalf>, shared: &Shared) -> Option<FromMod> {
    let line = read_line(reader).await?;
    let value: Value = serde_json::from_slice(&line).unwrap_or_default();
    // Only the version is certain to mean the same in another protocol version.
    let version = (value["type"] == "hello")
        .then(|| value["version"].as_u64())
        .flatten()
        .and_then(|version| u32::try_from(version).ok());
    match version {
        Some(PROTOCOL_VERSION) => {
            let hello = parse(&line);
            if hello.is_none() {
                warn!("closing a bridge connection with an incomplete hello");
            }
            hello
        }
        Some(version) => {
            // The mod keeps retrying, so each version is reported once.
            if shared.state().mismatch.replace(version) != Some(version) {
                warn!(
                    "refusing a bridge mod that speaks protocol version {version}, \
                     not {PROTOCOL_VERSION}"
                );
            }
            None
        }
        None => {
            warn!("closing a bridge connection that did not start with hello");
            None
        }
    }
}

async fn read_messages(reader: &mut BufReader<OwnedReadHalf>, serial: u64, shared: &Shared) {
    while let Some(line) = read_line(reader).await {
        match parse(&line) {
            Some(FromMod::Reply { id, lines, error }) => {
                let answer = shared
                    .state()
                    .current(serial)
                    .and_then(|connection| connection.pending.remove(&id));
                match answer {
                    // The requester may have given up, which is fine.
                    Some(answer) => {
                        let _ = answer.send(match error {
                            Some(error) => Err(error),
                            None => Ok(lines.unwrap_or_default()),
                        });
                    }
                    None => debug!("ignoring a reply to unknown request {id}"),
                }
            }
            Some(message) => {
                // Sent under the lock, so nothing follows a newer connection's hello.
                let mut state = shared.state();
                if state.current(serial).is_some() {
                    let _ = shared.events.send(message);
                }
            }
            None => {}
        }
    }
}

/// The next line, or `None` when the connection is of no further use.
async fn read_line(reader: &mut BufReader<OwnedReadHalf>) -> Option<Vec<u8>> {
    let mut line = Vec::new();
    // One byte more than the limit, for the newline.
    let mut limited = reader.take(LINE_LIMIT as u64 + 1);
    if let Err(error) = limited.read_until(b'\n', &mut line).await {
        debug!("cannot read from the bridge mod: {error}");
        return None;
    }
    if line.pop_if(|&mut byte| byte == b'\n').is_some() {
        return Some(line);
    }
    if line.len() > LINE_LIMIT {
        warn!("closing a bridge connection that sent a line over {LINE_LIMIT} bytes");
    }
    None
}

fn parse(line: &[u8]) -> Option<FromMod> {
    let value: Value = match serde_json::from_slice(line) {
        Ok(value) => value,
        Err(error) => {
            warn!("ignoring a bridge message that is not JSON: {error}");
            return None;
        }
    };
    match FromMod::deserialize(&value) {
        Ok(message) => {
            log_unknown_fields(&value, &message);
            Some(message)
        }
        Err(error) if error.to_string().starts_with("unknown variant") => {
            debug!("ignoring an unknown bridge message: {error}");
            None
        }
        Err(error) => {
            warn!("ignoring an invalid bridge message: {error}");
            None
        }
    }
}

// serde cannot report the fields it skips in a tagged enum.
fn log_unknown_fields(value: &Value, message: &FromMod) {
    let (Some(received), Ok(Value::Object(known))) =
        (value.as_object(), serde_json::to_value(message))
    else {
        return;
    };
    for (field, value) in received {
        if !known.contains_key(field) && !value.is_null() {
            debug!("ignoring unknown field {field:?} in a bridge message");
        }
    }
}

async fn write_messages(mut write: OwnedWriteHalf, mut queued: mpsc::Receiver<ToMod>) {
    while let Some(message) = queued.recv().await {
        let written = match serde_json::to_vec(&message) {
            Ok(mut line) => {
                line.push(b'\n');
                write.write_all(&line).await
            }
            Err(error) => Err(error.into()),
        };
        if let Err(error) = written {
            debug!("cannot write to the bridge mod: {error}");
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::net::Shutdown;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener as StdUnixListener;
    use std::time::Duration;

    use tempfile::TempDir;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;
    use tokio::sync::mpsc;
    use tokio::time::{Instant, sleep, timeout};

    use super::*;

    const DEADLINE: Duration = Duration::from_secs(5);
    const HELLO: &str = r#"{"type":"hello","version":1,"ready":true,"stopping":false}"#;

    struct Setup {
        dir: TempDir,
        bridge: Bridge,
        events: mpsc::Receiver<FromMod>,
    }

    impl Setup {
        fn new() -> Setup {
            Setup::with_capacity(16)
        }

        fn with_capacity(capacity: usize) -> Setup {
            let dir = tempfile::tempdir().unwrap();
            let (sender, events) = mpsc::channel(capacity);
            let bridge = Bridge::listen(&dir.path().join("bridge.sock"), sender).unwrap();
            Setup {
                dir,
                bridge,
                events,
            }
        }

        fn path(&self) -> std::path::PathBuf {
            self.dir.path().join("bridge.sock")
        }

        async fn event(&mut self) -> FromMod {
            timeout(DEADLINE, self.events.recv())
                .await
                .unwrap()
                .unwrap()
        }

        async fn client(&self) -> Client {
            Client(BufReader::new(
                UnixStream::connect(self.path()).await.unwrap(),
            ))
        }

        /// A client whose hello has been received.
        async fn connected(&mut self) -> Client {
            let mut client = self.client().await;
            client.send(HELLO).await;
            assert!(matches!(self.event().await, FromMod::Hello { .. }));
            client
        }

        async fn status_becomes(&self, status: BridgeStatus) {
            timeout(DEADLINE, async {
                while self.bridge.status() != status {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        }
    }

    struct Client(BufReader<UnixStream>);

    impl Client {
        async fn send(&mut self, line: &str) {
            let line = format!("{line}\n");
            self.0.write_all(line.as_bytes()).await.unwrap();
        }

        /// `None` once the bridge has closed the connection.
        async fn receive(&mut self) -> Option<String> {
            let mut line = String::new();
            let read = timeout(DEADLINE, self.0.read_line(&mut line))
                .await
                .unwrap();
            // Closing with unread input resets the connection.
            read.is_ok_and(|bytes| bytes > 0)
                .then(|| line.trim_end().to_string())
        }
    }

    fn join(name: &str) -> FromMod {
        FromMod::Join { name: name.into() }
    }

    const JOIN_STEVE: &str = r#"{"type":"join","name":"Steve"}"#;

    #[tokio::test]
    async fn events_are_forwarded_after_hello() {
        let mut setup = Setup::new();
        let mut early = setup.client().await;
        early.send(JOIN_STEVE).await;
        assert_eq!(early.receive().await, None);
        assert_eq!(setup.bridge.status(), BridgeStatus::Disconnected);

        let mut client = setup.client().await;
        client.send(HELLO).await;
        client.send(JOIN_STEVE).await;
        assert_eq!(
            setup.event().await,
            FromMod::Hello {
                version: 1,
                ready: true,
                stopping: false
            }
        );
        assert_eq!(setup.event().await, join("Steve"));
        assert_eq!(setup.bridge.status(), BridgeStatus::Connected);
    }

    #[tokio::test]
    async fn wrong_version_is_refused_and_reported() {
        let mut setup = Setup::new();
        for _ in 0..2 {
            let mut client = setup.client().await;
            // A later version may change the other fields.
            client.send(r#"{"type":"hello","version":2}"#).await;
            assert_eq!(client.receive().await, None);
            assert_eq!(setup.bridge.status(), BridgeStatus::VersionMismatch(2));
        }
        assert!(setup.events.try_recv().is_err());

        let _client = setup.connected().await;
        assert_eq!(setup.bridge.status(), BridgeStatus::Connected);
    }

    #[tokio::test]
    async fn malformed_line_is_skipped() {
        let mut setup = Setup::new();
        let mut client = setup.connected().await;
        for line in [
            "not json",
            "",
            "[1]",
            r#"{"type":"join"}"#,
            r#"{"type":"teleport","name":"Steve"}"#,
        ] {
            client.send(line).await;
        }
        client
            .send(r#"{"type":"join","name":"Steve","dimension":"nether"}"#)
            .await;
        assert_eq!(setup.event().await, join("Steve"));
        assert_eq!(setup.bridge.status(), BridgeStatus::Connected);
    }

    #[tokio::test]
    async fn over_long_line_closes_the_connection() {
        let mut setup = Setup::new();
        let mut client = setup.connected().await;
        let longest = "a".repeat(LINE_LIMIT - r#"{"type":"join","name":""}"#.len());
        client
            .send(&format!(r#"{{"type":"join","name":"{longest}"}}"#))
            .await;
        assert_eq!(setup.event().await, join(&longest));

        let too_long = "a".repeat(LINE_LIMIT + 1);
        // The bridge may close before everything is written.
        let _ = client.0.write_all(too_long.as_bytes()).await;
        assert_eq!(client.receive().await, None);
        setup.status_becomes(BridgeStatus::Disconnected).await;
    }

    #[tokio::test]
    async fn sent_messages_reach_the_mod() {
        let mut setup = Setup::new();
        assert!(setup.bridge.send(ToMod::Stop).is_err());
        let mut client = setup.connected().await;
        setup.bridge.send(ToMod::Stop).unwrap();
        assert_eq!(client.receive().await.unwrap(), r#"{"type":"stop"}"#);
    }

    #[tokio::test]
    async fn send_fails_instead_of_blocking_when_the_mod_stops_reading() {
        let mut setup = Setup::new();
        let _client = setup.connected().await;
        let message = ToMod::Broadcast {
            author: None,
            text: "a".repeat(64 * 1024),
        };
        let mut accepted = 0;
        while setup.bridge.send(message.clone()).is_ok() {
            accepted += 1;
            assert!(accepted < 10_000);
        }
    }

    #[tokio::test]
    async fn replies_match_their_request_id() {
        let mut setup = Setup::new();
        let mut client = setup.connected().await;
        let mod_side = async {
            assert_eq!(
                client.receive().await.unwrap(),
                r#"{"type":"players","id":1}"#
            );
            assert_eq!(
                client.receive().await.unwrap(),
                r#"{"type":"command","id":2,"command":"seed"}"#
            );
            assert_eq!(
                client.receive().await.unwrap(),
                r#"{"type":"command","id":3,"command":"nope"}"#
            );
            client
                .send(r#"{"type":"reply","id":3,"error":"unknown command"}"#)
                .await;
            client.send(r#"{"type":"reply","id":99,"lines":[]}"#).await;
            client
                .send(r#"{"type":"reply","id":2,"lines":["Seed: [4]"]}"#)
                .await;
            client
                .send(r#"{"type":"reply","id":1,"lines":["Steve","Alex"]}"#)
                .await;
        };
        let (players, seed, nope, ()) = tokio::join!(
            setup.bridge.players(),
            setup.bridge.command("seed"),
            setup.bridge.command("nope"),
            mod_side,
        );
        assert_eq!(players.unwrap(), ["Steve", "Alex"]);
        assert_eq!(seed.unwrap(), ["Seed: [4]"]);
        assert_eq!(nope.unwrap_err().to_string(), "unknown command");
        assert!(setup.events.try_recv().is_err());
    }

    #[tokio::test]
    async fn replies_are_handled_while_the_event_channel_is_full() {
        let mut setup = Setup::with_capacity(1);
        let mut client = setup.client().await;
        client.send(HELLO).await;
        let names: Vec<String> = (0..100).map(|n| n.to_string()).collect();
        for name in &names {
            client
                .send(&format!(r#"{{"type":"join","name":"{name}"}}"#))
                .await;
        }
        setup.status_becomes(BridgeStatus::Connected).await;
        let mod_side = async {
            client.receive().await.unwrap();
            client.send(r#"{"type":"reply","id":1,"lines":[]}"#).await;
        };
        let (players, ()) = tokio::join!(setup.bridge.players(), mod_side);
        assert!(players.unwrap().is_empty());

        drop(client);
        assert!(matches!(setup.event().await, FromMod::Hello { .. }));
        for name in &names {
            assert_eq!(setup.event().await, join(name));
        }
    }

    #[tokio::test]
    async fn request_fails_when_disconnected_or_after_ten_seconds() {
        let mut setup = Setup::new();
        assert!(setup.bridge.players().await.is_err());

        let _client = setup.connected().await;
        tokio::time::pause();
        let start = Instant::now();
        let error = setup.bridge.players().await.unwrap_err();
        assert!(error.to_string().contains("10 seconds"), "{error}");
        assert_eq!(start.elapsed().as_secs(), 10);
    }

    #[tokio::test]
    async fn pending_request_fails_when_the_mod_disconnects() {
        let mut setup = Setup::new();
        let mut client = setup.connected().await;
        let mod_side = async {
            client.receive().await.unwrap();
            drop(client);
        };
        let start = Instant::now();
        let (players, ()) = tokio::join!(setup.bridge.players(), mod_side);
        assert!(players.unwrap_err().to_string().contains("disconnected"));
        assert!(start.elapsed() < DEADLINE);
    }

    #[tokio::test]
    async fn client_can_reconnect() {
        let mut setup = Setup::new();
        let client = setup.connected().await;
        drop(client);
        setup.status_becomes(BridgeStatus::Disconnected).await;

        let mut client = setup.connected().await;
        setup.bridge.send(ToMod::Stop).unwrap();
        assert!(client.receive().await.is_some());
    }

    #[tokio::test]
    async fn new_connection_replaces_the_old_one() {
        let mut setup = Setup::new();
        let mut old = setup.connected().await;
        let replace = async {
            old.receive().await.unwrap();
            let mut new = setup.client().await;
            new.send(HELLO).await;
            assert_eq!(old.receive().await, None);
            new
        };
        let start = Instant::now();
        let (players, mut new) = tokio::join!(setup.bridge.players(), replace);
        assert!(players.is_err());
        assert!(start.elapsed() < DEADLINE);

        assert!(matches!(setup.event().await, FromMod::Hello { .. }));
        assert_eq!(setup.bridge.status(), BridgeStatus::Connected);
        setup.bridge.send(ToMod::Stop).unwrap();
        assert!(new.receive().await.is_some());
    }

    #[tokio::test]
    async fn stale_socket_is_replaced_and_mode_is_0600() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("runtime");
        let path = parent.join("bridge.sock");
        let mode =
            |path: &std::path::Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;

        let (sender, _events) = mpsc::channel(1);
        drop(Bridge::listen(&path, sender.clone()).unwrap());
        assert_eq!(mode(&parent), 0o700);
        assert!(!path.exists());

        drop(StdUnixListener::bind(&path).unwrap());
        assert!(path.exists());
        let _bridge = Bridge::listen(&path, sender).unwrap();
        assert_eq!(mode(&path), 0o600);
        assert_eq!(fs::read_dir(&parent).unwrap().count(), 1);
        UnixStream::connect(&path).await.unwrap();
    }

    #[tokio::test]
    async fn live_socket_and_other_files_are_left_alone() {
        let mut setup = Setup::new();
        let (sender, _events) = mpsc::channel(1);
        let error = Bridge::listen(&setup.path(), sender.clone()).err().unwrap();
        assert!(format!("{error:#}").contains("already"), "{error:#}");
        let _client = setup.connected().await;

        let file = setup.dir.path().join("notes");
        fs::write(&file, "keep").unwrap();
        assert!(Bridge::listen(&file, sender).is_err());
        assert_eq!(fs::read_to_string(&file).unwrap(), "keep");
    }

    #[tokio::test]
    async fn received_events_survive_a_failed_write() {
        let mut setup = Setup::new();
        for _ in 0..50 {
            let mut client = setup.connected().await;
            client.send(r#"{"type":"stop_requested"}"#).await;
            drop(client);
            // Fails in the writer before or after the event has been read.
            let _ = setup.bridge.send(ToMod::Stop);
            assert_eq!(setup.event().await, FromMod::StopRequested);
            setup.status_becomes(BridgeStatus::Disconnected).await;
        }
    }

    #[tokio::test]
    async fn connection_that_only_fails_to_be_written_to_is_closed_after_a_while() {
        let mut setup = Setup::new();
        let mut client = StdUnixStream::connect(setup.path()).unwrap();
        writeln!(client, "{HELLO}").unwrap();
        assert!(matches!(setup.event().await, FromMod::Hello { .. }));
        client.shutdown(Shutdown::Read).unwrap();

        setup.bridge.send(ToMod::Stop).unwrap();
        while setup.bridge.send(ToMod::Stop).is_ok() {
            sleep(Duration::from_millis(5)).await;
        }
        writeln!(client, "{JOIN_STEVE}").unwrap();
        assert_eq!(setup.event().await, join("Steve"));

        tokio::time::pause();
        let start = Instant::now();
        while setup.bridge.status() == BridgeStatus::Connected {
            assert!(start.elapsed() < Duration::from_secs(60));
            sleep(Duration::from_millis(100)).await;
        }
        assert!(start.elapsed() > Duration::from_secs(4));
    }

    #[tokio::test]
    async fn no_event_of_a_replaced_connection_follows_the_new_hello() {
        let mut setup = Setup::new();
        let mut old = setup.connected().await;
        for _ in 0..100 {
            let mut new = setup.client().await;
            sleep(Duration::from_millis(2)).await;
            new.send(HELLO).await;
            old.send(r#"{"type":"join","name":"old"}"#).await;
            while !matches!(setup.event().await, FromMod::Hello { .. }) {}
            new.send(JOIN_STEVE).await;
            assert_eq!(setup.event().await, join("Steve"));
            old = new;
        }
    }

    #[tokio::test]
    async fn dropping_leaves_a_newer_socket_in_place() {
        let setup = Setup::new();
        fs::remove_file(setup.path()).unwrap();
        let (sender, _events) = mpsc::channel(1);
        let newer = Bridge::listen(&setup.path(), sender).unwrap();

        drop(setup.bridge);
        UnixStream::connect(setup.dir.path().join("bridge.sock"))
            .await
            .unwrap();
        drop(newer);
        assert!(!setup.dir.path().join("bridge.sock").exists());
    }
}
