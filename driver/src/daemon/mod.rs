//! The long-running service that connects the server, BlueMap and Discord.

mod commands;
mod service;
mod supervisor;

use std::fs::{File, TryLockError};
use std::pin::pin;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use jiff::ZonedDateTime;
use reqwest::Client;
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::bridge::Bridge;
use crate::config::{BlueMapConfig, Config, Paths, Secrets, ServerConfig};
use crate::control;
use crate::discord::{self, Destinations, GameMessage, Outbound, ServerStatus, bot_url};
use crate::protocol::{FromMod, ToMod};
use crate::schedule::Schedule;
use crate::session::{BLUEMAP_SESSION, SERVER_SESSION, Session, TMUX_LIMIT};
use crate::socket::{self, SocketFile};
use commands::Commands;
use service::{Presence, Service};
use supervisor::Supervisor;

const CHANNEL_CAPACITY: usize = 64;
const FLUSH_LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// How often to check whether the server process has exited.
    pub exit_poll: Duration,
    /// How long `status` waits for each part to answer.
    pub query_limit: Duration,
    /// How long to wait for tmux to do anything.
    pub tmux_limit: Duration,
    /// How long a disconnected bridge mod may leave a stop unconfirmed before
    /// the server process is sent SIGTERM.
    pub reconnect_limit: Duration,
}

impl Default for Timing {
    fn default() -> Timing {
        Timing {
            exit_poll: Duration::from_secs(1),
            query_limit: Duration::from_secs(3),
            tmux_limit: TMUX_LIMIT,
            reconnect_limit: Duration::from_secs(30),
        }
    }
}

/// What the receiving side of Discord provides, and what it is to show.
pub struct DiscordInbound {
    pub messages: mpsc::Receiver<GameMessage>,
    pub connected: watch::Receiver<bool>,
    /// Stays `None` if the configuration turns presence off.
    pub shown: watch::Sender<Option<ServerStatus>>,
}

/// A daemon that holds the lock and listens on both sockets.
pub struct Daemon {
    // Fields drop in order: each file before its listener, and the lock last.
    control_file: SocketFile,
    control: UnixListener,
    bridge: Bridge,
    events: mpsc::Receiver<FromMod>,
    outbound: Outbound,
    server: ServerConfig,
    server_env: Vec<(String, String)>,
    server_service: Service,
    bluemap: BlueMapConfig,
    bluemap_service: Service,
    show_presence: bool,
    timing: Timing,
    _lock: File,
}

/// Runs until SIGTERM or SIGINT, and leaves the tmux sessions running.
pub async fn run(config: Config, secrets: Secrets, paths: Paths, tmux_label: &str) -> Result<()> {
    let shutdown = termination()?;
    let channel_id = config.discord.channel_id;
    let texts = config.discord.status.clone();
    let daemon = Daemon::open(
        config,
        Destinations {
            webhook_url: secrets.webhook_url,
            bot_url: bot_url(channel_id),
            bot_token: secrets.bot_token.clone(),
        },
        &paths,
        tmux_label,
        Timing::default(),
    )?;
    let (messages, received) = mpsc::channel(CHANNEL_CAPACITY);
    let (connected, is_connected) = watch::channel(false);
    let shown = watch::Sender::new(None);
    // Needs a task of its own, as it counts how often it is polled.
    tokio::spawn(discord::run(
        secrets.bot_token,
        channel_id,
        messages,
        connected,
        shown.subscribe(),
        texts,
    ));
    let inbound = DiscordInbound {
        messages: received,
        connected: is_connected,
        shown,
    };
    daemon.serve(inbound, shutdown).await;
    Ok(())
}

/// Completes on the first SIGTERM or SIGINT after this call.
pub fn termination() -> Result<impl Future<Output = ()> + Send + 'static> {
    let mut terminate = signal(SignalKind::terminate()).context("cannot handle SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("cannot handle SIGINT")?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

impl Daemon {
    /// Must be called from within a Tokio runtime.
    pub fn open(
        config: Config,
        destinations: Destinations,
        paths: &Paths,
        tmux_label: &str,
        timing: Timing,
    ) -> Result<Daemon> {
        let lock = lock(paths)?;
        let bridge_socket = paths.bridge_socket();
        let bridge_variable = bridge_socket
            .to_str()
            .with_context(|| format!("{} is not valid UTF-8", bridge_socket.display()))?;
        let (forward, events) = mpsc::channel(CHANNEL_CAPACITY);
        let bridge = Bridge::listen(&bridge_socket, forward)?;
        let (control_file, control) = socket::listen(&paths.control_socket())?;
        let service = |name| {
            let session = Session::new(tmux_label, name).with_limit(timing.tmux_limit);
            Service::new(session, paths.runtime_dir.join(format!("{name}.process")))
        };
        let show_presence = config.discord.presence;
        Ok(Daemon {
            control_file,
            control,
            bridge,
            events,
            outbound: Outbound::start(destinations, config.discord),
            server: config.server,
            server_env: vec![("ACTIVATOR_RAIL_BRIDGE".into(), bridge_variable.into())],
            server_service: service(SERVER_SESSION),
            bluemap: config.bluemap,
            bluemap_service: service(BLUEMAP_SESSION),
            show_presence,
            timing,
            _lock: lock,
        })
    }

    pub async fn serve(mut self, inbound: DiscordInbound, shutdown: impl Future<Output = ()>) {
        let mut shutdown = pin!(shutdown);
        let retry_delay = self.timing.exit_poll;
        let adopting = async {
            let server = adopt(&mut self.server_service, "the server", retry_delay).await;
            adopt(&mut self.bluemap_service, "BlueMap", retry_delay).await;
            server
        };
        let adopted = tokio::select! {
            adopted = adopting => adopted,
            () = &mut shutdown => return,
        };
        info!(
            "ready, the server is {}",
            if adopted { "running" } else { "stopped" }
        );

        let restart_times = self.server.restart_times.clone();
        let (requests, received) = mpsc::channel(CHANNEL_CAPACITY);
        let supervisor = Supervisor::new(
            adopted,
            self.server,
            self.server_env,
            self.server_service,
            &self.bridge,
            &self.outbound,
            self.timing,
        );
        let showing = show(supervisor.status(), inbound.shown, self.show_presence);
        let commands = Commands {
            bridge: &self.bridge,
            outbound: &self.outbound,
            state: supervisor.state(),
            console_lost: supervisor.console_lost(),
            requests,
            discord_connected: inbound.connected,
            bluemap: &self.bluemap,
            bluemap_service: Mutex::new(self.bluemap_service),
            query_limit: self.timing.query_limit,
            web: Client::builder().build(),
        };
        let answering = control::serve(&self.control, |line| commands.run(line));
        let mut schedule = Schedule::new(restart_times, ZonedDateTime::now);
        let restarting = async {
            loop {
                schedule.next().await;
                match commands.restart_if_empty().await {
                    Ok(outcome) => info!("scheduled restart: {outcome}"),
                    Err(error) => warn!("scheduled restart: {error:#}"),
                }
            }
        };
        // Everything but the supervisor can be interrupted at any point.
        tokio::select! {
            () = supervisor.run(self.events, received, shutdown) => {}
            _ = async { tokio::join!(
                answering,
                relay(inbound.messages, &self.bridge),
                showing,
                restarting,
            ) } => {}
        }

        info!("stopping, the server and BlueMap are left as they are");
        drop(self.control_file);
        self.outbound.flush(FLUSH_LIMIT).await;
    }
}

/// Keeps a second daemon away from the sockets for as long as the file is open.
fn lock(paths: &Paths) -> Result<File> {
    socket::private_dir(&paths.runtime_dir)?;
    let path = paths.runtime_dir.join("daemon.lock");
    let file = File::create(&path).with_context(|| format!("cannot create {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => bail!("another daemon is already running"),
        Err(TryLockError::Error(error)) => {
            Err(anyhow!(error).context(format!("cannot lock {}", path.display())))
        }
    }
}

/// Takes over `service` if it is running. Asks until there is an answer, as
/// guessing wrong could start a second one.
async fn adopt(service: &mut Service, name: &str, retry_delay: Duration) -> bool {
    loop {
        match service.presence().await {
            Ok(presence) => return presence != Presence::Absent,
            Err(error) => warn!("cannot tell whether {name} is running: {error:#}"),
        }
        sleep(retry_delay).await;
    }
}

/// Has the bot show what the supervisor knows, if it is to show anything.
async fn show(
    mut status: watch::Receiver<ServerStatus>,
    shown: watch::Sender<Option<ServerStatus>>,
    enabled: bool,
) {
    if !enabled {
        return;
    }
    loop {
        let current = *status.borrow_and_update();
        shown.send_replace(Some(current));
        if status.changed().await.is_err() {
            return;
        }
    }
}

/// Shows Discord messages in game.
async fn relay(mut messages: mpsc::Receiver<GameMessage>, bridge: &Bridge) {
    while let Some(GameMessage { author, text }) = messages.recv().await {
        let author = Some(author);
        if let Err(error) = bridge.send(ToMod::Broadcast { author, text }) {
            debug!("dropped a Discord message: {error}");
        }
    }
}
