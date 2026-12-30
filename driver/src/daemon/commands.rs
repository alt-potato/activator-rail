use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::Client;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::time::timeout;

use super::service::{Presence, Service, SpawnError};
use super::supervisor::{Request, UNKNOWN_SERVER};
use crate::bridge::{Bridge, BridgeStatus};
use crate::config::BlueMapConfig;
use crate::control::Command;
use crate::discord::Outbound;
use crate::lifecycle::{Conflict, Input, State};
use crate::notice::Notice;
use crate::protocol::{PROTOCOL_VERSION, ToMod};

const DAEMON_STOPPING: &str = "the daemon is stopping";
const NO_ANSWER: &str = "no answer";
const WITHOUT_CONSOLE: &str = ", but its console is gone";

/// Carries out the commands that clients send.
pub struct Commands<'a> {
    pub bridge: &'a Bridge,
    pub outbound: &'a Outbound,
    pub state: watch::Receiver<State>,
    pub console_lost: watch::Receiver<bool>,
    pub requests: mpsc::Sender<Request>,
    pub discord_connected: watch::Receiver<bool>,
    pub bluemap: &'a BlueMapConfig,
    pub bluemap_service: Mutex<Service>,
    /// How long `status` waits for each part to answer.
    pub query_limit: Duration,
    /// For requesting the map. Building one can fail on a host without CA certificates.
    pub web: reqwest::Result<Client>,
}

impl Commands<'_> {
    pub async fn run(&self, line: String) -> Result<String> {
        match Command::parse(&line).map_err(|error| anyhow!(error))? {
            Command::Status => Ok(self.status().await),
            Command::ServerStart => self.request(Input::Start, None).await,
            Command::ServerStop => self.request(Input::Stop, None).await,
            Command::ServerStopAndWait => self.stop_and_wait().await,
            Command::ServerRestart => {
                self.request(Input::Restart { scheduled: false }, None)
                    .await
            }
            Command::ServerRestartIfEmpty => self.restart_if_empty().await,
            Command::ServerCommand(command) => {
                let lines = self.bridge.command(&command).await?;
                let output = lines.join("\n");
                Ok(if output.is_empty() {
                    "(no output)".into()
                } else {
                    output
                })
            }
            Command::Say { text, silent } => Ok(self.say(text, silent)),
            Command::BlueMapStart => self.start_bluemap().await,
            Command::BlueMapStop => self.stop_bluemap().await,
        }
    }

    /// Returns once the supervisor has accepted `input`.
    async fn request(
        &self,
        input: Input,
        unless_changed: Option<watch::Receiver<State>>,
    ) -> Result<String> {
        let (answer, answered) = oneshot::channel();
        let request = Request {
            input,
            unless_changed,
            answer,
        };
        self.requests
            .send(request)
            .await
            .map_err(|_| anyhow!(DAEMON_STOPPING))?;
        answered.await.context(DAEMON_STOPPING)??;
        Ok(match input {
            Input::Start => "server is starting",
            Input::Restart { .. } => "server is restarting",
            _ => "server is stopping",
        }
        .into())
    }

    /// A restart that is under way runs its course first, up to the new process.
    async fn stop_and_wait(&self) -> Result<String> {
        let mut state = self.state.clone();
        loop {
            let current = *state.borrow_and_update();
            match current {
                State::Stopped if self.bridge.status() == BridgeStatus::Connected => {
                    bail!(UNKNOWN_SERVER)
                }
                State::Stopped => return Ok("server is stopped".into()),
                State::Starting | State::Running => {
                    let stopping = self.request(Input::Stop, Some(state.clone())).await;
                    if !state.has_changed().context(DAEMON_STOPPING)? {
                        stopping?;
                    }
                }
                State::Stopping { .. } => {}
            }
            state.changed().await.context(DAEMON_STOPPING)?;
        }
    }

    pub async fn restart_if_empty(&self) -> Result<String> {
        let mut seen = self.state.clone();
        let state = *seen.borrow_and_update();
        if matches!(state, State::Stopped | State::Stopping { .. }) {
            bail!(Conflict(state));
        }
        let players = self
            .bridge
            .players()
            .await
            .context("cannot tell whether players are online")?;
        if !players.is_empty() {
            self.outbound.post(Notice::RestartSkipped);
            // Whether this can be shown in game makes no difference to the outcome.
            let _ = self.broadcast("Restart skipped because players are online".into());
            return Ok(format!(
                "restart skipped, players online: {}",
                players.join(", ")
            ));
        }
        self.request(Input::Restart { scheduled: true }, Some(seen))
            .await
    }

    fn say(&self, text: String, silent: bool) -> String {
        self.outbound.post(Notice::Say {
            text: text.clone(),
            silent,
        });
        match self.broadcast(text) {
            Ok(()) => "sent".into(),
            Err(error) => format!("sent to Discord, but not to the game: {error}"),
        }
    }

    fn broadcast(&self, text: String) -> Result<()> {
        self.bridge.send(ToMod::Broadcast { author: None, text })
    }

    async fn start_bluemap(&self) -> Result<String> {
        let mut service = self.bluemap_service.lock().await;
        if service.presence().await? != Presence::Absent {
            bail!("BlueMap is already running");
        }
        service
            .spawn(&self.bluemap.directory, &self.bluemap.command, &[])
            .await
            .map_err(|(SpawnError::Failed(error) | SpawnError::Unknown(error))| error)?;
        Ok("BlueMap is starting".into())
    }

    async fn stop_bluemap(&self) -> Result<String> {
        let mut service = self.bluemap_service.lock().await;
        if service.presence().await? == Presence::Absent {
            bail!("BlueMap is not running");
        }
        service.terminate().await?;
        Ok("BlueMap is stopping".into())
    }

    async fn status(&self) -> String {
        let (players, bluemap, map) = tokio::join!(
            self.players_status(),
            self.bluemap_status(),
            self.map_status()
        );
        let discord = if *self.discord_connected.borrow() {
            "connected"
        } else {
            "not connected"
        };
        let mut server = self.state.borrow().to_string();
        if *self.console_lost.borrow() {
            server.push_str(WITHOUT_CONSOLE);
        }
        [
            ("server:", server),
            ("players:", players),
            ("bridge:", self.bridge_status()),
            ("discord:", discord.into()),
            ("bluemap:", bluemap),
            ("map url:", map),
        ]
        .map(|(part, status)| format!("{part:9} {status}"))
        .join("\n")
    }

    async fn players_status(&self) -> String {
        if self.bridge.status() != BridgeStatus::Connected {
            return "unknown".into();
        }
        match timeout(self.query_limit, self.bridge.players()).await {
            Ok(Ok(names)) if names.is_empty() => "nobody online".into(),
            Ok(Ok(names)) => format!("{} online: {}", names.len(), names.join(", ")),
            Ok(Err(error)) => format!("unknown: {error}"),
            Err(_) => format!("unknown: {NO_ANSWER}"),
        }
    }

    fn bridge_status(&self) -> String {
        match self.bridge.status() {
            BridgeStatus::Connected => "connected".into(),
            BridgeStatus::Disconnected => "not connected".into(),
            BridgeStatus::VersionMismatch(version) => {
                format!("refused, the mod speaks protocol {version} instead of {PROTOCOL_VERSION}")
            }
        }
    }

    async fn bluemap_status(&self) -> String {
        let presence = async { self.bluemap_service.lock().await.presence().await };
        match timeout(self.query_limit, presence).await {
            Ok(Ok(Presence::Running)) => "running".into(),
            Ok(Ok(Presence::WithoutConsole)) => format!("running{WITHOUT_CONSOLE}"),
            Ok(Ok(Presence::Absent)) => "stopped".into(),
            Ok(Err(error)) => format!("unknown: {error:#}"),
            Err(_) => format!("unknown: {NO_ANSWER}"),
        }
    }

    async fn map_status(&self) -> String {
        let requested = async {
            let client = self.web.as_ref().map_err(|error| anyhow!("{error}"))?;
            let request = client.get(&self.bluemap.health_url).send();
            // The URL could contain a password.
            let response = request.await.map_err(reqwest::Error::without_url)?;
            anyhow::Ok(response.status())
        };
        match timeout(self.query_limit, requested).await {
            Ok(Ok(status)) if status.is_success() => "ok".into(),
            Ok(Ok(status)) => format!("HTTP {status}"),
            Ok(Err(error)) => format!("failed: {error:#}"),
            Err(_) => NO_ANSWER.into(),
        }
    }
}
