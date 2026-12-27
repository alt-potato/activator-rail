use std::pin::pin;
use std::time::Duration;

use anyhow::{Result, anyhow};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};
use tracing::{error, info, warn};

use super::Timing;
use super::service::{Presence, Service, SpawnError};
use crate::bridge::{Bridge, BridgeStatus};
use crate::config::ServerConfig;
use crate::discord::{Outbound, ServerStatus};
use crate::lifecycle::{Action, Input, Lifecycle, State};
use crate::notice::Notice;
use crate::protocol::{FromMod, ToMod};

// How long the bridge may take to disconnect once the server process is gone.
const LAST_EVENTS_LIMIT: Duration = Duration::from_secs(1);
// How long no event must arrive before the last one is taken to have been read.
const QUIET_PERIOD: Duration = Duration::from_millis(50);
// How long a step that is under way may delay the shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(1);

/// Why nothing can be done while a server that the daemon does not know is connected.
pub const UNKNOWN_SERVER: &str = "a server without a console is still running, \
     stop it with: activator-rail msg server-command stop";

enum Step {
    Event(FromMod),
    Request(Request),
    Poll,
}

/// A request to start, stop or restart the server.
pub struct Request {
    pub input: Input,
    /// Refuses the request if the state has changed since this last looked at it.
    pub unless_changed: Option<watch::Receiver<State>>,
    pub answer: oneshot::Sender<Result<()>>,
}

/// A stop that is under way.
struct Stop {
    since: Instant,
    disconnected_since: Option<Instant>,
    /// Set once the process has been sent SIGTERM, which happens once at most.
    terminated: bool,
    /// Set while the server could be asked to stop in no way at all.
    undelivered: bool,
}

/// Follows the server's lifecycle and carries out what it calls for.
pub struct Supervisor<'a> {
    lifecycle: Lifecycle,
    state: watch::Sender<State>,
    // Apart from the state, whose watchers must not wake for a player.
    status: watch::Sender<ServerStatus>,
    console_lost: watch::Sender<bool>,
    stop: Option<Stop>,
    config: ServerConfig,
    env: Vec<(String, String)>,
    server: Service,
    bridge: &'a Bridge,
    outbound: &'a Outbound,
    timing: Timing,
}

impl<'a> Supervisor<'a> {
    pub fn new(
        adopted: bool,
        config: ServerConfig,
        env: Vec<(String, String)>,
        server: Service,
        bridge: &'a Bridge,
        outbound: &'a Outbound,
        timing: Timing,
    ) -> Supervisor<'a> {
        let lifecycle = Lifecycle::new(adopted);
        Supervisor {
            state: watch::Sender::new(lifecycle.state()),
            status: watch::Sender::new(ServerStatus {
                state: lifecycle.state(),
                players: None,
            }),
            console_lost: watch::Sender::new(false),
            lifecycle,
            stop: None,
            config,
            env,
            server,
            bridge,
            outbound,
            timing,
        }
    }

    pub fn state(&self) -> watch::Receiver<State> {
        self.state.subscribe()
    }

    /// The state together with the player count.
    pub fn status(&self) -> watch::Receiver<ServerStatus> {
        self.status.subscribe()
    }

    /// Whether the server process has outlived its tmux session.
    pub fn console_lost(&self) -> watch::Receiver<bool> {
        self.console_lost.subscribe()
    }

    /// Runs until `shutdown`, which interrupts a step only if it takes long.
    pub async fn run(
        mut self,
        mut events: mpsc::Receiver<FromMod>,
        mut requests: mpsc::Receiver<Request>,
        shutdown: impl Future<Output = ()>,
    ) {
        let mut shutdown = pin!(shutdown);
        let mut polls = interval(self.timing.exit_poll);
        polls.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let step = tokio::select! {
                () = &mut shutdown => return,
                Some(event) = events.recv() => Step::Event(event),
                Some(request) = requests.recv() => Step::Request(request),
                _ = polls.tick() => Step::Poll,
            };
            let mut stepping = pin!(self.take(step, &mut events));
            tokio::select! {
                () = &mut stepping => {}
                () = &mut shutdown => {
                    if timeout(SHUTDOWN_GRACE, stepping).await.is_err() {
                        warn!("stopping in the middle of a step that takes too long");
                    }
                    return;
                }
            }
        }
    }

    async fn take(&mut self, step: Step, events: &mut mpsc::Receiver<FromMod>) {
        match step {
            Step::Event(event) => self.observe(event).await,
            Step::Request(request) => self.answer(request, events).await,
            Step::Poll => self.check(events).await,
        }
    }

    async fn answer(&mut self, request: Request, events: &mut mpsc::Receiver<FromMod>) {
        // A client that has left was told, or assumes, that the request failed.
        if request.answer.is_closed() {
            return;
        }
        // The process may have exited since the last poll.
        self.check(events).await;
        if request.answer.is_closed() {
            return;
        }
        let changed = request
            .unless_changed
            .is_some_and(|seen| seen.has_changed().unwrap_or(true));
        let outcome = if changed {
            Err(anyhow!(
                "the server's state changed in the meantime, nothing was done"
            ))
        } else {
            self.apply(request.input).await
        };
        // The client may be gone, which changes nothing.
        let _ = request.answer.send(outcome);
    }

    async fn observe(&mut self, event: FromMod) {
        let input = match event {
            FromMod::Hello {
                ready,
                stopping,
                players,
                ..
            } => {
                self.status.send_modify(|status| status.players = players);
                Input::BridgeHello { ready, stopping }
            }
            FromMod::PlayerCount(count) => {
                self.status
                    .send_modify(|status| status.players = Some(count));
                return;
            }
            FromMod::Ready => Input::Ready,
            FromMod::StopRequested => Input::StopObserved,
            FromMod::Chat { name, uuid, text } => {
                return self.outbound.post(Notice::PlayerChat { name, uuid, text });
            }
            FromMod::Join { name } => return self.outbound.post(Notice::Joined(name)),
            FromMod::Leave { name } => return self.outbound.post(Notice::Left(name)),
            FromMod::Death { text } => return self.outbound.post(Notice::Death(text)),
            FromMod::Advancement { text } => {
                return self.outbound.post(Notice::Advancement(text));
            }
            FromMod::Reply { .. } => return,
        };
        if let Err(error) = self.apply(input).await {
            error!("cannot handle an event from the server: {error:#}");
        }
    }

    /// Notices what happens without an event: an exit, or a stop that makes no progress.
    async fn check(&mut self, events: &mut mpsc::Receiver<FromMod>) {
        if self.lifecycle.state() != State::Stopped {
            match self.server.presence().await {
                Ok(Presence::Running) => {}
                Ok(Presence::WithoutConsole) => {
                    if !self.console_lost.send_replace(true) {
                        warn!(
                            "the server's tmux session is gone but its process is still running, \
                             so there is no console until the server is restarted"
                        );
                    }
                }
                Ok(Presence::Absent) => self.finish(events).await,
                Err(error) => warn!("cannot tell whether the server is running: {error:#}"),
            }
        }
        let connected = self.bridge.status() == BridgeStatus::Connected;
        let Some(stop) = &mut self.stop else {
            return;
        };
        let slow_stop = Duration::from_secs(self.config.slow_stop_minutes.saturating_mul(60));
        let is_slow = stop.since.elapsed() >= slow_stop;
        if connected {
            stop.disconnected_since = None;
        } else {
            let since = stop.disconnected_since.get_or_insert_with(Instant::now);
            // The stop may have been lost with the connection, or the server has saved
            // but its process does not end.
            if since.elapsed() >= self.timing.reconnect_limit {
                self.terminate().await;
            }
        }
        if self.stop.as_ref().is_some_and(|stop| stop.undelivered) {
            self.request_stop().await;
        }
        if is_slow && let Err(error) = self.apply(Input::StopTimedOut).await {
            error!("cannot report a slow stop: {error:#}");
        }
    }

    /// Handles the exit of the server process, after what the server said before it.
    async fn finish(&mut self, events: &mut mpsc::Receiver<FromMod>) {
        let gone = Instant::now();
        while gone.elapsed() < LAST_EVENTS_LIMIT {
            let connected = self.bridge.status() == BridgeStatus::Connected;
            match timeout(QUIET_PERIOD, events.recv()).await {
                Ok(Some(event)) => self.observe(event).await,
                Ok(None) => break,
                Err(_) if !connected => break,
                Err(_) => {}
            }
        }
        self.console_lost.send_replace(false);
        if let Err(error) = self.apply(Input::Exited).await {
            error!("cannot start the server again: {error:#}");
            if self.lifecycle.state() == State::Stopped {
                self.outbound.post(Notice::StoppedUnexpectedly);
            }
        }
    }

    /// Fails if `input` conflicts with the state or the server cannot be started.
    async fn apply(&mut self, input: Input) -> Result<()> {
        let actions = self.lifecycle.apply(input)?;
        self.publish();
        let mut outcome = Ok(());
        for action in actions {
            match action {
                Action::Post(notice) => self.outbound.post(notice),
                Action::RequestStop => self.request_stop().await,
                Action::Spawn => match self.spawn().await {
                    Ok(()) => {}
                    Err(SpawnError::Failed(error)) => {
                        // Nothing ran, so there is no exit to post; the caller reports the error.
                        self.lifecycle.apply(Input::Exited)?;
                        self.publish();
                        return Err(error);
                    }
                    // The next polls find out, and until then it counts as starting.
                    Err(SpawnError::Unknown(error)) => outcome = Err(error),
                },
            }
        }
        outcome
    }

    async fn spawn(&mut self) -> Result<(), SpawnError> {
        // A daemon that starts after a server lost its session does not know the process.
        if self.bridge.status() == BridgeStatus::Connected {
            return Err(SpawnError::Failed(anyhow!(UNKNOWN_SERVER)));
        }
        self.server
            .spawn(&self.config.directory, &self.config.command, &self.env)
            .await
    }

    fn publish(&mut self) {
        let state = self.lifecycle.state();
        let changed = self.state.send_if_modified(|published| {
            let changed = *published != state;
            *published = state;
            changed
        });
        if changed {
            info!("the server is {state}");
            self.status.send_modify(|status| {
                status.state = state;
                if matches!(state, State::Stopped | State::Starting) {
                    status.players = None;
                }
            });
            self.stop = matches!(state, State::Stopping { .. }).then(|| Stop {
                since: Instant::now(),
                disconnected_since: None,
                terminated: false,
                undelivered: false,
            });
        }
    }

    async fn request_stop(&mut self) {
        match self.bridge.send(ToMod::Stop) {
            Ok(()) => {
                if let Some(stop) = &mut self.stop {
                    stop.undelivered = false;
                }
            }
            Err(error) => {
                info!("cannot ask the bridge mod to stop the server: {error}");
                self.terminate().await;
            }
        }
    }

    /// Sends SIGTERM to the server, unless this stop has already done so.
    async fn terminate(&mut self) {
        let Some(stop) = self.stop.as_mut().filter(|stop| !stop.terminated) else {
            return;
        };
        match self.server.terminate().await {
            Ok(()) => {
                info!("sent SIGTERM to the server");
                stop.terminated = true;
            }
            Err(error) => warn!("cannot send SIGTERM to the server, trying again: {error:#}"),
        }
        stop.undelivered = !stop.terminated;
    }
}
