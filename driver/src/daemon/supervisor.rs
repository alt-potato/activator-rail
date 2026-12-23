use std::pin::pin;
use std::time::Duration;

use anyhow::{Result, anyhow};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};
use tracing::{error, info, warn};

use crate::bridge::{Bridge, BridgeStatus};
use crate::config::ServerConfig;
use crate::discord::Outbound;
use crate::lifecycle::{Action, Input, Lifecycle, State};
use crate::notice::Notice;
use crate::protocol::{FromMod, ToMod};
use crate::session::Session;

// How long the bridge may take to disconnect once the server process is gone.
const LAST_EVENTS_LIMIT: Duration = Duration::from_secs(1);
// How long no event must arrive before the last one is taken to have been read.
const QUIET_PERIOD: Duration = Duration::from_millis(50);

/// A request to start, stop or restart the server.
pub struct Request {
    pub input: Input,
    /// Refuses the request if the state has changed since this last looked at it.
    pub unless_changed: Option<watch::Receiver<State>>,
    pub answer: oneshot::Sender<Result<()>>,
}

/// Follows the server's lifecycle and carries out what it calls for.
pub struct Supervisor<'a> {
    lifecycle: Lifecycle,
    state: watch::Sender<State>,
    stopping_since: Option<Instant>,
    // Set while the server could be asked to stop in no way at all.
    stop_undelivered: bool,
    config: ServerConfig,
    env: Vec<(String, String)>,
    session: Session,
    bridge: &'a Bridge,
    outbound: &'a Outbound,
    exit_poll: Duration,
}

impl<'a> Supervisor<'a> {
    pub fn new(
        adopted: bool,
        config: ServerConfig,
        env: Vec<(String, String)>,
        session: Session,
        bridge: &'a Bridge,
        outbound: &'a Outbound,
        exit_poll: Duration,
    ) -> Supervisor<'a> {
        let lifecycle = Lifecycle::new(adopted);
        Supervisor {
            state: watch::Sender::new(lifecycle.state()),
            lifecycle,
            stopping_since: None,
            stop_undelivered: false,
            config,
            env,
            session,
            bridge,
            outbound,
            exit_poll,
        }
    }

    pub fn state(&self) -> watch::Receiver<State> {
        self.state.subscribe()
    }

    /// Runs until `shutdown`, which never interrupts a step halfway.
    pub async fn run(
        mut self,
        mut events: mpsc::Receiver<FromMod>,
        mut requests: mpsc::Receiver<Request>,
        shutdown: impl Future<Output = ()>,
    ) {
        let mut shutdown = pin!(shutdown);
        let mut polls = interval(self.exit_poll);
        polls.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = &mut shutdown => return,
                Some(event) = events.recv() => self.observe(event).await,
                Some(request) = requests.recv() => self.answer(request, &mut events).await,
                _ = polls.tick() => self.check(&mut events).await,
            }
        }
    }

    async fn answer(&mut self, request: Request, events: &mut mpsc::Receiver<FromMod>) {
        // The process may have exited since the last poll.
        self.check(events).await;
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
                ready, stopping, ..
            } => Input::BridgeHello { ready, stopping },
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

    /// Notices what happens without an event: an exit, or a stop that takes long.
    async fn check(&mut self, events: &mut mpsc::Receiver<FromMod>) {
        if self.lifecycle.state() != State::Stopped {
            match self.session.exists().await {
                Ok(true) => {}
                Ok(false) => self.finish(events).await,
                Err(error) => warn!("cannot tell whether the server is running: {error:#}"),
            }
        }
        if self.stop_undelivered {
            self.request_stop().await;
        }
        let limit = Duration::from_secs(self.config.slow_stop_minutes.saturating_mul(60));
        if self
            .stopping_since
            .is_some_and(|since| since.elapsed() >= limit)
            && let Err(error) = self.apply(Input::StopTimedOut).await
        {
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
        if let Err(error) = self.apply(Input::Exited).await {
            error!("cannot start the server again: {error:#}");
            self.outbound.post(Notice::StoppedUnexpectedly);
        }
    }

    /// Fails if `input` conflicts with the state or the server cannot be started.
    async fn apply(&mut self, input: Input) -> Result<()> {
        let actions = self.lifecycle.apply(input)?;
        self.publish();
        for action in actions {
            match action {
                Action::Post(notice) => self.outbound.post(notice),
                Action::RequestStop => self.request_stop().await,
                Action::Spawn => {
                    let spawned =
                        self.session
                            .spawn(&self.config.directory, &self.config.command, &self.env);
                    if let Err(error) = spawned.await {
                        // Nothing ran, so there is no exit to post; the caller reports the error.
                        self.lifecycle.apply(Input::Exited)?;
                        self.publish();
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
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
            self.stop_undelivered = false;
            self.stopping_since = matches!(state, State::Stopping { .. }).then(Instant::now);
        }
    }

    async fn request_stop(&mut self) {
        self.stop_undelivered = false;
        if let Err(error) = self.bridge.send(ToMod::Stop) {
            info!("sending SIGTERM to the server: {error}");
            if let Err(error) = self.session.terminate().await {
                warn!("cannot ask the server to stop, trying again: {error:#}");
                self.stop_undelivered = true;
            }
        }
    }
}
