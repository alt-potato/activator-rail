use std::fmt;

use crate::notice::Notice;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Stopped,
    Starting,
    Running,
    Stopping { restart: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    Start,
    Stop,
    Restart { scheduled: bool },
    BridgeHello { ready: bool, stopping: bool },
    Ready,
    StopObserved,
    Exited,
    StopTimedOut,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Spawn,
    RequestStop,
    Post(Notice),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Conflict(pub State);

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            State::Stopped => "stopped",
            State::Starting => "starting",
            State::Running => "running",
            State::Stopping { restart: false } => "stopping",
            State::Stopping { restart: true } => "restarting",
        })
    }
}

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "server is already {}", self.0)
    }
}

impl std::error::Error for Conflict {}

#[derive(Debug)]
pub struct Lifecycle {
    state: State,
    adopted: bool,
    slow_stop_reported: bool,
}

impl Lifecycle {
    pub fn new(session_exists: bool) -> Lifecycle {
        Lifecycle {
            state: if session_exists {
                State::Starting
            } else {
                State::Stopped
            },
            adopted: session_exists,
            slow_stop_reported: false,
        }
    }

    pub fn state(&self) -> State {
        self.state
    }

    pub fn apply(&mut self, input: Input) -> Result<Vec<Action>, Conflict> {
        use Action::{Post, RequestStop, Spawn};
        use State::{Running, Starting, Stopped, Stopping};

        let actions = match (self.state, input) {
            (Stopped, Input::Start) => {
                self.spawn();
                vec![Spawn, Post(Notice::Starting)]
            }
            (_, Input::Start)
            | (Stopped | Stopping { .. }, Input::Stop | Input::Restart { .. }) => {
                return Err(Conflict(self.state));
            }
            (Starting | Running, Input::Stop) => {
                self.begin_stop(false);
                vec![RequestStop, Post(Notice::Stopping)]
            }
            (Starting | Running, Input::Restart { scheduled }) => {
                self.begin_stop(true);
                let notice = if scheduled {
                    Notice::RestartingScheduled
                } else {
                    Notice::Restarting
                };
                vec![RequestStop, Post(notice)]
            }
            (Starting | Running, Input::StopObserved) => {
                self.begin_stop(false);
                vec![Post(Notice::Stopping)]
            }
            (Starting | Running, Input::BridgeHello { stopping: true, .. }) => {
                self.begin_stop(false);
                vec![]
            }
            // The stop never reached the server, or it would be stopping.
            (
                Stopping { .. },
                Input::BridgeHello {
                    stopping: false, ..
                },
            ) => vec![RequestStop],
            (Starting, Input::BridgeHello { ready: true, .. }) => {
                self.state = Running;
                // An adopted server was most likely announced before the driver restarted.
                if self.adopted {
                    vec![]
                } else {
                    vec![Post(Notice::Ready)]
                }
            }
            (Starting, Input::Ready) => {
                self.state = Running;
                vec![Post(Notice::Ready)]
            }
            (Starting | Running, Input::Exited) => {
                self.state = Stopped;
                vec![Post(Notice::StoppedUnexpectedly)]
            }
            (Stopping { restart: true }, Input::Exited) => {
                self.spawn();
                vec![Spawn]
            }
            (Stopping { restart: false }, Input::Exited) => {
                self.state = Stopped;
                vec![Post(Notice::Stopped)]
            }
            (Stopping { .. }, Input::StopTimedOut) if !self.slow_stop_reported => {
                self.slow_stop_reported = true;
                vec![Post(Notice::StopSlow)]
            }
            _ => vec![],
        };
        Ok(actions)
    }

    fn spawn(&mut self) {
        self.state = State::Starting;
        self.adopted = false;
    }

    fn begin_stop(&mut self, restart: bool) {
        self.state = State::Stopping { restart };
        self.slow_stop_reported = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUNNING_HELLO: Input = Input::BridgeHello {
        ready: true,
        stopping: false,
    };
    const STOPPING_HELLO: Input = Input::BridgeHello {
        ready: true,
        stopping: true,
    };

    const RESTART: Input = Input::Restart { scheduled: false };

    #[test]
    fn scheduled_restarts_are_announced_as_such() {
        let restart = Input::Restart { scheduled: true };
        let actions = running().apply(restart).unwrap();
        let announcement = Action::Post(Notice::RestartingScheduled);
        assert_eq!(actions, [Action::RequestStop, announcement]);
    }

    fn after(session_exists: bool, inputs: &[Input]) -> Lifecycle {
        let mut lifecycle = Lifecycle::new(session_exists);
        for &input in inputs {
            lifecycle.apply(input).unwrap();
        }
        lifecycle
    }

    fn starting() -> Lifecycle {
        after(false, &[Input::Start])
    }

    fn running() -> Lifecycle {
        after(false, &[Input::Start, Input::Ready])
    }

    fn assert_step(lifecycle: &mut Lifecycle, input: Input, actions: &[Action], state: State) {
        assert_eq!(lifecycle.apply(input).unwrap(), actions, "{input:?}");
        assert_eq!(lifecycle.state(), state, "{input:?}");
    }

    fn assert_conflict(lifecycle: &mut Lifecycle, input: Input, message: &str) {
        let state = lifecycle.state();
        let conflict = lifecycle.apply(input).unwrap_err();
        assert_eq!(conflict, Conflict(state), "{input:?}");
        assert_eq!(conflict.to_string(), message, "{input:?}");
        assert_eq!(lifecycle.state(), state, "{input:?}");
    }

    #[test]
    fn new_adopts_an_existing_session_as_starting() {
        assert_eq!(Lifecycle::new(false).state(), State::Stopped);
        assert_eq!(Lifecycle::new(true).state(), State::Starting);
    }

    #[test]
    fn start_spawns_and_posts_starting() {
        assert_step(
            &mut Lifecycle::new(false),
            Input::Start,
            &[Action::Spawn, Action::Post(Notice::Starting)],
            State::Starting,
        );
    }

    #[test]
    fn start_while_running_conflicts() {
        assert_conflict(&mut running(), Input::Start, "server is already running");
        assert_conflict(&mut starting(), Input::Start, "server is already starting");
    }

    #[test]
    fn stop_or_restart_while_stopped_conflicts() {
        for input in [Input::Stop, RESTART] {
            assert_conflict(
                &mut Lifecycle::new(false),
                input,
                "server is already stopped",
            );
        }
    }

    #[test]
    fn ready_posts_ready() {
        for mut lifecycle in [starting(), Lifecycle::new(true)] {
            assert_step(
                &mut lifecycle,
                Input::Ready,
                &[Action::Post(Notice::Ready)],
                State::Running,
            );
        }
    }

    #[test]
    fn hello_ready_after_adoption_posts_nothing() {
        assert_step(
            &mut Lifecycle::new(true),
            RUNNING_HELLO,
            &[],
            State::Running,
        );
    }

    #[test]
    fn hello_ready_after_a_start_posts_ready() {
        let restarted = after(true, &[RESTART, Input::Exited]);
        for mut lifecycle in [starting(), restarted] {
            assert_step(
                &mut lifecycle,
                RUNNING_HELLO,
                &[Action::Post(Notice::Ready)],
                State::Running,
            );
        }
    }

    #[test]
    fn hello_from_a_loading_server_changes_nothing() {
        let hello = Input::BridgeHello {
            ready: false,
            stopping: false,
        };
        assert_step(&mut starting(), hello, &[], State::Starting);
    }

    #[test]
    fn stop_posts_stopping_then_stopped() {
        for mut lifecycle in [starting(), running()] {
            assert_step(
                &mut lifecycle,
                Input::Stop,
                &[Action::RequestStop, Action::Post(Notice::Stopping)],
                State::Stopping { restart: false },
            );
            assert_step(
                &mut lifecycle,
                Input::Exited,
                &[Action::Post(Notice::Stopped)],
                State::Stopped,
            );
        }
    }

    #[test]
    fn restart_spawns_only_after_exit() {
        for mut lifecycle in [starting(), running()] {
            assert_step(
                &mut lifecycle,
                RESTART,
                &[Action::RequestStop, Action::Post(Notice::Restarting)],
                State::Stopping { restart: true },
            );
            assert_step(
                &mut lifecycle,
                Input::Exited,
                &[Action::Spawn],
                State::Starting,
            );
        }
    }

    #[test]
    fn console_stop_is_expected() {
        for mut lifecycle in [starting(), running()] {
            assert_step(
                &mut lifecycle,
                Input::StopObserved,
                &[Action::Post(Notice::Stopping)],
                State::Stopping { restart: false },
            );
            assert_step(
                &mut lifecycle,
                Input::Exited,
                &[Action::Post(Notice::Stopped)],
                State::Stopped,
            );
        }
    }

    #[test]
    fn hello_stopping_after_adoption_is_expected() {
        let mut lifecycle = Lifecycle::new(true);
        assert_step(
            &mut lifecycle,
            STOPPING_HELLO,
            &[],
            State::Stopping { restart: false },
        );
        assert_step(
            &mut lifecycle,
            Input::Exited,
            &[Action::Post(Notice::Stopped)],
            State::Stopped,
        );
    }

    #[test]
    fn exit_while_running_or_starting_is_unexpected() {
        for mut lifecycle in [starting(), running(), Lifecycle::new(true)] {
            assert_step(
                &mut lifecycle,
                Input::Exited,
                &[Action::Post(Notice::StoppedUnexpectedly)],
                State::Stopped,
            );
        }
    }

    #[test]
    fn slow_stop_posts_once() {
        let mut lifecycle = running();
        for _ in 0..2 {
            lifecycle.apply(RESTART).unwrap();
            let stopping = State::Stopping { restart: true };
            assert_step(
                &mut lifecycle,
                Input::StopTimedOut,
                &[Action::Post(Notice::StopSlow)],
                stopping,
            );
            assert_step(&mut lifecycle, Input::StopTimedOut, &[], stopping);
            lifecycle.apply(Input::Exited).unwrap();
        }
    }

    #[test]
    fn stop_or_restart_while_stopping_conflicts() {
        for (first, message) in [
            (Input::Stop, "server is already stopping"),
            (RESTART, "server is already restarting"),
        ] {
            let mut lifecycle = running();
            lifecycle.apply(first).unwrap();
            for input in [Input::Start, Input::Stop, RESTART] {
                assert_conflict(&mut lifecycle, input, message);
            }
        }
    }

    #[test]
    fn hello_from_a_server_that_missed_the_stop_requests_it_again() {
        for first in [Input::Stop, RESTART, Input::StopObserved] {
            let mut lifecycle = running();
            lifecycle.apply(first).unwrap();
            lifecycle.apply(Input::StopTimedOut).unwrap();
            let state = lifecycle.state();
            for ready in [true, false] {
                let hello = Input::BridgeHello {
                    ready,
                    stopping: false,
                };
                assert_step(&mut lifecycle, hello, &[Action::RequestStop], state);
            }
            assert_step(&mut lifecycle, Input::StopTimedOut, &[], state);
        }
    }

    #[test]
    fn late_events_do_not_disturb_a_stop() {
        for first in [Input::Stop, RESTART] {
            let mut lifecycle = running();
            lifecycle.apply(first).unwrap();
            let state = lifecycle.state();
            for input in [Input::Ready, STOPPING_HELLO, Input::StopObserved] {
                assert_step(&mut lifecycle, input, &[], state);
            }
        }
    }

    #[test]
    fn meaningless_events_are_ignored() {
        for input in [
            Input::Ready,
            RUNNING_HELLO,
            STOPPING_HELLO,
            Input::StopObserved,
            Input::Exited,
            Input::StopTimedOut,
        ] {
            assert_step(&mut Lifecycle::new(false), input, &[], State::Stopped);
        }
        for input in [Input::Ready, RUNNING_HELLO, Input::StopTimedOut] {
            assert_step(&mut running(), input, &[], State::Running);
        }
        assert_step(&mut starting(), Input::StopTimedOut, &[], State::Starting);
    }
}
