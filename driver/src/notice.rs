use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    PlayerChat {
        name: String,
        uuid: String,
        text: String,
    },
    Joined(String),
    Left(String),
    Death(String),
    Advancement(String),
    Starting,
    Ready,
    Stopping,
    Stopped,
    Restarting,
    RestartingScheduled,
    RestartSkipped,
    StoppedUnexpectedly,
    StopSlow,
    Say {
        text: String,
        silent: bool,
    },
}

/// The kinds of notices that can be set to notify. `Say` is not one, as its command decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    Chat,
    Joined,
    Left,
    Death,
    Advancement,
    Starting,
    Online,
    Stopping,
    Stopped,
    Restarting,
    RestartingScheduled,
    RestartSkipped,
    StoppedUnexpectedly,
    SlowStop,
}

impl Notice {
    /// Whether this notifies if the `notifying` events are to.
    pub fn notifies(&self, notifying: &[Event]) -> bool {
        let event = match self {
            Notice::Say { silent, .. } => return !silent,
            Notice::PlayerChat { .. } => Event::Chat,
            Notice::Joined(_) => Event::Joined,
            Notice::Left(_) => Event::Left,
            Notice::Death(_) => Event::Death,
            Notice::Advancement(_) => Event::Advancement,
            Notice::Starting => Event::Starting,
            Notice::Ready => Event::Online,
            Notice::Stopping => Event::Stopping,
            Notice::Stopped => Event::Stopped,
            Notice::Restarting => Event::Restarting,
            Notice::RestartingScheduled => Event::RestartingScheduled,
            Notice::RestartSkipped => Event::RestartSkipped,
            Notice::StoppedUnexpectedly => Event::StoppedUnexpectedly,
            Notice::StopSlow => Event::SlowStop,
        };
        notifying.contains(&event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exactly_the_chosen_event_notifies() {
        let text = || "text".to_string();
        let chat = Notice::PlayerChat {
            name: text(),
            uuid: text(),
            text: text(),
        };
        let notices = [
            (chat, Event::Chat),
            (Notice::Joined(text()), Event::Joined),
            (Notice::Left(text()), Event::Left),
            (Notice::Death(text()), Event::Death),
            (Notice::Advancement(text()), Event::Advancement),
            (Notice::Starting, Event::Starting),
            (Notice::Ready, Event::Online),
            (Notice::Stopping, Event::Stopping),
            (Notice::Stopped, Event::Stopped),
            (Notice::Restarting, Event::Restarting),
            (Notice::RestartingScheduled, Event::RestartingScheduled),
            (Notice::RestartSkipped, Event::RestartSkipped),
            (Notice::StoppedUnexpectedly, Event::StoppedUnexpectedly),
            (Notice::StopSlow, Event::SlowStop),
        ];
        for (notice, event) in &notices {
            assert!(!notice.notifies(&[]), "{notice:?}");
            for (_, chosen) in &notices {
                let expected = event == chosen;
                assert_eq!(
                    notice.notifies(&[*chosen]),
                    expected,
                    "{notice:?} {chosen:?}"
                );
            }
        }
    }

    #[test]
    fn say_notifies_unless_silent_whatever_is_chosen() {
        for silent in [false, true] {
            let say = Notice::Say {
                text: "text".into(),
                silent,
            };
            for notifying in [&[][..], &[Event::Chat]] {
                assert_eq!(say.notifies(notifying), !silent);
            }
        }
    }
}
