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
    StoppedUnexpectedly,
    StopSlow,
    Say {
        text: String,
        silent: bool,
    },
}

impl Notice {
    pub fn notifies(&self) -> bool {
        matches!(
            self,
            Notice::PlayerChat { .. }
                | Notice::Say { silent: false, .. }
                | Notice::StoppedUnexpectedly
                | Notice::StopSlow
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_chat_loud_say_unexpected_and_slow_stops_notify() {
        let text = || "text".to_string();
        let chat = Notice::PlayerChat {
            name: text(),
            uuid: text(),
            text: text(),
        };
        let say = |silent| Notice::Say {
            text: text(),
            silent,
        };

        for notice in [
            chat,
            say(false),
            Notice::StoppedUnexpectedly,
            Notice::StopSlow,
        ] {
            assert!(notice.notifies(), "{notice:?}");
        }
        for notice in [
            say(true),
            Notice::Joined(text()),
            Notice::Left(text()),
            Notice::Death(text()),
            Notice::Advancement(text()),
            Notice::Starting,
            Notice::Ready,
            Notice::Stopping,
            Notice::Stopped,
            Notice::Restarting,
        ] {
            assert!(!notice.notifies(), "{notice:?}");
        }
    }
}
