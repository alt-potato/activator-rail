mod inbound;
mod messages;
mod outbound;
mod presence;

use serde_json::{Value, json};

use crate::config::DiscordConfig;
use crate::notice::Notice;

pub use inbound::{GameMessage, run, to_game_message};
pub use messages::Messages;
pub use outbound::{Destinations, Outbound, bot_url};
pub use presence::{ServerStatus, StatusTexts};

const SUPPRESS_NOTIFICATIONS: u32 = 1 << 12;
const CONTENT_LIMIT: usize = 2000;
const USERNAME_LIMIT: usize = 80;
const RESERVED_NAMES: [&str; 2] = ["discord", "clyde"];

/// The request body that posts `notice`, or `None` if its message is blank.
pub fn payload(notice: &Notice, config: &DiscordConfig) -> Option<Value> {
    let messages = &config.messages;
    let content = match notice {
        Notice::PlayerChat { name, text, .. } if is_usable_username(name) => text.clone(),
        Notice::PlayerChat { name, text, .. } => format!("**{}**: {text}", escape_markdown(name)),
        Notice::Joined(name) => with_player(messages.joined.pick(), name),
        Notice::Left(name) => with_player(messages.left.pick(), name),
        Notice::Death(text) | Notice::Advancement(text) => escape_markdown(text),
        Notice::Starting => messages.starting.pick().into(),
        Notice::Ready => messages.online.pick().into(),
        Notice::Stopping => messages.stopping.pick().into(),
        Notice::Stopped => messages.stopped.pick().into(),
        Notice::Restarting => messages.restarting.pick().into(),
        Notice::RestartingScheduled => messages
            .restarting_scheduled
            .as_ref()
            .unwrap_or(&messages.restarting)
            .pick()
            .into(),
        Notice::RestartSkipped => messages.restart_skipped.pick().into(),
        Notice::StoppedUnexpectedly => messages.stopped_unexpectedly.pick().into(),
        Notice::StopSlow => messages.slow_stop.pick().into(),
        Notice::Say { text, .. } => text.clone(),
    };
    if content.trim().is_empty() {
        return None;
    }
    let mut payload = json!({
        "content": content.chars().take(CONTENT_LIMIT).collect::<String>(),
        "allowed_mentions": { "parse": [] },
    });
    if let Notice::PlayerChat { name, uuid, .. } = notice {
        payload["avatar_url"] = config.avatar_url.replace("{uuid}", uuid).into();
        if is_usable_username(name) {
            payload["username"] = name.as_str().into();
        }
    }
    if !notice.notifies(&config.notify) {
        payload["flags"] = SUPPRESS_NOTIFICATIONS.into();
    }
    Some(payload)
}

// Discord rejects the whole message if the username breaks its rules.
fn is_usable_username(name: &str) -> bool {
    let lowercase = name.to_lowercase();
    (1..=USERNAME_LIMIT).contains(&name.chars().count())
        && !RESERVED_NAMES
            .iter()
            .any(|reserved| lowercase.contains(reserved))
}

fn with_player(message: &str, name: &str) -> String {
    message.replace("{player}", &escape_markdown(name))
}

fn escape_markdown(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        if r"\*_~`|>#-[]".contains(character) {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const AVATARS: &str = "https://avatars.invalid/{uuid}.png";

    fn config(settings: &str) -> DiscordConfig {
        toml::from_str(&format!(
            "channel_id = 42\navatar_url = \"{AVATARS}\"\n{settings}"
        ))
        .unwrap()
    }

    fn payload(notice: &Notice) -> Value {
        super::payload(notice, &config("")).unwrap()
    }

    fn chat(name: &str, text: &str) -> Notice {
        Notice::PlayerChat {
            name: name.into(),
            uuid: "1234-abcd".into(),
            text: text.into(),
        }
    }

    fn say(text: &str, silent: bool) -> Notice {
        Notice::Say {
            text: text.into(),
            silent,
        }
    }

    fn every_notice() -> Vec<Notice> {
        vec![
            chat("Steve", "hi"),
            Notice::Joined("Steve".into()),
            Notice::Left("Steve".into()),
            Notice::Death("Steve fell".into()),
            Notice::Advancement("Steve has made the advancement [Stone Age]".into()),
            Notice::Starting,
            Notice::Ready,
            Notice::Stopping,
            Notice::Stopped,
            Notice::Restarting,
            Notice::RestartingScheduled,
            Notice::RestartSkipped,
            Notice::StoppedUnexpectedly,
            Notice::StopSlow,
            say("hi", false),
            say("hi", true),
        ]
    }

    fn content(notice: Notice) -> String {
        payload(&notice)["content"].as_str().unwrap().to_string()
    }

    #[test]
    fn silent_notices_set_flag_4096() {
        for settings in ["", "notify = [\"joined\", \"online\"]"] {
            let config = config(settings);
            for notice in every_notice() {
                let payload = super::payload(&notice, &config).unwrap();
                let expected = (!notice.notifies(&config.notify)).then(|| json!(4096));
                assert_eq!(payload.get("flags").cloned(), expected, "{notice:?}");
            }
        }
    }

    #[test]
    fn server_events_are_worded_plainly() {
        for (notice, expected) in [
            (Notice::Joined("Steve".into()), "Steve joined the game"),
            (Notice::Left("Steve".into()), "Steve left the game"),
            (Notice::Starting, "Server is starting"),
            (Notice::Ready, "Server is online"),
            (Notice::Stopping, "Server is stopping"),
            (Notice::Stopped, "Server stopped"),
            (Notice::Restarting, "Server is restarting"),
            (Notice::RestartingScheduled, "Server is restarting"),
            (
                Notice::RestartSkipped,
                "Restart skipped because players are online",
            ),
            (Notice::StoppedUnexpectedly, "Server stopped unexpectedly"),
            (Notice::StopSlow, "Server is taking a long time to stop"),
        ] {
            assert_eq!(content(notice), expected);
        }
    }

    #[test]
    fn server_events_use_the_configured_messages() {
        let config = config(
            r#"
            [messages]
            starting = ["**1**"]
            online = ["2"]
            stopping = ["3"]
            stopped = ["4"]
            restarting = ["5"]
            stopped_unexpectedly = ["6"]
            slow_stop = ["7"]
            joined = ["_8_ {player}, {player}"]
            left = ["9"]
            restarting_scheduled = ["10"]
            restart_skipped = ["11"]
            "#,
        );
        for (notice, expected) in [
            (Notice::Starting, "**1**"),
            (Notice::Ready, "2"),
            (Notice::Stopping, "3"),
            (Notice::Stopped, "4"),
            (Notice::Restarting, "5"),
            (Notice::StoppedUnexpectedly, "6"),
            (Notice::StopSlow, "7"),
            (Notice::Joined("a_b".into()), r"_8_ a\_b, a\_b"),
            (Notice::Left("a_b".into()), "9"),
            (Notice::RestartingScheduled, "10"),
            (Notice::RestartSkipped, "11"),
        ] {
            let payload = super::payload(&notice, &config).unwrap();
            assert_eq!(payload["content"], expected, "{notice:?}");
        }
    }

    #[test]
    fn scheduled_restarts_use_the_restart_messages_unless_they_have_their_own() {
        let config = config("[messages]\nrestarting = [\"Back soon\"]");
        let payload = super::payload(&Notice::RestartingScheduled, &config).unwrap();
        assert_eq!(payload["content"], "Back soon");
    }

    #[test]
    fn chat_uses_player_name_and_avatar() {
        let payload = payload(&chat("Steve", "_hi_ **all**"));
        assert_eq!(payload["username"], "Steve");
        assert_eq!(
            payload["avatar_url"],
            "https://avatars.invalid/1234-abcd.png"
        );
        assert_eq!(payload["content"], "_hi_ **all**");
    }

    #[test]
    fn say_text_passes_through() {
        assert_eq!(content(say("**back** at_5", false)), "**back** at_5");
    }

    #[test]
    fn no_payload_allows_mentions() {
        for notice in every_notice() {
            let payload = payload(&notice);
            assert_eq!(payload["allowed_mentions"], json!({ "parse": [] }));
        }
    }

    #[test]
    fn reserved_names_move_into_content() {
        for name in ["DiscordFan", "xXclydeXx"] {
            let payload = payload(&chat(name, "hi"));
            assert_eq!(payload.get("username"), None);
            assert_eq!(payload["content"], format!("**{name}**: hi"));
        }
        assert_eq!(content(chat("_discord_", "_hi_")), r"**\_discord\_**: _hi_");
    }

    #[test]
    fn names_discord_cannot_use_move_into_content() {
        for name in [String::new(), "a".repeat(81)] {
            let payload = payload(&chat(&name, "hi"));
            assert_eq!(payload.get("username"), None, "{name:?}");
        }
        let longest = "a".repeat(80);
        assert_eq!(payload(&chat(&longest, "hi"))["username"], longest.as_str());
    }

    #[test]
    fn event_text_escapes_markdown() {
        for notice in [
            Notice::Joined("_Steve_".into()),
            Notice::Left("_Steve_".into()),
            Notice::Death("_Steve_ joined".into()),
            Notice::Advancement("_Steve_ joined".into()),
        ] {
            assert!(content(notice).starts_with(r"\_Steve\_ "));
        }
        assert_eq!(
            content(Notice::Death(r"a*b~c`d|e>f#g-h[i]j\k".into())),
            r"a\*b\~c\`d\|e\>f\#g\-h\[i\]j\\k"
        );
    }

    #[test]
    fn content_is_cut_to_2000_characters() {
        let long = "é🎮".repeat(1500);
        for notice in [
            chat("Steve", &long),
            say(&long, true),
            Notice::Death(long.clone()),
        ] {
            let content = content(notice);
            assert_eq!(content.chars().count(), 2000);
            assert!(long.starts_with(&content));
        }
    }
}
