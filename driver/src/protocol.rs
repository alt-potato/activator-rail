//! Messages exchanged with the bridge mod, one JSON object per line.

use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct PlayerCount {
    pub online: i32,
    pub max: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FromMod {
    Hello {
        version: u32,
        ready: bool,
        stopping: bool,
        /// Missing before the server is ready, and from older mods.
        players: Option<PlayerCount>,
    },
    Ready,
    /// Sent whenever either number has changed.
    PlayerCount(PlayerCount),
    Chat {
        name: String,
        uuid: String,
        text: String,
    },
    Join {
        name: String,
    },
    Leave {
        name: String,
    },
    Death {
        text: String,
    },
    Advancement {
        text: String,
    },
    StopRequested,
    /// Answers a request, with `lines` on success and `error` on failure.
    Reply {
        id: u64,
        lines: Option<Vec<String>>,
        error: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToMod {
    Broadcast {
        #[serde(skip_serializing_if = "Option::is_none")]
        author: Option<String>,
        text: String,
    },
    Players {
        id: u64,
    },
    Command {
        id: u64,
        command: String,
    },
    Stop,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_mod_messages() -> Vec<(FromMod, &'static str)> {
        vec![
            (
                FromMod::Hello {
                    version: 1,
                    ready: true,
                    stopping: false,
                    players: None,
                },
                r#"{"type":"hello","version":1,"ready":true,"stopping":false}"#,
            ),
            (
                FromMod::Hello {
                    version: 1,
                    ready: true,
                    stopping: false,
                    players: Some(PlayerCount { online: 3, max: 10 }),
                },
                r#"{"type":"hello","version":1,"ready":true,"stopping":false,"players":{"online":3,"max":10}}"#,
            ),
            (FromMod::Ready, r#"{"type":"ready"}"#),
            (
                FromMod::PlayerCount(PlayerCount { online: 3, max: 10 }),
                r#"{"type":"player_count","online":3,"max":10}"#,
            ),
            (
                FromMod::Chat {
                    name: "Steve".into(),
                    uuid: "8667ba71-b85a-4004-af54-457a9734eed7".into(),
                    text: "hi".into(),
                },
                r#"{"type":"chat","name":"Steve","uuid":"8667ba71-b85a-4004-af54-457a9734eed7","text":"hi"}"#,
            ),
            (
                FromMod::Join {
                    name: "Steve".into(),
                },
                r#"{"type":"join","name":"Steve"}"#,
            ),
            (
                FromMod::Leave {
                    name: "Steve".into(),
                },
                r#"{"type":"leave","name":"Steve"}"#,
            ),
            (
                FromMod::Death {
                    text: "Steve fell from a high place".into(),
                },
                r#"{"type":"death","text":"Steve fell from a high place"}"#,
            ),
            (
                FromMod::Advancement {
                    text: "Steve has made the advancement [Stone Age]".into(),
                },
                r#"{"type":"advancement","text":"Steve has made the advancement [Stone Age]"}"#,
            ),
            (FromMod::StopRequested, r#"{"type":"stop_requested"}"#),
            (
                FromMod::Reply {
                    id: 7,
                    lines: Some(vec!["Steve".into(), "Alex".into()]),
                    error: None,
                },
                r#"{"type":"reply","id":7,"lines":["Steve","Alex"]}"#,
            ),
            (
                FromMod::Reply {
                    id: 8,
                    lines: None,
                    error: Some("unknown command".into()),
                },
                r#"{"type":"reply","id":8,"error":"unknown command"}"#,
            ),
        ]
    }

    fn to_mod_messages() -> Vec<(ToMod, &'static str)> {
        vec![
            (
                ToMod::Broadcast {
                    author: Some("Alex".into()),
                    text: "hello".into(),
                },
                r#"{"type":"broadcast","author":"Alex","text":"hello"}"#,
            ),
            (
                ToMod::Broadcast {
                    author: None,
                    text: "restarting soon".into(),
                },
                r#"{"type":"broadcast","text":"restarting soon"}"#,
            ),
            (ToMod::Players { id: 7 }, r#"{"type":"players","id":7}"#),
            (
                ToMod::Command {
                    id: 8,
                    command: "time set day".into(),
                },
                r#"{"type":"command","id":8,"command":"time set day"}"#,
            ),
            (ToMod::Stop, r#"{"type":"stop"}"#),
        ]
    }

    #[test]
    fn messages_match_the_documented_json() {
        for (message, json) in from_mod_messages() {
            assert_eq!(serde_json::from_str::<FromMod>(json).unwrap(), message);
        }
        for (message, json) in to_mod_messages() {
            assert_eq!(serde_json::to_string(&message).unwrap(), json);
        }
    }
}
