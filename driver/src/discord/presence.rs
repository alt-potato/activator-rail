//! What the bot shows under its name.

use std::future::pending;
use std::time::Duration;

use serde::{Deserialize, Deserializer, de};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use twilight_model::gateway::OpCode;
use twilight_model::gateway::payload::outgoing::UpdatePresence;
use twilight_model::gateway::payload::outgoing::update_presence::UpdatePresencePayload;
use twilight_model::gateway::presence::{Activity, ActivityType, MinimalActivity, Status};

use crate::lifecycle::State;
use crate::protocol::PlayerCount;

// Keeps well below what Discord accepts, however often players come and go.
const SPACING: Duration = Duration::from_secs(5);
// What Discord accepts for an activity's name and state.
const TEXT_LIMIT: usize = 128;

/// What to show for each state of the server.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StatusTexts {
    #[serde(deserialize_with = "text")]
    pub playing: String,
    /// Shown below `playing` unless blank.
    #[serde(deserialize_with = "text_or_blank")]
    pub players: String,
    #[serde(deserialize_with = "text")]
    pub starting: String,
    #[serde(deserialize_with = "text")]
    pub stopping: String,
    #[serde(deserialize_with = "text")]
    pub restarting: String,
    #[serde(deserialize_with = "text")]
    pub stopped: String,
}

impl Default for StatusTexts {
    fn default() -> StatusTexts {
        StatusTexts {
            playing: "Minecraft".into(),
            players: "{online}/{max} players".into(),
            starting: "Server starting…".into(),
            stopping: "Server stopping…".into(),
            restarting: "Server restarting…".into(),
            stopped: "Server down".into(),
        }
    }
}

fn text<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let text = text_or_blank(deserializer)?;
    if text.trim().is_empty() {
        return Err(de::Error::custom("the text is blank"));
    }
    Ok(text)
}

fn text_or_blank<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let text = String::deserialize(deserializer)?;
    if text.chars().count() > TEXT_LIMIT {
        let error = format!("the text is over {TEXT_LIMIT} characters");
        return Err(de::Error::custom(error));
    }
    Ok(text)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerStatus {
    pub state: State,
    /// Unknown until the bridge mod has told it.
    pub players: Option<PlayerCount>,
}

/// The gateway command that shows `server`.
pub fn presence(server: &ServerStatus, texts: &StatusTexts) -> UpdatePresence {
    // Of an activity's texts, Discord takes only the name and state from bots.
    let (status, kind, name, state) = match server.state {
        State::Running => {
            let players = server
                .players
                .filter(|_| !texts.players.trim().is_empty())
                .map(|count| fill_in(&texts.players, count));
            let name = texts.playing.as_str();
            (Status::Online, ActivityType::Playing, name, players)
        }
        state => {
            let (status, text) = match state {
                State::Stopped => (Status::DoNotDisturb, &texts.stopped),
                State::Stopping { restart: true } => (Status::Idle, &texts.restarting),
                State::Stopping { restart: false } => (Status::Idle, &texts.stopping),
                State::Starting | State::Running => (Status::Idle, &texts.starting),
            };
            // The name of a custom status is required but not shown.
            let text = Some(text.clone());
            (status, ActivityType::Custom, "Custom Status", text)
        }
    };
    let activity = Activity {
        state,
        ..Activity::from(MinimalActivity {
            kind,
            name: name.into(),
            url: None,
        })
    };
    UpdatePresence {
        d: UpdatePresencePayload {
            activities: vec![activity],
            afk: false,
            since: None,
            status,
        },
        op: OpCode::PresenceUpdate,
    }
}

fn fill_in(players: &str, PlayerCount { online, max }: PlayerCount) -> String {
    players
        .replace("{online}", &online.to_string())
        .replace("{max}", &max.to_string())
        .chars()
        .take(TEXT_LIMIT)
        .collect()
}

/// Decides when a changed status is sent to Discord.
pub struct Announcer {
    pub texts: StatusTexts,
    status: watch::Receiver<Option<ServerStatus>>,
    /// What the current session shows.
    announced: Option<ServerStatus>,
    /// When to announce next, or `None` before the first session.
    next: Option<Instant>,
}

impl Announcer {
    /// Announces nothing while `status` is `None`.
    pub fn new(status: watch::Receiver<Option<ServerStatus>>, texts: StatusTexts) -> Announcer {
        Announcer {
            texts,
            status,
            announced: None,
            next: None,
        }
    }

    /// Announces the status again, as a new session does not show it.
    pub fn start_session(&mut self) {
        self.announced = None;
        self.next = Some(Instant::now());
    }

    /// Waits for a status to send. Loses nothing if it is cancelled.
    pub async fn next(&mut self) -> ServerStatus {
        let Some(next) = self.next else {
            return pending().await;
        };
        sleep_until(next).await;
        loop {
            let status = *self.status.borrow_and_update();
            if let Some(status) = status
                && self.announced != Some(status)
            {
                self.announced = Some(status);
                self.next = Some(Instant::now() + SPACING);
                return status;
            }
            if self.status.changed().await.is_err() {
                return pending().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use tokio::time::timeout;

    use super::*;

    fn shown(state: State, players: Option<PlayerCount>) -> Value {
        shown_as("", state, players)
    }

    fn shown_as(settings: &str, state: State, players: Option<PlayerCount>) -> Value {
        let texts = toml::from_str(settings).unwrap();
        let presence = presence(&ServerStatus { state, players }, &texts);
        let payload = serde_json::to_value(presence).unwrap();
        assert_eq!(payload["op"], 3);
        payload["d"].clone()
    }

    #[test]
    fn running_server_is_played_with_its_player_count() {
        let count = PlayerCount { online: 3, max: 10 };
        let shown = shown(State::Running, Some(count));
        assert_eq!(shown["status"], "online");
        let activity = &shown["activities"][0];
        assert_eq!(activity["type"], 0);
        assert_eq!(activity["name"], "Minecraft");
        assert_eq!(activity["state"], "3/10 players");
    }

    #[test]
    fn unknown_player_count_is_left_out() {
        let shown = shown(State::Running, None);
        assert_eq!(shown["activities"][0]["name"], "Minecraft");
        assert_eq!(shown["activities"][0].get("state"), None);
    }

    #[test]
    fn other_states_are_custom_statuses_without_players() {
        let count = PlayerCount { online: 3, max: 10 };
        for (state, text, status) in [
            (State::Stopped, "Server down", "dnd"),
            (State::Starting, "Server starting…", "idle"),
            (
                State::Stopping { restart: false },
                "Server stopping…",
                "idle",
            ),
            (
                State::Stopping { restart: true },
                "Server restarting…",
                "idle",
            ),
        ] {
            let shown = shown(state, Some(count));
            assert_eq!(shown["status"], json!(status), "{state:?}");
            assert_eq!(shown["activities"][0]["type"], 4, "{state:?}");
            assert_eq!(shown["activities"][0]["state"], text, "{state:?}");
        }
    }

    #[test]
    fn each_text_can_be_set() {
        let settings = r#"
            playing = "Survivalcraft"
            players = "{online} of {max} ({online})"
            starting = "1"
            stopping = "2"
            restarting = "3"
            stopped = "4"
        "#;
        let count = Some(PlayerCount { online: 3, max: 10 });
        let running = &shown_as(settings, State::Running, count)["activities"][0];
        assert_eq!(running["name"], "Survivalcraft");
        assert_eq!(running["state"], "3 of 10 (3)");
        for (state, text) in [
            (State::Starting, "1"),
            (State::Stopping { restart: false }, "2"),
            (State::Stopping { restart: true }, "3"),
            (State::Stopped, "4"),
        ] {
            let shown = shown_as(settings, state, count);
            assert_eq!(shown["activities"][0]["state"], text, "{state:?}");
        }
    }

    #[test]
    fn blank_players_text_hides_the_count() {
        let count = Some(PlayerCount { online: 3, max: 10 });
        let shown = shown_as("players = \" \"", State::Running, count);
        assert_eq!(shown["activities"][0].get("state"), None);
    }

    #[test]
    fn filled_in_players_text_stays_within_the_limit() {
        let settings = format!("players = \"{}\"", "{online}".repeat(16));
        let count = PlayerCount {
            online: 1_000_000_000,
            max: 10,
        };
        let shown = shown_as(&settings, State::Running, Some(count));
        let state = shown["activities"][0]["state"].as_str().unwrap();
        assert_eq!(state.chars().count(), 128);
    }

    #[test]
    fn unusable_texts_are_rejected() {
        for name in [
            "playing",
            "players",
            "starting",
            "stopping",
            "restarting",
            "stopped",
        ] {
            let error = |text: &str| {
                let settings = format!("{name} = \"{text}\"");
                let texts = toml::from_str::<StatusTexts>(&settings);
                texts.err().map(|error| error.message().to_string())
            };
            assert_eq!(error(&"é".repeat(128)), None, "{name}");
            assert!(error(&"é".repeat(129)).unwrap().contains("128 characters"));
            let blank = error(" ").is_some_and(|error| error.contains("blank"));
            assert_eq!(blank, name != "players", "{name}");
        }
    }

    fn status(online: i32) -> Option<ServerStatus> {
        Some(ServerStatus {
            state: State::Running,
            players: Some(PlayerCount { online, max: 10 }),
        })
    }

    async fn announced(announcer: &mut Announcer) -> Option<ServerStatus> {
        timeout(SPACING * 10, announcer.next()).await.ok()
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_announced_before_the_session_and_status_are_known() {
        let statuses = watch::Sender::new(status(1));
        let mut announcer = Announcer::new(statuses.subscribe(), StatusTexts::default());
        assert_eq!(announced(&mut announcer).await, None);
        statuses.send_replace(None);
        announcer.start_session();
        assert_eq!(announced(&mut announcer).await, None);
        statuses.send_replace(status(1));
        assert_eq!(announced(&mut announcer).await, status(1));
        // A new session knows nothing of the last one.
        assert_eq!(announced(&mut announcer).await, None);
        announcer.start_session();
        assert_eq!(announced(&mut announcer).await, status(1));
    }

    #[tokio::test(start_paused = true)]
    async fn rapid_changes_are_announced_as_one() {
        let statuses = watch::Sender::new(status(0));
        let mut announcer = Announcer::new(statuses.subscribe(), StatusTexts::default());
        announcer.start_session();
        let start = Instant::now();
        assert_eq!(announced(&mut announcer).await, status(0));
        assert_eq!(start.elapsed(), Duration::ZERO);
        for online in 1..=5 {
            statuses.send_replace(status(online));
        }
        assert_eq!(announced(&mut announcer).await, status(5));
        assert_eq!(start.elapsed(), SPACING);

        // Someone who leaves and comes straight back changes nothing.
        statuses.send_replace(status(4));
        statuses.send_replace(status(5));
        assert_eq!(announced(&mut announcer).await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_announced_once_the_daemon_is_gone() {
        let statuses = watch::Sender::new(status(0));
        let mut announcer = Announcer::new(statuses.subscribe(), StatusTexts::default());
        announcer.start_session();
        assert_eq!(announced(&mut announcer).await, status(0));
        drop(statuses);
        assert_eq!(announced(&mut announcer).await, None);
    }
}
