use std::sync::atomic::{AtomicUsize, Ordering};

use serde::Deserialize;

use super::CONTENT_LIMIT;

/// What the bot says about each event.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Messages {
    pub starting: Choices,
    pub online: Choices,
    pub stopping: Choices,
    pub stopped: Choices,
    pub restarting: Choices,
    /// Defaults to `restarting`.
    pub restarting_scheduled: Option<Choices>,
    pub restart_skipped: Choices,
    pub stopped_unexpectedly: Choices,
    pub slow_stop: Choices,
    pub joined: Choices,
    pub left: Choices,
}

impl Default for Messages {
    fn default() -> Messages {
        Messages {
            starting: Choices::one("Server is starting"),
            online: Choices::one("Server is online"),
            stopping: Choices::one("Server is stopping"),
            stopped: Choices::one("Server stopped"),
            restarting: Choices::one("Server is restarting"),
            restarting_scheduled: None,
            restart_skipped: Choices::one("Restart skipped because players are online"),
            stopped_unexpectedly: Choices::one("Server stopped unexpectedly"),
            slow_stop: Choices::one("Server is taking a long time to stop"),
            joined: Choices::one("{player} joined the game"),
            left: Choices::one("{player} left the game"),
        }
    }
}

/// Messages to pick from at random. There is at least one. Blank ones are not sent.
#[derive(Debug, Deserialize)]
#[serde(try_from = "Vec<String>")]
pub struct Choices {
    texts: Vec<String>,
    /// The index of the message picked last, or `usize::MAX` before the first.
    last: AtomicUsize,
}

impl Choices {
    fn one(text: &str) -> Choices {
        Choices {
            texts: vec![text.into()],
            last: AtomicUsize::new(usize::MAX),
        }
    }

    /// Picks a message other than the previous one, unless all are the same.
    pub fn pick(&self) -> &str {
        let last = self.texts.get(self.last.load(Ordering::Relaxed));
        let fresh: Vec<usize> = (0..self.texts.len())
            .filter(|&index| Some(&self.texts[index]) != last)
            .collect();
        let index = fastrand::choice(fresh).unwrap_or(0);
        self.last.store(index, Ordering::Relaxed);
        &self.texts[index]
    }
}

impl TryFrom<Vec<String>> for Choices {
    type Error = String;

    fn try_from(texts: Vec<String>) -> Result<Choices, String> {
        if texts.is_empty() {
            return Err("expected at least one message".into());
        }
        if texts
            .iter()
            .any(|text| text.chars().count() > CONTENT_LIMIT)
        {
            return Err(format!("a message is over {CONTENT_LIMIT} characters"));
        }
        Ok(Choices {
            texts,
            last: AtomicUsize::new(usize::MAX),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choices(texts: &[&str]) -> Result<Choices, String> {
        let texts: Vec<String> = texts.iter().map(|text| text.to_string()).collect();
        texts.try_into()
    }

    #[test]
    fn every_message_is_picked_but_never_twice_in_a_row() {
        let choices = choices(&["a", "b", "b", "c"]).unwrap();
        let picked: Vec<&str> = (0..500).map(|_| choices.pick()).collect();
        for text in ["a", "b", "c"] {
            assert!(picked.contains(&text), "{text}");
        }
        assert!(picked.windows(2).all(|pair| pair[0] != pair[1]));
    }

    #[test]
    fn the_first_pick_varies() {
        let first = || choices(&["a", "b"]).unwrap().pick().to_string();
        let picked: Vec<String> = (0..200).map(|_| first()).collect();
        assert!(picked.contains(&"a".into()) && picked.contains(&"b".into()));
    }

    #[test]
    fn repeats_are_allowed_if_there_is_no_alternative() {
        for texts in [&["a"][..], &["a", "a"]] {
            let choices = choices(texts).unwrap();
            assert_eq!([choices.pick(), choices.pick()], ["a", "a"]);
        }
    }

    #[test]
    fn messages_discord_would_refuse_are_rejected() {
        assert!(choices(&[]).unwrap_err().contains("at least one"));
        assert!(choices(&[&"é".repeat(2000)]).is_ok());
        let error = choices(&["a", &"é".repeat(2001)]).unwrap_err();
        assert!(error.contains("2000 characters"), "{error}");
    }
}
