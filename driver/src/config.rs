use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Deserialize;

use crate::discord::{Messages, StatusTexts};
use crate::notice::Event;
use crate::schedule::Times;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server: ServerConfig,
    pub bluemap: BlueMapConfig,
    pub discord: DiscordConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub directory: PathBuf,
    pub command: Vec<String>,
    #[serde(default = "default_slow_stop_minutes")]
    pub slow_stop_minutes: u64,
    /// When to restart the server unless players are online.
    #[serde(default)]
    pub restart_times: Times,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlueMapConfig {
    pub directory: PathBuf,
    pub command: Vec<String>,
    pub health_url: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscordConfig {
    pub channel_id: u64,
    pub avatar_url: String,
    #[serde(default = "default_presence")]
    pub presence: bool,
    #[serde(default = "default_notify")]
    pub notify: Vec<Event>,
    #[serde(default)]
    pub status: StatusTexts,
    #[serde(default)]
    pub messages: Messages,
}

fn default_presence() -> bool {
    true
}

fn default_notify() -> Vec<Event> {
    vec![Event::Chat, Event::StoppedUnexpectedly, Event::SlowStop]
}

fn default_slow_stop_minutes() -> u64 {
    5
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Secrets {
    pub bot_token: String,
    pub webhook_url: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text =
            fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
        let config: Config = toml::from_str(&text).map_err(|error| {
            anyhow!(
                "invalid {} at line {}: {}",
                path.display(),
                line_number(&text, &error),
                reason(&error)
            )
        })?;
        config
            .validate()
            .with_context(|| format!("invalid {}", path.display()))?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        ensure!(!self.server.command.is_empty(), "server.command is empty");
        ensure!(!self.bluemap.command.is_empty(), "bluemap.command is empty");
        ensure!(
            self.discord.avatar_url.contains("{uuid}"),
            "discord.avatar_url must contain {{uuid}}"
        );
        Ok(())
    }
}

impl Secrets {
    pub fn load(path: &Path) -> Result<Secrets> {
        let unreadable = || format!("cannot read {}", path.display());
        let mut file = File::open(path).with_context(unreadable)?;
        let mode = file
            .metadata()
            .with_context(unreadable)?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            bail!(
                "{} is accessible to other users; run `chmod 600` on it",
                path.display()
            );
        }
        let mut text = String::new();
        file.read_to_string(&mut text).with_context(unreadable)?;
        toml::from_str(&text).map_err(|error| {
            anyhow!(
                "invalid {} at line {}: expected only the strings bot_token and webhook_url",
                path.display(),
                line_number(&text, &error)
            )
        })
    }
}

// Displaying a parser error quotes the file, which may contain a credential.
fn line_number(text: &str, error: &toml::de::Error) -> usize {
    let start = error.span().map_or(0, |span| span.start);
    text[..start].matches('\n').count() + 1
}

/// The error's message, which may name a key, but without the value that some messages quote.
fn reason(error: &toml::de::Error) -> String {
    let message = error.message();
    let quotes_value = ["invalid type: ", "invalid value: ", "unknown variant "]
        .iter()
        .any(|start| message.starts_with(start));
    if !quotes_value {
        return message.into();
    }
    match message.rsplit_once(", expected ") {
        Some((_, expected)) => format!("expected {expected}"),
        None => "invalid value".into(),
    }
}

#[derive(Debug)]
pub struct Paths {
    pub config_dir: PathBuf,
    pub runtime_dir: PathBuf,
}

impl Paths {
    pub fn from_env() -> Result<Paths> {
        Paths::from_lookup(|name| std::env::var_os(name))
    }

    fn from_lookup(var: impl Fn(&str) -> Option<OsString>) -> Result<Paths> {
        // The XDG specification says to ignore empty and relative values.
        let dir = |name| {
            var(name)
                .map(PathBuf::from)
                .filter(|path| path.is_absolute())
        };
        let config_home = dir("XDG_CONFIG_HOME")
            .or_else(|| dir("HOME").map(|home| home.join(".config")))
            .context("neither XDG_CONFIG_HOME nor HOME is set")?;
        let runtime_home = dir("XDG_RUNTIME_DIR").context("XDG_RUNTIME_DIR is not set")?;
        Ok(Paths {
            config_dir: config_home.join("activator-rail"),
            runtime_dir: runtime_home.join("activator-rail"),
        })
    }

    pub fn config_file(&self) -> PathBuf {
        self.config_dir.join("config.toml")
    }

    pub fn secrets_file(&self) -> PathBuf {
        self.config_dir.join("secrets.toml")
    }

    pub fn bridge_socket(&self) -> PathBuf {
        self.runtime_dir.join("bridge.sock")
    }

    pub fn control_socket(&self) -> PathBuf {
        self.runtime_dir.join("control.sock")
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use tempfile::TempDir;

    use super::*;

    const EXAMPLE: &str = include_str!("../../examples/config.toml");
    const SECRETS: &str = "bot_token = \"token\"\nwebhook_url = \"https://example.invalid/hook\"\n";

    fn file(contents: &str, mode: u32) -> (TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.toml");
        fs::write(&path, contents).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        (dir, path)
    }

    fn load_config(contents: &str) -> Result<Config> {
        let (_dir, path) = file(contents, 0o600);
        Config::load(&path)
    }

    fn secrets_error(contents: &str) -> String {
        let (_dir, path) = file(contents, 0o600);
        format!("{:?}", Secrets::load(&path).err().unwrap())
    }

    fn paths(vars: &[(&str, &str)]) -> Result<Paths> {
        Paths::from_lookup(|name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.into())
        })
    }

    #[test]
    fn example_config_parses() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/config.toml");
        let config = Config::load(&path).unwrap();
        assert!(config.discord.avatar_url.contains("{uuid}"));
    }

    #[test]
    fn example_secrets_parse() {
        let (_dir, path) = file(include_str!("../../examples/secrets.example.toml"), 0o600);
        assert!(Secrets::load(&path).is_ok());
    }

    #[test]
    fn slow_stop_defaults_to_five_minutes() {
        let without = EXAMPLE.replace("slow_stop_minutes = 5\n", "");
        assert_ne!(without, EXAMPLE);
        assert_eq!(load_config(&without).unwrap().server.slow_stop_minutes, 5);
    }

    #[test]
    fn restart_times_are_times_of_day_or_week() {
        let usual = "restart_times = [\"05:00\"]\n";
        assert!(EXAMPLE.contains(usual));
        for right in [
            "",
            "restart_times = []\n",
            "restart_times = [\"00:00\", \"23:59\"]\n",
            "restart_times = [\"Mon 05:00\", \"sun 23:59\"]\n",
        ] {
            load_config(&EXAMPLE.replace(usual, right)).unwrap();
        }
        let index = EXAMPLE.lines().position(|line| line == usual.trim());
        let line = format!("line {}:", index.unwrap() + 1);
        for wrong in [
            "[\"24:00\"]",
            "[\"Mon\"]",
            "[\"Mon 24:00\"]",
            "[\"74656 05:00\"]",
            "[\"74656\"]",
            "[\"\"]",
            "[74656]",
            "\"74656\"",
        ] {
            let text = EXAMPLE.replace(usual, &format!("restart_times = {wrong}\n"));
            let error = format!("{:#}", load_config(&text).unwrap_err());
            assert!(error.contains(&line), "{error}");
            assert!(!error.contains("74656"), "{error}");
        }
    }

    #[test]
    fn presence_is_shown_unless_turned_off() {
        let without = EXAMPLE.replace("presence = true\n", "");
        assert_ne!(without, EXAMPLE);
        assert!(load_config(&without).unwrap().discord.presence);
        let off = EXAMPLE.replace("presence = true", "presence = false");
        assert!(!load_config(&off).unwrap().discord.presence);
    }

    #[test]
    fn notifying_events_can_be_chosen() {
        let usual = "notify = [\"chat\", \"stopped_unexpectedly\", \"slow_stop\"]\n";
        let notify = |line: &str| {
            assert!(EXAMPLE.contains(usual));
            load_config(&EXAMPLE.replace(usual, line)).map(|config| config.discord.notify)
        };
        assert_eq!(notify("").unwrap(), notify(usual).unwrap());
        assert_eq!(notify("notify = []\n").unwrap(), []);
        assert_eq!(
            notify("notify = [\"online\", \"restart_skipped\"]\n").unwrap(),
            [Event::Online, Event::RestartSkipped]
        );
        let error = format!("{:#}", notify("notify = [\"hunter2\"]\n").unwrap_err());
        assert!(error.contains("expected one of `chat`"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
    }

    #[test]
    fn messages_can_be_set_for_some_events() {
        let set = format!("{EXAMPLE}\n[discord.messages]\nstarting = [\"Soon\"]\n");
        let messages = load_config(&set).unwrap().discord.messages;
        assert_eq!(messages.starting.pick(), "Soon");
        assert_eq!(messages.online.pick(), "Server is online");
    }

    #[test]
    fn unusable_status_texts_are_rejected_with_their_line() {
        let line = format!("line {}:", EXAMPLE.lines().count() + 4);
        for (wrong, expected) in [
            ("stopped = \"\"", "blank"),
            ("stoped = \"hunter2\"", "`stoped`"),
            ("stopped = [\"hunter2\"]", "expected a string"),
        ] {
            let text = format!("{EXAMPLE}\n[discord.status]\nplaying = \"x\"\n{wrong}\n");
            let error = format!("{:#}", load_config(&text).unwrap_err());
            assert!(error.contains(expected), "{error}");
            assert!(error.contains(&line), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn unusable_messages_are_rejected_with_their_line() {
        let line = EXAMPLE.lines().count() + 3;
        for (wrong, expected) in [
            ("starting = []", "at least one"),
            ("starting = \"hunter2\"", "expected a sequence"),
            ("startin = [\"hunter2\"]", "`startin`"),
        ] {
            let text = format!("{EXAMPLE}\n[discord.messages]\n{wrong}\n");
            let error = format!("{:#}", load_config(&text).unwrap_err());
            assert!(error.contains(expected), "{error}");
            assert!(error.contains(&format!("line {line}:")), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn empty_command_is_rejected() {
        let mut config: toml::Table = toml::from_str(EXAMPLE).unwrap();
        for section in ["server", "bluemap"] {
            let original = config[section]["command"].clone();
            config[section]["command"] = toml::Value::Array(Vec::new());
            let error = load_config(&config.to_string()).unwrap_err();
            assert!(format!("{error:#}").contains(&format!("{section}.command")));
            config[section]["command"] = original;
        }
    }

    #[test]
    fn avatar_url_without_uuid_is_rejected() {
        let error = load_config(&EXAMPLE.replace("{uuid}", "steve")).unwrap_err();
        assert!(format!("{error:#}").contains("discord.avatar_url"));
    }

    #[test]
    fn unknown_keys_are_rejected() {
        for header in ["[server]", "[bluemap]", "[discord]"] {
            let typo = EXAMPLE.replace(header, &format!("{header}\nslow_stop_minuts = 1"));
            let error = load_config(&typo).unwrap_err();
            assert!(format!("{error:#}").contains("slow_stop_minuts"));
        }
        let error = load_config(&format!("typo = 1\n{EXAMPLE}")).unwrap_err();
        assert!(format!("{error:#}").contains("typo"));
    }

    #[test]
    fn config_errors_do_not_echo_values() {
        let channel = "channel_id = 123456789012345678";
        assert!(EXAMPLE.contains(channel));
        for (line, expected) in [
            ("channel_id = \"hunter2\"", "expected u64"),
            ("channel_id = \"hunter2, expected hunter2\"", "expected u64"),
            ("channel_id = \"\"\"\nhunter2\"\"\"", "expected u64"),
            ("channel_id = [\"hunter2\"]", "expected u64"),
            ("channel_id = hunter2", "string values must be quoted"),
            ("channel_id = \"hunter2", "invalid basic string"),
            ("channel_id = 1\nbot_token = \"hunter2\"", "`bot_token`"),
            ("channel_id = 1 \"hunter2\"", ""),
            ("hunter2", "key with no value"),
        ] {
            let error = load_config(&EXAMPLE.replace(channel, line)).unwrap_err();
            for text in [format!("{error:#}"), format!("{error:?}")] {
                assert!(!text.contains("hunter2"), "{text}");
                assert!(text.contains(expected), "{text}");
                assert!(text.contains("file.toml"), "{text}");
            }
        }
        // Numbers and booleans are quoted by the parser as well.
        for value in ["74656", "-74656", "74656.5"] {
            let text = EXAMPLE.replace("health_url = ", &format!("health_url = {value} #"));
            let error = format!("{:?}", load_config(&text).unwrap_err());
            assert!(!error.contains("74656"), "{error}");
            assert!(error.contains("expected a string"), "{error}");
        }
    }

    #[test]
    fn config_errors_point_at_the_line() {
        let index = EXAMPLE
            .lines()
            .position(|line| line.starts_with("channel_id"));
        let line = format!("line {}:", index.unwrap() + 1);
        for wrong in ["channel_id = \"1\" #", "channel_id == ", "chanel_id = "] {
            let error = load_config(&EXAMPLE.replace("channel_id = ", wrong)).unwrap_err();
            let error = format!("{error:#}");
            assert!(error.contains(&line), "{error}");
        }
    }

    #[test]
    fn secrets_readable_by_others_are_rejected() {
        for mode in [0o644, 0o640, 0o604] {
            let (_dir, path) = file(SECRETS, mode);
            let error = Secrets::load(&path).err().unwrap();
            assert!(format!("{error:#}").contains(path.to_str().unwrap()));
        }
        for mode in [0o600, 0o400] {
            let (_dir, path) = file(SECRETS, mode);
            assert_eq!(Secrets::load(&path).unwrap().bot_token, "token");
        }
    }

    #[test]
    fn secrets_errors_do_not_echo_the_file() {
        for contents in [
            "bot_token = hunter2\n",
            "bot_token = \"hunter2\nwebhook_url = \"x\"\n",
            "bot_token = \"a\"\nwebhook_url = [\"hunter2\"]\n",
            "bot_token = \"a\"\nwebhook_url = \"b\"\nhunter2 = \"c\"\n",
            "bot_token = \"hunter2\"\n",
        ] {
            let error = secrets_error(contents);
            assert!(!error.contains("hunter2"), "{error}");
            assert!(error.contains("file.toml"), "{error}");
        }
    }

    #[test]
    fn secrets_errors_point_at_the_line() {
        let error = secrets_error("bot_token = \"a\"\nwebhook_url = oops\n");
        assert!(error.contains("line 2"), "{error}");
    }

    #[test]
    fn paths_follow_xdg() {
        let paths = paths(&[
            ("HOME", "/home/u"),
            ("XDG_CONFIG_HOME", "/cfg"),
            ("XDG_RUNTIME_DIR", "/run/user/1"),
        ])
        .unwrap();
        assert_eq!(
            paths.config_file(),
            Path::new("/cfg/activator-rail/config.toml")
        );
        assert_eq!(
            paths.secrets_file(),
            Path::new("/cfg/activator-rail/secrets.toml")
        );
        assert_eq!(
            paths.bridge_socket(),
            Path::new("/run/user/1/activator-rail/bridge.sock")
        );
        assert_eq!(
            paths.control_socket(),
            Path::new("/run/user/1/activator-rail/control.sock")
        );
    }

    #[test]
    fn config_dir_falls_back_to_home() {
        for config_home in ["", "relative"] {
            let paths = paths(&[
                ("HOME", "/home/u"),
                ("XDG_CONFIG_HOME", config_home),
                ("XDG_RUNTIME_DIR", "/run/user/1"),
            ])
            .unwrap();
            assert_eq!(
                paths.config_dir,
                Path::new("/home/u/.config/activator-rail")
            );
        }
    }

    #[test]
    fn missing_runtime_dir_is_an_error() {
        let error = paths(&[("HOME", "/home/u")]).unwrap_err();
        assert!(error.to_string().contains("XDG_RUNTIME_DIR"));
    }
}
