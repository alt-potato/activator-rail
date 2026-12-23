use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use tokio::time::timeout;

use crate::process::Process;

pub const TMUX_LABEL: &str = "activator-rail";
pub const SERVER_SESSION: &str = "minecraft";
pub const BLUEMAP_SESSION: &str = "bluemap";

/// How long tmux may take, unless told otherwise.
pub const TMUX_LIMIT: Duration = Duration::from_secs(3);

const PANE_PID: &str = "#{pane_pid}";

// An attached user must not be able to hide or destroy a session's process, so only
// detaching and scrolling are bound. Mouse menus can do both, hence no mouse.
#[rustfmt::skip]
const CONSOLE_ONLY: &[&str] = &[
    "unbind-key", "-a", "-T", "prefix", ";",
    "bind-key", "d", "detach-client", ";",
    "bind-key", "[", "copy-mode", ";",
    "bind-key", "PPage", "copy-mode", "-u", ";",
    "set-option", "-g", "mouse", "off", ";",
];

/// A named session on a dedicated tmux server, which outlives this process.
pub struct Session {
    tmux_label: String,
    name: String,
    limit: Duration,
}

impl Session {
    pub fn new(tmux_label: &str, name: &str) -> Session {
        Session {
            tmux_label: tmux_label.into(),
            name: name.into(),
            limit: TMUX_LIMIT,
        }
    }

    /// Changes how long to wait for tmux.
    pub fn with_limit(self, limit: Duration) -> Session {
        Session { limit, ..self }
    }

    pub async fn exists(&self) -> Result<bool> {
        let target = self.exact_name();
        Ok(self.query(&["has-session", "-t", &target]).await?.is_some())
    }

    /// Runs `command` directly, without a shell, as the session's only process.
    /// If tmux does not answer in time, it may still do so later.
    pub async fn spawn(
        &self,
        dir: &Path,
        command: &[String],
        env: &[(String, String)],
    ) -> Result<Process> {
        ensure!(!command.is_empty(), "command is empty");
        // tmux would silently start in another directory.
        ensure!(dir.is_dir(), "{} is not a directory", dir.display());
        let dir = dir
            .to_str()
            .with_context(|| format!("{} is not valid UTF-8", dir.display()))?;
        // tmux expands `#` formats in the start directory.
        let dir = dir.replace('#', "##");

        #[rustfmt::skip]
        let mut arguments: Vec<String> = [
            "new-session", "-d", "-P", "-F", PANE_PID, "-s", &self.name, "-c", &dir, "env",
        ]
        .map(String::from)
        .into();
        arguments.extend(env.iter().map(|(key, value)| format!("{key}={value}")));
        arguments.extend_from_slice(command);

        let mut tmux = self.tmux();
        tmux
            // Run in one invocation, ahead of the session, so nobody can attach first.
            .args(CONSOLE_ONLY)
            .args(arguments.iter().map(|argument| literal(argument)));
        let output = self.output(&mut tmux).await?;
        ensure!(
            output.status.success(),
            "cannot start session {}: {}",
            self.name,
            String::from_utf8_lossy(&output.stderr).trim()
        );
        self.open_process(&String::from_utf8_lossy(&output.stdout))
    }

    /// The session's process, or `None` if there is no session.
    pub async fn process(&self) -> Result<Option<Process>> {
        let target = format!("{}:", self.exact_name());
        // `-s` lists every window, so one opened while attached is not mistaken for ours.
        let arguments = ["list-panes", "-s", "-t", &target, "-F", PANE_PID];
        match self.query(&arguments).await? {
            Some(panes) => self.open_process(&panes).map(Some),
            None => Ok(None),
        }
    }

    /// `panes` is what tmux printed for `PANE_PID`.
    fn open_process(&self, panes: &str) -> Result<Process> {
        let pid = panes
            .lines()
            .next()
            .and_then(|line| line.parse().ok())
            .with_context(|| format!("tmux reported no process for session {}", self.name))?;
        Process::open(pid)
    }

    pub fn attach_command(&self) -> Command {
        let mut command = Command::new("tmux");
        command
            .args(self.server_arguments())
            .args(["attach-session", "-t", &self.exact_name()])
            // Otherwise tmux refuses to attach from inside another tmux.
            .env_remove("TMUX");
        command
    }

    /// Replaces this process with a client attached to the session.
    pub fn exec_attach(&self) -> anyhow::Error {
        anyhow::Error::new(self.attach_command().exec()).context("cannot run tmux")
    }

    // `-f /dev/null` keeps the user's tmux configuration out of these sessions.
    fn server_arguments(&self) -> [&str; 4] {
        ["-L", &self.tmux_label, "-f", "/dev/null"]
    }

    fn tmux(&self) -> tokio::process::Command {
        let mut command = tokio::process::Command::new("tmux");
        command.args(self.server_arguments());
        command
    }

    async fn output(&self, tmux: &mut tokio::process::Command) -> Result<Output> {
        timeout(self.limit, tmux.kill_on_drop(true).output())
            .await
            .context("tmux did not answer in time")?
            .context("cannot run tmux")
    }

    // Without `=`, tmux also matches sessions that merely start with the name.
    fn exact_name(&self) -> String {
        format!("={}", self.name)
    }

    /// Returns `None` if the session or the whole tmux server is not there.
    async fn query(&self, arguments: &[&str]) -> Result<Option<String>> {
        let mut retries = 3;
        loop {
            let output = self.output(self.tmux().args(arguments)).await?;
            if output.status.success() {
                return Ok(Some(String::from_utf8_lossy(&output.stdout).into_owned()));
            }
            let error = String::from_utf8_lossy(&output.stderr);
            let error = error.trim();
            // "no current target" means a tmux server with no sessions left.
            let absent = error.starts_with("can't find session")
                || error.starts_with("no current target")
                || error.starts_with("no server running on")
                || (error.starts_with("error connecting to")
                    && error.ends_with("(No such file or directory)"));
            if absent {
                return Ok(None);
            }
            // The tmux server quit while answering; asking again gets a definite reply.
            let interrupted = error == "server exited unexpectedly" || error == "lost server";
            if !interrupted || retries == 0 {
                bail!("tmux failed ({}): {error}", output.status);
            }
            retries -= 1;
        }
    }
}

// tmux reads a trailing `;` as a command separator unless a backslash precedes it.
fn literal(argument: &str) -> String {
    match argument.strip_suffix(';') {
        Some(rest) => format!("{rest}\\;"),
        None => argument.into(),
    }
}
