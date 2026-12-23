use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Error, Result};
use tracing::warn;

use crate::process::Process;
use crate::session::Session;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Running,
    /// The process has outlived its tmux session, so nobody can attach to it.
    WithoutConsole,
    Absent,
}

pub enum SpawnError {
    /// Nothing was started.
    Failed(Error),
    /// The process may be running, or start later.
    Unknown(Error),
}

/// A process started in a tmux session. It may outlive the session, as Java
/// goes on saving when its terminal closes.
pub struct Service {
    session: Session,
    process: Option<Process>,
    /// Identifies the process to a later daemon, in case the session is lost by then.
    record: PathBuf,
}

impl Service {
    pub fn new(session: Session, record: PathBuf) -> Service {
        Service {
            session,
            process: None,
            record,
        }
    }

    /// Absent only if both the process and its session are certain to be gone.
    pub async fn presence(&mut self) -> Result<Presence> {
        if self.find().await?.is_none() {
            return Ok(Presence::Absent);
        }
        // Without its process, the session is about to close.
        if self.session.exists().await? {
            return Ok(Presence::Running);
        }
        // Checked last, as the session closes right after its process has exited.
        if let Some(process) = &self.process
            && process.is_running()?
        {
            return Ok(Presence::WithoutConsole);
        }
        self.process = None;
        Ok(Presence::Absent)
    }

    pub async fn spawn(
        &mut self,
        dir: &Path,
        command: &[String],
        env: &[(String, String)],
    ) -> Result<(), SpawnError> {
        let error = match self.session.spawn(dir, command, env).await {
            Ok(process) => {
                self.remember(process);
                return Ok(());
            }
            Err(error) => error,
        };
        // tmux may have failed to answer, but not to start the process.
        match self.find().await {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(SpawnError::Failed(error)),
            Err(_) => Err(SpawnError::Unknown(
                error.context("cannot tell whether it was started"),
            )),
        }
    }

    /// Sends SIGTERM to the process, if there is one.
    pub async fn terminate(&mut self) -> Result<()> {
        match self.find().await? {
            Some(process) => process.terminate(),
            None => Ok(()),
        }
    }

    /// The process that was last seen, or else the one in the session, or else
    /// the one that an earlier daemon left on record.
    async fn find(&mut self) -> Result<Option<&Process>> {
        if self.process.is_none() {
            match self.session.process().await? {
                Some(process) => self.remember(process),
                None => self.process = self.recall()?,
            }
        }
        Ok(self.process.as_ref())
    }

    fn remember(&mut self, process: Process) {
        if let Err(error) = self.write_record(&process) {
            warn!("a restarted daemon may not find a process again: {error:#}");
        }
        self.process = Some(process);
    }

    fn write_record(&self, process: &Process) -> Result<()> {
        let Some(record) = process.record()? else {
            return Ok(());
        };
        let staged = self.record.with_extension("new");
        fs::write(&staged, record)
            .and_then(|()| fs::rename(&staged, &self.record))
            .with_context(|| format!("cannot write {}", self.record.display()))
    }

    fn recall(&self) -> Result<Option<Process>> {
        let recalled = match fs::read_to_string(&self.record) {
            Ok(record) => Process::recall(&record),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        };
        recalled.with_context(|| format!("cannot use {}", self.record.display()))
    }
}

#[cfg(test)]
#[path = "../../tests/common/mod.rs"]
#[allow(dead_code)]
mod common;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::sleep;

    use super::common::{Tmux, command};
    use super::*;

    #[tokio::test]
    async fn normal_exit_never_looks_like_a_lost_console() {
        let tmux = Tmux::new();
        let spawn = async |name, seconds| {
            let mut service = Service::new(Session::new(&tmux.label, name), tmux.path(name));
            let command = command(&["sleep", seconds]);
            let spawned = service.spawn(tmux.dir.path(), &command, &[]).await;
            assert!(spawned.is_ok());
            service
        };
        // Otherwise tmux itself exits along with each session.
        let _other = spawn("bluemap", "60").await;
        for _ in 0..20 {
            let mut service = spawn("minecraft", "0.05").await;
            loop {
                match service.presence().await.unwrap() {
                    Presence::Running => {}
                    Presence::WithoutConsole => panic!("the console counted as lost"),
                    Presence::Absent => break,
                }
                sleep(Duration::from_millis(1)).await;
            }
        }
    }
}
