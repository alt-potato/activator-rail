use std::path::Path;

use anyhow::{Error, Result};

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
}

impl Service {
    pub fn new(session: Session) -> Service {
        Service {
            session,
            process: None,
        }
    }

    /// Absent only if both the process and its session are certain to be gone.
    pub async fn presence(&mut self) -> Result<Presence> {
        let Some(process) = self.find().await? else {
            return Ok(Presence::Absent);
        };
        let is_running = process.is_running()?;
        let has_session = self.session.exists().await?;
        Ok(match (is_running, has_session) {
            // Without its process, the session is about to close.
            (_, true) => Presence::Running,
            (true, false) => Presence::WithoutConsole,
            (false, false) => {
                self.process = None;
                Presence::Absent
            }
        })
    }

    pub async fn spawn(
        &mut self,
        dir: &Path,
        command: &[String],
        env: &[(String, String)],
    ) -> Result<(), SpawnError> {
        let error = match self.session.spawn(dir, command, env).await {
            Ok(process) => {
                self.process = Some(process);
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

    /// The process that was last seen, or else the one in the session.
    async fn find(&mut self) -> Result<Option<&Process>> {
        if self.process.is_none() {
            self.process = self.session.process().await?;
        }
        Ok(self.process.as_ref())
    }
}
