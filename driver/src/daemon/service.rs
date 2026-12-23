use std::path::Path;

use anyhow::Result;

use crate::process::Process;
use crate::session::Session;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Running,
    /// The process has outlived its tmux session, so nobody can attach to it.
    WithoutConsole,
    Absent,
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
    ) -> Result<()> {
        self.process = Some(self.session.spawn(dir, command, env).await?);
        Ok(())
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
