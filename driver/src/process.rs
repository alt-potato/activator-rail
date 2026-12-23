//! A process that is not our child, watched without mistaking another for it.

use std::os::fd::OwnedFd;

use anyhow::{Context, Result, ensure};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};

#[derive(Debug)]
pub struct Process {
    // Refers to this very process even if its ID is reused.
    // `None` if it had already gone when it was looked up.
    handle: Option<OwnedFd>,
}

impl Process {
    pub fn open(pid: i32) -> Result<Process> {
        ensure!(pid > 0, "{pid} is not a process ID");
        let pid = Pid::from_raw(pid).context("0 is not a process ID")?;
        let handle = match pidfd_open(pid, PidfdFlags::empty()) {
            Ok(handle) => Some(handle),
            Err(Errno::SRCH) => None,
            Err(error) => return Err(error).with_context(|| format!("cannot watch process {pid}")),
        };
        Ok(Process { handle })
    }

    pub fn is_running(&self) -> Result<bool> {
        let Some(handle) = &self.handle else {
            return Ok(false);
        };
        // The handle becomes readable when the process exits.
        let mut exited = [PollFd::new(handle, PollFlags::IN)];
        let count =
            poll(&mut exited, Some(&Timespec::default())).context("cannot check a process")?;
        Ok(count == 0)
    }

    /// Sends SIGTERM, if the process is still there.
    pub fn terminate(&self) -> Result<()> {
        let Some(handle) = &self.handle else {
            return Ok(());
        };
        match pidfd_send_signal(handle, Signal::TERM) {
            Ok(()) | Err(Errno::SRCH) => Ok(()),
            Err(error) => Err(error).context("cannot send SIGTERM"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;

    use super::*;

    #[test]
    fn a_process_is_running_until_it_ends() {
        let mut child = Command::new("sleep").arg("60").spawn().unwrap();
        let pid = i32::try_from(child.id()).unwrap();
        let process = Process::open(pid).unwrap();
        assert!(process.is_running().unwrap());

        process.terminate().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(15));
        assert!(!process.is_running().unwrap());
        process.terminate().unwrap();

        // Reaped, so nothing has this ID any more.
        let gone = Process::open(pid).unwrap();
        assert!(!gone.is_running().unwrap());
        gone.terminate().unwrap();
    }

    #[test]
    fn process_groups_cannot_be_opened() {
        for pid in [0, -1] {
            assert!(Process::open(pid).is_err());
        }
    }
}
