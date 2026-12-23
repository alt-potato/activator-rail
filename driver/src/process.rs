//! A process that is not our child, watched without mistaking another for it.

use std::fs;
use std::os::fd::OwnedFd;

use anyhow::{Context, Result, ensure};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use tracing::warn;

#[derive(Debug)]
pub struct Process {
    pid: Pid,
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
        Ok(Process { pid, handle })
    }

    /// Identifies the process to a later `recall`, until the next boot.
    /// `None` if it has exited.
    pub fn record(&self) -> Result<Option<String>> {
        let pid = self.pid.as_raw_nonzero();
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"));
        // Only now is it certain that this was not another process with the same ID.
        if !self.is_running()? {
            return Ok(None);
        }
        let stat = stat.with_context(|| format!("cannot identify process {pid}"))?;
        let start_time =
            start_time(&stat).with_context(|| format!("process {pid} has no start time"))?;
        Ok(Some(format!("{pid} {start_time}")))
    }

    /// The process that `record` identifies, or `None` if it has exited.
    pub fn recall(record: &str) -> Result<Option<Process>> {
        let pid = record.split(' ').next().and_then(|pid| pid.parse().ok());
        let Some(pid) = pid.filter(|&pid: &i32| pid > 0) else {
            warn!("ignored {record:?}, which is not a record of a process");
            return Ok(None);
        };
        let process = Process::open(pid)?;
        let is_same = process.record()?.is_some_and(|found| found == record);
        Ok(is_same.then_some(process))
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

/// The 22nd field of `/proc/<pid>/stat`. The second one is the program's name in
/// parentheses, which can itself contain spaces and parentheses.
fn start_time(stat: &str) -> Option<&str> {
    let (_, after_name) = stat.rsplit_once(')')?;
    after_name.split_whitespace().nth(19)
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
    fn a_process_is_recalled_only_while_it_runs() {
        let mut child = Command::new("sleep").arg("60").spawn().unwrap();
        let process = Process::open(i32::try_from(child.id()).unwrap()).unwrap();
        let record = process.record().unwrap().unwrap();

        let recalled = Process::recall(&record).unwrap().unwrap();
        assert!(recalled.is_running().unwrap());
        // As if the ID had since been given to another process.
        assert!(Process::recall(&format!("{record}0")).unwrap().is_none());

        recalled.terminate().unwrap();
        child.wait().unwrap();
        assert!(Process::recall(&record).unwrap().is_none());
        assert!(process.record().unwrap().is_none());
    }

    #[test]
    fn damaged_records_are_ignored() {
        for record in ["", "sleep", "0 1", "-1 1"] {
            assert!(Process::recall(record).unwrap().is_none(), "{record:?}");
        }
    }

    #[test]
    fn start_time_is_found_after_any_name() {
        let stat = "7 (a) b (c)) S 1 7 7 0 -1 4 0 0 0 0 0 0 0 0 20 0 1 0 98765 1 2";
        assert_eq!(start_time(stat), Some("98765"));
        assert_eq!(start_time("7 (a) S 1"), None);
    }

    #[test]
    fn process_groups_cannot_be_opened() {
        for pid in [0, -1] {
            assert!(Process::open(pid).is_err());
        }
    }
}
