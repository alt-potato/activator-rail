use std::fs::{self, Permissions};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tempfile::TempDir;
use tokio::time::{Instant, sleep};

pub const DEADLINE: Duration = Duration::from_secs(10);

/// A private tmux server, killed when dropped.
pub struct Tmux {
    pub label: String,
    pub dir: TempDir,
}

impl Tmux {
    pub fn new() -> Tmux {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        let count = COUNT.fetch_add(1, Ordering::Relaxed);
        Tmux {
            label: format!("activator-rail-test-{}-{count}", std::process::id()),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    pub fn path(&self, file: &str) -> PathBuf {
        self.dir.path().join(file)
    }

    /// The tmux server's socket.
    pub fn socket(&self) -> PathBuf {
        let tmp = std::env::var_os("TMUX_TMPDIR").unwrap_or_else(|| "/tmp".into());
        let uid = self.dir.path().metadata().unwrap().uid();
        Path::new(&tmp)
            .join(format!("tmux-{uid}"))
            .join(&self.label)
    }
}

impl Drop for Tmux {
    fn drop(&mut self) {
        // A test may have made it inaccessible.
        let _ = fs::set_permissions(self.socket(), Permissions::from_mode(0o600));
        let _ = Command::new("tmux")
            .args(["-L", &self.label, "kill-server"])
            .output();
        let _ = fs::remove_file(self.socket());
    }
}

pub fn command(arguments: &[&str]) -> Vec<String> {
    arguments.iter().map(|&argument| argument.into()).collect()
}

pub async fn wait_for_file(path: &Path) -> String {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Ok(contents) = fs::read_to_string(path) {
            return contents;
        }
        assert!(Instant::now() < deadline, "no {}", path.display());
        sleep(Duration::from_millis(20)).await;
    }
}
