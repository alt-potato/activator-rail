//! Unix sockets that only the owning user can reach.

use std::fs::{self, DirBuilder, Permissions};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::sleep;
use tracing::warn;

const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// A listening socket's file, removed when dropped. Drop it before its listener:
/// while that is open, no other socket can have the same inode.
pub struct SocketFile {
    path: PathBuf,
    // Tells this socket from a later one at the same path.
    id: FileId,
}

/// Device and inode.
type FileId = (u64, u64);

impl Drop for SocketFile {
    fn drop(&mut self) {
        if file_id(&self.path).is_ok_and(|found| found == self.id)
            && let Err(error) = fs::remove_file(&self.path)
        {
            warn!("cannot remove {}: {error}", self.path.display());
        }
    }
}

fn file_id(path: &Path) -> io::Result<FileId> {
    let metadata = fs::symlink_metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

/// Creates the directory at `path`, or checks that other users have no access to it.
pub fn private_dir(path: &Path) -> Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .with_context(|| format!("cannot create {}", path.display()))?;
    let metadata =
        fs::metadata(path).with_context(|| format!("cannot inspect {}", path.display()))?;
    ensure!(
        metadata.permissions().mode() & 0o077 == 0,
        "{} is accessible to other users; run `chmod 700` on it",
        path.display()
    );
    Ok(())
}

/// Listens at `path`, replacing a socket that nothing listens to any more.
pub fn listen(path: &Path) -> Result<(SocketFile, UnixListener)> {
    bind(path).with_context(|| format!("cannot listen on {}", path.display()))
}

fn bind(path: &Path) -> Result<(SocketFile, UnixListener)> {
    let parent = path.parent().context("the path has no directory")?;
    private_dir(parent)?;
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(
                metadata.file_type().is_socket(),
                "a file that is not a socket is in the way"
            );
            match StdUnixStream::connect(path) {
                Ok(_) => bail!("another process is already listening there"),
                Err(error) if error.kind() == ErrorKind::ConnectionRefused => {}
                Err(error) => return Err(error).context("cannot tell whether it is in use"),
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }

    // A new socket is open to whoever the umask allows, so it is restricted
    // inside a private directory and only then moved into place.
    let staging = parent.join(format!(".{}", std::process::id()));
    let staged = staging.join("s");
    let clear_staging = || {
        let _ = fs::remove_file(&staged);
        let _ = fs::remove_dir(&staging);
    };
    // A crash may have left one behind under the same process ID.
    clear_staging();
    DirBuilder::new()
        .mode(0o700)
        .create(&staging)
        .with_context(|| format!("cannot create {}", staging.display()))?;
    let bound = StdUnixListener::bind(&staged).and_then(|listener| {
        fs::set_permissions(&staged, Permissions::from_mode(0o600))?;
        let id = file_id(&staged)?;
        fs::rename(&staged, path)?;
        listener.set_nonblocking(true)?;
        Ok((listener, id))
    });
    clear_staging();
    let (listener, id) = bound?;
    let file = SocketFile {
        path: path.into(),
        id,
    };
    Ok((file, UnixListener::from_std(listener)?))
}

/// The next connection. Failures to accept one are logged and retried.
pub async fn accept(listener: &UnixListener) -> UnixStream {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => return stream,
            Err(error) => {
                warn!("cannot accept a connection: {error}");
                sleep(ACCEPT_RETRY_DELAY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_directory_is_private_and_an_open_one_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runtime");
        private_dir(&path).unwrap();
        let mode = || fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(), 0o700);
        private_dir(&path).unwrap();

        for open in [0o750, 0o701, 0o777] {
            fs::set_permissions(&path, Permissions::from_mode(open)).unwrap();
            let error = private_dir(&path).unwrap_err().to_string();
            assert!(error.contains("other users"), "{error}");
            assert_eq!(mode(), open);
        }
    }
}
