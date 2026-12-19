//! A bound socket that recovers an abandoned file and removes only its own.

use std::fs::{self, Metadata};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};

#[derive(PartialEq, Eq)]
struct SocketIdentity {
    device: u64,
    inode: u64,
}

impl From<Metadata> for SocketIdentity {
    fn from(metadata: Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

/// A listening Unix socket and the file it was bound at. Dropping it removes
/// the file only while it is still the one this listener bound, by device and
/// inode, so a successor's socket at the same path is left in place.
pub struct OwnedListener {
    listener: UnixListener,
    path: PathBuf,
    identity: SocketIdentity,
}

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::OwnedListener {}
}

pub trait SocketBinding: sealed::Sealed + Sized {
    /// Binds at `path`, replacing a stale socket, never an answering one.
    fn bind(path: PathBuf) -> io::Result<Self>;

    fn listener(&self) -> &UnixListener;
}

/// A collision alone says nothing about staleness. Only a socket entry whose
/// nonblocking connect is refused can be removed. A full backlog is not a
/// refusal. Inspect the entry itself, not a symlink's destination.
fn remove_stale(path: &Path, occupied: io::Error) -> io::Result<()> {
    let entry = fs::symlink_metadata(path)?;
    if entry.file_type().is_socket()
        && matches!(mio::net::UnixStream::connect(path), Err(e) if e.kind() == ErrorKind::ConnectionRefused)
        && SocketIdentity::from(entry) == SocketIdentity::from(fs::symlink_metadata(path)?)
    {
        fs::remove_file(path)
    } else {
        Err(occupied)
    }
}

impl SocketBinding for OwnedListener {
    fn bind(path: PathBuf) -> io::Result<Self> {
        let listener = match UnixListener::bind(&path) {
            Err(occupied) if occupied.kind() == ErrorKind::AddrInUse => {
                match remove_stale(&path, occupied) {
                    Ok(()) => {}
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
                UnixListener::bind(&path)?
            }
            result => result?,
        };
        let identity = fs::symlink_metadata(&path)?.into();
        Ok(Self {
            listener,
            path,
            identity,
        })
    }

    fn listener(&self) -> &UnixListener {
        &self.listener
    }
}

impl Drop for OwnedListener {
    fn drop(&mut self) {
        let still_ours = fs::symlink_metadata(&self.path)
            .is_ok_and(|entry| SocketIdentity::from(entry) == self.identity);
        if still_ours {
            let _ = fs::remove_file(&self.path);
        }
    }
}
