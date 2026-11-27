//! A bound socket that removes its own file, and only its own.

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};

use shared_translator::UserId;

/// A listening Unix socket and the file it was bound at. Dropping it removes
/// the file only while it is still the one this listener bound, by device and
/// inode, so a successor's socket at the same path is left in place.
pub struct OwnedListener {
    listener: UnixListener,
    path: PathBuf,
    device: u64,
    inode: u64,
}

pub trait SocketBinding: Sized {
    /// Binds a listener at `path` in an owner-only runtime directory.
    fn bind(path: PathBuf, owner: UserId) -> std::io::Result<Self>;

    fn listener(&self) -> &UnixListener;
}

impl SocketBinding for OwnedListener {
    fn bind(path: PathBuf, owner: UserId) -> std::io::Result<Self> {
        let directory = path.parent().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a Nexus socket path needs a runtime directory",
            )
        })?;
        require_owner_only_directory(directory, owner)?;

        let listener = UnixListener::bind(&path)?;
        if let Err(error) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        {
            drop(listener);
            let _ = std::fs::remove_file(&path);
            return Err(error);
        }
        let metadata = std::fs::metadata(&path)?;
        Ok(Self {
            listener,
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    fn listener(&self) -> &UnixListener {
        &self.listener
    }
}

/// Refuses runtime directories another user could traverse or write. This
/// validates the supplied place; it never changes an existing directory or
/// follows a symlink presented as one.
fn require_owner_only_directory(path: &Path, owner: UserId) -> std::io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "Nexus runtime path is not a directory",
        ));
    }
    if metadata.mode() & 0o7777 != 0o700 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "Nexus runtime directory must have mode 0700",
        ));
    }
    if i64::try_from(metadata.uid()).ok() != Some(owner.0) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "Nexus runtime directory is not owned by the paired user",
        ));
    }
    Ok(())
}

impl Drop for OwnedListener {
    fn drop(&mut self) {
        let still_ours = std::fs::metadata(&self.path)
            .map(|metadata| metadata.dev() == self.device && metadata.ino() == self.inode)
            .unwrap_or(false);
        if still_ours {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicU64, Ordering};

    use nexus_exchange::lane::PeerCalling;

    static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

    fn current_user() -> UserId {
        let (server, _client) = UnixStream::pair().expect("socket pair");
        server
            .peer_caller()
            .expect("kernel peer credentials")
            .user_id
    }

    fn private_runtime_directory() -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "nexus-serving-listener-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&path).expect("runtime directory");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
            .expect("private runtime directory");
        path
    }

    #[test]
    fn binding_a_socket_keeps_its_runtime_directory_and_socket_owner_only() {
        let directory = private_runtime_directory();
        let path = directory.join("meta.sock");
        let listener = OwnedListener::bind(path.clone(), current_user()).expect("private listener");

        assert_eq!(
            std::fs::metadata(&directory).expect("directory").mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&path).expect("socket").mode() & 0o777,
            0o600
        );

        drop(listener);
        std::fs::remove_dir(directory).expect("runtime cleanup");
    }

    #[test]
    fn binding_refuses_a_runtime_directory_that_is_not_owner_only() {
        let directory = private_runtime_directory();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o755))
            .expect("make fixture public");
        let error = match OwnedListener::bind(directory.join("meta.sock"), current_user()) {
            Ok(_) => panic!("a public runtime directory must be refused"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        std::fs::remove_dir(directory).expect("runtime cleanup");
    }

    #[test]
    fn binding_refuses_a_private_directory_owned_by_another_user() {
        let directory = private_runtime_directory();
        let owner = current_user();
        let foreign_owner = UserId(owner.0 + 1);
        let error = match OwnedListener::bind(directory.join("meta.sock"), foreign_owner) {
            Ok(_) => panic!("a foreign-owned runtime directory must be refused"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        std::fs::remove_dir(directory).expect("runtime cleanup");
    }

    #[test]
    fn binding_refuses_a_runtime_symlink() {
        let directory = private_runtime_directory();
        let link = directory.with_extension("link");
        std::os::unix::fs::symlink(&directory, &link).expect("runtime symlink");
        let error = match OwnedListener::bind(link.join("meta.sock"), current_user()) {
            Ok(_) => panic!("a symlink must not stand in for the runtime directory"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        std::fs::remove_file(link).expect("link cleanup");
        std::fs::remove_dir(directory).expect("runtime cleanup");
    }
}
