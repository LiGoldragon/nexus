//! Who can reach a Nexus: the place's runtime directory, its user's alone.

use std::fs::{DirBuilder, Permissions, set_permissions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::PathBuf;

use shared_translator::placement::{Place, runtime_path};

/// The mode of a place's runtime directory: its user's alone. The host's
/// users and file modes settle who can reach a Nexus, and every socket of the
/// Nexus and of its translator is in this directory; whoever reaches one is
/// answered (notion:nexus-reach:0.1.0, "Who may speak").
pub const RUNTIME_DIRECTORY_MODE: u32 = 0o700;

pub trait RuntimeDirectory {
    /// Makes the place's runtime directory, with its parents if absent, and
    /// sets its mode to [`RUNTIME_DIRECTORY_MODE`], whatever it was before.
    /// Returns the directory.
    fn prepared(&self) -> io::Result<PathBuf>;
}

impl RuntimeDirectory for Place {
    fn prepared(&self) -> io::Result<PathBuf> {
        let directory = runtime_path(self);
        DirBuilder::new()
            .recursive(true)
            .mode(RUNTIME_DIRECTORY_MODE)
            .create(&directory)?;
        set_permissions(&directory, Permissions::from_mode(RUNTIME_DIRECTORY_MODE))?;
        Ok(directory)
    }
}
