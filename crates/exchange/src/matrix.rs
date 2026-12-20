//! A Nexus's Matrix file: where it is in a place, and the piece that reads
//! and writes it.
//!
//! The file is `<name>-matrix.signal` in the place's state directory. It is a
//! signal file, [`signal::SignalFile`]: the digest of the Matrix type, then the
//! Matrix as one Signal frame. The path is hand-written, as the socket paths
//! are: a declared Ethos type archives no path.

use std::path::{Path, PathBuf};

pub use crate::generated::MatrixPlacing;
use crate::generated::{ComponentName, MatrixNaming};
use shared_translator::placement::Place;
use signal::{Contracted, Restorable, Signal, SignalFile, SignalFileRefusal, Signalizable};

/// The place a Nexus keeps its Matrix in: the Matrix file of the Nexus named,
/// after its name, in the place's state directory.
impl MatrixPlacing for Place {
    fn matrix_path(&self, name: ComponentName) -> PathBuf {
        shared_translator::placement::state_path(self).join(name.matrix_file().0)
    }
}

/// A Nexus's Matrix file, read and written whole through a signal file.
///
/// A read hands back a [`SignalFileRefusal`] if the file does not restore as
/// the requested Matrix; it never retries as another type. Startup reports
/// the refusal and does not bind. A write goes whole to the `.next` sibling
/// and is renamed into place, so a reader sees the old file or the new.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MatrixKeeper {
    file: SignalFile,
}

impl From<PathBuf> for MatrixKeeper {
    fn from(path: PathBuf) -> Self {
        Self {
            file: SignalFile::from(path),
        }
    }
}

impl MatrixKeeper {
    pub fn path(&self) -> &Path {
        self.file.path()
    }

    /// The Matrix the file holds, as the type `Matrix` and no other.
    pub fn read<Matrix>(&self) -> Result<Matrix, SignalFileRefusal>
    where
        Matrix: Contracted,
        Signal<Matrix>: Restorable<Matrix>,
    {
        self.file.read()
    }

    /// Discard the abandoned write, then restore the final Matrix before any
    /// writer uses the file.
    pub fn read_at_startup<Matrix>(&self) -> Result<Matrix, SignalFileRefusal>
    where
        Matrix: Contracted,
        Signal<Matrix>: Restorable<Matrix>,
    {
        self.file.read_at_startup()
    }

    /// The Matrix, whole, in place of the file's last.
    pub fn write<Matrix>(&self, matrix: &Matrix) -> Result<(), SignalFileRefusal>
    where
        Matrix: Contracted + Signalizable,
    {
        self.file.write(matrix)
    }
}
