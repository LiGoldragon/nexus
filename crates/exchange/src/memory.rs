//! Where a Nexus keeps its Memory in a place: `<name>.memory` in the place's
//! state directory.
//!
//! The path is hand-written, as the socket paths are: a declared Ethos type
//! archives no path.

use std::path::PathBuf;

pub use crate::generated::MemoryPlacing;
use crate::generated::{ComponentName, MemoryNaming};
use shared_translator::placement::Place;

/// The place a Nexus keeps its Memory in: the Memory file of the Nexus named,
/// after its name, in the place's state directory.
impl MemoryPlacing for Place {
    fn memory_path(&self, name: ComponentName) -> PathBuf {
        shared_translator::placement::state_path(self).join(name.memory_file().0)
    }
}
