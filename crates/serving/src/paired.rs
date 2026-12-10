//! The paired translator, pinned by its process identity.

use shared_translator::unix::LivePeer;
use shared_translator::{Caller, PeerIdentity};

/// The one process a Nexus is paired with, held through a pidfd so a reused
/// process id is not mistaken for it.
pub struct PairedPeer {
    live: LivePeer,
}

pub trait PeerMatching: Sized {
    /// Pins the process `identity` names, which must be alive.
    fn capture(identity: PeerIdentity) -> std::io::Result<Self>;

    /// Whether the caller is the pinned process, still alive.
    fn matches(&self, caller: &Caller) -> bool;
}

impl PeerMatching for PairedPeer {
    fn capture(identity: PeerIdentity) -> std::io::Result<Self> {
        LivePeer::capture(identity).map(|live| Self { live })
    }

    fn matches(&self, caller: &Caller) -> bool {
        self.live.matches_caller(caller)
    }
}
