//! The paired translator's local-user base admission and exact authority.

use std::os::unix::net::UnixStream;

use nexus_exchange::lane::PeerCalling;
use shared_translator::unix::LivePeer;
use shared_translator::{Caller, PeerIdentity, UserId};

/// The owning user of the place's paired translator, and its exact live
/// process identity. Same-user admission is a socket boundary only; authority
/// delegated to the paired translator still requires this exact process.
pub struct PairedPeer {
    owner: UserId,
    live: LivePeer,
}

pub trait PeerMatching: Sized {
    /// Records the paired process's owning user. The process must be alive
    /// when the pairing is established.
    fn capture(identity: PeerIdentity) -> std::io::Result<Self>;

    /// Whether a kernel credential belongs to the owner of this place. This
    /// admits a local connection; it does not authorize a claimed Caller.
    fn admits_local_user(&self, caller: &Caller) -> bool;

    /// Whether a kernel credential is the exact pinned paired translator.
    fn matches(&self, caller: &Caller) -> bool;

    /// Refuses a meta connection unless SO_PEERCRED identifies the exact
    /// paired translator.
    fn require_peer(&self, stream: &UnixStream) -> std::io::Result<()>;
}

impl PeerMatching for PairedPeer {
    fn capture(identity: PeerIdentity) -> std::io::Result<Self> {
        let live = LivePeer::capture(identity.clone())?;
        Ok(Self {
            owner: identity.user_id,
            live,
        })
    }

    fn admits_local_user(&self, caller: &Caller) -> bool {
        self.owner == caller.user_id
    }

    fn matches(&self, caller: &Caller) -> bool {
        self.live.matches_caller(caller)
    }

    fn require_peer(&self, stream: &UnixStream) -> std::io::Result<()> {
        let actual = stream
            .peer_caller()
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        if self.matches(&actual) {
            Ok(())
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "peer is not the paired translator",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared_translator::{PeerIdentity, ProcessId};

    fn current_identity() -> PeerIdentity {
        let (server, _client) = UnixStream::pair().expect("socket pair");
        let caller = server.peer_caller().expect("kernel peer credentials");
        PeerIdentity {
            user_id: caller.user_id,
            process_id: ProcessId(i64::from(std::process::id())),
        }
    }

    #[test]
    fn paired_peer_accepts_kernel_credentials_for_its_live_process() {
        let paired = PairedPeer::capture(current_identity()).expect("live peer");
        let (server, _client) = UnixStream::pair().expect("socket pair");
        paired
            .require_peer(&server)
            .expect("the kernel names this process");
    }

    #[test]
    fn same_user_is_base_admitted_but_cannot_claim_paired_authority() {
        let identity = current_identity();
        let paired = PairedPeer::capture(identity.clone()).expect("live peer");
        let nonpaired = Caller {
            user_id: identity.user_id,
            process_id: ProcessId(identity.process_id.0 + 1),
        };
        assert!(paired.admits_local_user(&nonpaired));
        assert!(!paired.matches(&nonpaired));
    }

    #[test]
    fn paired_peer_refuses_a_different_user_at_the_base_boundary() {
        let identity = current_identity();
        let paired = PairedPeer::capture(identity.clone()).expect("live peer");
        let wrong_user = Caller {
            user_id: UserId(identity.user_id.0 + 1),
            process_id: identity.process_id,
        };
        assert!(!paired.admits_local_user(&wrong_user));
        assert!(!paired.matches(&wrong_user));
    }
}
