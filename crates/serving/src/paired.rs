//! The paired translator's local-user admission.

use std::os::unix::net::UnixStream;

use nexus_exchange::lane::PeerCalling;
use shared_translator::unix::LivePeer;
use shared_translator::{Caller, PeerIdentity, UserId};

/// The owning user of the place's paired translator. The supplied process is
/// captured at bootstrap so an impossible identity is refused, but admission
/// relies on the kernel user credential: every process of the owner can use
/// the owner-only pair socket.
pub struct PairedPeer {
    owner: UserId,
    live: LivePeer,
}

pub trait PeerMatching: Sized {
    /// Records the paired process's owning user. The process must be alive
    /// when the pairing is established.
    fn capture(identity: PeerIdentity) -> std::io::Result<Self>;

    /// Whether the caller belongs to the owning local user.
    fn matches(&self, caller: &Caller) -> bool;

    /// Refuses a connection whose SO_PEERCRED user is not the owning local
    /// user.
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

    fn matches(&self, caller: &Caller) -> bool {
        self.owner == caller.user_id && self.live.is_live()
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
                "peer does not belong to the paired translator's user",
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
    fn paired_peer_accepts_another_process_of_the_owning_user() {
        let identity = current_identity();
        let paired = PairedPeer::capture(identity.clone()).expect("live peer");
        let same_user = Caller {
            user_id: identity.user_id,
            process_id: ProcessId(identity.process_id.0 + 1),
        };
        assert!(paired.matches(&same_user));
    }

    #[test]
    fn paired_peer_refuses_a_different_user() {
        let identity = current_identity();
        let paired = PairedPeer::capture(identity.clone()).expect("live peer");
        let wrong_user = Caller {
            user_id: UserId(identity.user_id.0 + 1),
            process_id: identity.process_id,
        };
        assert!(!paired.matches(&wrong_user));
    }
}
