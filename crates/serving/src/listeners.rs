//! A Nexus's two listeners: the meta socket, bound at start, and the public
//! socket, bound once the Nexus is configured.

use std::io;
use std::os::unix::net::UnixStream;
use std::sync::{Condvar, Mutex};

use nexus_exchange::lane::{PeerCalling, TransportError};
use nexus_exchange::{AdmissionAccess, Named, RetryingAccept, SocketPaths, UnixAdmission};
use shared_translator::Caller;
use shared_translator::placement::Place;

use crate::bootstrap::{BootstrapReturn, Bootstrapped};
use crate::generated::Bootstrap;
use crate::listener::{OwnedListener, SocketBinding};
use crate::reach::RuntimeDirectory;

/// The listeners of the Nexus `Component` in one place.
pub struct Listeners<Component> {
    paths: SocketPaths<Component>,
    meta: OwnedListener,
    public: Mutex<PublicListener>,
    public_ready: Condvar,
    admission: UnixAdmission,
}

enum PublicListener {
    Waiting(Option<BootstrapReturn>),
    Published(OwnedListener),
}

impl Bootstrapped<Bootstrap> {
    /// Binds the meta listener with the bootstrap's admission. The listener
    /// takes responsibility for reporting when it first publishes public.
    pub fn bind_listeners<Component: Named>(self) -> io::Result<Listeners<Component>> {
        let (bootstrap, reply) = self.into_parts();
        let admission = UnixAdmission::try_from(&bootstrap.admission)
            .map_err(|detail| io::Error::new(io::ErrorKind::InvalidInput, detail))?;
        Listeners::bind_with_return(&bootstrap.place, admission, reply)
    }
}

impl<Component: Named> Listeners<Component> {
    fn bind_with_return(
        place: &Place,
        admission: UnixAdmission,
        reply: Option<BootstrapReturn>,
    ) -> io::Result<Self> {
        place.prepared()?;
        let paths = SocketPaths::<Component>::from(place);
        let meta = OwnedListener::bind(paths.meta.clone())?;
        Ok(Self {
            paths,
            meta,
            public: Mutex::new(PublicListener::Waiting(reply)),
            public_ready: Condvar::new(),
            admission,
        })
    }
}

/// A public connection with its accept-time credentials and authority.
pub struct AcceptedPublic<Authority> {
    pub stream: UnixStream,
    pub authority: Authority,
    /// The kernel's credential, including the user when it has no process ID.
    pub caller: Option<Caller>,
}

/// The authority each caller on a Nexus's public socket is served under. The
/// Nexus keeps nobody out: every caller is admitted, and the authority says
/// only who it is.
pub trait PeerAdmitting {
    type Authority;

    /// The authority of the caller, the connection's own kernel credentials:
    /// a peer the Nexus keeps from meta, matched by them, or its own user.
    /// Credentials with no process ID are not offered for matching;
    /// the accepted connection still carries any kernel user.
    fn peer(&self, caller: Option<&Caller>) -> Self::Authority;
}

pub trait Listening: Sized {
    type Component;

    /// Makes the place's runtime directory its user's alone, then binds the
    /// meta socket.
    fn bind(place: &Place, admission: UnixAdmission) -> std::io::Result<Self>;

    /// Binds the public socket, not yet accepting.
    fn stage_public(&self) -> std::io::Result<OwnedListener>;

    /// Hands the bound public socket to whoever waits to accept on it.
    /// On first publication, also reports that both sockets listen if the
    /// launcher attached a return capability.
    fn publish_public(&self, listener: OwnedListener);

    /// Accepts the next meta connection, to be served on the runtime by
    /// `MetaConnection`; only a listener that cannot accept is an error.
    fn accept_meta(&self) -> std::io::Result<UnixStream>;

    /// Waits for the public socket, then accepts the next connection, under
    /// the authority the Nexus gives its caller, even if the kernel cannot
    /// name the caller.
    fn accept_public<Admitting: PeerAdmitting>(
        &self,
        admitting: &Admitting,
    ) -> std::io::Result<AcceptedPublic<Admitting::Authority>>;

    fn paths(&self) -> &SocketPaths<Self::Component>;

    fn admission(&self) -> UnixAdmission;
}

impl<Component: Named> Listening for Listeners<Component> {
    type Component = Component;

    fn bind(place: &Place, admission: UnixAdmission) -> std::io::Result<Self> {
        Self::bind_with_return(place, admission, None)
    }

    fn stage_public(&self) -> std::io::Result<OwnedListener> {
        OwnedListener::bind(self.paths.public.clone())
    }

    fn publish_public(&self, listener: OwnedListener) {
        let mut public = self
            .public
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = std::mem::replace(&mut *public, PublicListener::Published(listener));
        self.public_ready.notify_all();
        drop(public);
        if let PublicListener::Waiting(Some(reply)) = previous {
            reply.nexus_listening();
        }
    }

    fn accept_meta(&self) -> std::io::Result<UnixStream> {
        self.meta
            .listener()
            .accept_with_retry(self.admission.retry_delay())
            .map(|(stream, _)| stream)
    }

    fn accept_public<Admitting: PeerAdmitting>(
        &self,
        admitting: &Admitting,
    ) -> std::io::Result<AcceptedPublic<Admitting::Authority>> {
        self.accept_public_from(admitting, PeerCalling::peer_caller)
    }

    fn paths(&self) -> &SocketPaths<Component> {
        &self.paths
    }

    fn admission(&self) -> UnixAdmission {
        self.admission
    }
}

impl<Component: Named> Listeners<Component> {
    fn accept_public_from<Admitting: PeerAdmitting>(
        &self,
        admitting: &Admitting,
        credentials: impl FnOnce(&UnixStream) -> Result<Caller, TransportError>,
    ) -> io::Result<AcceptedPublic<Admitting::Authority>> {
        let mut public = self
            .public
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let listener = loop {
            if let PublicListener::Published(listener) = &*public {
                break listener;
            }
            public = self
                .public_ready
                .wait(public)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        };
        let (stream, _) = listener
            .listener()
            .accept_with_retry(self.admission.retry_delay())?;
        let caller = match credentials(&stream) {
            Ok(caller) => Some(caller),
            Err(error) => {
                eprintln!(
                    "{} public peer lookup failed: {error}",
                    Component::title().0
                );
                None
            }
        };
        Ok(AcceptedPublic {
            stream,
            authority: admitting.peer(caller.as_ref().filter(|caller| caller.process_id.0 > 0)),
            caller,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_exchange::{ComponentName, ComponentTitle};
    use shared_translator::placement::{PlaceName, Runtime, State};
    use shared_translator::{ProcessId, UserId};
    use std::time::Duration;

    struct Source;

    impl Named for Source {
        fn name() -> ComponentName {
            ComponentName("source".into())
        }

        fn title() -> ComponentTitle {
            ComponentTitle("Source Nexus".into())
        }
    }

    struct Admission;

    impl PeerAdmitting for Admission {
        type Authority = Option<Caller>;

        fn peer(&self, caller: Option<&Caller>) -> Self::Authority {
            caller.cloned()
        }
    }

    #[test]
    fn accepts_without_a_matchable_process_and_keeps_the_kernel_user() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().to_str().unwrap();
        let place = Place {
            place_name: PlaceName("test".into()),
            runtime: Runtime(path.into()),
            state: State(path.into()),
        };
        let time = Duration::from_secs(1);
        let listeners =
            Listeners::<Source>::bind(&place, UnixAdmission::new(time, time).unwrap()).unwrap();
        listeners.publish_public(listeners.stage_public().unwrap());

        let _client = UnixStream::connect(&listeners.paths().public).unwrap();
        let accepted = listeners
            .accept_public_from(&Admission, |_| {
                Ok(Caller {
                    user_id: UserId(101),
                    process_id: ProcessId(0),
                })
            })
            .unwrap();
        assert_eq!(
            accepted.caller.as_ref().map(|caller| &caller.user_id),
            Some(&UserId(101))
        );
        assert!(accepted.authority.is_none());

        let _client = UnixStream::connect(&listeners.paths().public).unwrap();
        let accepted = listeners
            .accept_public_from(&Admission, |_| {
                Err(TransportError::Io(io::Error::other("no credential")))
            })
            .unwrap();
        assert!(accepted.caller.is_none());
        assert!(accepted.authority.is_none());
    }
}
