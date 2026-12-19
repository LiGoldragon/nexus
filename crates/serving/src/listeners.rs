//! A Nexus's two listeners: the meta socket, bound at start, and the public
//! socket, bound once the Nexus is configured.

use std::os::unix::net::UnixStream;
use std::sync::{Condvar, Mutex};

use nexus_exchange::lane::PeerCalling;
use nexus_exchange::{AdmissionAccess, Named, RetryingAccept, SocketPaths, UnixAdmission};
use shared_translator::Caller;
use shared_translator::placement::Place;

use crate::bootstrap::BootstrapReply;
use crate::listener::{OwnedListener, SocketBinding};
use crate::reach::RuntimeDirectory;

/// The listeners of the Nexus `Component` in one place.
pub struct Listeners<Component> {
    paths: SocketPaths<Component>,
    meta: OwnedListener,
    public: Mutex<Option<OwnedListener>>,
    public_ready: Condvar,
    admission: UnixAdmission,
}

/// A public connection with its accept-time credentials and authority.
pub struct AcceptedPublic<Authority> {
    pub stream: UnixStream,
    pub authority: Authority,
    pub caller: Option<Caller>,
}

/// The authority each caller on a Nexus's public socket is served under. The
/// Nexus keeps nobody out: every caller is admitted, and the authority says
/// only who it is.
pub trait PeerAdmitting {
    type Authority;

    /// The authority of the caller, the connection's own kernel credentials:
    /// a peer the Nexus keeps from meta, matched by them, or its own user.
    /// An unnamed caller matches no peer set on meta.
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
    /// The returned event can be reported to the launcher: both sockets listen.
    fn publish_public(&self, listener: OwnedListener) -> BootstrapReply;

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
        place.prepared()?;
        let paths = SocketPaths::<Component>::from(place);
        let meta = OwnedListener::bind(paths.meta.clone())?;
        Ok(Self {
            paths,
            meta,
            public: Mutex::new(None),
            public_ready: Condvar::new(),
            admission,
        })
    }

    fn stage_public(&self) -> std::io::Result<OwnedListener> {
        OwnedListener::bind(self.paths.public.clone())
    }

    fn publish_public(&self, listener: OwnedListener) -> BootstrapReply {
        let mut public = self
            .public
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *public = Some(listener);
        self.public_ready.notify_all();
        BootstrapReply::Listening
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
        let mut public = self
            .public
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while public.is_none() {
            public = self
                .public_ready
                .wait(public)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        let listener = public
            .as_ref()
            .expect("public listener notified only after binding");
        let (stream, _) = listener
            .listener()
            .accept_with_retry(self.admission.retry_delay())?;
        let caller = match stream.peer_caller() {
            Ok(caller) if caller.process_id.0 > 0 => Some(caller),
            Ok(_) => None,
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
            authority: admitting.peer(caller.as_ref()),
            caller,
        })
    }

    fn paths(&self) -> &SocketPaths<Component> {
        &self.paths
    }

    fn admission(&self) -> UnixAdmission {
        self.admission
    }
}
