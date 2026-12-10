//! A Nexus's two listeners: the meta socket, bound at start, and the public
//! socket, bound once the Nexus is configured.

use std::os::unix::net::UnixStream;
use std::sync::{Condvar, Mutex};

use nexus_exchange::lane::PeerCalling;
use nexus_exchange::{Named, RetryingAccept, SocketPaths, ValidAdmission};
use shared_translator::placement::Place;
use shared_translator::{Caller, PeerIdentity};

use crate::listener::{OwnedListener, SocketBinding};
use crate::paired::{PairedPeer, PeerMatching};

/// The listeners of the Nexus `Component` in one place, and the translator
/// it is paired with.
pub struct Listeners<Component> {
    paths: SocketPaths<Component>,
    meta: OwnedListener,
    public: Mutex<Option<OwnedListener>>,
    public_ready: Condvar,
    admission: ValidAdmission,
    translator: PairedPeer,
}

/// A public connection accepted, with the authority its peer was admitted
/// under.
pub struct AcceptedPublic<Authority> {
    pub stream: UnixStream,
    pub authority: Authority,
}

/// The authority each caller on a Nexus's public socket is served under. The
/// Nexus keeps nobody out: every caller is admitted, and the authority says
/// only who it is.
pub trait PeerAdmitting {
    type Authority;

    /// The authority of the paired translator.
    fn translator() -> Self::Authority;

    /// The authority of any other caller: a peer the Nexus has bound, or one
    /// it has not.
    fn peer(&self, caller: &Caller) -> Self::Authority;
}

pub trait Listening: Sized {
    type Component;

    /// Binds the meta socket alone, then pins the translator the Nexus is
    /// paired with.
    fn bind(
        place: &Place,
        admission: ValidAdmission,
        translator: PeerIdentity,
    ) -> std::io::Result<Self>;

    /// Binds the public socket, not yet accepting.
    fn stage_public(&self) -> std::io::Result<OwnedListener>;

    /// Hands the bound public socket to whoever waits to accept on it.
    fn publish_public(&self, listener: OwnedListener);

    /// Accepts the next meta connection, to be served on the runtime by
    /// `MetaConnection`; only a listener that cannot accept is an error.
    fn accept_meta(&self) -> std::io::Result<UnixStream>;

    /// Waits for the public socket, then accepts the next connection, under
    /// the paired translator's authority or the one the Nexus gives its
    /// caller; a connection whose caller the kernel cannot name is reported
    /// and closed.
    fn accept_public<Admitting: PeerAdmitting>(
        &self,
        admitting: &Admitting,
    ) -> std::io::Result<AcceptedPublic<Admitting::Authority>>;

    fn paths(&self) -> &SocketPaths<Self::Component>;

    fn admission(&self) -> ValidAdmission;

    fn translator(&self) -> &PairedPeer;
}

impl<Component: Named> Listening for Listeners<Component> {
    type Component = Component;

    fn bind(
        place: &Place,
        admission: ValidAdmission,
        translator: PeerIdentity,
    ) -> std::io::Result<Self> {
        let paths = SocketPaths::<Component>::from(place);
        let meta = OwnedListener::bind(paths.meta.clone())?;
        Ok(Self {
            paths,
            meta,
            public: Mutex::new(None),
            public_ready: Condvar::new(),
            admission,
            translator: PairedPeer::capture(translator)?,
        })
    }

    fn stage_public(&self) -> std::io::Result<OwnedListener> {
        OwnedListener::bind(self.paths.public.clone())
    }

    fn publish_public(&self, listener: OwnedListener) {
        let mut public = self
            .public
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *public = Some(listener);
        self.public_ready.notify_all();
    }

    fn accept_meta(&self) -> std::io::Result<UnixStream> {
        self.meta
            .listener()
            .accept_with_retry(self.admission.retry_delay)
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
        loop {
            let stream = listener
                .listener()
                .accept_with_retry(self.admission.retry_delay)?
                .0;
            let actual = match stream.peer_caller() {
                Ok(actual) => actual,
                Err(error) => {
                    eprintln!(
                        "{} public peer lookup failed: {error}",
                        Component::title().0
                    );
                    continue;
                }
            };
            let authority = if self.translator.matches(&actual) {
                Admitting::translator()
            } else {
                admitting.peer(&actual)
            };
            return Ok(AcceptedPublic { stream, authority });
        }
    }

    fn paths(&self) -> &SocketPaths<Component> {
        &self.paths
    }

    fn admission(&self) -> ValidAdmission {
        self.admission
    }

    fn translator(&self) -> &PairedPeer {
        &self.translator
    }
}
