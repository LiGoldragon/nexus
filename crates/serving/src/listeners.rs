//! A Nexus's meta and public listeners, both bound at startup.

use std::io;
use std::os::unix::net::UnixStream;

use nexus_exchange::lane::{PeerCalling, TransportError};
use nexus_exchange::{AdmissionAccess, Named, RetryingAccept, SocketPaths, UnixAdmission};
use shared_translator::Caller;
use shared_translator::placement::Place;

use crate::listener::{OwnedListener, SocketBinding};
use crate::reach::RuntimeDirectory;

/// The listeners of the Nexus `Component` in one place.
///
/// They are built from the startup that owns the reply, not from a place
/// and admission supplied on their own.
///
/// ```compile_fail
/// use nexus_exchange::{Named, UnixAdmission};
/// use nexus_serving::Listeners;
/// use shared_translator::placement::Place;
/// fn skip_startup<Component: Named>(place: &Place, admission: UnixAdmission) {
///     let _ = Listeners::<Component>::bind(place, admission);
/// }
/// ```
pub struct Listeners<Component> {
    paths: SocketPaths<Component>,
    meta: OwnedListener,
    public: OwnedListener,
    admission: UnixAdmission,
}

impl<Component: Named> Listeners<Component> {
    pub(crate) fn bind(place: &Place, admission: UnixAdmission) -> io::Result<Self> {
        place.prepared()?;
        let paths = SocketPaths::<Component>::from(place);
        let meta = OwnedListener::bind(paths.meta.clone())?;
        let public = OwnedListener::bind(paths.public.clone())?;
        Ok(Self {
            paths,
            meta,
            public,
            admission,
        })
    }
}

/// A connection accepted from a Nexus's meta listener.
pub struct AcceptedMeta(UnixStream);

impl AcceptedMeta {
    pub(crate) fn into_stream(self) -> UnixStream {
        self.0
    }
}

/// A public connection with its accept-time credentials and authority.
///
/// ```compile_fail,E0451
/// use std::os::unix::net::UnixStream;
/// use nexus_serving::AcceptedPublic;
/// fn fabricate(stream: UnixStream) -> AcceptedPublic<()> {
///     AcceptedPublic { stream, authority: (), caller: None }
/// }
/// ```
pub struct AcceptedPublic<Authority> {
    stream: UnixStream,
    authority: Authority,
    caller: Option<Caller>,
}

impl<Authority> AcceptedPublic<Authority> {
    pub fn authority(&self) -> &Authority {
        &self.authority
    }

    /// The kernel's credential, including the user when it has no process ID.
    pub fn caller(&self) -> Option<&Caller> {
        self.caller.as_ref()
    }

    pub(crate) fn into_parts(self) -> (UnixStream, Authority, Option<Caller>) {
        (self.stream, self.authority, self.caller)
    }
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

mod sealed {
    pub trait Sealed {}

    impl<Component> Sealed for super::Listeners<Component> {}
}

pub trait Listening: sealed::Sealed + Sized {
    type Component;

    /// Accepts the next meta connection, to be served on the runtime by
    /// `MetaConnection`; only a listener that cannot accept is an error.
    fn accept_meta(&self) -> std::io::Result<AcceptedMeta>;

    /// Accepts the next public connection under the authority the Nexus
    /// gives its caller, even if the kernel cannot name the caller.
    fn accept_public<Admitting: PeerAdmitting>(
        &self,
        admitting: &Admitting,
    ) -> std::io::Result<AcceptedPublic<Admitting::Authority>>;

    fn paths(&self) -> &SocketPaths<Self::Component>;

    fn admission(&self) -> UnixAdmission;
}

impl<Component: Named> Listening for Listeners<Component> {
    type Component = Component;

    fn accept_meta(&self) -> std::io::Result<AcceptedMeta> {
        self.meta
            .listener()
            .accept_with_retry(self.admission.retry_delay())
            .map(|(stream, _)| AcceptedMeta(stream))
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
        let (stream, _) = self
            .public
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
    use crate::{Bootstrap, BootstrapSending, Bootstrapped};
    use nexus_exchange::{
        ComponentName, ComponentTitle, FrameDeadline, MatrixKeeper, MatrixPlacing, RetryDelay,
    };
    use shared_translator::placement::{Place, PlaceName, Runtime, State};
    use shared_translator::{ProcessId, UserId};
    use signal::Handshake;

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
        MatrixKeeper::from(place.matrix_path(Source::name()))
            .write(&Handshake::of_source("matrix"))
            .unwrap();
        let (mut sender, input) = UnixStream::pair().unwrap();
        sender
            .send_bootstrap(&Bootstrap {
                place,
                admission: nexus_exchange::Admission {
                    frame_deadline: FrameDeadline(1000),
                    retry_delay: RetryDelay(1000),
                },
            })
            .unwrap();
        let listeners = Bootstrapped::<Bootstrap>::read(input)
            .unwrap()
            .read_matrix::<Source, Handshake>()
            .unwrap()
            .bind_listeners()
            .unwrap()
            .listeners;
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
            accepted.caller().map(|caller| &caller.user_id),
            Some(&UserId(101))
        );
        assert!(accepted.authority().is_none());

        let _client = UnixStream::connect(&listeners.paths().public).unwrap();
        let accepted = listeners
            .accept_public_from(&Admission, |_| {
                Err(TransportError::Io(io::Error::other("no credential")))
            })
            .unwrap();
        assert!(accepted.caller().is_none());
        assert!(accepted.authority().is_none());
    }
}
