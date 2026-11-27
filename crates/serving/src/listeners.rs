//! A Nexus's two listeners: the meta socket, bound at start, and the public
//! socket, bound once the Nexus is configured.

use std::os::unix::net::UnixStream;
use std::sync::{Condvar, Mutex};

use nexus_exchange::lane::PeerCalling;
use nexus_exchange::{Named, SocketPaths, ValidAdmission};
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
    owner: shared_translator::UserId,
}

/// A public connection accepted, with the authority its peer was admitted
/// under.
pub struct AcceptedPublic<Authority> {
    pub stream: UnixStream,
    pub authority: Authority,
}

/// Who besides the paired translator a Nexus's public socket admits.
pub trait PeerAdmitting {
    type Authority;

    /// The authority of the paired translator.
    fn translator() -> Self::Authority;

    /// The authority of a peer the Nexus has bound, or `None` for a caller it
    /// has not.
    fn peer(&self, caller: &Caller) -> Option<Self::Authority>;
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

    /// Accepts the next meta connection from the paired translator, to be
    /// served on the runtime by `MetaConnection`; any other is reported and
    /// closed, and only a listener that cannot accept is an error.
    fn accept_meta(&self) -> std::io::Result<UnixStream>;

    /// Waits for the public socket, then accepts the next connection from the
    /// paired translator or a peer the Nexus admits; any other is reported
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
        let owner = translator.user_id;
        let meta = OwnedListener::bind(paths.meta.clone(), owner)?;
        Ok(Self {
            paths,
            meta,
            public: Mutex::new(None),
            public_ready: Condvar::new(),
            admission,
            translator: PairedPeer::capture(translator)?,
            owner,
        })
    }

    fn stage_public(&self) -> std::io::Result<OwnedListener> {
        OwnedListener::bind(self.paths.public.clone(), self.owner)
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
        loop {
            let (stream, _) = self.meta.listener().accept()?;
            match self.translator.require_peer(&stream) {
                Ok(()) => return Ok(stream),
                Err(error) => {
                    eprintln!("{} meta connection refused: {error}", Component::title().0)
                }
            }
        }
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
            let stream = listener.listener().accept()?.0;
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
            if self.translator.matches(&actual) {
                return Ok(AcceptedPublic {
                    stream,
                    authority: Admitting::translator(),
                });
            }
            match admitting.peer(&actual) {
                Some(authority) => return Ok(AcceptedPublic { stream, authority }),
                None => eprintln!("{} rejected unconfigured public peer", Component::title().0),
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use nexus_exchange::{ComponentName, ComponentTitle};
    use shared_translator::ProcessId;

    struct Probe;

    impl Named for Probe {
        fn name() -> ComponentName {
            ComponentName("listener-probe".into())
        }

        fn title() -> ComponentTitle {
            ComponentTitle("Listener Probe".into())
        }
    }

    fn current_identity() -> PeerIdentity {
        let (server, _client) = UnixStream::pair().expect("socket pair");
        let caller = server.peer_caller().expect("kernel peer credentials");
        PeerIdentity {
            user_id: caller.user_id,
            process_id: ProcessId(i64::from(std::process::id())),
        }
    }

    fn private_place() -> (Place, std::path::PathBuf) {
        static NEXT_DIRECTORY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let runtime = std::env::temp_dir().join(format!(
            "nexus-serving-accept-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        ));
        std::fs::create_dir(&runtime).expect("runtime directory");
        std::fs::set_permissions(&runtime, std::fs::Permissions::from_mode(0o700))
            .expect("private runtime directory");
        (
            Place {
                place_name: shared_translator::placement::PlaceName("probe".into()),
                runtime: shared_translator::placement::Runtime(
                    runtime.to_string_lossy().into_owned(),
                ),
                state: shared_translator::placement::State(
                    runtime.join("state").to_string_lossy().into_owned(),
                ),
            },
            runtime,
        )
    }

    fn admission() -> ValidAdmission {
        ValidAdmission {
            deadline: Duration::from_millis(50),
            frame_capacity: 1024,
            retry_delay: Duration::from_millis(1),
        }
    }

    #[test]
    fn meta_accept_surfaces_would_block_without_retrying_the_production_listener() {
        let (place, runtime) = private_place();
        let listeners = Arc::new(
            Listeners::<Probe>::bind(&place, admission(), current_identity()).expect("listeners"),
        );
        assert_eq!(
            std::fs::metadata(&runtime)
                .expect("runtime metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        listeners
            .meta
            .listener()
            .set_nonblocking(true)
            .expect("nonblocking meta listener");
        let meta_path = listeners.paths.meta.clone();
        let accepting = Arc::clone(&listeners);
        let (sent, received) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            sent.send(accepting.accept_meta().map(|_| ()))
                .expect("test receives accept result");
        });

        let observed = match received.recv_timeout(Duration::from_millis(100)) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // An old retry loop would still be sleeping/retrying. Wake it with
                // the exact paired process so the regression cannot strand a test
                // thread; its successful accept remains a failing observation.
                let client = UnixStream::connect(&meta_path).expect("wake old retry loop");
                let result = received
                    .recv_timeout(Duration::from_secs(1))
                    .expect("woken retry loop returns");
                drop(client);
                result
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => panic!("accept thread disconnected"),
        };
        thread.join().expect("accept thread");
        drop(listeners);
        std::fs::remove_dir(runtime).expect("runtime cleanup");

        let error = observed.expect_err("a nonblocking accept fault must be returned");
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
    }
}
