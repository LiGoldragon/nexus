use std::os::unix::net::UnixStream;

use nexus_exchange::{Admission, FrameDeadline, MatrixKeeper, MatrixPlacing, Named, RetryDelay};
use nexus_serving::{Bootstrap, BootstrapSending, Bootstrapped, Listeners};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::Handshake;

pub struct Bound<Component> {
    pub listeners: Listeners<Component>,
    _directory: tempfile::TempDir,
}

impl<Component: Named> Bound<Component> {
    pub fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let place = Place {
            place_name: PlaceName("serving".into()),
            runtime: Runtime(directory.path().join("run").to_str().unwrap().into()),
            state: State(directory.path().to_str().unwrap().into()),
        };
        MatrixKeeper::from(place.matrix_path(Component::name()))
            .write(&Handshake::of_source("serving fixture"))
            .unwrap();
        let (mut launcher, child) = UnixStream::pair().unwrap();
        launcher
            .send_bootstrap(&Bootstrap {
                place,
                admission: Admission {
                    frame_deadline: FrameDeadline(500),
                    retry_delay: RetryDelay(5),
                },
            })
            .unwrap();
        let listeners = Bootstrapped::<Bootstrap>::read(child)
            .unwrap()
            .read_matrix::<Component, Handshake>()
            .unwrap()
            .bind_listeners()
            .unwrap()
            .listeners;
        Self {
            listeners,
            _directory: directory,
        }
    }
}
