//! A launcher sends one Signal frame. Publication answers that sender even
//! after the child's original input has been closed.

use nexus_exchange::{
    Admission, ComponentName, ComponentTitle, FrameDeadline, Named, RetryDelay, ValueRestoring,
};
use nexus_serving::{Bootstrap, BootstrapReply, BootstrapSending, Bootstrapped, Listening};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::{ByteViewable, Framable, FrameCapacity, FrameReading, Signalizable};
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read, Seek, Write, pipe};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

struct Probe;

impl Named for Probe {
    fn name() -> ComponentName {
        ComponentName("probe".into())
    }

    fn title() -> ComponentTitle {
        ComponentTitle("Bootstrap Probe".into())
    }
}

fn bootstrap(directory: &Path) -> Bootstrap {
    let path = directory.to_str().unwrap();
    Bootstrap {
        place: Place {
            place_name: PlaceName("probe".into()),
            runtime: Runtime(path.into()),
            state: State(path.into()),
        },
        admission: Admission {
            frame_deadline: FrameDeadline(70_000),
            retry_delay: RetryDelay(25),
        },
    }
}

fn framed(bootstrap: &Bootstrap) -> Vec<u8> {
    bootstrap
        .signalize()
        .unwrap()
        .framed(FrameCapacity::default())
        .unwrap()
}

#[test]
fn plain_bootstrap_is_answered_only_on_publication_after_original_input_closes() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.send_bootstrap(&bootstrap).unwrap();
    let startup = Bootstrapped::<Bootstrap>::read(member).unwrap();
    assert_eq!(startup.value(), &bootstrap);
    let listeners = startup.bind_listeners::<Probe>().unwrap();
    let public = listeners.stage_public().unwrap();

    launcher.set_nonblocking(true).unwrap();
    assert_eq!(
        launcher.read(&mut [0]).unwrap_err().kind(),
        ErrorKind::WouldBlock,
    );
    launcher.set_nonblocking(false).unwrap();
    launcher
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();

    listeners.publish_public(public);
    let reply: BootstrapReply = launcher
        .read_frame(FrameCapacity::default())
        .unwrap()
        .restored()
        .unwrap();
    assert_eq!(reply, BootstrapReply::NexusListening);
    assert_eq!(launcher.read(&mut [0]).unwrap(), 0, "exactly one reply");
}

#[test]
fn a_truncated_bootstrap_has_no_readiness_reply() {
    let directory = tempfile::tempdir().unwrap();
    let frame = framed(&bootstrap(directory.path()));
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.write_all(&frame[..frame.len() - 1]).unwrap();
    launcher.shutdown(Shutdown::Write).unwrap();
    assert!(Bootstrapped::<Bootstrap>::read(member).is_err());
    launcher
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(launcher.read(&mut [0]).unwrap(), 0);
}

#[test]
fn a_writable_bootstrap_file_is_not_a_reply_destination() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bootstrap");
    let original = framed(&bootstrap(directory.path()));
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.write_all(&original).unwrap();
    file.rewind().unwrap();
    let listeners = Bootstrapped::<Bootstrap>::read(file)
        .unwrap()
        .bind_listeners::<Probe>()
        .unwrap();
    listeners.publish_public(listeners.stage_public().unwrap());
    assert_eq!(std::fs::read(path).unwrap(), original);
    UnixStream::connect(&listeners.paths().public).unwrap();
}

#[test]
fn a_bootstrap_pipe_still_starts_the_nexus_without_a_reply_channel() {
    let directory = tempfile::tempdir().unwrap();
    let (input, mut output) = pipe().unwrap();
    output
        .write_all(&framed(&bootstrap(directory.path())))
        .unwrap();
    drop(output);
    let listeners = Bootstrapped::<Bootstrap>::read(input)
        .unwrap()
        .bind_listeners::<Probe>()
        .unwrap();
    listeners.publish_public(listeners.stage_public().unwrap());
    for socket in [&listeners.paths().meta, &listeners.paths().public] {
        UnixStream::connect(socket).unwrap();
    }
}

/// The bootstrap as a Nexus declared it for itself before it was shared.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct OwnBootstrap {
    place: Place,
    admission: Admission,
}

#[test]
fn the_shared_bootstrap_keeps_the_bytes_of_a_nexuss_own() {
    let shared = bootstrap(Path::new("/nexus"));
    let own = OwnBootstrap {
        place: shared.place.clone(),
        admission: shared.admission.clone(),
    };
    assert_eq!(
        own.signalize().unwrap().bytes(),
        shared.signalize().unwrap().bytes()
    );
}
