//! A launcher sends one Signal frame. Binding both listeners answers that
//! sender even after the child's original input has been closed.

use nexus_exchange::{
    Admission, ComponentName, ComponentTitle, FrameDeadline, MatrixKeeper, MatrixPlacing, Named,
    RetryDelay, SocketPaths, ValueRestoring,
};
use nexus_serving::{Bootstrap, BootstrapReply, BootstrapSending, Bootstrapped, Listening};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::{
    ByteViewable, ContractDigest, Contracted, Framable, FrameCapacity, FrameReading, FrameWriting,
    Handshake, Signal, SignalFileRefusal, Signalizable,
};
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read, Seek, Write, pipe};
use std::net::Shutdown;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::{UnixListener, UnixStream};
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
            runtime: Runtime(directory.join("run").to_str().unwrap().into()),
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

fn keeper(bootstrap: &Bootstrap) -> MatrixKeeper {
    MatrixKeeper::from(bootstrap.place.matrix_path(Probe::name()))
}

fn compile_matrix(bootstrap: &Bootstrap) -> Handshake {
    let matrix = Handshake::of_source("matrix");
    keeper(bootstrap).write(&matrix).unwrap();
    matrix
}

fn assert_no_reply(launcher: &mut UnixStream) {
    launcher
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(launcher.read(&mut [0]).unwrap(), 0, "no readiness reply");
}

#[test]
fn a_compiled_matrix_is_restored_before_both_sockets_listen_and_the_reply_is_sent() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    let matrix = compile_matrix(&bootstrap);
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.send_bootstrap(&bootstrap).unwrap();
    let startup = Bootstrapped::<Bootstrap>::read(member).unwrap();
    assert_eq!(startup.value(), &bootstrap);
    let startup = startup.read_matrix::<Probe, Handshake>().unwrap();
    assert!(!Path::new(&bootstrap.place.runtime.0).try_exists().unwrap());
    launcher.set_nonblocking(true).unwrap();
    assert_eq!(
        launcher.read(&mut [0]).unwrap_err().kind(),
        ErrorKind::WouldBlock,
    );
    launcher.set_nonblocking(false).unwrap();
    launcher
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();

    let bound = startup.bind_listeners().unwrap();
    assert_eq!(bound.matrix, matrix);
    assert_eq!(bound.keeper, keeper(&bootstrap));
    let reply: BootstrapReply = launcher
        .read_frame(FrameCapacity::default())
        .unwrap()
        .restored()
        .unwrap();
    assert_eq!(reply, BootstrapReply::NexusListening);
    for socket in [
        &bound.listeners.paths().meta,
        &bound.listeners.paths().public,
    ] {
        UnixStream::connect(socket).unwrap();
    }
    assert_eq!(launcher.read(&mut [0]).unwrap(), 0, "exactly one reply");
}

#[test]
fn an_occupied_public_socket_prevents_the_reply_and_releases_meta() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let paths = SocketPaths::<Probe>::from(&bootstrap.place);
    std::fs::create_dir(&bootstrap.place.runtime.0).unwrap();
    let _occupying_listener = UnixListener::bind(&paths.public).unwrap();
    let occupied_inode = std::fs::metadata(&paths.public).unwrap().ino();
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.send_bootstrap(&bootstrap).unwrap();

    let error = Bootstrapped::<Bootstrap>::read(member)
        .unwrap()
        .read_matrix::<Probe, Handshake>()
        .unwrap()
        .bind_listeners()
        .err()
        .expect("binding must fail while public is occupied");
    assert_eq!(error.kind(), ErrorKind::AddrInUse);
    assert_no_reply(&mut launcher);
    assert!(!paths.meta.try_exists().unwrap(), "meta socket was removed");
    assert_eq!(
        std::fs::metadata(&paths.public).unwrap().ino(),
        occupied_inode
    );
    UnixStream::connect(&paths.public).expect("the original listener is still reachable");
}

#[test]
fn an_occupied_meta_socket_prevents_the_reply_and_leaves_public_unbound() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let paths = SocketPaths::<Probe>::from(&bootstrap.place);
    std::fs::create_dir(&bootstrap.place.runtime.0).unwrap();
    let _occupying_listener = UnixListener::bind(&paths.meta).unwrap();
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.send_bootstrap(&bootstrap).unwrap();

    let error = Bootstrapped::<Bootstrap>::read(member)
        .unwrap()
        .read_matrix::<Probe, Handshake>()
        .unwrap()
        .bind_listeners()
        .err()
        .expect("binding must fail while meta is occupied");
    assert_eq!(error.kind(), ErrorKind::AddrInUse);
    assert_no_reply(&mut launcher);
    assert!(!paths.public.try_exists().unwrap());
    UnixStream::connect(&paths.meta).expect("the original listener is still reachable");
}

fn matrix_refusal_before_binding(bootstrap: &Bootstrap) -> SignalFileRefusal {
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.send_bootstrap(bootstrap).unwrap();
    let refusal = Bootstrapped::<Bootstrap>::read(member)
        .unwrap()
        .read_matrix::<Probe, Handshake>()
        .err()
        .expect("the Matrix must not be restored");
    assert_eq!(refusal.path, keeper(bootstrap).path());
    assert_no_reply(&mut launcher);
    assert!(!Path::new(&bootstrap.place.runtime.0).try_exists().unwrap());
    refusal.refusal
}

#[test]
fn an_absent_matrix_passes_through_not_found() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    assert!(matches!(
        matrix_refusal_before_binding(&bootstrap),
        SignalFileRefusal::Unreadable(ErrorKind::NotFound)
    ));
    assert!(!keeper(&bootstrap).path().try_exists().unwrap());
}

#[test]
fn a_foreign_matrix_prevents_binding_and_the_reply() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    keeper(&bootstrap).write(&ContractDigest(23)).unwrap();
    assert!(matches!(
        matrix_refusal_before_binding(&bootstrap),
        SignalFileRefusal::Foreign { found } if found == ContractDigest::CONTRACT_DIGEST
    ));
    assert_eq!(
        keeper(&bootstrap).read::<ContractDigest>().unwrap(),
        ContractDigest(23)
    );
}

#[test]
fn an_undecodable_matrix_with_the_right_digest_prevents_binding_and_the_reply() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    let keeper = keeper(&bootstrap);
    let mut bytes = Handshake::CONTRACT_DIGEST.0.to_le_bytes().to_vec();
    bytes
        .write_frame(
            &Signal::<Handshake>::from(vec![0]),
            FrameCapacity::default(),
        )
        .unwrap();
    std::fs::write(keeper.path(), &bytes).unwrap();
    assert!(matches!(
        matrix_refusal_before_binding(&bootstrap),
        SignalFileRefusal::Unrestorable(_)
    ));
    assert_eq!(std::fs::read(keeper.path()).unwrap(), bytes);
}

#[test]
fn a_truncated_bootstrap_has_no_readiness_reply() {
    let directory = tempfile::tempdir().unwrap();
    let frame = framed(&bootstrap(directory.path()));
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.write_all(&frame[..frame.len() - 1]).unwrap();
    launcher.shutdown(Shutdown::Write).unwrap();
    assert!(Bootstrapped::<Bootstrap>::read(member).is_err());
    assert_no_reply(&mut launcher);
}

#[test]
fn a_writable_bootstrap_file_is_not_a_reply_destination() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bootstrap");
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let original = framed(&bootstrap);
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
        .read_matrix::<Probe, Handshake>()
        .unwrap()
        .bind_listeners()
        .unwrap()
        .listeners;
    assert_eq!(std::fs::read(path).unwrap(), original);
    UnixStream::connect(&listeners.paths().public).unwrap();
}

#[test]
fn a_bootstrap_pipe_still_starts_the_nexus_without_a_reply_channel() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let (input, mut output) = pipe().unwrap();
    output.write_all(&framed(&bootstrap)).unwrap();
    drop(output);
    let listeners = Bootstrapped::<Bootstrap>::read(input)
        .unwrap()
        .read_matrix::<Probe, Handshake>()
        .unwrap()
        .bind_listeners()
        .unwrap()
        .listeners;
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
