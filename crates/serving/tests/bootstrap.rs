//! A launcher sends one Signal frame. Binding both listeners answers that
//! sender even after the child's original input has been closed.

use nexus_exchange::{
    Admission, ComponentName, ComponentTitle, ExchangeError, FrameDeadline, MatrixKeeper,
    MatrixPlacing, Named, RetryDelay, SocketPaths,
};
use nexus_serving::{
    Bootstrap, BootstrapMember, BootstrapReplyRestoring, BootstrapSending, Bootstrapped, Listening,
};
use nix::errno::Errno;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::{
    ByteViewable, ContractDigest, Contracted, Framable, FrameCapacity, FrameReading, FrameWriting,
    Handshake, Signal, SignalFile, SignalFileRefusal, SignalFileWriting, Signalizable,
};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, Write, pipe};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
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

fn stage_matrix(bootstrap: &Bootstrap, matrix: &Handshake) -> PathBuf {
    let next = SignalFile::from(keeper(bootstrap).path().to_owned()).next_path();
    File::create(&next)
        .unwrap()
        .write_signal_file(matrix)
        .unwrap();
    next
}

fn assert_no_reply(launcher: &mut UnixStream) {
    launcher
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(launcher.read(&mut [0]).unwrap(), 0, "no readiness reply");
}

fn assert_nexus_reply(channel: &mut UnixStream) {
    let reply = channel
        .read_frame(FrameCapacity::default())
        .unwrap()
        .restore_bootstrap_reply()
        .unwrap();
    assert_eq!(reply, BootstrapMember::Nexus);
}

const DIAGNOSTIC_ACTION: &str = "NEXUS_TEST_BOOTSTRAP_DIAGNOSTIC_ACTION";
const DIAGNOSTIC_CHILD: &str = "bootstrap_diagnostic_child";

#[derive(Clone, Copy)]
enum DiagnosticAction {
    Bind,
    Drop,
    DropWithoutDuplicate,
}

impl DiagnosticAction {
    fn invocation(self) -> &'static str {
        match self {
            Self::Bind => "bind",
            Self::Drop => "drop",
            Self::DropWithoutDuplicate => "drop-without-duplicate",
        }
    }

    fn spawn(self, input: Stdio) -> Child {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", DIAGNOSTIC_CHILD, "--ignored", "--nocapture"])
            .env(DIAGNOSTIC_ACTION, self.invocation())
            .stdin(input)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("diagnostic child starts")
    }

    fn on_socket(self, bootstrap: &Bootstrap) -> (UnixStream, Child) {
        let (mut sender, input) = UnixStream::pair().unwrap();
        let child = self.spawn(Stdio::from(OwnedFd::from(input)));
        sender.send_bootstrap(bootstrap).unwrap();
        sender
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        (sender, child)
    }
}

fn stderr_of(child: Child) -> String {
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "diagnostic child failed: {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stderr).unwrap()
}

/// The lowest available fd is opened before lowering the child's soft limit.
/// Reading stdin and writing stderr still work, but a new duplicate cannot.
fn fill_descriptor_table() -> File {
    let last = File::open("/dev/null").unwrap();
    let (_, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
    setrlimit(
        Resource::RLIMIT_NOFILE,
        (last.as_raw_fd() + 1).try_into().unwrap(),
        hard,
    )
    .unwrap();
    last
}

#[test]
#[ignore = "subprocess entry point; the startup diagnostic scenarios invoke it"]
fn bootstrap_diagnostic_child() {
    let invocation = std::env::var(DIAGNOSTIC_ACTION).expect("child fixture action");
    let action = [
        DiagnosticAction::Bind,
        DiagnosticAction::Drop,
        DiagnosticAction::DropWithoutDuplicate,
    ]
    .into_iter()
    .find(|action| action.invocation() == invocation)
    .expect("defined diagnostic action");
    let last = matches!(action, DiagnosticAction::DropWithoutDuplicate).then(fill_descriptor_table);
    let startup = Bootstrapped::<Bootstrap>::read(std::io::stdin().lock()).unwrap();
    nix::unistd::close(0).unwrap();
    match action {
        DiagnosticAction::Bind => {
            startup
                .read_matrix::<Probe, Handshake>()
                .unwrap()
                .bind_listeners()
                .unwrap();
        }
        DiagnosticAction::Drop | DiagnosticAction::DropWithoutDuplicate => drop(startup),
    }
    drop(last);
}

#[test]
fn a_child_reports_dropped_duty_once_without_replying() {
    let directory = tempfile::tempdir().unwrap();
    let (mut sender, child) = DiagnosticAction::Drop.on_socket(&bootstrap(directory.path()));
    assert_no_reply(&mut sender);
    assert_eq!(stderr_of(child), "ReplyDropped\n");
}

#[test]
fn a_child_reports_the_duplicate_error_when_it_drops_the_duty() {
    let directory = tempfile::tempdir().unwrap();
    let (mut sender, child) =
        DiagnosticAction::DropWithoutDuplicate.on_socket(&bootstrap(directory.path()));
    assert_no_reply(&mut sender);
    let error = std::io::Error::from(Errno::EMFILE);
    assert_eq!(stderr_of(child), format!("(ReplyDropped, {error:?})\n"));
}

#[test]
fn a_child_reports_the_pipes_own_write_refusal_once_and_still_binds() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let mut child = DiagnosticAction::Bind.spawn(Stdio::piped());
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&framed(&bootstrap))
        .unwrap();
    let error = ExchangeError::from(std::io::Error::from(Errno::ENOTSOCK));
    assert_eq!(
        stderr_of(child),
        format!("(ReplyNotSent, NexusListening, {error:?})\n")
    );
}

#[test]
fn a_child_is_silent_after_a_sent_reply() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let (mut sender, child) = DiagnosticAction::Bind.on_socket(&bootstrap);
    assert_nexus_reply(&mut sender);
    assert_eq!(sender.read(&mut [0]).unwrap(), 0, "exactly one reply");
    assert_eq!(stderr_of(child), "");
}

#[test]
fn startup_discards_the_staged_matrix_before_binding_and_replying() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    let matrix = compile_matrix(&bootstrap);
    let next = stage_matrix(&bootstrap, &Handshake::of_source("newer matrix"));
    let (mut launcher, member) = UnixStream::pair().unwrap();
    launcher.send_bootstrap(&bootstrap).unwrap();
    let startup = Bootstrapped::<Bootstrap>::read(member).unwrap();
    assert_eq!(startup.value(), &bootstrap);
    let startup = startup.read_matrix::<Probe, Handshake>().unwrap();
    assert!(!next.try_exists().unwrap());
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
    assert_nexus_reply(&mut launcher);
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
fn a_staged_first_write_is_discarded_without_binding_or_replying() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    let next = stage_matrix(&bootstrap, &Handshake::of_source("first matrix"));
    assert!(matches!(
        matrix_refusal_before_binding(&bootstrap),
        SignalFileRefusal::Unreadable(ErrorKind::NotFound)
    ));
    assert!(!next.try_exists().unwrap());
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
fn a_matrix_with_bytes_after_its_value_prevents_binding_and_the_reply() {
    let directory = tempfile::tempdir().unwrap();
    let bootstrap = bootstrap(directory.path());
    compile_matrix(&bootstrap);
    let keeper = keeper(&bootstrap);
    let mut bytes = std::fs::read(keeper.path()).unwrap();
    bytes.push(0);
    std::fs::write(keeper.path(), &bytes).unwrap();

    assert!(matches!(
        matrix_refusal_before_binding(&bootstrap),
        SignalFileRefusal::TrailingBytes
    ));
    assert_eq!(std::fs::read(keeper.path()).unwrap(), bytes);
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
