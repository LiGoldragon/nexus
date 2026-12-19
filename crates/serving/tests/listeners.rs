//! A Nexus keeps nobody out: a caller is served on the meta socket, and on
//! the public socket under the authority the Nexus gives it, whichever process
//! of its user it is. Its runtime directory is its user's alone, whatever mode
//! it had.

use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use nexus_exchange::{
    Admission, ComponentName, ComponentTitle, FrameDeadline, MatrixKeeper, MatrixPlacing, Named,
    RetryDelay, SocketPaths,
};
use nexus_serving::{
    Bootstrap, BootstrapSending, Bootstrapped, Listeners, Listening, PeerAdmitting,
    RUNTIME_DIRECTORY_MODE,
};
use shared_translator::Caller;
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::Handshake;

const CHILD_SOCKET: &str = "NEXUS_TEST_CHILD_SOCKET";

struct Probe;

impl Named for Probe {
    fn name() -> ComponentName {
        ComponentName("probe".into())
    }

    fn title() -> ComponentTitle {
        ComponentTitle("Probe Nexus".into())
    }
}

#[derive(Debug, PartialEq)]
struct Authority(i64);

struct Admitting;

impl PeerAdmitting for Admitting {
    type Authority = Authority;

    fn peer(&self, caller: Option<&Caller>) -> Authority {
        Authority(caller.expect("named peer").process_id.0)
    }
}

fn fixture(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "nexus-serving-listeners-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("fixture directory");
    directory
}

fn place(runtime: &Path, state: &Path) -> Place {
    Place {
        place_name: PlaceName("probe".into()),
        runtime: Runtime(runtime.to_string_lossy().into_owned()),
        state: State(state.to_string_lossy().into_owned()),
    }
}

fn bind(place: &Place) -> (Listeners<Probe>, UnixStream) {
    MatrixKeeper::from(place.matrix_path(Probe::name()))
        .write(&Handshake::of_source("matrix"))
        .unwrap();
    let (mut sender, member) = UnixStream::pair().unwrap();
    sender
        .send_bootstrap(&Bootstrap {
            place: place.clone(),
            admission: Admission {
                frame_deadline: FrameDeadline(1_000),
                retry_delay: RetryDelay(10),
            },
        })
        .unwrap();
    let listeners = Bootstrapped::<Bootstrap>::read(member)
        .unwrap()
        .read_matrix::<Probe, Handshake>()
        .unwrap()
        .bind_listeners()
        .unwrap()
        .listeners;
    (listeners, sender)
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path)
        .expect("runtime directory")
        .permissions()
        .mode()
        & 0o7777
}

#[test]
fn a_caller_is_served_on_both_sockets() {
    let directory = fixture("served");
    let place = place(&directory, &directory);
    let (listeners, _launcher) = bind(&place);
    let paths = SocketPaths::<Probe>::from(&place);

    let _meta_caller = UnixStream::connect(&paths.meta).expect("meta connection");
    listeners.accept_meta().expect("a caller is served on meta");

    let _public_caller = UnixStream::connect(&paths.public).expect("public connection");
    let accepted = listeners
        .accept_public(&Admitting)
        .expect("a caller is served on public");
    assert_eq!(
        *accepted.authority(),
        Authority(i64::from(std::process::id()))
    );

    drop(listeners);
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
}

#[test]
fn a_runtime_directory_made_open_beforehand_is_its_users_alone_after_bind() {
    let directory = fixture("reach");
    let runtime = directory.join("runtime");
    std::fs::create_dir(&runtime).expect("runtime directory");
    std::fs::set_permissions(&runtime, std::fs::Permissions::from_mode(0o755))
        .expect("an open runtime directory");
    assert_eq!(mode(&runtime), 0o755);

    let (listeners, _launcher) = bind(&place(&runtime, &directory));
    assert_eq!(mode(&runtime), RUNTIME_DIRECTORY_MODE);
    assert_eq!(RUNTIME_DIRECTORY_MODE, 0o700);

    drop(listeners);
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
}

#[test]
fn an_absent_runtime_directory_is_made_with_its_parents_its_users_alone() {
    let directory = fixture("absent");
    let runtime = directory.join("nexus").join("probe");

    let (listeners, _launcher) = bind(&place(&runtime, &directory));
    assert_eq!(mode(&runtime), RUNTIME_DIRECTORY_MODE);

    drop(listeners);
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
}

/// The other process: it dials the socket named in its environment and holds
/// the connection until its standard input ends.
#[test]
fn the_other_process() {
    let Some(socket) = std::env::var_os(CHILD_SOCKET) else {
        return;
    };
    let _connection = UnixStream::connect(socket).expect("dial the public socket");
    eprintln!("dialed");
    let mut held = Vec::new();
    std::io::stdin().read_to_end(&mut held).expect("held");
}

#[test]
fn a_second_process_of_the_same_user_is_served() {
    let directory = fixture("second");
    let place = place(&directory, &directory);
    let (listeners, _launcher) = bind(&place);
    let paths = SocketPaths::<Probe>::from(&place);

    let mut other = Command::new(std::env::current_exe().expect("this test binary"))
        .args(["--exact", "the_other_process", "--nocapture"])
        .env(CHILD_SOCKET, &paths.public)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("the other process");
    let accepted = listeners
        .accept_public(&Admitting)
        .expect("a second process is served on public");
    assert_eq!(*accepted.authority(), Authority(i64::from(other.id())));
    assert_eq!(
        accepted
            .caller()
            .expect("accepted credentials")
            .process_id
            .0,
        i64::from(other.id())
    );
    assert_ne!(other.id(), std::process::id());

    drop(other.stdin.take());
    other.wait().expect("reap the other process");
    drop(listeners);
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
}
