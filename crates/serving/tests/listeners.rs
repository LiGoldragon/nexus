//! A Nexus keeps nobody out: a caller that is not its paired translator is
//! served on the meta socket, and on the public socket under the authority
//! the Nexus gives it.

use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command};

use nexus_exchange::{
    Admission, ComponentName, ComponentTitle, FrameCapacityBytes, FrameDeadlineMilliseconds, Named,
    RetryDelayMilliseconds, SocketPaths, ValidAdmission,
};
use nexus_serving::{Listeners, Listening, PeerAdmitting};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use shared_translator::{Caller, PeerIdentity, ProcessId, UserId};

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
enum Authority {
    Translator,
    Stranger(i64),
}

struct Admitting;

impl PeerAdmitting for Admitting {
    type Authority = Authority;

    fn translator() -> Authority {
        Authority::Translator
    }

    fn peer(&self, caller: &Caller) -> Authority {
        Authority::Stranger(caller.process_id.0)
    }
}

fn fixture() -> PathBuf {
    let directory =
        std::env::temp_dir().join(format!("nexus-serving-listeners-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("fixture directory");
    directory
}

/// A process that stands as the paired translator, which is not this one.
fn translator() -> Child {
    Command::new("sleep")
        .arg("30")
        .spawn()
        .expect("translator stand-in")
}

fn identity(process: &Child) -> PeerIdentity {
    use std::os::unix::fs::MetadataExt;
    let user = std::fs::metadata("/proc/self").expect("own process").uid();
    PeerIdentity {
        user_id: UserId(i64::from(user)),
        process_id: ProcessId(i64::from(process.id())),
    }
}

#[test]
fn a_caller_that_is_not_the_translator_is_served_on_both_sockets() {
    let directory = fixture();
    let place = Place {
        place_name: PlaceName("probe".into()),
        runtime: Runtime(directory.to_string_lossy().into_owned()),
        state: State(directory.to_string_lossy().into_owned()),
    };
    let admission = ValidAdmission::try_from(&Admission {
        frame_deadline_milliseconds: FrameDeadlineMilliseconds(1_000),
        frame_capacity_bytes: FrameCapacityBytes(4_096),
        retry_delay_milliseconds: RetryDelayMilliseconds(10),
    })
    .expect("admission");
    let mut stand_in = translator();
    let listeners =
        Listeners::<Probe>::bind(&place, admission, identity(&stand_in)).expect("meta socket");
    let paths = SocketPaths::<Probe>::from(&place);

    let _meta_caller = UnixStream::connect(&paths.meta).expect("meta connection");
    listeners
        .accept_meta()
        .expect("a stranger is served on meta");

    let public = listeners.stage_public().expect("public socket");
    listeners.publish_public(public);
    let _public_caller = UnixStream::connect(&paths.public).expect("public connection");
    let accepted = listeners
        .accept_public(&Admitting)
        .expect("a stranger is served on public");
    assert_eq!(
        accepted.authority,
        Authority::Stranger(i64::from(std::process::id()))
    );

    stand_in.kill().expect("end the stand-in");
    stand_in.wait().expect("reap the stand-in");
    drop(listeners);
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
}
