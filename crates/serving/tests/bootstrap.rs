//! A Nexus's bootstrap is the one frame its pair launcher writes, read back
//! whole, in the bytes the Nexus read before the frame was shared.

use nexus_exchange::{Admission, FrameDeadline, RetryDelay};
use nexus_serving::{Bootstrap, BootstrapReading};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::{ByteViewable, FrameCapacity, FrameWriting, Signalizable};

fn bootstrap() -> Bootstrap {
    Bootstrap {
        place: Place {
            place_name: PlaceName("one".into()),
            runtime: Runtime("/run/user/1000/nexus/one".into()),
            state: State("/home/one/.local/state/nexus/one".into()),
        },
        admission: Admission {
            frame_deadline: FrameDeadline(70_000),
            retry_delay: RetryDelay(25),
        },
    }
}

#[test]
fn a_bootstrap_frame_is_read_back_whole() {
    let mut frame = Vec::new();
    frame
        .write_frame(
            &bootstrap().signalize().expect("bootstrap"),
            FrameCapacity::from(signal::MAXIMUM_SIGNAL_BYTES),
        )
        .expect("bootstrap frame");
    assert_eq!(
        Bootstrap::read_bootstrap(&mut frame.as_slice()).expect("bootstrap read"),
        bootstrap()
    );
    assert!(Bootstrap::read_bootstrap(&mut &frame[..frame.len() - 1]).is_err());
}

/// The bootstrap as a Nexus declared it for itself before it was shared: a
/// place and an admission.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct OwnBootstrap {
    place: Place,
    admission: Admission,
}

#[test]
fn the_shared_bootstrap_keeps_the_bytes_of_a_nexuss_own() {
    let shared = bootstrap();
    let own = OwnBootstrap {
        place: shared.place.clone(),
        admission: shared.admission.clone(),
    };
    assert_eq!(
        own.signalize().expect("own").bytes(),
        shared.signalize().expect("shared").bytes()
    );
}
