//! A Nexus's Matrix file: its name and path in a place, and the keeper that
//! reads and writes it as a signal file.

use std::fs;
use std::path::{Path, PathBuf};

use nexus_exchange::{ComponentName, MatrixKeeper, MatrixNaming, MatrixPlacing};
use shared_translator::placement::{Place, PlaceName, Runtime, State};
use signal::{Contracted, Handshake, HostName, NetworkEndpoint, NetworkPort, SignalFileRefusal};

/// A directory of the test's own, removed when the test is done.
struct Directory {
    path: PathBuf,
}

impl Directory {
    fn named(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("nexus-matrix-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("directory");
        Self { path }
    }

    fn keeper(&self) -> MatrixKeeper {
        MatrixKeeper::from(self.path.join("probe-matrix.signal"))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Stands for a Nexus's Matrix: any contract type a signal file holds.
fn matrix() -> NetworkEndpoint {
    NetworkEndpoint {
        host_name: HostName("prometheus.goldragon.criome".into()),
        network_port: NetworkPort(7474),
    }
}

#[test]
fn the_matrix_file_is_the_name_and_the_one_ending() {
    let name = ComponentName("probe".into());
    assert_eq!(name.matrix_file().0, "probe-matrix.signal");
}

#[test]
fn the_matrix_file_is_in_the_places_state_directory() {
    let place = Place {
        place_name: PlaceName("probe".into()),
        runtime: Runtime("/run/user/1000/nexus/probe".into()),
        state: State("/home/probe/.local/state/nexus/probe".into()),
    };
    assert_eq!(
        place.matrix_path(ComponentName("probe".into())),
        Path::new("/home/probe/.local/state/nexus/probe/probe-matrix.signal")
    );
}

#[test]
fn a_matrix_written_is_read_back_whole() {
    let directory = Directory::named("round-trip");
    let keeper = directory.keeper();
    keeper.write(&matrix()).expect("write");
    assert_eq!(keeper.read::<NetworkEndpoint>().expect("read"), matrix());
    assert!(!directory.path.join("probe-matrix.signal.next").exists());
}

#[test]
fn a_matrix_written_again_takes_the_files_place() {
    let directory = Directory::named("rewrite");
    let keeper = directory.keeper();
    keeper.write(&matrix()).expect("write");
    let next = NetworkEndpoint {
        host_name: HostName("ouranos.goldragon.criome".into()),
        network_port: NetworkPort(7475),
    };
    keeper.write(&next).expect("write again");
    assert_eq!(keeper.read::<NetworkEndpoint>().expect("read"), next);
}

#[test]
fn a_file_of_another_digest_is_refused_with_the_digest_found() {
    let directory = Directory::named("foreign");
    let keeper = directory.keeper();
    keeper.write(&matrix()).expect("write");
    match keeper.read::<Handshake>() {
        Err(SignalFileRefusal::Foreign { found }) => {
            assert_eq!(found, <NetworkEndpoint as Contracted>::CONTRACT_DIGEST);
            assert_ne!(found, <Handshake as Contracted>::CONTRACT_DIGEST);
        }
        other => panic!("expected a foreign digest, found {other:?}"),
    }
}

#[test]
fn an_absent_file_is_handed_back_unreadable() {
    let directory = Directory::named("absent");
    let keeper = directory.keeper();
    assert!(matches!(
        keeper.read::<NetworkEndpoint>(),
        Err(SignalFileRefusal::Unreadable(std::io::ErrorKind::NotFound))
    ));
}
