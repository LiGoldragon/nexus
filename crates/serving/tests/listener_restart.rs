//! Restart the same serving process at the same path, without unlinking it.
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use nexus_serving::{OwnedListener, SocketBinding};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

const CHILD_SOCKET: &str = "NEXUS_TEST_CHILD_SOCKET";

/// The child serves its PID over the socket. EOF on stdin lets it drop the
/// listener normally; neither of the signals under test takes that path.
fn serve(path: PathBuf) -> io::Result<()> {
    let listener = OwnedListener::bind(path).inspect_err(|error| eprintln!("bind: {error:?}"))?;
    eprintln!("listening");
    let (mut stream, _) = listener.listener().accept()?;
    stream.write_all(&std::process::id().to_ne_bytes())?;
    io::copy(&mut io::stdin().lock(), &mut io::sink())?;
    Ok(())
}

struct ServingProcess(Child);

impl ServingProcess {
    fn start(path: &Path) -> Self {
        let mut child = Self(
            Command::new(std::env::current_exe().unwrap())
                .arg("--nocapture")
                .env(CHILD_SOCKET, path)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("start serving child"),
        );
        let mut ready = String::new();
        BufReader::new(child.0.stderr.take().unwrap())
            .read_line(&mut ready)
            .expect("child readiness");
        assert_eq!(ready.trim_end(), "listening", "child did not bind");
        let mut reply = [0; size_of::<u32>()];
        UnixStream::connect(path)
            .expect("connect to child")
            .read_exact(&mut reply)
            .expect("child's reply");
        assert_eq!(u32::from_ne_bytes(reply), child.0.id());
        child
    }

    fn signal(mut self, signal: Signal) {
        let pid = Pid::from_raw(self.0.id().try_into().unwrap());
        kill(pid, signal).expect("signal serving child");
        assert_eq!(self.0.wait().unwrap().signal(), Some(signal as i32));
    }

    fn finish(mut self) {
        drop(self.0.stdin.take());
        assert!(self.0.wait().unwrap().success());
    }
}

impl Drop for ServingProcess {
    fn drop(&mut self) {
        if let Ok(None) = self.0.try_wait() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[test]
fn a_listener_restarts_after_sigterm_and_sigkill() {
    if let Some(path) = std::env::var_os(CHILD_SOCKET) {
        return serve(path.into()).expect("child serving");
    }
    let directory =
        std::env::temp_dir().join(format!("nexus-listener-restart-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("serving.sock");
    let mut child = ServingProcess::start(&path);
    for signal in [Signal::SIGTERM, Signal::SIGKILL] {
        assert_eq!(
            OwnedListener::bind(path.clone())
                .err()
                .expect("live socket")
                .kind(),
            io::ErrorKind::AddrInUse
        );
        child.signal(signal);
        assert!(path.symlink_metadata().unwrap().file_type().is_socket());
        child = ServingProcess::start(&path);
    }
    child.finish();
    assert!(!path.exists());
    std::fs::remove_dir(directory).unwrap();
}
