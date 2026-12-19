//! The emission lane: a Nexus sends one external effect to its translator as
//! a Signal value and reads the outcome back.

use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;

use nexus::{Rejection, Unobserved};
use nexus_exchange::lane::{Frame, IdleLaneReading, Kind, Lane, LaneWriting};
use nexus_exchange::{AdmissionAccess, DeadlineStream, UnixAdmission};
use signal::{ByteViewable, Restorable, Signal, Signalizable};

type Startup = dyn Fn(&EmissionLane) + Send + Sync;

/// The translator's public socket and the shared readiness gate for emissions.
pub struct EmissionLane {
    translator_socket: PathBuf,
    frame_deadline: Duration,
    listening: Mutex<Vec<watch::Receiver<bool>>>,
    startup: Box<Startup>,
}

impl EmissionLane {
    pub fn new(
        translator_socket: PathBuf,
        admission: UnixAdmission,
        startup: impl Fn(&Self) + Send + Sync + 'static,
    ) -> Self {
        Self {
            translator_socket,
            frame_deadline: admission.deadline(),
            listening: Mutex::default(),
            startup: Box::new(startup),
        }
    }
    /// A successful Acknowledged registers the connection that carried
    /// Listening, then runs the Nexus's startup effects on the blocking pool.
    pub(crate) fn acknowledged(self: &Arc<Self>, connection: watch::Receiver<bool>) {
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        listening.retain(connection_open);
        listening.push(connection);
        drop(listening);

        let lane = Arc::clone(self);
        tokio::task::spawn_blocking(move || (lane.startup)(&lane));
    }

    fn is_listening(&self) -> bool {
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        listening.retain(connection_open);
        !listening.is_empty()
    }
}

fn connection_open(connection: &watch::Receiver<bool>) -> bool {
    !*connection.borrow() && connection.has_changed().is_ok()
}

pub trait Emitting {
    /// Sends one emission and returns its outcome, or how it went
    /// unobserved: the request is written whole within the lane's frame
    /// deadline; the Nexus then waits for the answer's first byte with no time
    /// of its own, the call's time being inside the emission, and reads the
    /// frame once begun within the frame deadline. Every frame is within
    /// Signal's largest. [`Unobserved::Unsubmitted`]: no translator took the
    /// emission whole. [`Unobserved::Rejected`]: the translator refused it
    /// before the call. In both, nothing was done. [`Unobserved::Unanswered`]:
    /// the connection ended before an outcome was read, or the answer
    /// outgrew Signal's largest frame, and the call may have been made.
    fn emit<Emission, Outcome>(&self, emission: &Emission) -> Result<Outcome, Unobserved>
    where
        Emission: Signalizable,
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>;

    fn translator_socket(&self) -> &std::path::Path;
}

impl Emitting for EmissionLane {
    fn emit<Emission, Outcome>(&self, emission: &Emission) -> Result<Outcome, Unobserved>
    where
        Emission: Signalizable,
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>,
    {
        self.submit(emission)?.answer(self.frame_deadline)
    }

    fn translator_socket(&self) -> &std::path::Path {
        &self.translator_socket
    }
}

impl EmissionLane {
    /// Connects to the translator and writes the request whole, returning
    /// the connection its answer is read from.
    fn submit<Emission: Signalizable>(
        &self,
        emission: &Emission,
    ) -> Result<UnixStream, Unobserved> {
        if !self.is_listening() {
            return Err(Unobserved::Unsubmitted);
        }
        let unsubmitted = |_| Unobserved::Unsubmitted;
        let stream = UnixStream::connect(&self.translator_socket).map_err(unsubmitted)?;
        let response_stream = stream.try_clone().map_err(unsubmitted)?;
        let mut output = DeadlineStream::new(stream, self.frame_deadline).map_err(unsubmitted)?;
        let request = emission.signalize().map_err(|_| Unobserved::Unsubmitted)?;
        output
            .write_lane_frame_witness(
                &Frame {
                    lane: Lane::EmissionSignal,
                    kind: Kind::Request,
                    payload: request.bytes().to_vec(),
                },
                signal::MAXIMUM_SIGNAL_BYTES,
            )
            .map_err(|_| Unobserved::Unsubmitted)?;
        Ok(response_stream)
    }
}

/// The connection a wholly submitted emission is answered on.
trait EmissionAnswerReading {
    /// The outcome the translator answered with, or how it went unobserved:
    /// the wait for its first byte has no time, the frame once begun is read
    /// within `frame_deadline` and Signal's largest frame.
    fn answer<Outcome>(self, frame_deadline: Duration) -> Result<Outcome, Unobserved>
    where
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>;
}

impl EmissionAnswerReading for UnixStream {
    fn answer<Outcome>(self, frame_deadline: Duration) -> Result<Outcome, Unobserved>
    where
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>,
    {
        let Ok(Some(body)) = UnixStream::read_lane_frame_after_idle(
            self,
            frame_deadline,
            signal::MAXIMUM_SIGNAL_BYTES,
        ) else {
            return Err(Unobserved::Unanswered);
        };
        match (body.lane, body.kind) {
            (Lane::EmissionSignal, Kind::Answered) => Signal::<Outcome>::from(body.payload)
                .restore()
                .map_err(|_| Unobserved::Unanswered),
            (Lane::EmissionSignal, Kind::Failed) => Err(Signal::<Rejection>::from(body.payload)
                .restore()
                .map_or(Unobserved::Unanswered, Unobserved::Rejected)),
            _ => Err(Unobserved::Unanswered),
        }
    }
}
