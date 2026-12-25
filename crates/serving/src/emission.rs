//! The emission lane: a Nexus sends one external effect to its translator as
//! a Signal value and reads the outcome back.

use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::time::Duration;

use nexus::{Rejection, Unobserved};
use nexus_exchange::DeadlineStream;
use nexus_exchange::lane::{Frame, IdleLaneReading, Kind, Lane, LaneWriting};
use signal::{ByteViewable, Restorable, Signal, Signalizable};

/// The translator's public socket, which the Nexus's emissions go to.
pub struct EmissionLane {
    translator_socket: PathBuf,
}

impl From<PathBuf> for EmissionLane {
    fn from(translator_socket: PathBuf) -> Self {
        Self { translator_socket }
    }
}

pub trait Emitting {
    /// Sends one emission and returns its outcome, or how it went
    /// unobserved: the request is written whole within `timeout`, the answer
    /// may be long in coming and is then read within `timeout`, each frame
    /// within `capacity`. [`Unobserved::Unsubmitted`]: no translator took the
    /// emission whole. [`Unobserved::Rejection`]: the translator refused it
    /// before the call. In both, nothing was done. [`Unobserved::Unanswered`]:
    /// the connection ended before an outcome was read, and the call may
    /// have been made.
    fn emit<Emission, Outcome>(
        &self,
        emission: &Emission,
        timeout: Duration,
        capacity: usize,
    ) -> Result<Outcome, Unobserved>
    where
        Emission: Signalizable,
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>;

    fn translator_socket(&self) -> &std::path::Path;
}

impl Emitting for EmissionLane {
    fn emit<Emission, Outcome>(
        &self,
        emission: &Emission,
        timeout: Duration,
        capacity: usize,
    ) -> Result<Outcome, Unobserved>
    where
        Emission: Signalizable,
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>,
    {
        self.submit(emission, timeout, capacity)?
            .answer(timeout, capacity)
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
        timeout: Duration,
        capacity: usize,
    ) -> Result<UnixStream, Unobserved> {
        let unsubmitted = |_| Unobserved::Unsubmitted;
        let stream = UnixStream::connect(&self.translator_socket).map_err(unsubmitted)?;
        let response_stream = stream.try_clone().map_err(unsubmitted)?;
        let mut output = DeadlineStream::new(stream, timeout).map_err(unsubmitted)?;
        let request = emission.signalize().map_err(|_| Unobserved::Unsubmitted)?;
        output
            .write_lane_frame_witness(
                &Frame {
                    lane: Lane::EmissionSignal,
                    kind: Kind::Request,
                    payload: request.bytes().to_vec(),
                },
                capacity,
            )
            .map_err(|_| Unobserved::Unsubmitted)?;
        Ok(response_stream)
    }
}

/// The connection a wholly submitted emission is answered on.
trait EmissionAnswerReading {
    /// The outcome the translator answered with, or how it went unobserved.
    fn answer<Outcome>(self, timeout: Duration, capacity: usize) -> Result<Outcome, Unobserved>
    where
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>;
}

impl EmissionAnswerReading for UnixStream {
    fn answer<Outcome>(self, timeout: Duration, capacity: usize) -> Result<Outcome, Unobserved>
    where
        Outcome: rkyv::Archive,
        Signal<Outcome>: Restorable<Outcome>,
    {
        let Ok(Some(body)) = UnixStream::read_lane_frame_after_idle(self, timeout, capacity) else {
            return Err(Unobserved::Unanswered);
        };
        match (body.lane, body.kind) {
            (Lane::EmissionSignal, Kind::Answered) => Signal::<Outcome>::from(body.payload)
                .restore()
                .map_err(|_| Unobserved::Unanswered),
            (Lane::EmissionSignal, Kind::Failed) => Err(Signal::<Rejection>::from(body.payload)
                .restore()
                .map_or(Unobserved::Unanswered, Unobserved::Rejection)),
            _ => Err(Unobserved::Unanswered),
        }
    }
}
