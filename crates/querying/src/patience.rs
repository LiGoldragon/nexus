//! How long the querying side waits on the Nexus. Hand-written, apart from
//! the querying namespace generated from `ethos/querying.ethos`, which names
//! `Patience` from here.

use std::time::{Duration, Instant};

use nexus_exchange::ExchangeError;
use signal::FrameError;

use crate::Remaining;

/// How long the querying side waits on the Nexus.
#[derive(Clone, Copy, Debug)]
pub enum Patience {
    /// Each frame written within the bound; each frame read waits without a
    /// bound for its first byte and then has the bound for the rest.
    Progress(Duration),
    /// Every frame written and read within one absolute deadline.
    Until(Instant),
}

/// The time a patience leaves for the next frame.
impl Remaining for Patience {
    fn remaining(&self) -> Result<Duration, ExchangeError> {
        match self {
            Self::Progress(bound) => Ok(*bound),
            Self::Until(deadline) => deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or_else(|| {
                    ExchangeError::Frame(FrameError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "exchange deadline elapsed",
                    )))
                }),
        }
    }
}
