//! The frame a Nexus is started with.

use std::io::Read;

use nexus_exchange::{ExchangeError, ValueRestoring};
use signal::{FrameCapacity, FrameReading};

pub use crate::generated::BootstrapReading;
use crate::generated::NexusBootstrap;

/// The one bootstrap frame the pair launcher writes is read within Signal's
/// largest frame.
impl BootstrapReading for NexusBootstrap {
    fn read_bootstrap<Input: Read>(mut input: Input) -> Result<Self, ExchangeError> {
        input
            .read_frame(FrameCapacity::from(signal::MAXIMUM_SIGNAL_BYTES))?
            .restored()
    }
}
