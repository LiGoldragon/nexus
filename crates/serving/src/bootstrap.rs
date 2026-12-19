//! The frame a Nexus is started with.

use std::io::Read;

use nexus_exchange::{ExchangeError, ValueRestoring};
use signal::{FrameCapacity, FrameReading};

use crate::generated::Bootstrap;
pub use crate::generated::BootstrapReading;

/// The one bootstrap frame the pair launcher writes is read within Signal's
/// largest frame.
impl BootstrapReading for Bootstrap {
    fn read_bootstrap<Input: Read>(mut input: Input) -> Result<Self, ExchangeError> {
        input
            .read_frame(FrameCapacity::from(signal::MAXIMUM_SIGNAL_BYTES))?
            .restored()
    }
}
