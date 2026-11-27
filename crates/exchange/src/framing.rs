//! The one format ceiling for Exchange frames.

use crate::{FrameCapacityBytes, WireFraming};

/// The largest lane-frame body the fixed Exchange wire format carries.
///
/// This is a format ceiling, never an admission or operator policy.  The
/// generated association fixes its provider to [`FrameCapacityBytes`], and
/// that sole implementation follows Signal's shared frame format limit.
pub fn maximum_wire_frame_bytes() -> usize {
    usize::try_from(<FrameCapacityBytes as WireFraming>::MAXIMUM_FRAME_BYTES.0)
        .expect("Signal's frame bound fits usize")
}

impl WireFraming for FrameCapacityBytes {
    const MAXIMUM_FRAME_BYTES: Self = Self(signal::MAXIMUM_SIGNAL_BYTES as i64);
}

#[cfg(test)]
mod tests {
    use super::{FrameCapacityBytes, WireFraming, maximum_wire_frame_bytes};

    #[test]
    fn the_exchange_bound_is_the_shared_wire_format_bound() {
        assert_eq!(
            <FrameCapacityBytes as WireFraming>::MAXIMUM_FRAME_BYTES,
            FrameCapacityBytes(i64::try_from(signal::MAXIMUM_SIGNAL_BYTES).expect("fits i64")),
        );
        assert_eq!(maximum_wire_frame_bytes(), signal::MAXIMUM_SIGNAL_BYTES);
    }
}
