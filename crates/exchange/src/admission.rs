//! Convert the admission in the bootstrap frame to the Unix admission used
//! by both processes of the pair.

use crate::{Admission, UnixAdmission};

impl TryFrom<&Admission> for UnixAdmission {
    type Error = &'static str;

    fn try_from(value: &Admission) -> Result<Self, Self::Error> {
        use std::time::Duration;

        let deadline = u64::try_from(value.frame_deadline.0)
            .map_err(|_| "frame deadline must be positive and representable")?;
        let retry_delay = u64::try_from(value.retry_delay.0)
            .map_err(|_| "retry delay must be positive and representable")?;
        Self::new(
            Duration::from_millis(deadline),
            Duration::from_millis(retry_delay),
        )
    }
}
