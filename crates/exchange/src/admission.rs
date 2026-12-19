//! The admission a pair launcher hands both processes of a Nexus, checked.

use crate::generated::Admission;

/// The bootstrap admission as the processes use it: the deadline a frame once
/// begun is read and written within, and how long a transient accept failure
/// waits before the next accept. The largest frame admitted is not in it: it
/// is Signal's own, `signal::MAXIMUM_SIGNAL_BYTES`, for every Nexus alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidAdmission {
    pub deadline: std::time::Duration,
    pub retry_delay: std::time::Duration,
}

impl TryFrom<&Admission> for ValidAdmission {
    type Error = &'static str;

    fn try_from(value: &Admission) -> Result<Self, Self::Error> {
        use shared_translator::unix::AdmissionAccess;
        let milliseconds = u64::try_from(value.frame_deadline.0)
            .ok()
            .filter(|value| *value > 0)
            .ok_or("frame deadline must be positive and representable")?;
        let deadline = std::time::Duration::from_millis(milliseconds);
        let retry_milliseconds = u64::try_from(value.retry_delay.0)
            .ok()
            .filter(|value| *value > 0)
            .ok_or("retry delay must be positive and representable")?;
        let retry_delay = std::time::Duration::from_millis(retry_milliseconds);
        // The translator's own admission still asks for a frame capacity;
        // Signal's maximum is handed to it, which is every frame's bound.
        let admission = shared_translator::unix::Admission::new(
            deadline,
            signal::MAXIMUM_SIGNAL_BYTES,
            retry_delay,
        )?;
        Ok(Self {
            deadline: admission.deadline(),
            retry_delay: admission.retry_delay(),
        })
    }
}
