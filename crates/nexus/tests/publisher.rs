//! Matrix construction is the only public publisher construction path.

use std::io;

use std::num::NonZeroUsize;

use nexus::{
    Capacity, CapacityRefusal, CommitQueueCapacity, MailboxCapacity, MatrixStart, Memorizable,
    PullCount,
};
use signal::Following;

#[derive(Clone)]
struct Record;

impl Following for Record {
    type Change = Self;

    fn after(_: Self, change: Self::Change) -> Self {
        change
    }
}

impl Memorizable for Record {
    type Backend = ();
    type Refusal = io::Error;

    fn load(_: &mut Self::Backend) -> Result<Self, Self::Refusal> {
        Ok(Self)
    }
    fn commit(_: &mut Self::Backend, _: &Self::Change) -> Result<Self, Self::Refusal> {
        Ok(Self)
    }
    fn committed_change(record: Self) -> Self::Change {
        record
    }
}

#[test]
fn matrix_start_checks_the_single_publisher_capacity_rule() {
    assert!(matches!(
        MatrixStart::<Record>::new(
            (),
            Capacity(0),
            PullCount::ONE,
            CommitQueueCapacity::new(NonZeroUsize::MIN),
            MailboxCapacity::new(NonZeroUsize::MIN),
        ),
        Err(CapacityRefusal::Zero)
    ));
    assert!(matches!(
        MatrixStart::<Record>::new(
            (),
            Capacity(-1),
            PullCount::ONE,
            CommitQueueCapacity::new(NonZeroUsize::MIN),
            MailboxCapacity::new(NonZeroUsize::MIN),
        ),
        Err(CapacityRefusal::Negative)
    ));
    assert!(
        MatrixStart::<Record>::new(
            (),
            Capacity(1),
            PullCount::ONE,
            CommitQueueCapacity::new(NonZeroUsize::MIN),
            MailboxCapacity::new(NonZeroUsize::MIN),
        )
        .is_ok()
    );
}
