//! The generated family fixture will exercise Matrix's domain Change/Read
//! messages. Until that pinned generation arrives, retain the public Matrix
//! construction contract: there is no standalone Publisher ownership path.

use std::io;

use nexus::{Capacity, CapacityRefusal, MatrixStart, Memorizable};

#[derive(Clone)]
struct Record;

impl Memorizable for Record {
    type Change = ();
    type Backend = ();
    type Refusal = io::Error;

    fn load(_: &mut Self::Backend) -> Result<Self, Self::Refusal> {
        Ok(Self)
    }

    fn commit(_: &mut Self::Backend, _: &Self::Change) -> Result<Self, Self::Refusal> {
        Ok(Self)
    }
}

#[test]
fn matrix_start_checks_the_single_publisher_capacity_rule() {
    assert!(matches!(
        MatrixStart::<Record>::new((), Capacity(0)),
        Err(CapacityRefusal::Zero)
    ));
    assert!(matches!(
        MatrixStart::<Record>::new((), Capacity(-1)),
        Err(CapacityRefusal::Negative)
    ));
    assert!(MatrixStart::<Record>::new((), Capacity(1)).is_ok());
}
