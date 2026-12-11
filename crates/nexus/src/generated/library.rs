#![allow(
    dead_code,
    non_camel_case_types,
    non_snake_case,
    unused_extern_crates,
    clippy::type_complexity
)]
#[rustfmt::skip]
extern crate alloc;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct Capacity(pub i64);
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct Reached(pub i64);
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum CapacityRefusal {
    Zero,
    Negative,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Rejection {
    Unadmitted,
    Undecodable,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Unobserved {
    Unsubmitted,
    Rejected(Rejection),
    Unanswered,
}
#[rustfmt::skip]
pub trait Subscribable {
    type State;
    type Change;
    fn state(&self) -> Self::State;
}
#[rustfmt::skip]
pub trait Publishing {
    type State;
    type Change;
    fn create(
        input_0: Self::State,
        input_1: Capacity,
    ) -> core::result::Result<Self, CapacityRefusal>
    where
        Self: Sized;
    fn publish(&self, input: Self::Change) -> Reached;
    fn resize(
        &mut self,
        input: Capacity,
    ) -> core::result::Result<Reached, CapacityRefusal>;
    fn open(&self) -> signal::Stream<Self::State, Self::Change>;
}
#[rustfmt::skip]
pub trait Relocating: Sized {
    fn declared(input_0: alloc::string::String, input_1: alloc::string::String) -> Self
    where
        Self: Sized;
}
