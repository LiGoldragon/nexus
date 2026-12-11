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
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Closing {
    Finished,
    Withdrawn,
    Abandoned,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Continuation {
    Going,
    Ended,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct InstanceId(pub alloc::string::String);
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct NexusBootstrap {
    pub place: shared_translator::Place,
    pub admission: nexus_exchange::Admission,
    pub peer_identity: shared_translator::PeerIdentity,
    pub instance_id: InstanceId,
}
#[rustfmt::skip]
pub trait TransportBounded {
    fn transport_timeout(&self) -> std::time::Duration;
    fn frame_capacity(&self) -> signal::FrameCapacity;
}
#[rustfmt::skip]
pub trait BootstrapReading: Sized {
    fn read_bootstrap<N: std::io::Read>(
        input: N,
    ) -> core::result::Result<Self, nexus_exchange::ExchangeError>
    where
        Self: Sized;
}
