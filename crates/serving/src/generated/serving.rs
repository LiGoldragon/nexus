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
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct InstanceId(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for InstanceId {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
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
#[rustfmt::skip]
impl ::signal::Contracted for Closing {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(3591160769937889i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Continuation {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(6829500562051214477i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for InstanceId {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-3899524225767675697i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for NexusBootstrap {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(4634836098642159037i64),
        &[
            <::shared_translator::Place as ::signal::Contracted>::CONTRACT_DIGEST,
            <::nexus_exchange::Admission as ::signal::Contracted>::CONTRACT_DIGEST,
            <::shared_translator::PeerIdentity as ::signal::Contracted>::CONTRACT_DIGEST,
            <InstanceId as ::signal::Contracted>::CONTRACT_DIGEST,
        ],
    );
}
