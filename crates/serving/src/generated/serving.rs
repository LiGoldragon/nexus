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
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct Bootstrap {
    pub place: shared_translator::Place,
    pub admission: nexus_exchange::Admission,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum BootstrapReply {
    NexusListening,
    TranslatorAcknowledged,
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
impl ::signal::Contracted for Bootstrap {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-4843096144725262444i64),
        &[
            <::shared_translator::Place as ::signal::Contracted>::CONTRACT_DIGEST,
            <::nexus_exchange::Admission as ::signal::Contracted>::CONTRACT_DIGEST,
        ],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for BootstrapReply {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-7330366405720301418i64),
        &[],
    );
}
