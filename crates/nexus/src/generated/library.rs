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
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct Applied {}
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
#[rustfmt::skip]
pub trait Relocated {
    fn origin(&self) -> alloc::string::String;
    fn destination(&self) -> alloc::string::String;
    fn admits<
        N: std::convert::AsRef<core::primitive::str>,
        O: std::convert::AsRef<core::primitive::str>,
    >(&self, input_0: N, input_1: O) -> bool;
}
#[rustfmt::skip]
pub trait Configurable<A: std::clone::Clone> {
    fn from_default(input: A) -> Self
    where
        Self: Sized;
    fn desired_configuration(&self) -> A;
    fn meta_configure_occurred(&self) -> bool;
    fn ordinary_configure_if_unset(
        &mut self,
        input: A,
    ) -> core::result::Result<
        Applied,
        crate::configuration::ConfigurationTransitionError,
    >;
    fn meta_configure(&mut self, input: A);
    fn meta_reverse(&mut self);
}
#[rustfmt::skip]
pub trait Identifying: Sized {
    fn of<N: std::convert::AsRef<std::path::Path>>(input: N) -> Self
    where
        Self: Sized;
    fn path(&self) -> alloc::string::String;
    fn device(&self) -> core::primitive::u64;
    fn inode(&self) -> core::primitive::u64;
    fn is_named(&self) -> bool;
    fn is_same_file<N: std::borrow::Borrow<Self>>(&self, input: N) -> bool
    where
        Self: Sized;
}
#[rustfmt::skip]
pub trait Situated {
    fn store(&self) -> crate::situation::StoreIdentity;
    fn bound_socket_vector(&self) -> alloc::vec::Vec<alloc::string::String>;
    fn process_id(&self) -> i64;
    fn boot_identity(&self) -> alloc::string::String;
    fn host_identity(&self) -> alloc::string::String;
    fn bearing<N: std::borrow::Borrow<crate::situation::StoreIdentity>>(
        &self,
        input: N,
    ) -> crate::situation::Bearing;
}
#[rustfmt::skip]
pub trait Situating: Sized {
    fn situated<N: std::convert::Into<crate::situation::StoreIdentity>>(
        input_0: N,
        input_1: alloc::vec::Vec<alloc::string::String>,
    ) -> Self
    where
        Self: Sized;
}
#[rustfmt::skip]
pub trait ReadsKernelIdentity {
    fn read_kernel_identity<N: std::convert::AsRef<std::path::Path>>(
        input: N,
    ) -> alloc::string::String;
}
#[rustfmt::skip]
impl ::signal::Contracted for Capacity {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-2329649327531975098i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Reached {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(871215378035300938i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for CapacityRefusal {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(7570581448767274207i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Rejection {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(2193387504629122470i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Unobserved {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-5254027738176316670i64),
        &[<Rejection as ::signal::Contracted>::CONTRACT_DIGEST],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Applied {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(6591308129863247113i64),
        &[],
    );
}
