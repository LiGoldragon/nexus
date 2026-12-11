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
pub trait Remaining {
    fn remaining(
        &self,
    ) -> core::result::Result<std::time::Duration, nexus_exchange::ExchangeError>;
}
#[rustfmt::skip]
pub trait Querying: Sized {
    type Query;
    type Response;
    fn greeted<
        N: std::convert::Into<std::os::unix::net::UnixStream>,
        O: std::convert::Into<crate::patience::Patience>,
        P: std::convert::Into<signal::FrameCapacity>,
    >(
        input_0: N,
        input_1: O,
        input_2: P,
    ) -> core::result::Result<Self, nexus_exchange::ExchangeError>
    where
        Self: Sized;
    fn open(
        &mut self,
        input: Self::Query,
    ) -> core::result::Result<nexus_exchange::Opened, nexus_exchange::ExchangeError>;
    fn delivery(
        &mut self,
    ) -> core::result::Result<
        core::option::Option<signal::Delivery<Self::Response>>,
        nexus_exchange::ExchangeError,
    >;
}
#[rustfmt::skip]
pub const DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
    ::signal::ContractDigest(-4819851398240846098i64),
    &[::nexus_exchange::DIGEST, ::signal::DIGEST],
);
