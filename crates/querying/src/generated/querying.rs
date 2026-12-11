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
