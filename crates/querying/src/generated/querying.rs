#![allow(
    dead_code,
    non_camel_case_types,
    non_snake_case,
    clippy::type_complexity
)]
#[rustfmt::skip]
pub trait Remaining {
    fn remaining(
        &self,
    ) -> std::result::Result<std::time::Duration, nexus_exchange::ExchangeError>;
}
