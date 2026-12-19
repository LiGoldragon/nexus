//! Universal ontology and lifecycle types for Nexus components.
//!
//! Component repositories own their domain configuration and effects. This
//! crate owns the standard state and transitions shared by every Nexus.
//!
//! The kinds declared in `ethos/library.ethos` are generated into
//! `src/generated/library.rs` by ethos-zero; the build script refuses a
//! committed generation that differs from what the source generates.

#![forbid(unsafe_code)]

mod configuration;
#[rustfmt::skip]
#[path = "generated/library.rs"]
mod generated;
mod meta;
mod publisher;
mod relocation;
mod situation;

pub use configuration::{ConfigurationState, ConfigurationTransitionError};
pub use generated::{
    Acknowledged, Applied, Configurable, Listening, Publishing, Reached, Rejection, Relocated,
    Relocating, Subscribable, Superseding, Unobserved,
};
pub use meta::{MetaQuery, MetaResponse};
pub use publisher::Publisher;
pub use relocation::Relocation;
pub use situation::{Bearing, Identifying, Situated, Situating, Situation, StoreIdentity};
