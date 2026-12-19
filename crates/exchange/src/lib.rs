//! The exchange layer both sides of a Nexus socket speak.
//!
//! Every Nexus serves an ordinary and a meta socket on `signal`'s exchange
//! layer, and its translator speaks to it and to its clients in lane frames.
//! What both sides share is here: the socket names a Nexus's name gives and
//! their paths in a place, the Memory file and the Matrix file its name gives in its
//! place's state directory, the public socket of a peer Nexus in the same
//! place, the bootstrap admission its pair launcher hands
//! both processes, the frame helpers of the exchange layer (with optional
//! asynchronous framing) and the lane framing.
//!
//! The kinds declared in `ethos/exchange.ethos` are generated into
//! `src/generated/exchange.rs` by ethos-zero; the flake's check refuses a
//! committed generation that differs from what the source generates.

#![forbid(unsafe_code)]

mod admission;
#[cfg(feature = "asynchronous")]
mod asynchronous;
mod exchange;
#[rustfmt::skip]
#[path = "generated/exchange.rs"]
mod generated;
pub mod lane;
mod matrix;
mod memory;
mod naming;
mod paths;

#[cfg(feature = "asynchronous")]
pub use asynchronous::{AsyncFrameReading, AsyncValueWriting};
pub use exchange::{
    EndingFrameReading, ExchangeError, IdleFrameReading, RetryingAccept, ValueRestoring,
    ValueWriting,
};
pub use generated::{
    Admission, ComponentName, ComponentTitle, FrameDeadline, Kind, Lane, MatrixFile, MatrixNaming,
    MemoryFile, MemoryNaming, MetaNexusSocket, MetaTranslatorSocket, Named, Opened, PeerPlacing,
    PublicNexusSocket, PublicTranslatorSocket, RetryDelay, SocketNames, SocketNaming, Unasked,
};
pub use matrix::{MatrixKeeper, MatrixPlacing};
pub use memory::MemoryPlacing;
pub use paths::SocketPaths;
pub use shared_translator::unix::{Admission as UnixAdmission, AdmissionAccess, DeadlineStream};
