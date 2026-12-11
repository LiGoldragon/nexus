//! The serving every Nexus daemon shares.
//!
//! A Nexus binds its meta socket first and its public socket once it is
//! configured, both named after it in its place's runtime directory. Every
//! exchange is one connection, dialed by the side that begins it: both
//! sockets serve each connection on the runtime, its one exchange on a task
//! of its own, answered once or with a subscription's frames until its stream
//! ends, and every exchange ends with `Delivery::End`, the connection with
//! it. A Nexus keeps nobody out: the
//! host's file modes and users are its security, and neither socket refuses a
//! caller. Its meta socket is served within the bootstrap admission's bounds,
//! so a Subscribe of the configuration stays open and carries each change the
//! Nexus makes; its public
//! socket serves the paired translator under the translator's authority and
//! every other caller under the authority the Nexus gives it. The
//! Nexus sends each external effect to its translator on the emission lane,
//! and the emission ends in its own outcome or [`Unobserved`]: unsubmitted,
//! rejected by the translator before the call, or unanswered. A Nexus starts from the one [`NexusBootstrap`] frame
//! its pair launcher writes: its place, its admission, its paired
//! translator's identity and the identifier of this run.
//!
//! What a Nexus writes is its own bodies: [`MetaAnswering`] answers a meta
//! query once or with a stream, [`PublicServing`] admits a public query and answers it once or with
//! a stream, and [`PeerAdmitting`] names the authority of each caller
//! besides the translator. The kinds declared in `ethos/serving.ethos` are generated into
//! `src/generated/serving.rs` by ethos-zero; the flake's check refuses a
//! committed generation that differs from what the source generates.

#![forbid(unsafe_code)]

mod asynchronous;
mod bootstrap;
mod closing;
mod emission;
#[rustfmt::skip]
#[path = "generated/serving.rs"]
mod generated;
mod listener;
mod listeners;
mod meta;
mod paired;
mod public;

pub use asynchronous::{AsyncFrameReading, AsyncValueWriting};
pub use bootstrap::BootstrapReading;
pub use closing::{Closable, SubscriptionClosing};
pub use emission::{EmissionLane, Emitting};
pub use generated::{Closing, Continuation, InstanceId, NexusBootstrap, TransportBounded};
pub use listener::{OwnedListener, SocketBinding};
pub use listeners::{AcceptedPublic, Listeners, Listening, PeerAdmitting};
pub use meta::{MetaAnswering, MetaConnection, MetaServing};
pub use nexus::{Rejection, Unobserved};
pub use nexus_exchange::SocketPaths;
pub use paired::{PairedPeer, PeerMatching};
pub use public::{ConnectionServing, PublicConnection, PublicServing, Reply};

/// The digest of this crate's root, the path a contract imports as
/// `:nexus_serving:`. The root re-exports the types of two namespaces, its
/// own generated one and the Nexus library's `Rejection` and `Unobserved`,
/// so its digest composes the two: serving's, then the library's.
pub const DIGEST: signal::ContractDigest =
    signal::Handshake::composed(generated::DIGEST, &[nexus::DIGEST]);
