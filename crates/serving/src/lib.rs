//! The serving every Nexus daemon shares.
//!
//! A Nexus makes its place's runtime directory, with its parents if absent,
//! and sets its mode to [`RUNTIME_DIRECTORY_MODE`], its user's alone, at each
//! start, before it binds; every socket of the Nexus is in it. It binds both
//! its meta and public sockets at startup, named after it in that directory,
//! without waiting for a Configure. Every exchange is one connection, dialed by
//! the side that begins it: both sockets serve each connection on the
//! runtime, its one exchange on a task of its own, answered once or with a
//! subscription's frames until its stream ends, and every exchange ends with
//! `Delivery::End`, the connection with it. A Nexus keeps nobody out: the
//! host's file modes and users are its security, and neither socket refuses a
//! caller. Both sockets read a frame once begun within the bootstrap
//! admission's frame deadline, and every frame is bounded by Signal's own
//! largest; a Subscribe of the configuration on meta stays open and carries
//! each change the Nexus makes. Its public socket serves every connection under
//! the authority [`PeerAdmitting::peer`] gives the connection's own kernel
//! credentials: the Nexus matches them to a peer it keeps from meta, or
//! serves the caller as its own user. The Nexus sends each external effect to
//! its translator on the emission lane, gated by the translator's lasting
//! Listening exchange on meta. Each Acknowledged starts the Nexus's startup
//! effects. The emission ends in its own
//! outcome or [`Unobserved`]: unsubmitted, rejected by the translator before
//! the call, or unanswered. A Nexus waits for an outcome with no time of its
//! own; the call's time is inside its emission. A Nexus starts from the one
//! [`Bootstrap`] frame its pair launcher writes: its place and its admission.
//! The Nexus reads it with [`Bootstrapped::read`] and restores its typed
//! Matrix with [`Bootstrapped::read_matrix`], discarding any abandoned staged
//! Matrix without reading it. Daemon startup obtains
//! [`Listeners`] only through [`MatrixStartup`]. The low-level
//! [`OwnedListener`] used by the translator cannot return that value.
//! Once both binds succeed,
//! [`MatrixStartup::bind_listeners`] writes one `BootstrapReply` on the
//! same connection, or reports why the reply could not be sent.
//! A present archive that does not restore prevents startup. Startup
//! policy for an absent archive is open; the reader currently returns
//! `NotFound`. A missing setting in a restored Matrix is answered by the
//! Nexus's own output to the input that needs it.
//!
//! What a Nexus writes is its own bodies: [`MetaAnswering`] answers a meta
//! query once or with a stream, [`PublicServing`] admits a public query and
//! answers it once or with a stream, and [`PeerAdmitting`] names the authority
//! of each caller. The kinds declared in `ethos/serving.ethos` are generated
//! into `src/generated/serving.rs` by ethos-zero; the flake's check refuses a
//! committed generation that differs from what the source generates.

#![forbid(unsafe_code)]

mod async_connection;
mod bootstrap;
mod closing;
mod emission;
mod exchange;
#[rustfmt::skip]
#[path = "generated/serving.rs"]
mod generated;
mod listener;
mod listeners;
mod meta;
mod public;
mod reach;
mod startup;

pub use async_connection::AsyncServingConnection;
pub use bootstrap::{
    BootstrapMember, BootstrapReplyRestoring, BootstrapSending, Bootstrapped,
    TranslatorBootstrapValue,
};
pub use closing::{Closable, SubscriptionClosing};
pub use emission::{EmissionLane, Emitting};
pub use generated::{
    Bootstrap, Closing, Continuation, DepthLimit, NodeLimit, TextLimits, TranslatorBootstrap,
};
pub use listener::{OwnedListener, SocketBinding};
pub use listeners::{AcceptedMeta, AcceptedPublic, Listeners, Listening, PeerAdmitting};
pub use meta::{MetaAnswering, MetaConnection, MetaServing};
pub use nexus::{MetaQuery, MetaResponse, Rejection, Unobserved};
pub use nexus_exchange::{AsyncFrameReading, AsyncValueWriting, SocketPaths};
pub use public::{ConnectionServing, PublicConnection, PublicServing, Reply};
pub use reach::{RUNTIME_DIRECTORY_MODE, RuntimeDirectory};
pub use startup::{ListeningNexus, MatrixReadRefusal, MatrixStartup};
