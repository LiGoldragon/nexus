//! The meta socket's connections, served on the runtime as the public
//! socket's are.
//!
//! A meta connection is a public connection that admits every peer and
//! whose frame deadline is the bootstrap admission's: its one
//! exchange on a task of its own, answered once or with every frame of a
//! stream, and ended with `Delivery::End`. The bodies and the serving are hand-written:
//! [`MetaAnswering::answer`] yields [`Reply`], generic over the Nexus's own
//! types, which Ethos cannot name.

use std::future::Future;
use std::marker::PhantomData;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use nexus_exchange::{Named, UnixAdmission};
use shared_translator::Caller;
use signal::{Delivery, Dispatch, Greeting, Restorable, Signal, Signalizable};

use nexus::{Acknowledged, Acknowledging, ListeningQuery};

use crate::closing::SubscriptionClosing;
use crate::emission::EmissionLane;
use crate::listeners::AcceptedPublic;
use crate::public::{ConnectionServing, PublicConnection, PublicServing, Reply};

/// The bodies a Nexus writes for its meta socket.
pub trait MetaAnswering: Send + Sync + 'static {
    type Component: Named;
    /// The query of every meta exchange, the call its contract declares.
    type Query: Greeting + ListeningQuery + Send + 'static;
    /// The response every answer on a meta exchange carries.
    type Response: Acknowledging + Send + 'static;
    /// The state a meta subscription opens with: the configuration, as a
    /// Nexus answers a Subscribe of it.
    type State: Send + 'static;
    /// One change to that state.
    type Change: Send + 'static;

    /// Answers one meta query, once or with a stream that carries each
    /// change to the configuration until it finishes. It runs on the
    /// runtime's blocking pool, so a slow Configure holds no other exchange
    /// back.
    fn answer(&self, query: Self::Query) -> Reply<Self::Response, Self::State, Self::Change>;

    /// The response that carries one frame of a meta subscription's stream.
    fn subscribed(frame: signal::Frame<Self::State, Self::Change>) -> Self::Response;
}

/// One accepted meta connection, from any peer.
pub struct MetaConnection<Answering> {
    answering: PhantomData<fn() -> Answering>,
}

pub trait MetaServing {
    type Answering: MetaAnswering;

    /// Serves an accepted meta connection until its exchange ends, the
    /// peer closes it or breaks the protocol, each frame once begun within
    /// the admission's deadline and Signal's largest frame; after the greeting the connection
    /// may be quiet before its query for as long as the peer likes, and
    /// a subscription on it goes on answering until its stream finishes.
    fn serve(
        stream: UnixStream,
        answering: Arc<Self::Answering>,
        admission: UnixAdmission,
        emissions: Arc<EmissionLane>,
    ) -> impl Future<Output = ()> + Send + 'static;
}

impl<Answering> MetaServing for MetaConnection<Answering>
where
    Answering: MetaAnswering,
    Dispatch<Answering::Query>: rkyv::Archive,
    Signal<Dispatch<Answering::Query>>: Restorable<Dispatch<Answering::Query>>,
    Delivery<Answering::Response>: Signalizable,
{
    type Answering = Answering;

    fn serve(
        stream: UnixStream,
        answering: Arc<Answering>,
        admission: UnixAdmission,
        emissions: Arc<EmissionLane>,
    ) -> impl Future<Output = ()> + Send + 'static {
        PublicConnection::<MetaSide<Answering>>::serve(
            AcceptedPublic {
                stream,
                authority: (),
                caller: None,
            },
            MetaSide {
                answering,
                emissions,
            },
            admission,
        )
    }
}

/// A Nexus's meta bodies as the connection serving reads them: every peer
/// is admitted for every exchange, and every subscription is carried until
/// its stream finishes or the peer abandons it.
struct MetaSide<Answering> {
    answering: Arc<Answering>,
    emissions: Arc<EmissionLane>,
}

impl<Answering> Clone for MetaSide<Answering> {
    fn clone(&self) -> Self {
        Self {
            answering: Arc::clone(&self.answering),
            emissions: Arc::clone(&self.emissions),
        }
    }
}

impl<Answering: MetaAnswering> PublicServing for MetaSide<Answering> {
    type Component = Answering::Component;
    type Query = Answering::Query;
    type Response = Answering::Response;
    type Output = Answering::Response;
    type State = Answering::State;
    type Change = Answering::Change;
    type Configuration = ();
    type Authority = ();
    type Grant = ();
    type Input = Answering::Query;

    fn configuration(&self) -> Arc<()> {
        Arc::new(())
    }

    fn admitted(
        &self,
        _authority: &(),
        _caller: Option<&Caller>,
        query: Self::Query,
    ) -> ((), Self::Query) {
        ((), query)
    }

    fn answer(
        &self,
        _grant: (),
        input: Self::Query,
        _configuration: Arc<()>,
    ) -> Reply<Self::Response, Self::State, Self::Change> {
        if input.is_listening() {
            Reply::Listening(
                Acknowledging::acknowledged(Acknowledged {}),
                Arc::clone(&self.emissions),
            )
        } else {
            self.answering.answer(input)
        }
    }

    fn carried(&self, _grant: &(), _closing: &Arc<SubscriptionClosing>) {}

    fn answered(output: Self::Response) -> Self::Response {
        output
    }

    fn subscribed(frame: signal::Frame<Self::State, Self::Change>) -> Self::Response {
        Answering::subscribed(frame)
    }
}
