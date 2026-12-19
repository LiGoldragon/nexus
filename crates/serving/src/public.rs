//! The public socket's connections.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use nexus_exchange::{Named, UnixAdmission};
use shared_translator::Caller;
use signal::{Delivery, Dispatch, Greeting, Restorable, Signal, Signalizable};

use crate::closing::SubscriptionClosing;
use crate::exchange::ExchangeConnection;
use crate::listeners::AcceptedPublic;

/// How a public exchange is answered: once, or with every frame of a stream
/// until it finishes.
pub enum Reply<Output, State, Change> {
    Once(Output),
    Subscribed(signal::Stream<State, Change>),
}

/// The bodies a Nexus writes for its public socket.
pub trait PublicServing: Clone + Send + Sync + 'static {
    type Component: Named;
    /// The query of every exchange, the call its contract declares.
    type Query: Greeting + Send + 'static;
    /// The response every answer on an exchange carries.
    type Response: Send + 'static;
    /// What answering one query yields.
    type Output: Send + 'static;
    type State: Send + 'static;
    type Change: Send + 'static;
    /// The configuration the Nexus is serving under, read anew for each
    /// exchange.
    type Configuration: Send + Sync + 'static;
    /// What a connection was admitted as when it was accepted.
    type Authority: Send + Sync + 'static;
    /// Who an exchange is answered for.
    type Grant: Clone + Send + Sync + 'static;
    /// The query an admitted exchange answers.
    type Input: Send + 'static;

    /// The configuration as it stands for the next exchange.
    fn configuration(&self) -> Arc<Self::Configuration>;

    /// Prepares the exchange under the authority assigned at accept. The
    /// caller is unnamed if the kernel could not supply its credentials.
    fn admitted(
        &self,
        authority: &Self::Authority,
        caller: Option<&Caller>,
        query: Self::Query,
    ) -> (Self::Grant, Self::Input);

    /// Answers one admitted exchange. It runs on the runtime's blocking pool,
    /// so a slow attempt holds no other connection back.
    fn answer(
        &self,
        grant: Self::Grant,
        input: Self::Input,
        configuration: Arc<Self::Configuration>,
    ) -> Reply<Self::Output, Self::State, Self::Change>;

    /// Registers a subscription opened for `grant`, which the Nexus may close
    /// later.
    fn carried(&self, grant: &Self::Grant, closing: &Arc<SubscriptionClosing>);

    /// The response an answer carries.
    fn answered(output: Self::Output) -> Self::Response;

    /// The answer that carries one frame of a subscription's stream.
    fn subscribed(frame: signal::Frame<Self::State, Self::Change>) -> Self::Output;
}

/// One accepted public connection, under its accept-time authority.
pub struct PublicConnection<Nexus>(PhantomData<fn() -> Nexus>);

mod sealed {
    pub trait Sealed {}

    impl<Nexus> Sealed for super::PublicConnection<Nexus> {}
}

pub trait ConnectionServing: sealed::Sealed {
    type Nexus: PublicServing;

    /// Serves an accepted connection until its exchange ends, the peer closes
    /// it or breaks the protocol. The greeting must arrive within the
    /// admission's frame deadline; after it the connection may be quiet
    /// before its query for as long as the peer likes.
    fn serve(
        accepted: AcceptedPublic<<Self::Nexus as PublicServing>::Authority>,
        nexus: Self::Nexus,
        admission: UnixAdmission,
    ) -> impl Future<Output = ()> + Send + 'static;
}

impl<Nexus> ConnectionServing for PublicConnection<Nexus>
where
    Nexus: PublicServing,
    Dispatch<Nexus::Query>: rkyv::Archive,
    Signal<Dispatch<Nexus::Query>>: Restorable<Dispatch<Nexus::Query>>,
    Delivery<Nexus::Response>: Signalizable,
{
    type Nexus = Nexus;

    async fn serve(
        accepted: AcceptedPublic<Nexus::Authority>,
        nexus: Nexus,
        admission: UnixAdmission,
    ) {
        let (stream, authority, caller) = accepted.into_parts();
        ExchangeConnection::<Nexus::Query, Nexus::Response>::serve(
            stream,
            admission,
            Nexus::Component::title().0,
            move |connection, query| async move {
                let (grant, input) = nexus.admitted(&authority, caller.as_ref(), query);
                let configuration = nexus.configuration();
                let answering = nexus.clone();
                let attempting = grant.clone();
                let reply = tokio::task::spawn_blocking(move || {
                    answering.answer(attempting, input, configuration)
                })
                .await;
                match reply {
                    Ok(Reply::Once(output)) => connection.answer(Nexus::answered(output)).await,
                    Ok(Reply::Subscribed(stream)) => {
                        nexus.carried(&grant, connection.closing());
                        connection
                            .follow(stream, |frame| Nexus::answered(Nexus::subscribed(frame)))
                            .await;
                    }
                    Err(error) => eprintln!(
                        "{} public attempt failed: {error}",
                        Nexus::Component::title().0
                    ),
                }
            },
        )
        .await;
    }
}
