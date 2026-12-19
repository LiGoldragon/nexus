//! The meta socket: the library's readiness exchange and the Nexus's own
//! meta exchanges, under one wire contract.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use nexus::{Acknowledged, MetaQuery, MetaResponse};
use nexus_exchange::{Named, UnixAdmission};
use signal::{Contracted, Delivery, Dispatch, Restorable, Signal, Signalizable};

use crate::emission::EmissionLane;
use crate::exchange::ExchangeConnection;
use crate::listeners::AcceptedMeta;
use crate::public::Reply;

/// The bodies a Nexus writes for its own meta Signal. Readiness is answered
/// by the library and is not part of either type.
pub trait MetaAnswering: Send + Sync + 'static {
    type Component: Named;
    type Query: Contracted + Send + 'static;
    type Response: Contracted + Send + 'static;
    type State: Send + 'static;
    type Change: Send + 'static;

    /// Answers one meta query, once or with a stream that carries each
    /// change to the configuration. It runs on the blocking pool.
    fn answer(&self, query: Self::Query) -> Reply<Self::Response, Self::State, Self::Change>;

    fn subscribed(frame: signal::Frame<Self::State, Self::Change>) -> Self::Response;
}

/// One accepted connection to the meta socket.
pub struct MetaConnection<Answering>(PhantomData<fn() -> Answering>);

mod sealed {
    pub trait Sealed {}

    impl<Answering> Sealed for super::MetaConnection<Answering> {}
}

pub trait MetaServing: sealed::Sealed {
    type Answering: MetaAnswering;

    fn serve(
        accepted: AcceptedMeta,
        answering: Arc<Self::Answering>,
        admission: UnixAdmission,
        emissions: Arc<EmissionLane>,
    ) -> impl Future<Output = ()> + Send + 'static;
}

type WireQuery<Answering> =
    MetaQuery<<Answering as MetaAnswering>::Query, <Answering as MetaAnswering>::Response>;
type WireResponse<Answering> = MetaResponse<<Answering as MetaAnswering>::Response>;

impl<Answering> MetaServing for MetaConnection<Answering>
where
    Answering: MetaAnswering,
    Dispatch<WireQuery<Answering>>: rkyv::Archive,
    Signal<Dispatch<WireQuery<Answering>>>: Restorable<Dispatch<WireQuery<Answering>>>,
    Delivery<WireResponse<Answering>>: Signalizable,
{
    type Answering = Answering;

    async fn serve(
        accepted: AcceptedMeta,
        answering: Arc<Answering>,
        admission: UnixAdmission,
        emissions: Arc<EmissionLane>,
    ) {
        ExchangeConnection::<WireQuery<Answering>, WireResponse<Answering>>::serve(
            accepted.into_stream(),
            admission,
            Answering::Component::title().0,
            move |connection, query| async move {
                match query {
                    MetaQuery::Listening(_, _) => {
                        let mut ended = connection.ended();
                        if connection
                            .deliver(Delivery::Answer(MetaResponse::Acknowledged(
                                Acknowledged {},
                            )))
                            .await
                            .is_ok()
                        {
                            emissions.acknowledged(ended.clone());
                            let _ = ended.wait_for(|ended| *ended).await;
                        }
                    }
                    MetaQuery::Input(input) => {
                        match tokio::task::spawn_blocking(move || answering.answer(input)).await {
                            Ok(Reply::Once(output)) => {
                                connection.answer(MetaResponse::Output(output)).await;
                            }
                            Ok(Reply::Subscribed(stream)) => {
                                connection
                                    .follow(stream, |frame| {
                                        MetaResponse::Output(Answering::subscribed(frame))
                                    })
                                    .await;
                            }
                            Err(error) => eprintln!(
                                "{} meta attempt failed: {error}",
                                Answering::Component::title().0
                            ),
                        }
                    }
                }
            },
        )
        .await;
    }
}
