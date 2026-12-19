//! The async wire exchange, independent of any Nexus's actor or answer traits.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::pin;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use nexus_exchange::{
    AsyncFrameReading, AsyncValueWriting, ExchangeError, Unasked, ValueRestoring,
};
use signal::{
    Conclusion, Contracted, Delivery, Dispatch, ExchangeFault, FrameBody, FrameCapacity,
    FrameError, HandshakeReceipt, Restorable, Signal, Signalizable,
};
use tokio::io::{AsyncRead, AsyncWrite};

/// An async connection whose peer greeted it with its query contract.
/// Pass a borrowed stream to keep its accept-time owner and permit alive;
/// after an exchange, refusal or cancellation, drop the stream.
pub struct AsyncServingConnection<Query, Response, Socket> {
    socket: Socket,
    deadline: Duration,
    capacity: FrameCapacity,
    contract: PhantomData<fn(Query) -> Response>,
}

impl<Query, Response, Socket> AsyncServingConnection<Query, Response, Socket>
where
    Query: Contracted,
    Dispatch<Query>: rkyv::Archive,
    Signal<Dispatch<Query>>: Restorable<Dispatch<Query>>,
    Delivery<Response>: Signalizable,
    Socket: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Reads and answers the greeting. A mismatch gets the typed refusal
    /// and never yields a connection from which a query can be delivered.
    pub async fn greeted(
        mut socket: Socket,
        deadline: Duration,
        capacity: FrameCapacity,
    ) -> Result<Self, ExchangeError> {
        let incoming = dispatched(socket.read_frame_within_async(deadline, capacity).await);
        let greeting = match incoming {
            Ok(Some(Dispatch::Greet(greeting))) => greeting,
            Ok(Some(Dispatch::Query(_))) => {
                return Err(faulted::<Response>(
                    &mut socket,
                    ExchangeFault::GreetingExpected,
                    deadline,
                    capacity,
                )
                .await);
            }
            Ok(None) => return Err(ExchangeError::Unexpected(Unasked::ClosedBeforeGreeting)),
            Err(fault) => {
                return Err(faulted::<Response>(&mut socket, fault, deadline, capacity).await);
            }
        };
        let receipt = Query::receipt(&greeting);
        socket
            .write_value_async(
                &Delivery::<Response>::Greeted(receipt.clone()),
                deadline,
                capacity,
            )
            .await?;
        if !matches!(receipt, HandshakeReceipt::Greeted(_)) {
            return Err(ExchangeError::GreetingRefused(receipt));
        }
        Ok(Self {
            socket,
            deadline,
            capacity,
            contract: PhantomData,
        })
    }

    /// Reads the one query, awaits the handler, and delivers its response
    /// stream. Completion writes End; a peer that closes drops the handler
    /// or stream. No answering task or blocking job outlives the exchange.
    pub async fn exchange<Answering, Answers>(
        mut self,
        answering: impl FnOnce(Query) -> Answering,
    ) -> Result<(), ExchangeError>
    where
        Answering: Future<Output = Answers>,
        Answers: Stream<Item = Response>,
    {
        let deadline = self.deadline;
        let capacity = self.capacity;
        let incoming = self
            .socket
            .read_frame_after_idle_async(deadline, capacity)
            .await;
        let query = match query_from_dispatch(dispatched(incoming)) {
            Ok(Some(query)) => query,
            Ok(None) => return Ok(()),
            Err(fault) => {
                return Err(faulted::<Response>(&mut self.socket, fault, deadline, capacity).await);
            }
        };

        let (mut reading, mut writing) = tokio::io::split(self.socket);
        let mut peer = pin!(reading.read_frame_after_idle_async(deadline, capacity));
        let answers = tokio::select! {
            biased;
            read = &mut peer => return Self::peer_finished(read, &mut writing, deadline, capacity).await,
            answers = answering(query) => answers,
        };
        let mut answers = pin!(answers);
        loop {
            let next = tokio::select! {
                biased;
                read = &mut peer => return Self::peer_finished(read, &mut writing, deadline, capacity).await,
                next = answers.next() => next,
            };
            let Some(answer) = next else {
                return writing
                    .write_value_async(
                        &Delivery::<Response>::End(Conclusion::Completed),
                        deadline,
                        capacity,
                    )
                    .await;
            };
            // Finish a frame once its write begins. The peer read is kept
            // in place across writes, not canceled and restarted mid-frame.
            writing
                .write_value_async(&Delivery::Answer(answer), deadline, capacity)
                .await?;
        }
    }

    async fn peer_finished(
        read: Result<Option<FrameBody>, FrameError>,
        writing: &mut impl AsyncValueWriting,
        deadline: Duration,
        capacity: FrameCapacity,
    ) -> Result<(), ExchangeError> {
        match fault_after_query(dispatched::<Query>(read)) {
            Some(fault) => Err(faulted::<Response>(writing, fault, deadline, capacity).await),
            None => Ok(()),
        }
    }

    /// Internal adapter for the pre-existing synchronous answer traits.
    pub(crate) fn into_socket(self) -> Socket {
        self.socket
    }
}

async fn faulted<Response>(
    socket: &mut impl AsyncValueWriting,
    fault: ExchangeFault,
    deadline: Duration,
    capacity: FrameCapacity,
) -> ExchangeError
where
    Delivery<Response>: Signalizable,
{
    let written = socket
        .write_value_async(
            &Delivery::<Response>::End(Conclusion::Faulted(fault.clone())),
            deadline,
            capacity,
        )
        .await;
    match written {
        Ok(()) => ExchangeError::Fault(fault),
        Err(error) => error,
    }
}

pub(crate) fn dispatched<Query>(
    read: Result<Option<FrameBody>, FrameError>,
) -> Result<Option<Dispatch<Query>>, ExchangeFault>
where
    Dispatch<Query>: rkyv::Archive,
    Signal<Dispatch<Query>>: Restorable<Dispatch<Query>>,
{
    match read {
        Ok(Some(body)) => body
            .restored()
            .map(Some)
            .map_err(|_| ExchangeFault::UnreadableQuery),
        Ok(None) | Err(FrameError::Io(_)) => Ok(None),
        Err(FrameError::BodyTooLarge { .. }) => Err(ExchangeFault::UnreadableQuery),
    }
}

pub(crate) fn query_from_dispatch<Query>(
    incoming: Result<Option<Dispatch<Query>>, ExchangeFault>,
) -> Result<Option<Query>, ExchangeFault> {
    match incoming? {
        Some(Dispatch::Query(query)) => Ok(Some(query)),
        Some(Dispatch::Greet(_)) => Err(ExchangeFault::GreetingRepeated),
        None => Ok(None),
    }
}

pub(crate) fn fault_after_query<Query>(
    incoming: Result<Option<Dispatch<Query>>, ExchangeFault>,
) -> Option<ExchangeFault> {
    match query_from_dispatch(incoming) {
        Ok(None) => None,
        Ok(Some(_)) => Some(ExchangeFault::QueryRepeated),
        Err(fault) => Some(fault),
    }
}
