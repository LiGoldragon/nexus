use std::marker::PhantomData;
use std::time::Duration;

use nexus_exchange::{AsyncFrameReading, AsyncValueWriting, ExchangeError, ValueRestoring};
use signal::{Contracted, Delivery, Dispatch, FrameCapacity, Restorable, Signal, Signalizable};

use crate::{Patience, answer, settled};

/// A connected async stream whose peer accepted the query contract.
/// If it holds a borrowed stream, close that stream when an operation fails
/// or is canceled instead of trying to start another exchange on it.
pub struct AsyncQueryingConnection<Query, Response, Socket> {
    socket: Socket,
    patience: Patience,
    capacity: FrameCapacity,
    contract: PhantomData<fn(Query) -> Response>,
}

impl<Query, Response, Socket> AsyncQueryingConnection<Query, Response, Socket>
where
    Query: Contracted,
    Dispatch<Query>: Signalizable,
    Delivery<Response>: rkyv::Archive,
    Signal<Delivery<Response>>: Restorable<Delivery<Response>>,
    Socket: AsyncFrameReading + AsyncValueWriting,
{
    /// Greets the stream without a blocking bridge. A refusal, bad receipt or
    /// closed stream permits no query.
    pub async fn greeted(
        mut socket: Socket,
        patience: Patience,
        capacity: FrameCapacity,
    ) -> Result<Self, ExchangeError> {
        let greeting = Query::greeting();
        let expected = greeting.contract_digest;
        socket
            .write_value_async(
                &Dispatch::<Query>::Greet(greeting),
                remaining(patience)?,
                capacity,
            )
            .await?;
        settled(
            delivery::<Response>(&mut socket, patience, capacity).await?,
            expected,
        )?;
        Ok(Self {
            socket,
            patience,
            capacity,
            contract: PhantomData,
        })
    }

    /// Sends the connection's only query and yields its answer stream.
    pub async fn open(
        mut self,
        query: Query,
    ) -> Result<AsyncQueryingExchange<Response, Socket>, ExchangeError> {
        self.socket
            .write_value_async(
                &Dispatch::Query(query),
                remaining(self.patience)?,
                self.capacity,
            )
            .await?;
        Ok(AsyncQueryingExchange {
            state: ExchangeState::Reading(self.socket),
            patience: self.patience,
            capacity: self.capacity,
            response: PhantomData,
        })
    }
}

/// The answers to the single query of a greeted async connection.
pub struct AsyncQueryingExchange<Response, Socket> {
    state: ExchangeState<Socket>,
    patience: Patience,
    capacity: FrameCapacity,
    response: PhantomData<fn() -> Response>,
}

enum ExchangeState<Socket> {
    Reading(Socket),
    Completed,
    Unavailable,
}

impl<Response, Socket> AsyncQueryingExchange<Response, Socket>
where
    Delivery<Response>: rkyv::Archive,
    Signal<Delivery<Response>>: Restorable<Delivery<Response>>,
    Socket: AsyncFrameReading,
{
    /// Takes the next answer. Only a completed exchange returns `None`;
    /// an EOF before that is an error. An error or cancellation ends use of
    /// this socket; a borrowed socket must be closed by its owner. A
    /// subsequent read returns `AnswerReadUnavailable`, not peer EOF.
    pub async fn next_answer(&mut self) -> Result<Option<Response>, ExchangeError> {
        let mut socket = match std::mem::replace(&mut self.state, ExchangeState::Unavailable) {
            ExchangeState::Reading(socket) => socket,
            ExchangeState::Completed => {
                self.state = ExchangeState::Completed;
                return Ok(None);
            }
            ExchangeState::Unavailable => {
                return Err(ExchangeError::AnswerReadUnavailable);
            }
        };
        let next = answer(delivery(&mut socket, self.patience, self.capacity).await?)?;
        self.state = match &next {
            Some(_) => ExchangeState::Reading(socket),
            None => ExchangeState::Completed,
        };
        Ok(next)
    }
}

async fn delivery<Response>(
    socket: &mut impl AsyncFrameReading,
    patience: Patience,
    capacity: FrameCapacity,
) -> Result<Option<Delivery<Response>>, ExchangeError>
where
    Delivery<Response>: rkyv::Archive,
    Signal<Delivery<Response>>: Restorable<Delivery<Response>>,
{
    let frame = match patience {
        Patience::Progress(bound) => socket.read_frame_after_idle_async(bound, capacity).await?,
        Patience::Until(_) => {
            socket
                .read_frame_within_async(remaining(patience)?, capacity)
                .await?
        }
    };
    frame.map(|body| body.restored()).transpose()
}

fn remaining(patience: Patience) -> Result<Duration, ExchangeError> {
    patience.time_left().ok_or(ExchangeError::DeadlineElapsed)
}
