//! The querying end of one connection to a Nexus socket.
//!
//! Every exchange is one connection, dialed by the side that begins it. A
//! translator, a test or another Nexus connects to the socket, greets it with
//! the digest of its call contract, opens the connection's one exchange with
//! its query, and reads the deliveries the Nexus answers it with. Every
//! exchange ends with `Delivery::End`, a one-answer exchange after its answer
//! as a subscription after its last frame, so [`ExchangeFollowing`] reads any
//! exchange the same way: each answer, until its end. A second query is a
//! second connection. The connection is blocking; how long it waits is its
//! [`Patience`]. The optional `asynchronous` feature provides the same
//! exchange on an async stream.
//!
//! The traits declared in `ethos/querying.ethos` are generated into
//! `src/generated/querying.rs` by ethos-zero; the flake's check refuses a
//! committed generation that differs from what the source generates.

#![forbid(unsafe_code)]

use std::marker::PhantomData;
use std::os::unix::net::UnixStream;

use nexus_exchange::{
    DeadlineStream, EndingFrameReading, ExchangeError, IdleFrameReading, Unasked, ValueRestoring,
    ValueWriting,
};
use signal::{
    Conclusion, ContractDigest, Delivery, Dispatch, FrameCapacity, Greeting, HandshakeReceipt,
    Restorable, Signal, Signalizable,
};

#[cfg(feature = "asynchronous")]
mod asynchronous;
#[path = "generated/querying.rs"]
mod generated;
mod patience;

#[cfg(feature = "asynchronous")]
pub use asynchronous::{AsyncQueryingConnection, AsyncQueryingExchange};
pub use generated::{Querying, Remaining};
pub use nexus_exchange::Opened;
pub use patience::Patience;

/// The querying end of one connection to a Nexus socket, greeted with the
/// contract of its query `Q`, reading deliveries of its response `R`. The
/// connection carries one exchange.
pub struct QueryingConnection<Q, R> {
    stream: UnixStream,
    patience: Patience,
    capacity: FrameCapacity,
    contract: PhantomData<fn(Q) -> R>,
}

/// What the querying end of a connection does: it greets a connected stream
/// and waits for the Nexus to settle the contract, opens the connection's one
/// exchange with its query, and reads the next frame the Nexus delivers,
/// `None` when it closed the connection between frames.
impl<Q, R> Querying for QueryingConnection<Q, R>
where
    Q: Greeting,
    Dispatch<Q>: Signalizable,
    R: rkyv::Archive,
    Delivery<R>: rkyv::Archive,
    Signal<Delivery<R>>: Restorable<Delivery<R>>,
{
    type Query = Q;
    type Response = R;

    fn greeted<Stream: Into<UnixStream>, Waiting: Into<Patience>, Capacity: Into<FrameCapacity>>(
        stream: Stream,
        patience: Waiting,
        capacity: Capacity,
    ) -> Result<Self, ExchangeError> {
        let mut connection = Self {
            stream: stream.into(),
            patience: patience.into(),
            capacity: capacity.into(),
            contract: PhantomData,
        };
        let greeting = Q::greeting();
        let expected = greeting.contract_digest;
        connection.dispatch(&Dispatch::Greet(greeting))?;
        settled(connection.delivery()?, expected)?;
        Ok(connection)
    }

    fn open(&mut self, query: Q) -> Result<Opened, ExchangeError> {
        self.dispatch(&Dispatch::Query(query)).map(|()| Opened {})
    }

    fn delivery(&mut self) -> Result<Option<Delivery<R>>, ExchangeError> {
        let body = match self.patience {
            Patience::Progress(bound) => self.stream.read_frame_after_idle(bound, self.capacity)?,
            Patience::Until(_) => {
                let mut input =
                    DeadlineStream::new(self.stream.try_clone()?, self.patience.remaining()?)?;
                input.read_frame_or_end(self.capacity)?
            }
        };
        body.map(|body| body.restored()).transpose()
    }
}

/// The exchange of a querying connection, read to its end.
pub trait ExchangeFollowing: Querying {
    /// Hands each answer of the opened exchange to `answered`, in order,
    /// until the Nexus ends it: an end Completed is `Ok`. A fault, the
    /// connection closed before the end, or a second receipt of the greeting
    /// is the error, as is the first error `answered` returns.
    fn follow<Failure>(
        &mut self,
        answered: impl FnMut(Self::Response) -> Result<(), Failure>,
    ) -> Result<(), Failure>
    where
        Failure: From<ExchangeError>;
}

impl<Connection: Querying> ExchangeFollowing for Connection {
    fn follow<Failure>(
        &mut self,
        mut answered: impl FnMut(Self::Response) -> Result<(), Failure>,
    ) -> Result<(), Failure>
    where
        Failure: From<ExchangeError>,
    {
        while let Some(response) = answer(self.delivery()?)? {
            answered(response)?;
        }
        Ok(())
    }
}

fn settled<R>(
    delivery: Option<Delivery<R>>,
    expected: ContractDigest,
) -> Result<(), ExchangeError> {
    match delivery {
        Some(Delivery::Greeted(HandshakeReceipt::Greeted(found))) if found == expected => Ok(()),
        Some(Delivery::Greeted(HandshakeReceipt::Greeted(found))) => Err(
            ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(found)),
        ),
        Some(Delivery::Greeted(refused)) => Err(ExchangeError::GreetingRefused(refused)),
        Some(Delivery::End(Conclusion::Faulted(fault))) => Err(ExchangeError::Fault(fault)),
        Some(Delivery::End(Conclusion::Completed)) => {
            Err(ExchangeError::Unexpected(Unasked::EndedBeforeGreeting))
        }
        Some(Delivery::Answer(_)) => {
            Err(ExchangeError::Unexpected(Unasked::AnsweredBeforeGreeting))
        }
        None => Err(ExchangeError::Unexpected(Unasked::ClosedBeforeGreeting)),
    }
}

fn answer<R>(delivery: Option<Delivery<R>>) -> Result<Option<R>, ExchangeError> {
    match delivery {
        Some(Delivery::Answer(response)) => Ok(Some(response)),
        Some(Delivery::End(Conclusion::Completed)) => Ok(None),
        Some(Delivery::End(Conclusion::Faulted(fault))) => Err(ExchangeError::Fault(fault)),
        Some(Delivery::Greeted(_)) => Err(ExchangeError::Unexpected(Unasked::GreetedAgain)),
        None => Err(ExchangeError::Unexpected(Unasked::ClosedBeforeEnd)),
    }
}

impl<Q, R> QueryingConnection<Q, R>
where
    Dispatch<Q>: Signalizable,
{
    fn dispatch(&self, dispatch: &Dispatch<Q>) -> Result<(), ExchangeError> {
        self.stream
            .write_value(dispatch, self.patience.remaining()?, self.capacity)
    }
}
