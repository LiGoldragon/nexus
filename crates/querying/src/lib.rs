//! The querying end of one connection to a Nexus socket.
//!
//! Every exchange is one connection, dialed by the side that begins it. A
//! translator, a test or another Nexus connects to the socket, greets it with
//! the digest of its call contract, opens the connection's one exchange with
//! its query, and reads the deliveries the Nexus answers it with. Every
//! exchange ends with `Delivery::End`, a one-answer exchange after its answer
//! as a subscription after its last frame, so [`ExchangeFollowing`] reads any
//! exchange the same way: each answer, until its end. A second query is a
//! second connection. The blocking and asynchronous connections both take
//! their bounds from [`Patience`].
//!
//! The traits declared in `ethos/querying.ethos` are generated into
//! `src/generated/querying.rs` by ethos-zero; the flake's check refuses a
//! committed generation that differs from what the source generates.

#![forbid(unsafe_code)]

use std::marker::PhantomData;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use nexus_exchange::{
    DeadlineStream, EndingFrameReading, ExchangeError, IdleFrameReading, Unasked, ValueRestoring,
    ValueWriting,
};
use signal::{
    Conclusion, ContractDigest, Contracted, Delivery, Dispatch, FrameCapacity, FrameError,
    HandshakeReceipt, Restorable, Signal, Signalizable,
};

#[cfg(feature = "asynchronous")]
mod asynchronous;
#[path = "generated/querying.rs"]
mod generated;

#[cfg(feature = "asynchronous")]
pub use asynchronous::{AsyncQueryingConnection, AsyncQueryingExchange};
pub use generated::Remaining;

/// How long the querying side waits on the Nexus.
#[derive(Clone, Copy, Debug)]
pub enum Patience {
    /// Each frame written within the bound; each frame read waits without a
    /// bound for its first byte and then has the bound for the rest.
    Progress(Duration),
    /// Every frame written and read within one absolute deadline.
    Until(Instant),
}

impl Patience {
    pub(crate) fn time_left(&self) -> Option<Duration> {
        match self {
            Self::Progress(bound) => Some(*bound),
            Self::Until(deadline) => deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero()),
        }
    }
}

/// The time a patience leaves for the next frame.
impl Remaining for Patience {
    fn remaining(&self) -> Result<Duration, ExchangeError> {
        self.time_left().ok_or_else(|| {
            ExchangeError::Frame(FrameError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "exchange deadline elapsed",
            )))
        })
    }
}

/// The querying end of one connection to a Nexus socket, greeted with the
/// contract of its query `Q`, reading deliveries of its response `R`. The
/// connection carries one exchange.
pub struct QueryingConnection<Q, R> {
    stream: UnixStream,
    patience: Patience,
    capacity: FrameCapacity,
    contract: PhantomData<fn(Q) -> R>,
}

/// What the querying end of a connection does.
pub trait Querying: Sized {
    type Query;
    type Response;

    /// Greets a connected stream and waits for the Nexus to settle the
    /// contract.
    fn greeted(
        stream: UnixStream,
        patience: Patience,
        capacity: FrameCapacity,
    ) -> Result<Self, ExchangeError>;

    /// Opens the connection's one exchange with its query.
    fn open(&mut self, query: Self::Query) -> Result<(), ExchangeError>;

    /// The next frame the Nexus delivers, or `None` when it closed the
    /// connection between frames.
    fn delivery(&mut self) -> Result<Option<Delivery<Self::Response>>, ExchangeError>;
}

impl<Q, R> Querying for QueryingConnection<Q, R>
where
    Q: Contracted,
    Dispatch<Q>: Signalizable,
    R: rkyv::Archive,
    Delivery<R>: rkyv::Archive,
    Signal<Delivery<R>>: Restorable<Delivery<R>>,
{
    type Query = Q;
    type Response = R;

    fn greeted(
        stream: UnixStream,
        patience: Patience,
        capacity: FrameCapacity,
    ) -> Result<Self, ExchangeError> {
        let mut connection = Self {
            stream,
            patience,
            capacity,
            contract: PhantomData,
        };
        let greeting = Q::greeting();
        let expected = greeting.contract_digest;
        connection.dispatch(&Dispatch::Greet(greeting))?;
        settled(connection.delivery()?, expected)?;
        Ok(connection)
    }

    fn open(&mut self, query: Q) -> Result<(), ExchangeError> {
        self.dispatch(&Dispatch::Query(query))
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
