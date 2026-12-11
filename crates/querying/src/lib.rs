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
//! [`Patience`].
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
    Conclusion, Contracted, Delivery, Dispatch, FrameCapacity, FrameError, HandshakeReceipt,
    Restorable, Signal, Signalizable,
};

#[path = "generated/querying.rs"]
mod generated;

pub use generated::{Querying, Remaining};
pub use nexus_exchange::Opened;

/// How long the querying side waits on the Nexus.
#[derive(Clone, Copy, Debug)]
pub enum Patience {
    /// Each frame written within the bound; each frame read waits without a
    /// bound for its first byte and then has the bound for the rest.
    Progress(Duration),
    /// Every frame written and read within one absolute deadline.
    Until(Instant),
}

/// The time a patience leaves for the next frame.
impl Remaining for Patience {
    fn remaining(&self) -> Result<Duration, ExchangeError> {
        match self {
            Self::Progress(bound) => Ok(*bound),
            Self::Until(deadline) => deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or_else(|| {
                    ExchangeError::Frame(FrameError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "exchange deadline elapsed",
                    )))
                }),
        }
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

/// What the querying end of a connection does: it greets a connected stream
/// and waits for the Nexus to settle the contract, opens the connection's one
/// exchange with its query, and reads the next frame the Nexus delivers,
/// `None` when it closed the connection between frames.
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
        connection.dispatch(&Dispatch::Greet(greeting.clone()))?;
        match connection.delivery()? {
            Some(Delivery::Greeted(HandshakeReceipt::Greeted(echoed)))
                if echoed == greeting.contract_digest =>
            {
                Ok(connection)
            }
            Some(Delivery::Greeted(HandshakeReceipt::Greeted(echoed))) => Err(
                ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(echoed)),
            ),
            Some(Delivery::Greeted(refused)) => Err(ExchangeError::GreetingRefused(refused)),
            Some(Delivery::End(conclusion)) => match conclusion {
                Conclusion::Faulted(fault) => Err(ExchangeError::Fault(fault)),
                Conclusion::Completed => {
                    Err(ExchangeError::Unexpected(Unasked::EndedBeforeGreeting))
                }
            },
            Some(Delivery::Answer(_)) => {
                Err(ExchangeError::Unexpected(Unasked::AnsweredBeforeGreeting))
            }
            None => Err(ExchangeError::Unexpected(Unasked::ClosedBeforeGreeting)),
        }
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
        loop {
            match self.delivery()? {
                Some(Delivery::Answer(response)) => answered(response)?,
                Some(Delivery::End(conclusion)) => {
                    return match conclusion {
                        Conclusion::Completed => Ok(()),
                        Conclusion::Faulted(fault) => Err(ExchangeError::Fault(fault).into()),
                    };
                }
                Some(Delivery::Greeted(_)) => {
                    return Err(ExchangeError::Unexpected(Unasked::GreetedAgain).into());
                }
                None => return Err(ExchangeError::Unexpected(Unasked::ClosedBeforeEnd).into()),
            }
        }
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
