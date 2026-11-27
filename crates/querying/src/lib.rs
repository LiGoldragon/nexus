//! The querying end of one connection to a Nexus socket.
//!
//! A translator, a test or another Nexus greets the socket with the digest of
//! its call contract, opens any number of exchanges on the greeted
//! connection, and reads the deliveries the Nexus answers them with. Every
//! exchange ends with `Delivery::End`, a one-answer exchange after its answer
//! as a subscription after its last frame, so [`ExchangeFollowing`] reads any
//! exchange the same way: each answer, until its end. The connection is
//! blocking; how long it waits is its [`Patience`].

#![forbid(unsafe_code)]

use std::future::Future;
use std::marker::PhantomData;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use nexus_exchange::{
    AsyncEndingFrameReading, AsyncIdleFrameReading, AsyncValueWriting, DeadlineStream,
    EndingFrameReading, ExchangeError, IdleFrameReading, ValueRestoring, ValueWriting,
};
use signal::{
    Conclusion, Contracted, Delivery, Dispatch, ExchangeId, ExchangeLedger, ExchangeMinting,
    Exchanged, FrameCapacity, FrameError, Greeted, HandshakeReceipt, Opening, Restorable, Signal,
    Signalizable,
};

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
pub trait Remaining {
    fn remaining(&self) -> Result<Duration, ExchangeError>;
}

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
/// contract of its query `Q`, reading deliveries of its response `R`.
pub struct QueryingConnection<Q, R> {
    stream: UnixStream,
    ledger: ExchangeLedger,
    patience: Patience,
    capacity: FrameCapacity,
    contract: PhantomData<fn(Q) -> R>,
}

/// The async querying end of one exchange connection. It owns its Tokio
/// stream, so dropping its task closes a blocked read without a worker thread.
pub struct AsyncQueryingConnection<Q, R> {
    stream: tokio::net::UnixStream,
    ledger: ExchangeLedger,
    patience: Patience,
    capacity: FrameCapacity,
    contract: PhantomData<fn(Q) -> R>,
}

/// Async construction and delivery of a Nexus query connection.
pub trait AsyncQuerying: Sized + Send {
    type Query: Send;
    type Response: Send;

    fn greeted(
        stream: tokio::net::UnixStream,
        patience: Patience,
        capacity: FrameCapacity,
    ) -> impl Future<Output = Result<Self, ExchangeError>> + Send;

    fn open(
        &mut self,
        query: Self::Query,
    ) -> impl Future<Output = Result<ExchangeId, ExchangeError>> + Send;

    fn delivery(
        &mut self,
    ) -> impl Future<Output = Result<Option<Delivery<Self::Response>>, ExchangeError>> + Send;
}

impl<Q, R> AsyncQuerying for AsyncQueryingConnection<Q, R>
where
    Q: Contracted + Send,
    Dispatch<Q>: Signalizable + Sync,
    R: rkyv::Archive + Send,
    Delivery<R>: rkyv::Archive,
    Signal<Delivery<R>>: Restorable<Delivery<R>>,
{
    type Query = Q;
    type Response = R;

    async fn greeted(
        stream: tokio::net::UnixStream,
        patience: Patience,
        capacity: FrameCapacity,
    ) -> Result<Self, ExchangeError> {
        let mut connection = Self {
            stream,
            ledger: ExchangeLedger::default(),
            patience,
            capacity,
            contract: PhantomData,
        };
        connection.dispatch(&Dispatch::Greet(Q::greeting())).await?;
        match connection.delivery().await? {
            Some(Delivery::Greeted(HandshakeReceipt::Greeted(_))) => {
                connection.ledger.greet()?;
                Ok(connection)
            }
            Some(Delivery::Greeted(refused)) => Err(ExchangeError::GreetingRefused(refused)),
            Some(Delivery::End(ending)) => match ending.conclusion {
                signal::Conclusion::Faulted(fault) => Err(ExchangeError::Fault(fault)),
                signal::Conclusion::Completed => {
                    Err(ExchangeError::Unexpected("the Nexus ended the connection"))
                }
            },
            Some(Delivery::Answer(_)) => Err(ExchangeError::Unexpected(
                "the Nexus answered before settling the contract",
            )),
            None => Err(ExchangeError::Unexpected(
                "the Nexus closed before settling the contract",
            )),
        }
    }

    async fn open(&mut self, query: Q) -> Result<ExchangeId, ExchangeError> {
        let exchange = self.ledger.open()?;
        self.dispatch(&Dispatch::Open(Opening { exchange, query }))
            .await?;
        Ok(exchange)
    }

    async fn delivery(&mut self) -> Result<Option<Delivery<R>>, ExchangeError> {
        let body = match self.patience {
            Patience::Progress(bound) => {
                self.stream
                    .read_frame_after_idle(bound, self.capacity)
                    .await?
            }
            Patience::Until(_) => {
                let remaining = self.patience.remaining()?;
                tokio::time::timeout(remaining, self.stream.read_frame_or_end(self.capacity))
                    .await
                    .map_err(|_| {
                        ExchangeError::Frame(FrameError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "exchange deadline elapsed",
                        )))
                    })??
            }
        };
        body.map(|body| body.restored()).transpose()
    }
}

/// Async following of one exchange until its end.
pub trait AsyncExchangeFollowing: AsyncQuerying {
    fn follow<Failure>(
        &mut self,
        exchange: ExchangeId,
        answered: impl FnMut(Self::Response) -> Result<(), Failure> + Send,
    ) -> impl Future<Output = Result<(), Failure>> + Send
    where
        Failure: From<ExchangeError> + Send;
}

impl<Connection: AsyncQuerying> AsyncExchangeFollowing for Connection {
    async fn follow<Failure>(
        &mut self,
        exchange: ExchangeId,
        mut answered: impl FnMut(Self::Response) -> Result<(), Failure> + Send,
    ) -> Result<(), Failure>
    where
        Failure: From<ExchangeError> + Send,
    {
        loop {
            match self.delivery().await? {
                Some(Delivery::Answer(answer)) if answer.exchange == exchange => {
                    answered(answer.response)?;
                }
                Some(Delivery::End(ending))
                    if ending.exchange == exchange || ending.is_connection_wide() =>
                {
                    return match ending.conclusion {
                        Conclusion::Completed => Ok(()),
                        Conclusion::Faulted(fault) => Err(ExchangeError::Fault(fault).into()),
                    };
                }
                Some(_) => {
                    return Err(ExchangeError::Unexpected(
                        "the Nexus delivered on another exchange",
                    )
                    .into());
                }
                None => {
                    return Err(ExchangeError::Unexpected(
                        "the Nexus closed before ending the exchange",
                    )
                    .into());
                }
            }
        }
    }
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

    /// Opens an exchange carrying one query.
    fn open(&mut self, query: Self::Query) -> Result<ExchangeId, ExchangeError>;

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
            ledger: ExchangeLedger::default(),
            patience,
            capacity,
            contract: PhantomData,
        };
        connection.dispatch(&Dispatch::Greet(Q::greeting()))?;
        match connection.delivery()? {
            Some(Delivery::Greeted(HandshakeReceipt::Greeted(_))) => {
                connection.ledger.greet()?;
                Ok(connection)
            }
            Some(Delivery::Greeted(refused)) => Err(ExchangeError::GreetingRefused(refused)),
            Some(Delivery::End(ending)) => match ending.conclusion {
                signal::Conclusion::Faulted(fault) => Err(ExchangeError::Fault(fault)),
                signal::Conclusion::Completed => {
                    Err(ExchangeError::Unexpected("the Nexus ended the connection"))
                }
            },
            Some(Delivery::Answer(_)) => Err(ExchangeError::Unexpected(
                "the Nexus answered before settling the contract",
            )),
            None => Err(ExchangeError::Unexpected(
                "the Nexus closed before settling the contract",
            )),
        }
    }

    fn open(&mut self, query: Q) -> Result<ExchangeId, ExchangeError> {
        let exchange = self.ledger.open()?;
        self.dispatch(&Dispatch::Open(Opening { exchange, query }))?;
        Ok(exchange)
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

/// One exchange of a querying connection, read to its end.
pub trait ExchangeFollowing: Querying {
    /// Hands each answer of `exchange` to `answered`, in order, until the
    /// Nexus ends the exchange: an end Completed is `Ok`. A fault, the
    /// connection closed before the end, or a delivery for another exchange
    /// is the error, as is the first error `answered` returns.
    fn follow<Failure>(
        &mut self,
        exchange: ExchangeId,
        answered: impl FnMut(Self::Response) -> Result<(), Failure>,
    ) -> Result<(), Failure>
    where
        Failure: From<ExchangeError>;
}

impl<Connection: Querying> ExchangeFollowing for Connection {
    fn follow<Failure>(
        &mut self,
        exchange: ExchangeId,
        mut answered: impl FnMut(Self::Response) -> Result<(), Failure>,
    ) -> Result<(), Failure>
    where
        Failure: From<ExchangeError>,
    {
        loop {
            match self.delivery()? {
                Some(Delivery::Answer(answer)) if answer.exchange == exchange => {
                    answered(answer.response)?;
                }
                Some(Delivery::End(ending))
                    if ending.exchange == exchange || ending.is_connection_wide() =>
                {
                    return match ending.conclusion {
                        Conclusion::Completed => Ok(()),
                        Conclusion::Faulted(fault) => Err(ExchangeError::Fault(fault).into()),
                    };
                }
                Some(_) => {
                    return Err(ExchangeError::Unexpected(
                        "the Nexus delivered on another exchange",
                    )
                    .into());
                }
                None => {
                    return Err(ExchangeError::Unexpected(
                        "the Nexus closed before ending the exchange",
                    )
                    .into());
                }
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

impl<Q, R> AsyncQueryingConnection<Q, R>
where
    Dispatch<Q>: Signalizable + Sync,
{
    async fn dispatch(&mut self, dispatch: &Dispatch<Q>) -> Result<(), ExchangeError> {
        self.stream
            .write_value(dispatch, self.patience.remaining()?, self.capacity)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::io::Read;
    use std::os::unix::net::UnixListener;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc::SyncSender;
    use std::task::Poll;
    use std::time::Duration;

    use signal::{
        Answer, Contracted, Delivery, Dispatch, FrameCapacity, FrameReading, FrameWriting,
        Restorable, Signal, Signalizable,
    };

    use super::{
        AsyncExchangeFollowing, AsyncQuerying, AsyncQueryingConnection, ExchangeError, Patience,
    };

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
    struct Subscription;

    impl Contracted for Subscription {
        const CONTRACT_SOURCE: &'static str = "Signal [] [ Subscription ] [] []";
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
    enum Reply {
        First,
    }

    /// A test-only wrapper that proves `follow` has polled the second delivery
    /// to Pending before the owner is cancelled.
    struct PendingProbe {
        connection: AsyncQueryingConnection<Subscription, Reply>,
        deliveries: usize,
        pending: Option<SyncSender<()>>,
    }

    impl AsyncQuerying for PendingProbe {
        type Query = Subscription;
        type Response = Reply;

        async fn greeted(
            _: tokio::net::UnixStream,
            _: Patience,
            _: FrameCapacity,
        ) -> Result<Self, ExchangeError> {
            unreachable!("the real connection is greeted before probing")
        }

        async fn open(&mut self, query: Subscription) -> Result<signal::ExchangeId, ExchangeError> {
            self.connection.open(query).await
        }

        async fn delivery(&mut self) -> Result<Option<Delivery<Reply>>, ExchangeError> {
            self.deliveries += 1;
            if self.deliveries == 2 {
                let mut next = Box::pin(self.connection.delivery());
                poll_fn(|context| match Pin::as_mut(&mut next).poll(context) {
                    Poll::Pending => {
                        self.pending
                            .take()
                            .expect("one second delivery barrier")
                            .send(())
                            .expect("test awaits pending delivery");
                        Poll::Ready(())
                    }
                    Poll::Ready(_) => panic!("the Nexus must hold the subscription open"),
                })
                .await;
                next.await
            } else {
                self.connection.delivery().await
            }
        }
    }

    fn unique_path() -> std::path::PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "nexus-querying-async-cancellation-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn peer(
        path: std::path::PathBuf,
        ready: SyncSender<()>,
        opened: SyncSender<()>,
        eof: SyncSender<()>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let listener = UnixListener::bind(&path).expect("Nexus listener");
            ready.send(()).expect("test awaits Nexus listener");
            listener.set_nonblocking(true).expect("bounded test accept");
            let accepted_by = std::time::Instant::now() + Duration::from_secs(2);
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(connection) => break connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            std::time::Instant::now() < accepted_by,
                            "translator did not connect before the test watchdog"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("translator connection: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("peer handshake watchdog");
            let capacity = FrameCapacity::from(4096);
            let read = |stream: &mut std::os::unix::net::UnixStream| {
                Signal::<Dispatch<Subscription>>::from(Vec::from(
                    stream.read_frame(capacity).expect("frame"),
                ))
                .restore()
                .expect("dispatch")
            };
            let Dispatch::Greet(greeting) = read(&mut stream) else {
                panic!("greeting first");
            };
            stream
                .write_frame(
                    &Delivery::<Reply>::Greeted(Subscription::receipt(&greeting))
                        .signalize()
                        .expect("receipt"),
                    capacity,
                )
                .expect("greeting receipt");
            let Dispatch::Open(opening) = read(&mut stream) else {
                panic!("opening second");
            };
            opened.send(()).expect("opened exchange");
            stream
                .write_frame(
                    &Delivery::Answer(Answer {
                        exchange: opening.exchange,
                        response: Reply::First,
                    })
                    .signalize()
                    .expect("first reply"),
                    capacity,
                )
                .expect("first reply frame");
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("peer EOF watchdog");
            let mut byte = [0_u8; 1];
            assert_eq!(stream.read(&mut byte).expect("owner close"), 0);
            eof.send(()).expect("peer observed EOF");
        })
    }

    #[test]
    fn cancelling_a_pending_subscription_follow_closes_its_unix_peer() {
        let path = unique_path();
        let (peer_ready, ready) = std::sync::mpsc::sync_channel(1);
        let (peer_opened, opened) = std::sync::mpsc::sync_channel(1);
        let (peer_eof, eof) = std::sync::mpsc::sync_channel(1);
        let peer = peer(path.clone(), peer_ready, peer_opened, peer_eof);
        ready
            .recv_timeout(Duration::from_secs(1))
            .expect("Nexus listener is ready");
        let (first_answered, first) = std::sync::mpsc::sync_channel(1);
        let (next_read_pending, pending) = std::sync::mpsc::sync_channel(1);
        let (stop, stopped) = std::sync::mpsc::sync_channel(1);
        let (joined, owner_joined) = std::sync::mpsc::sync_channel(1);
        let owner_path = path.clone();
        let owner = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()
                .expect("runtime");
            runtime.block_on(async move {
                let stream = tokio::net::UnixStream::connect(&owner_path)
                    .await
                    .expect("connect Nexus");
                let connection = AsyncQueryingConnection::<Subscription, Reply>::greeted(
                    stream,
                    Patience::Progress(Duration::from_secs(1)),
                    FrameCapacity::from(4096),
                )
                .await
                .expect("greeted");
                let mut probe = PendingProbe {
                    connection,
                    deliveries: 0,
                    pending: Some(next_read_pending),
                };
                let exchange = probe.open(Subscription).await.expect("open");
                let follow = tokio::spawn(async move {
                    probe
                        .follow(exchange, |reply| {
                            assert_eq!(reply, Reply::First);
                            first_answered.send(()).expect("first answer");
                            Ok::<(), ExchangeError>(())
                        })
                        .await
                });
                tokio::task::spawn_blocking(move || stopped.recv().expect("stop owner"))
                    .await
                    .expect("stop waiter");
                follow.abort();
                assert!(
                    follow
                        .await
                        .expect_err("follow is cancelled")
                        .is_cancelled()
                );
                joined.send(()).expect("owner joined cancelled follow");
            });
        });
        opened
            .recv_timeout(Duration::from_secs(1))
            .expect("subscription opened");
        first
            .recv_timeout(Duration::from_secs(1))
            .expect("first reply followed");
        pending
            .recv_timeout(Duration::from_secs(1))
            .expect("next delivery is pending");
        stop.send(()).expect("stop owner");
        owner_joined
            .recv_timeout(Duration::from_secs(1))
            .expect("owner joined follow");
        eof.recv_timeout(Duration::from_secs(1))
            .expect("peer sees EOF");
        owner.join().expect("owner thread");
        peer.join().expect("peer thread");
        std::fs::remove_file(path).expect("socket cleanup");
    }
}
