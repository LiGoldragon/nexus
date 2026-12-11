//! The public socket's connections.

use std::future::Future;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use nexus_exchange::lane::PeerCalling;
use nexus_exchange::{ExchangeError, Named, ValueRestoring};
use shared_translator::Caller;
use signal::{
    Conclusion, Contracted, Delivery, Dispatch, ExchangeFault, FrameBody, FrameCapacity,
    FrameError, HandshakeReceipt, Restorable, Signal, Signalizable,
};

use crate::asynchronous::{AsyncFrameReading, AsyncValueWriting};
use crate::closing::{Closable, SubscriptionClosing};
use crate::generated::{Closing, Continuation};

/// The bounds a configured Nexus serves its public socket within.
pub trait TransportBounded {
    /// The deadline every frame is written within, and the rest of a begun
    /// frame read within.
    fn transport_timeout(&self) -> Duration;

    fn frame_capacity(&self) -> FrameCapacity;
}

/// How a public exchange is answered: once, or with every frame of a stream
/// until it finishes. Either way the exchange ends with `Delivery::End`.
pub enum Reply<Output, State, Change> {
    Once(Output),
    Subscribed(signal::Stream<State, Change>),
}

/// The bodies a Nexus writes for its public socket.
pub trait PublicServing: Clone + Send + Sync + 'static {
    type Component: Named;
    /// The query of every exchange, the call its contract declares.
    type Query: Contracted + Send + 'static;
    /// The response every answer on an exchange carries.
    type Response: Send + 'static;
    /// What answering one query yields.
    type Output: Send + 'static;
    type State: Send + 'static;
    type Change: Send + 'static;
    /// The configuration the Nexus is serving under, read anew for each
    /// frame.
    type Configuration: TransportBounded + Send + Sync + 'static;
    /// What a connection was admitted as when it was accepted.
    type Authority: Send + Sync + 'static;
    /// Who an exchange is answered for.
    type Grant: Clone + Send + Sync + 'static;
    /// The query an admitted exchange answers.
    type Input: Send + 'static;

    /// The configuration as it stands, or `None` once it is gone.
    fn configuration(&self) -> Option<Arc<Self::Configuration>>;

    /// Admits the exchange of a connection admitted under `authority` from
    /// `caller`, the peer's own credentials. `None` ends the connection
    /// unanswered.
    fn admitted(
        &self,
        authority: &Self::Authority,
        caller: &Caller,
        query: Self::Query,
    ) -> Option<(Self::Grant, Self::Input)>;

    /// Answers one admitted exchange. It runs on the runtime's blocking pool,
    /// so a slow attempt holds no other connection back.
    fn answer(
        &self,
        grant: Self::Grant,
        input: Self::Input,
        configuration: Arc<Self::Configuration>,
    ) -> Reply<Self::Output, Self::State, Self::Change>;

    /// Registers a subscription opened for `grant`, which the Nexus may close
    /// later; `false` refuses it and ends the connection.
    fn carried(&self, grant: &Self::Grant, closing: &Arc<SubscriptionClosing>) -> bool;

    /// The response an answer carries.
    fn answered(output: Self::Output) -> Self::Response;

    /// The answer that carries one frame of a subscription's stream.
    fn subscribed(frame: signal::Frame<Self::State, Self::Change>) -> Self::Output;
}

/// One accepted public connection: its greeting, then its one exchange.
///
/// The connection is served on the runtime. The authority is the
/// connection's, taken from its peer credentials at accept. Its exchange is
/// answered by a task of its own, its attempt on the blocking pool; a
/// subscription goes on answering from its stream's task, woken by the next
/// frame or by its end. Meanwhile the connection is read only to learn that
/// the peer closed it, which abandons the exchange. Every frame is written
/// whole, one at a time, within the configured transport timeout, and the
/// connection ends with its exchange.
pub struct PublicConnection<Nexus: PublicServing> {
    writing: tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>,
    /// The closing of the exchange's subscription, if it becomes one; closed
    /// Abandoned when the connection ends first.
    closing: Arc<SubscriptionClosing>,
    /// Set once the connection ends, which wakes its reading.
    ended: tokio::sync::watch::Sender<bool>,
    authority: Nexus::Authority,
    caller: Caller,
}

pub trait ConnectionServing {
    type Nexus: PublicServing;

    /// Serves an accepted connection until its exchange ends, the peer closes
    /// it or breaks the protocol. The greeting must arrive within the
    /// transport timeout; after it the connection may be quiet before its
    /// query for as long as the peer likes.
    fn serve(
        stream: UnixStream,
        authority: <Self::Nexus as PublicServing>::Authority,
        nexus: Self::Nexus,
        configuration: Arc<<Self::Nexus as PublicServing>::Configuration>,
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
        stream: UnixStream,
        authority: Nexus::Authority,
        nexus: Nexus,
        configuration: Arc<Nexus::Configuration>,
    ) {
        let title = Nexus::Component::title().0;
        let caller = match stream.peer_caller() {
            Ok(caller) => caller,
            Err(error) => {
                eprintln!("{title} public peer lookup failed: {error}");
                return;
            }
        };
        let stream = match stream
            .set_nonblocking(true)
            .and_then(|()| tokio::net::UnixStream::from_std(stream))
        {
            Ok(stream) => stream,
            Err(error) => {
                eprintln!("{title} public connection failed: {error}");
                return;
            }
        };
        let (mut reading, writing) = stream.into_split();
        let connection = Arc::new(Self {
            writing: tokio::sync::Mutex::new(writing),
            closing: Arc::new(SubscriptionClosing::default()),
            ended: tokio::sync::watch::Sender::new(false),
            authority,
            caller,
        });
        if let Continuation::Going = connection.greeted(&mut reading, &configuration).await {
            connection.exchange(&mut reading, &nexus).await;
        }
        connection.end().await;
    }
}

impl<Nexus> PublicConnection<Nexus>
where
    Nexus: PublicServing,
    Dispatch<Nexus::Query>: rkyv::Archive,
    Signal<Dispatch<Nexus::Query>>: Restorable<Dispatch<Nexus::Query>>,
    Delivery<Nexus::Response>: Signalizable,
{
    /// Reads the greeting, the connection's first frame, within the transport
    /// timeout, and settles the contract or refuses it.
    async fn greeted(
        &self,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        configuration: &Nexus::Configuration,
    ) -> Continuation {
        let read = reading
            .read_frame_within_async(
                configuration.transport_timeout(),
                configuration.frame_capacity(),
            )
            .await;
        match Self::dispatched(read) {
            Ok(Some(Dispatch::Greet(greeting))) => {
                let receipt = <Nexus::Query as Contracted>::receipt(&greeting);
                let settled = matches!(receipt, HandshakeReceipt::Greeted(_));
                match self
                    .deliver(Delivery::Greeted(receipt), configuration)
                    .await
                {
                    Ok(()) if settled => Continuation::Going,
                    _ => Continuation::Ended,
                }
            }
            Ok(Some(Dispatch::Query(_))) => {
                self.faulted(ExchangeFault::GreetingExpected, configuration)
                    .await
            }
            Ok(None) => Continuation::Ended,
            Err(fault) => self.faulted(fault, configuration).await,
        }
    }

    /// Reads the connection's one query, admits it and answers it on a task of
    /// its own, then reads the connection until the exchange ends.
    async fn exchange(
        self: &Arc<Self>,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        nexus: &Nexus,
    ) {
        let Some(configuration) = nexus.configuration() else {
            return;
        };
        let read = reading
            .read_frame_after_idle_async(
                configuration.transport_timeout(),
                configuration.frame_capacity(),
            )
            .await;
        let query = match Self::dispatched(read) {
            Ok(Some(Dispatch::Query(query))) => query,
            Ok(Some(Dispatch::Greet(_))) => {
                self.faulted(ExchangeFault::GreetingRepeated, &configuration)
                    .await;
                return;
            }
            Ok(None) => return,
            Err(fault) => {
                self.faulted(fault, &configuration).await;
                return;
            }
        };
        // The authority is the connection's: the Nexus admits the exchange
        // under it, and an exchange it does not admit ends the connection
        // unanswered.
        let Some((grant, input)) = nexus.admitted(&self.authority, &self.caller, query) else {
            return;
        };
        let ended = self.ended.subscribe();
        tokio::spawn(Arc::clone(self).exchanged(
            nexus.clone(),
            grant,
            input,
            Arc::clone(&configuration),
        ));
        self.watched(reading, ended, &configuration).await;
    }

    /// Reads the connection after its query, until the exchange ends, only to
    /// learn that the peer closed it. A frame after the query breaks the
    /// protocol, and the exchange ends faulted, naming what came.
    async fn watched(
        &self,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        mut ended: tokio::sync::watch::Receiver<bool>,
        configuration: &Nexus::Configuration,
    ) {
        let read = tokio::select! {
            biased;
            _ = ended.wait_for(|ended| *ended) => return,
            read = reading.read_frame_after_idle_async(
                configuration.transport_timeout(),
                configuration.frame_capacity(),
            ) => read,
        };
        let fault = match Self::dispatched(read) {
            Ok(None) => return,
            Ok(Some(Dispatch::Greet(_))) => ExchangeFault::GreetingRepeated,
            Ok(Some(Dispatch::Query(_))) => ExchangeFault::QueryRepeated,
            Err(fault) => fault,
        };
        self.faulted(fault, configuration).await;
    }

    /// The dispatch a frame read carries: `None` when the peer closed the
    /// connection, and `UnreadableQuery` when the frame does not restore.
    fn dispatched(
        read: Result<Option<FrameBody>, FrameError>,
    ) -> Result<Option<Dispatch<Nexus::Query>>, ExchangeFault> {
        match read {
            Ok(Some(body)) => body
                .restored::<Dispatch<Nexus::Query>>()
                .map(Some)
                .map_err(|_| ExchangeFault::UnreadableQuery),
            Ok(None) | Err(FrameError::Io(_)) => Ok(None),
            Err(FrameError::BodyTooLarge { .. }) => Err(ExchangeFault::UnreadableQuery),
        }
    }

    /// Answers the exchange: its attempt runs on the blocking pool, and its
    /// answer is given once or as the stream's frames. The connection ends
    /// with it.
    async fn exchanged(
        self: Arc<Self>,
        nexus: Nexus,
        grant: Nexus::Grant,
        input: Nexus::Input,
        configuration: Arc<Nexus::Configuration>,
    ) {
        let answering = nexus.clone();
        let attempted = Arc::clone(&configuration);
        let attempting = grant.clone();
        let answer =
            tokio::task::spawn_blocking(move || answering.answer(attempting, input, attempted))
                .await;
        match answer {
            Ok(Reply::Once(output)) => self.answer(output, &configuration).await,
            Ok(Reply::Subscribed(stream)) => self.subscribed(&nexus, grant, stream).await,
            Err(error) => eprintln!(
                "{} public attempt failed: {error}",
                Nexus::Component::title().0
            ),
        }
        self.end().await;
    }

    /// Answers a one-answer exchange with its one answer, then ends it
    /// Completed, as every exchange ends.
    async fn answer(&self, output: Nexus::Output, configuration: &Nexus::Configuration) {
        if self
            .deliver(Delivery::Answer(Nexus::answered(output)), configuration)
            .await
            .is_ok()
        {
            let _ = self
                .deliver(Delivery::End(Conclusion::Completed), configuration)
                .await;
        }
    }

    /// Carries a subscription's stream, once the Nexus has registered it.
    async fn subscribed(
        &self,
        nexus: &Nexus,
        grant: Nexus::Grant,
        stream: signal::Stream<Nexus::State, Nexus::Change>,
    ) {
        if nexus.carried(&grant, &self.closing) {
            self.follow(nexus, stream).await;
        }
    }

    /// Sends each frame of the stream as one answer, until the stream
    /// finishes or the subscription closes, and concludes it as its closing
    /// says: a stream that finished ends the exchange Completed; a subscriber
    /// whose authority is gone, or who abandoned it, is sent nothing more.
    async fn follow(&self, nexus: &Nexus, mut stream: signal::Stream<Nexus::State, Nexus::Change>) {
        use futures_util::StreamExt;
        let concluded = loop {
            let frame = tokio::select! {
                biased;
                closed = self.closing.closed() => break closed,
                frame = stream.next() => frame,
            };
            let Some(frame) = frame else {
                break Closing::Finished;
            };
            let Some(configuration) = nexus.configuration() else {
                break Closing::Withdrawn;
            };
            let answer = Delivery::Answer(Nexus::answered(Nexus::subscribed(frame)));
            if self.deliver(answer, &configuration).await.is_err() {
                break Closing::Withdrawn;
            }
        };
        drop(stream);
        self.closing.close(concluded.clone());
        if let (Closing::Finished, Some(configuration)) = (concluded, nexus.configuration()) {
            let _ = self
                .deliver(Delivery::End(Conclusion::Completed), &configuration)
                .await;
        }
    }

    /// Ends the exchange with a fault it names.
    async fn faulted(
        &self,
        fault: ExchangeFault,
        configuration: &Nexus::Configuration,
    ) -> Continuation {
        let _ = self
            .deliver(Delivery::End(Conclusion::Faulted(fault)), configuration)
            .await;
        self.end().await;
        Continuation::Ended
    }

    async fn deliver(
        &self,
        delivery: Delivery<Nexus::Response>,
        configuration: &Nexus::Configuration,
    ) -> Result<(), ExchangeError> {
        let mut writing = self.writing.lock().await;
        writing
            .write_value_async(
                &delivery,
                configuration.transport_timeout(),
                configuration.frame_capacity(),
            )
            .await
    }

    /// Ends the connection: a subscription still open on it is abandoned, its
    /// reading stops and the peer reads the end of the stream.
    async fn end(&self) {
        use tokio::io::AsyncWriteExt;
        self.closing.close(Closing::Abandoned);
        self.ended.send_replace(true);
        let _ = self.writing.lock().await.shutdown().await;
    }
}
