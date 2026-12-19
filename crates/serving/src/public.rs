//! The public socket's connections.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use nexus_exchange::{AdmissionAccess, ExchangeError, Named, UnixAdmission, ValueRestoring};
use shared_translator::Caller;
use signal::{
    Conclusion, Delivery, Dispatch, ExchangeFault, FrameBody, FrameCapacity, FrameError, Greeting,
    HandshakeReceipt, Restorable, Signal, Signalizable,
};

use crate::asynchronous::{AsyncFrameReading, AsyncValueWriting};
use crate::closing::{Closable, SubscriptionClosing};
use crate::emission::EmissionLane;
use crate::generated::{Closing, Continuation};
use crate::listeners::AcceptedPublic;

/// How a public exchange is answered: once, or with every frame of a stream
/// until it finishes, or a readiness acknowledgement on a lasting connection.
pub enum Reply<Output, State, Change> {
    Once(Output),
    Subscribed(signal::Stream<State, Change>),
    /// Acknowledge the translator and hold the readiness connection open.
    Listening(Output, Arc<EmissionLane>),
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

/// One accepted public connection: its greeting, then its one exchange.
///
/// The connection is served on the runtime. The authority is the
/// connection's, taken from its peer credentials at accept. Its exchange is
/// answered by a task of its own, its attempt on the blocking pool; a
/// subscription goes on answering from its stream's task, woken by the next
/// frame or by its end. Meanwhile the connection is read only to learn that
/// the peer closed it, which abandons the exchange. Every frame is written
/// whole, one at a time, and a frame once begun is read within the
/// admission's frame deadline; every frame is bounded by Signal's largest. The
/// connection ends with its exchange.
pub struct PublicConnection<Nexus: PublicServing> {
    writing: tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>,
    /// The closing of the exchange's subscription, if it becomes one; closed
    /// Abandoned when the connection ends first.
    closing: Arc<SubscriptionClosing>,
    /// Set once the connection ends, which wakes its reading.
    ended: tokio::sync::watch::Sender<bool>,
    authority: Nexus::Authority,
    caller: Option<Caller>,
    /// How long a frame once begun may take, from the bootstrap admission.
    deadline: Duration,
}

pub trait ConnectionServing {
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
        let title = Nexus::Component::title().0;
        let AcceptedPublic {
            stream,
            authority,
            caller,
        } = accepted;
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
            deadline: admission.deadline(),
        });
        if let Continuation::Going = connection.greeted(&mut reading).await {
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
    /// Reads the greeting, the connection's first frame, within the frame
    /// deadline, and settles the contract or refuses it.
    async fn greeted(&self, reading: &mut tokio::net::unix::OwnedReadHalf) -> Continuation {
        let read = reading
            .read_frame_within_async(self.deadline, FrameCapacity::default())
            .await;
        match Self::dispatched(read) {
            Ok(Some(Dispatch::Greet(greeting))) => {
                let receipt = <Nexus::Query as Greeting>::receipt(&greeting);
                let settled = matches!(receipt, HandshakeReceipt::Greeted(_));
                match self.deliver(Delivery::Greeted(receipt)).await {
                    Ok(()) if settled => Continuation::Going,
                    _ => Continuation::Ended,
                }
            }
            Ok(Some(Dispatch::Query(_))) => self.faulted(ExchangeFault::GreetingExpected).await,
            Ok(None) => Continuation::Ended,
            Err(fault) => self.faulted(fault).await,
        }
    }

    /// Reads the connection's one query, admits it and answers it on a task of
    /// its own, then reads the connection until the exchange ends.
    async fn exchange(
        self: &Arc<Self>,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        nexus: &Nexus,
    ) {
        let read = reading
            .read_frame_after_idle_async(self.deadline, FrameCapacity::default())
            .await;
        let query = match Self::dispatched(read) {
            Ok(Some(Dispatch::Query(query))) => query,
            Ok(Some(Dispatch::Greet(_))) => {
                self.faulted(ExchangeFault::GreetingRepeated).await;
                return;
            }
            Ok(None) => return,
            Err(fault) => {
                self.faulted(fault).await;
                return;
            }
        };
        let (grant, input) = nexus.admitted(&self.authority, self.caller.as_ref(), query);
        let configuration = nexus.configuration();
        let ended = self.ended.subscribe();
        tokio::spawn(Arc::clone(self).exchanged(nexus.clone(), grant, input, configuration));
        self.watched(reading, ended).await;
    }

    /// Reads the connection after its query, until the exchange ends, only to
    /// learn that the peer closed it. A frame after the query breaks the
    /// protocol, and the exchange ends faulted, naming what came.
    async fn watched(
        &self,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        mut ended: tokio::sync::watch::Receiver<bool>,
    ) {
        let read = tokio::select! {
            biased;
            _ = ended.wait_for(|ended| *ended) => return,
            read = reading
                .read_frame_after_idle_async(self.deadline, FrameCapacity::default()) => read,
        };
        let fault = match Self::dispatched(read) {
            Ok(None) => return,
            Ok(Some(Dispatch::Greet(_))) => ExchangeFault::GreetingRepeated,
            Ok(Some(Dispatch::Query(_))) => ExchangeFault::QueryRepeated,
            Err(fault) => fault,
        };
        self.faulted(fault).await;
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
            Ok(Reply::Once(output)) => self.answer(output).await,
            Ok(Reply::Subscribed(stream)) => self.subscribed(&nexus, grant, stream).await,
            Ok(Reply::Listening(acknowledged, lane)) => self.listening(acknowledged, lane).await,
            Err(error) => eprintln!(
                "{} public attempt failed: {error}",
                Nexus::Component::title().0
            ),
        }
        self.end().await;
    }

    /// The successful acknowledgement lets the lane emit while this
    /// exchange is alive. The exchange ends only when its connection ends.
    async fn listening(&self, acknowledged: Nexus::Output, lane: Arc<EmissionLane>) {
        let mut ended = self.ended.subscribe();
        if self
            .deliver(Delivery::Answer(Nexus::answered(acknowledged)))
            .await
            .is_ok()
        {
            lane.acknowledged(ended.clone());
            let _ = ended.wait_for(|ended| *ended).await;
        }
    }

    /// Answers a one-answer exchange with its one answer, then ends it
    /// Completed, as every exchange ends.
    async fn answer(&self, output: Nexus::Output) {
        if self
            .deliver(Delivery::Answer(Nexus::answered(output)))
            .await
            .is_ok()
        {
            let _ = self.deliver(Delivery::End(Conclusion::Completed)).await;
        }
    }

    /// Carries a subscription's stream, once the Nexus has registered it.
    async fn subscribed(
        &self,
        nexus: &Nexus,
        grant: Nexus::Grant,
        stream: signal::Stream<Nexus::State, Nexus::Change>,
    ) {
        nexus.carried(&grant, &self.closing);
        self.follow(stream).await;
    }

    /// Sends each frame of the stream as one answer, until the stream
    /// finishes or the subscription closes, and concludes it as its closing
    /// says: a stream that finished ends the exchange Completed; a subscriber
    /// whose authority is gone, or who abandoned it, is sent nothing more.
    async fn follow(&self, mut stream: signal::Stream<Nexus::State, Nexus::Change>) {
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
            let answer = Delivery::Answer(Nexus::answered(Nexus::subscribed(frame)));
            if self.deliver(answer).await.is_err() {
                break Closing::Withdrawn;
            }
        };
        drop(stream);
        self.closing.close(concluded.clone());
        if matches!(concluded, Closing::Finished) {
            let _ = self.deliver(Delivery::End(Conclusion::Completed)).await;
        }
    }

    /// Ends the exchange with a fault it names.
    async fn faulted(&self, fault: ExchangeFault) -> Continuation {
        let _ = self
            .deliver(Delivery::End(Conclusion::Faulted(fault)))
            .await;
        self.end().await;
        Continuation::Ended
    }

    async fn deliver(&self, delivery: Delivery<Nexus::Response>) -> Result<(), ExchangeError> {
        let mut writing = self.writing.lock().await;
        writing
            .write_value_async(&delivery, self.deadline, FrameCapacity::default())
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
