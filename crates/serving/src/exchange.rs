//! One greeted Signal exchange: framing, delivery, and connection lifetime.

use std::future::Future;
use std::marker::PhantomData;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use nexus_exchange::{AdmissionAccess, ExchangeError, UnixAdmission, ValueRestoring};
use signal::{
    Conclusion, Delivery, Dispatch, ExchangeFault, FrameBody, FrameCapacity, FrameError, Greeting,
    HandshakeReceipt, Restorable, Signal, Signalizable,
};

use crate::asynchronous::{AsyncFrameReading, AsyncValueWriting};
use crate::closing::{Closable, SubscriptionClosing};
use crate::generated::{Closing, Continuation};

pub(crate) struct ExchangeConnection<Query, Response> {
    writing: tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>,
    closing: Arc<SubscriptionClosing>,
    ended: tokio::sync::watch::Sender<bool>,
    deadline: Duration,
    contract: PhantomData<fn(Query) -> Response>,
}

impl<Query, Response> ExchangeConnection<Query, Response>
where
    Query: Greeting + Send + 'static,
    Response: 'static,
    Dispatch<Query>: rkyv::Archive,
    Signal<Dispatch<Query>>: Restorable<Dispatch<Query>>,
    Delivery<Response>: Signalizable,
{
    pub(crate) async fn serve<Answering>(
        stream: UnixStream,
        admission: UnixAdmission,
        title: String,
        answering: impl FnOnce(Arc<Self>, Query) -> Answering + Send + 'static,
    ) where
        Answering: Future<Output = ()> + Send + 'static,
    {
        let stream = match stream
            .set_nonblocking(true)
            .and_then(|()| tokio::net::UnixStream::from_std(stream))
        {
            Ok(stream) => stream,
            Err(error) => {
                eprintln!("{title} connection failed: {error}");
                return;
            }
        };
        let (mut reading, writing) = stream.into_split();
        let connection = Arc::new(Self {
            writing: tokio::sync::Mutex::new(writing),
            closing: Arc::new(SubscriptionClosing::default()),
            ended: tokio::sync::watch::Sender::new(false),
            deadline: admission.deadline(),
            contract: PhantomData,
        });
        if let Continuation::Going = connection.greeted(&mut reading).await {
            connection.exchange(&mut reading, answering).await;
        }
        connection.end().await;
    }

    pub(crate) fn closing(&self) -> &Arc<SubscriptionClosing> {
        &self.closing
    }

    pub(crate) fn ended(&self) -> tokio::sync::watch::Receiver<bool> {
        self.ended.subscribe()
    }

    /// Reads the greeting, the connection's first frame, within the frame
    /// deadline, and settles the contract or refuses it.
    async fn greeted(&self, reading: &mut tokio::net::unix::OwnedReadHalf) -> Continuation {
        let read = reading
            .read_frame_within_async(self.deadline, FrameCapacity::default())
            .await;
        match Self::dispatched(read) {
            Ok(Some(Dispatch::Greet(greeting))) => {
                let receipt = <Query as Greeting>::receipt(&greeting);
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

    /// Reads the connection's one query, answers it on a task of
    /// its own, then reads the connection until the exchange ends.
    async fn exchange<Answering: Future<Output = ()> + Send + 'static>(
        self: &Arc<Self>,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        answering: impl FnOnce(Arc<Self>, Query) -> Answering,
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
        let ended = self.ended();
        let connection = Arc::clone(self);
        let answer = answering(Arc::clone(self), query);
        tokio::spawn(async move {
            answer.await;
            connection.end().await;
        });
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
    ) -> Result<Option<Dispatch<Query>>, ExchangeFault> {
        match read {
            Ok(Some(body)) => body
                .restored::<Dispatch<Query>>()
                .map(Some)
                .map_err(|_| ExchangeFault::UnreadableQuery),
            Ok(None) | Err(FrameError::Io(_)) => Ok(None),
            Err(FrameError::BodyTooLarge { .. }) => Err(ExchangeFault::UnreadableQuery),
        }
    }

    /// Answers a one-answer exchange with its one answer, then ends it
    /// Completed, as every exchange ends.
    pub(crate) async fn answer(&self, output: Response) {
        if self.deliver(Delivery::Answer(output)).await.is_ok() {
            let _ = self.deliver(Delivery::End(Conclusion::Completed)).await;
        }
    }

    /// Sends each frame of the stream as one answer, until the stream
    /// finishes or the subscription closes, and concludes it as its closing
    /// says: a stream that finished ends the exchange Completed; a subscriber
    /// whose authority is gone, or who abandoned it, is sent nothing more.
    pub(crate) async fn follow<State, Change>(
        &self,
        mut stream: signal::Stream<State, Change>,
        subscribed: impl Fn(signal::Frame<State, Change>) -> Response,
    ) {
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
            let answer = Delivery::Answer(subscribed(frame));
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

    pub(crate) async fn deliver(&self, delivery: Delivery<Response>) -> Result<(), ExchangeError> {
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
