//! One greeted Signal exchange: framing, delivery, and connection lifetime.

use std::future::Future;
use std::marker::PhantomData;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use nexus_exchange::{
    AdmissionAccess, AsyncFrameReading, AsyncValueWriting, ExchangeError, UnixAdmission,
};
use signal::{
    Conclusion, Delivery, Dispatch, ExchangeFault, FrameCapacity, Greeting, Restorable, Signal,
    Signalizable,
};

use crate::async_connection::{
    AsyncServingConnection, dispatched, fault_after_query, query_from_dispatch,
};
use crate::closing::{Closable, SubscriptionClosing};
use crate::generated::Closing;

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
        let deadline = admission.deadline();
        let Ok(greeted) = AsyncServingConnection::<Query, Response, _>::greeted(
            stream,
            deadline,
            FrameCapacity::default(),
        )
        .await
        else {
            return;
        };
        let (mut reading, writing) = greeted.into_socket().into_split();
        let connection = Arc::new(Self {
            writing: tokio::sync::Mutex::new(writing),
            closing: Arc::new(SubscriptionClosing::default()),
            ended: tokio::sync::watch::Sender::new(false),
            deadline,
            contract: PhantomData,
        });
        connection.exchange(&mut reading, answering).await;
        connection.end().await;
    }

    pub(crate) fn closing(&self) -> &Arc<SubscriptionClosing> {
        &self.closing
    }

    pub(crate) fn ended(&self) -> tokio::sync::watch::Receiver<bool> {
        self.ended.subscribe()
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
        let query = match query_from_dispatch(dispatched(read)) {
            Ok(Some(query)) => query,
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
        if let Some(fault) = fault_after_query(dispatched::<Query>(read)) {
            self.faulted(fault).await;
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
    async fn faulted(&self, fault: ExchangeFault) {
        let _ = self
            .deliver(Delivery::End(Conclusion::Faulted(fault)))
            .await;
        self.end().await;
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
