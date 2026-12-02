//! The public socket's connections.

use std::future::Future;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_exchange::lane::PeerCalling;
use nexus_exchange::{ExchangeError, Named, ValueRestoring};
use shared_translator::Caller;
use signal::{
    Contracted, Delivery, Dispatch, Ending, ExchangeFault, ExchangeId, ExchangeLedger,
    ExchangeTracking, Exchanged, FrameCapacity, FrameError, Greeted, HandshakeReceipt, Opening,
    Restorable, Signal, Signalizable,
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

    /// Admits one exchange of a connection admitted under `authority` from
    /// `caller`, the peer's own credentials. `None` ends the connection
    /// unanswered.
    fn admitted(
        &self,
        authority: &Self::Authority,
        caller: &Caller,
        query: Self::Query,
    ) -> Option<(Self::Grant, Self::Input)>;

    /// Answers one admitted exchange. It runs on the runtime's blocking pool,
    /// so a slow attempt holds no other exchange back.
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

/// One accepted public connection: one greeting, then any number of
/// exchanges.
///
/// The connection is served on the runtime. The authority is the
/// connection's, taken from its peer credentials at accept. Each exchange is
/// answered by a task of its own, its attempt on the blocking pool; a
/// subscription goes on answering on its exchange from its stream's task,
/// woken by the next frame or by its end. Every frame is written whole, one
/// at a time, within the configured transport timeout.
pub struct PublicConnection<Nexus: PublicServing> {
    writing: tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>,
    /// Admission and cancellation have one lifetime, including the time
    /// between opening an exchange and learning that its answer is a stream.
    exchanges: Mutex<Option<OpenExchanges>>,
    /// Set once the connection ends, which wakes its reading.
    ended: tokio::sync::watch::Sender<bool>,
    authority: Nexus::Authority,
    caller: Caller,
}

/// The cancellation handle belongs to this opening, not to its reusable wire id.
#[derive(Clone)]
struct OpenExchange {
    exchange: ExchangeId,
    closing: Arc<SubscriptionClosing>,
}

#[derive(Default)]
struct OpenExchanges {
    ledger: ExchangeLedger,
    openings: Vec<OpenExchange>,
}

impl OpenExchanges {
    fn admit(&mut self, exchange: ExchangeId) -> Result<OpenExchange, ExchangeFault> {
        self.ledger.admit(exchange)?;
        let opening = OpenExchange {
            exchange,
            closing: Arc::new(SubscriptionClosing::default()),
        };
        self.openings.push(opening.clone());
        Ok(opening)
    }

    fn abandon(&mut self, exchange: ExchangeId) -> Result<(), ExchangeFault> {
        self.ledger.release(exchange)?;
        self.openings.retain(|opening| {
            if opening.exchange == exchange {
                opening.closing.close(Closing::Abandoned);
                false
            } else {
                true
            }
        });
        Ok(())
    }

    /// A late answer cannot conclude a newer use of the same wire id.
    fn finish(&mut self, opening: &OpenExchange) -> bool {
        let Some(at) = self
            .openings
            .iter()
            .position(|active| Arc::ptr_eq(&active.closing, &opening.closing))
        else {
            return false;
        };
        self.openings.swap_remove(at);
        self.ledger.release(opening.exchange).is_ok()
    }
}

impl Drop for OpenExchanges {
    fn drop(&mut self) {
        for opening in &self.openings {
            opening.closing.close(Closing::Abandoned);
        }
    }
}

pub trait ConnectionServing {
    type Nexus: PublicServing;

    /// Serves an accepted connection until the peer closes it or breaks the
    /// protocol. The greeting must arrive within the transport timeout;
    /// after it the connection may be quiet for as long as the peer likes.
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
            exchanges: Mutex::new(Some(OpenExchanges::default())),
            ended: tokio::sync::watch::Sender::new(false),
            authority,
            caller,
        });
        if let Continuation::Going = connection.greeted(&mut reading, &configuration).await {
            connection.listen(&mut reading, &nexus).await;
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
        let Ok(Some(body)) = read else {
            return Continuation::Ended;
        };
        match body.restored::<Dispatch<Nexus::Query>>() {
            Ok(Dispatch::Greet(greeting)) => {
                let receipt = <Nexus::Query as Contracted>::receipt(&greeting);
                let settled = matches!(receipt, HandshakeReceipt::Greeted(_));
                if self
                    .deliver(Delivery::Greeted(receipt), configuration)
                    .await
                    .is_err()
                    || !settled
                {
                    return Continuation::Ended;
                }
                if let Some(exchanges) = self
                    .exchanges
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_mut()
                {
                    let _ = exchanges.ledger.greet();
                }
                Continuation::Going
            }
            Ok(_) => {
                self.faulted(
                    Ending::connection_faulted(ExchangeFault::GreetingExpected),
                    configuration,
                )
                .await
            }
            Err(_) => {
                self.faulted(
                    Ending::connection_faulted(ExchangeFault::UnreadableQuery),
                    configuration,
                )
                .await
            }
        }
    }

    /// Reads the greeted connection's frames until it ends.
    async fn listen(
        self: &Arc<Self>,
        reading: &mut tokio::net::unix::OwnedReadHalf,
        nexus: &Nexus,
    ) {
        let mut ended = self.ended.subscribe();
        loop {
            let Some(configuration) = nexus.configuration() else {
                return;
            };
            let read = tokio::select! {
                biased;
                _ = ended.changed() => return,
                read = reading.read_frame_after_idle_async(
                    configuration.transport_timeout(),
                    configuration.frame_capacity(),
                ) => read,
            };
            let body = match read {
                Ok(Some(body)) => body,
                Ok(None) | Err(FrameError::Io(_)) => return,
                Err(FrameError::BodyTooLarge { .. }) => {
                    self.faulted(
                        Ending::connection_faulted(ExchangeFault::UnreadableQuery),
                        &configuration,
                    )
                    .await;
                    return;
                }
            };
            let continuation = match body.restored::<Dispatch<Nexus::Query>>() {
                Err(_) => {
                    self.faulted(
                        Ending::connection_faulted(ExchangeFault::UnreadableQuery),
                        &configuration,
                    )
                    .await
                }
                Ok(Dispatch::Greet(_)) => {
                    self.faulted(
                        Ending::connection_faulted(ExchangeFault::GreetingRepeated),
                        &configuration,
                    )
                    .await
                }
                Ok(Dispatch::Open(opening)) => self.opened(nexus, opening, configuration).await,
                Ok(Dispatch::Abandon(exchange)) => self.abandoned(exchange, &configuration).await,
            };
            if let Continuation::Ended = continuation {
                return;
            }
        }
    }

    async fn opened(
        self: &Arc<Self>,
        nexus: &Nexus,
        opening: Opening<Nexus::Query>,
        configuration: Arc<Nexus::Configuration>,
    ) -> Continuation {
        let exchange = opening.exchange;
        let admitted = self
            .exchanges
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
            .map(|exchanges| exchanges.admit(exchange));
        let active = match admitted {
            None => return Continuation::Ended,
            Some(Ok(active)) => active,
            Some(Err(fault)) => {
                let ending = Ending::faulted(exchange, fault);
                if ending.is_connection_wide() {
                    return self.faulted(ending, &configuration).await;
                }
                return match self.deliver(Delivery::End(ending), &configuration).await {
                    Ok(()) => Continuation::Going,
                    Err(_) => Continuation::Ended,
                };
            }
        };
        // The authority is the connection's: the Nexus admits every exchange
        // under it again, and an exchange it does not admit ends the
        // connection unanswered.
        let Some((grant, input)) = nexus.admitted(&self.authority, &self.caller, opening.query)
        else {
            return Continuation::Ended;
        };
        tokio::spawn(Arc::clone(self).exchanged(
            nexus.clone(),
            active,
            grant,
            input,
            configuration,
        ));
        Continuation::Going
    }

    /// Answers one exchange: its attempt runs on the blocking pool, and its
    /// answer is given once or as the stream's frames.
    async fn exchanged(
        self: Arc<Self>,
        nexus: Nexus,
        opening: OpenExchange,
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
            Ok(Reply::Once(output)) => self.answer(&opening, output, &configuration).await,
            Ok(Reply::Subscribed(stream)) => self.subscribed(&nexus, &opening, grant, stream).await,
            Err(error) => {
                eprintln!(
                    "{} public attempt failed: {error}",
                    Nexus::Component::title().0
                );
                self.end().await;
            }
        }
    }

    /// Carries a subscription's stream on its exchange, once the Nexus has
    /// registered it.
    async fn subscribed(
        self: &Arc<Self>,
        nexus: &Nexus,
        opening: &OpenExchange,
        grant: Nexus::Grant,
        stream: signal::Stream<Nexus::State, Nexus::Change>,
    ) {
        if !opening.closing.is_open() {
            return;
        }
        if !nexus.carried(&grant, &opening.closing) {
            self.end().await;
            return;
        }
        self.follow(nexus, opening, stream).await;
    }

    /// Sends each frame of the stream as one answer on its exchange, until
    /// the stream finishes or the subscription closes.
    async fn follow(
        &self,
        nexus: &Nexus,
        opening: &OpenExchange,
        mut stream: signal::Stream<Nexus::State, Nexus::Change>,
    ) {
        use futures_util::StreamExt;
        let concluded = loop {
            let frame = tokio::select! {
                biased;
                closed = opening.closing.closed() => break closed,
                frame = stream.next() => frame,
            };
            let Some(frame) = frame else {
                break Closing::Finished;
            };
            let Some(configuration) = nexus.configuration() else {
                break Closing::Withdrawn;
            };
            let output = Nexus::subscribed(frame);
            if self.stream(opening, output, &configuration).await.is_err() {
                break Closing::Withdrawn;
            }
        };
        drop(stream);
        self.conclude(opening, concluded, nexus).await;
    }

    async fn abandoned(
        &self,
        exchange: ExchangeId,
        configuration: &Nexus::Configuration,
    ) -> Continuation {
        let released = self
            .exchanges
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
            .map(|exchanges| exchanges.abandon(exchange));
        match released {
            None => Continuation::Ended,
            Some(Ok(())) => Continuation::Going,
            Some(Err(fault)) => {
                let ending = Ending::faulted(exchange, fault);
                if ending.is_connection_wide() {
                    return self.faulted(ending, configuration).await;
                }
                match self.deliver(Delivery::End(ending), configuration).await {
                    Ok(()) => Continuation::Going,
                    Err(_) => Continuation::Ended,
                }
            }
        }
    }

    /// Answers a one-answer exchange with its one answer, then ends it
    /// Completed, as every exchange ends. An exchange the peer abandoned
    /// meanwhile is not answered.
    async fn answer(
        &self,
        opening: &OpenExchange,
        output: Nexus::Output,
        configuration: &Nexus::Configuration,
    ) {
        if !self.finish(opening) {
            return;
        }
        let exchange = opening.exchange;
        let delivered = match self
            .deliver(Self::answered(exchange, output), configuration)
            .await
        {
            Ok(()) => {
                self.deliver(Delivery::End(Ending::completed(exchange)), configuration)
                    .await
            }
            Err(error) => Err(error),
        };
        if delivered.is_err() {
            self.end().await;
        }
    }

    /// Sends one more answer on a subscription's exchange.
    async fn stream(
        &self,
        opening: &OpenExchange,
        output: Nexus::Output,
        configuration: &Nexus::Configuration,
    ) -> Result<(), ExchangeError> {
        if !opening.closing.is_open() {
            return Ok(());
        }
        self.deliver(Self::answered(opening.exchange, output), configuration)
            .await
    }

    fn finish(&self, opening: &OpenExchange) -> bool {
        self.exchanges
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
            .is_some_and(|exchanges| exchanges.finish(opening))
    }

    /// A stream that finished ends its exchange Completed. Withdrawing the
    /// grant of a still-active subscription ends the connection.
    async fn conclude(&self, opening: &OpenExchange, closing: Closing, nexus: &Nexus) {
        if !self.finish(opening) {
            return;
        }
        let exchange = opening.exchange;
        match closing {
            Closing::Abandoned => {}
            Closing::Finished => {
                let Some(configuration) = nexus.configuration() else {
                    return self.end().await;
                };
                let ending = Delivery::End(Ending::completed(exchange));
                if self.deliver(ending, &configuration).await.is_err() {
                    self.end().await;
                }
            }
            Closing::Withdrawn => self.end().await,
        }
    }

    fn answered(exchange: ExchangeId, output: Nexus::Output) -> Delivery<Nexus::Response> {
        Delivery::Answer(signal::Answer {
            exchange,
            response: Nexus::answered(output),
        })
    }

    /// Ends the connection with a fault it names.
    async fn faulted(&self, ending: Ending, configuration: &Nexus::Configuration) -> Continuation {
        let _ = self.deliver(Delivery::End(ending), configuration).await;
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

    /// Ends the connection: every subscription on it is abandoned, its
    /// reading stops and the peer reads the end of the stream.
    async fn end(&self) {
        use tokio::io::AsyncWriteExt;
        self.exchanges
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        self.ended.send_replace(true);
        let _ = self.writing.lock().await.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abandoning_a_pending_answer_closes_only_that_opening() {
        let mut exchanges = OpenExchanges::default();
        exchanges.ledger.greet().unwrap();
        let id = ExchangeId(1);
        let pending = exchanges.admit(id).unwrap();
        exchanges.abandon(id).unwrap();
        let next = exchanges.admit(id).unwrap();

        assert!(!pending.closing.is_open());
        assert!(!exchanges.finish(&pending));
        assert!(next.closing.is_open());
        assert!(exchanges.finish(&next));
    }

    #[test]
    fn abandoning_a_carried_stream_notifies_its_existing_watcher() {
        let mut exchanges = OpenExchanges::default();
        exchanges.ledger.greet().unwrap();
        let carried = exchanges.admit(ExchangeId(1)).unwrap();
        let watching = carried.closing.closed();
        exchanges.abandon(carried.exchange).unwrap();
        assert!(matches!(
            futures_util::FutureExt::now_or_never(watching),
            Some(Closing::Abandoned)
        ));
    }
}
