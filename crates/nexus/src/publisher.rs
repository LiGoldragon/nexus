//! The separate Kameo owner of subscription state and bounded history.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::pin::Pin;

use std::future::{Future, poll_fn};
use std::task::Poll;

use futures_util::stream::{self, StreamExt};
use kameo::{
    actor::{Actor, ActorRef, Spawn, WeakActorRef},
    mailbox::{self, MailboxReceiver, Signal},
    message::{Context, Message},
};
use signal::{Following, Frame};
use tokio::sync::{mpsc, watch};

use crate::{Capacity, CapacityRefusal, Publishing, Reached, Subscribable};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Position(pub(crate) u64);
impl Position {
    fn next(self) -> Self {
        Self(self.0.checked_add(1).expect("publisher position exhausted"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PullCount(NonZeroUsize);
impl PullCount {
    pub const ONE: Self = Self(NonZeroUsize::MIN);
    pub const fn new(count: NonZeroUsize) -> Self {
        Self(count)
    }
    pub(crate) const fn get(self) -> usize {
        self.0.get()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ValidatedCapacity(pub(crate) usize);

/// The configured, bounded number of durable commits awaiting this Publisher.
/// There is intentionally no default: product configuration must supply it.
#[derive(Clone, Copy)]
pub struct CommitQueueCapacity(NonZeroUsize);
impl CommitQueueCapacity {
    pub const fn new(value: NonZeroUsize) -> Self {
        Self(value)
    }
    const fn get(self) -> usize {
        self.0.get()
    }
}

/// The configured Kameo mailbox capacity for ordinary pull/open/resize/lifecycle work.
/// There is intentionally no default: product configuration must supply it.
#[derive(Clone, Copy)]
pub struct MailboxCapacity(NonZeroUsize);
impl MailboxCapacity {
    pub const fn new(value: NonZeroUsize) -> Self {
        Self(value)
    }
    const fn get(self) -> usize {
        self.0.get()
    }
}

pub(crate) fn checked_capacity(capacity: Capacity) -> Result<ValidatedCapacity, CapacityRefusal> {
    match usize::try_from(capacity.0) {
        Ok(0) => Err(CapacityRefusal::Zero),
        Ok(count) => Ok(ValidatedCapacity(count)),
        Err(_) => Err(CapacityRefusal::Negative),
    }
}

/// Library-private, generic messages. They are not domain, stored, or wire values.
pub(crate) struct PublisherPull {
    after: Position,
    count: usize,
}
impl PublisherPull {
    pub(crate) fn after(after: Position, count: usize) -> Self {
        Self { after, count }
    }
}
pub(crate) enum PullReply<State, Change> {
    Changes {
        through: Position,
        changes: Vec<Change>,
    },
    Lagged {
        position: Position,
        state: State,
    },
    Current,
}
pub(crate) struct PublisherOpen;

/// Matrix is the only strong holder of this bounded enqueue port. A successful
/// send means the complete durable change is enqueued, not that a subscriber ran.
pub(crate) struct CommitPort<Change> {
    sender: mpsc::Sender<Change>,
}
impl<Change: Send + 'static> CommitPort<Change> {
    pub(crate) async fn enqueue(&self, change: Change) -> Result<(), Change> {
        self.sender.send(change).await.map_err(|error| error.0)
    }
}

pub(crate) struct PublisherBinding<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    pub(crate) actor: ActorRef<Publisher<State, Change>>,
    pub(crate) commits: CommitPort<Change>,
}

/// The bound, typed capability a connection owner receives at Matrix startup.
/// It names one Publisher incarnation and owns no mutable registry/state.
#[derive(Clone)]
pub struct PublisherCapability<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    actor: ActorRef<Publisher<State, Change>>,
}
impl<State, Change> PublisherCapability<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    pub(crate) fn bound(actor: ActorRef<Publisher<State, Change>>) -> Self {
        Self { actor }
    }

    pub async fn open(
        &self,
    ) -> Result<signal::Stream<State, Change>, kameo::error::SendError<(), Infallible>> {
        self.actor
            .ask(PublisherOpen)
            .await
            .map_err(|error| error.map_msg(|_| ()))
    }

    pub async fn resize(
        &self,
        capacity: Capacity,
    ) -> Result<Result<Reached, CapacityRefusal>, kameo::error::SendError<(), Infallible>> {
        self.actor
            .ask(PublisherResize(capacity))
            .await
            .map_err(|error| error.map_msg(|_| ()))
    }
}
pub(crate) struct PublisherResize(pub(crate) Capacity);

/// There is no public or unbound Publisher construction path.
pub(crate) struct PublisherStart<State, Change> {
    state: State,
    capacity: ValidatedCapacity,
    pull_count: PullCount,
    commit_queue_capacity: CommitQueueCapacity,
    mailbox_capacity: MailboxCapacity,
    commits: Option<mpsc::Receiver<Change>>,
    change: PhantomData<fn(Change)>,
}
impl<State, Change> PublisherStart<State, Change> {
    pub(crate) fn new(
        state: State,
        capacity: ValidatedCapacity,
        pull_count: PullCount,
        commit_queue_capacity: CommitQueueCapacity,
        mailbox_capacity: MailboxCapacity,
    ) -> Self {
        Self {
            state,
            capacity,
            pull_count,
            commit_queue_capacity,
            mailbox_capacity,
            commits: None,
            change: PhantomData,
        }
    }
}

pub(crate) struct Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    position: Position,
    state: State,
    kept: VecDeque<(Position, Change)>,
    capacity: usize,
    pull_count: PullCount,
    wake: watch::Sender<()>,
    pull: WeakActorRef<Self>,
    // Receiver only: the Publisher never retains its own strong CommitPort sender.
    commits: Option<mpsc::Receiver<Change>>,
    // At most one ordinary mailbox signal is deferred while a pending commit
    // takes precedence. Holding it is bounded and does not create a sender cycle.
    deferred: Option<Signal<Self>>,
}

struct Registration<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    position: Position,
    state: State,
    wake: watch::Receiver<()>,
    pull: WeakActorRef<Publisher<State, Change>>,
    pull_count: PullCount,
}

impl<State, Change> Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    pub(crate) fn start(
        mut start: PublisherStart<State, Change>,
    ) -> PublisherBinding<State, Change> {
        let (sender, receiver) = mpsc::channel(start.commit_queue_capacity.get());
        start.commits = Some(receiver);
        let mailbox = mailbox::bounded(start.mailbox_capacity.get());
        let actor = Self::spawn_with_mailbox(start, mailbox);
        PublisherBinding {
            actor,
            commits: CommitPort { sender },
        }
    }
    fn state(&self) -> State {
        self.state.clone()
    }
    fn publish(&mut self, change: Change) -> Reached {
        self.position = self.position.next();
        self.state = State::after(self.state.clone(), change.clone());
        if self.kept.len() == self.capacity {
            self.kept.pop_front();
        }
        self.kept.push_back((self.position, change));
        self.wake.send_replace(());
        self.reached()
    }
    fn resize(&mut self, capacity: Capacity) -> Result<Reached, CapacityRefusal> {
        let capacity = checked_capacity(capacity)?;
        self.capacity = capacity.0;
        while self.kept.len() > self.capacity {
            self.kept.pop_front();
        }
        self.wake.send_replace(());
        Ok(self.reached())
    }
    fn open(&mut self) -> signal::Stream<State, Change> {
        let registration = self.register();
        let cursor = Cursor {
            position: registration.position,
            pending: VecDeque::new(),
            wake: registration.wake,
            pull: registration.pull,
            pull_count: registration.pull_count,
        };
        let following = stream::unfold(cursor, Cursor::advance);
        let frames: Pin<Box<dyn futures_util::Stream<Item = Frame<State, Change>> + Send>> =
            Box::pin(stream::iter([Frame::Opened(registration.state)]).chain(following));
        signal::Stream::from(frames)
    }
    fn pull(&self, request: PublisherPull) -> PullReply<State, Change> {
        assert!(
            request.count > 0,
            "a Publisher pull must request a positive batch"
        );
        if request.after == self.position {
            return PullReply::Current;
        }
        let Some((oldest, _)) = self.kept.front() else {
            return PullReply::Lagged {
                position: self.position,
                state: self.state.clone(),
            };
        };
        if request.after.next() < *oldest {
            return PullReply::Lagged {
                position: self.position,
                state: self.state.clone(),
            };
        }
        let start =
            usize::try_from(request.after.0 + 1 - oldest.0).expect("retained position fits usize");
        let changes: Vec<_> = self
            .kept
            .iter()
            .skip(start)
            .take(request.count)
            .map(|(_, change)| change.clone())
            .collect();
        let through =
            Position(request.after.0 + u64::try_from(changes.len()).expect("batch fits u64"));
        PullReply::Changes { through, changes }
    }
    fn register(&self) -> Registration<State, Change> {
        Registration {
            position: self.position,
            state: self.state.clone(),
            wake: self.wake.subscribe(),
            pull: self.pull.clone(),
            pull_count: self.pull_count,
        }
    }
    fn reached(&self) -> Reached {
        Reached(i64::try_from(self.wake.receiver_count()).unwrap_or(i64::MAX))
    }
}

enum NextInput<A: Actor, Change> {
    Signal(Option<Signal<A>>),
    Commit(Option<Change>),
}

impl<State, Change> Actor for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type Args = PublisherStart<State, Change>;
    type Error = Infallible;
    async fn on_start(args: Self::Args, actor_ref: ActorRef<Self>) -> Result<Self, Self::Error> {
        let (wake, _) = watch::channel(());
        Ok(Self {
            position: Position(0),
            state: args.state,
            kept: VecDeque::new(),
            capacity: args.capacity.0,
            pull_count: args.pull_count,
            wake,
            pull: actor_ref.downgrade(),
            commits: Some(
                args.commits
                    .expect("Publisher start supplies its commit receiver"),
            ),
            deferred: None,
        })
    }

    /// Kameo's supported multi-channel hook. Every durable commit waiting at
    /// the commit FIFO is folded before the next ordinary message dispatch.
    /// A lifecycle signal observed before an ordinary message interrupts this
    /// loop; Pull/Open/Resize never do.
    fn next(
        &mut self,
        _: WeakActorRef<Self>,
        mailbox_rx: &mut MailboxReceiver<Self>,
    ) -> impl Future<Output = Result<Option<Signal<Self>>, Self::Error>> + Send {
        async move {
            loop {
                // Check a lifecycle signal before taking a commit. A normal
                // message is held in the one-slot deferred field while every
                // commit currently waiting at the FIFO takes precedence.
                if self.deferred.is_none() {
                    match mailbox_rx.try_recv() {
                        Ok(
                            signal @ (Signal::Stop
                            | Signal::LinkDied { .. }
                            | Signal::SupervisorRestart
                            | Signal::StartupFinished
                            | Signal::Callback { .. }),
                        ) => return Ok(Some(signal)),
                        Ok(signal @ Signal::Message { .. }) => self.deferred = Some(signal),
                        Err(mpsc::error::TryRecvError::Empty) => {}
                        Err(mpsc::error::TryRecvError::Disconnected) => return Ok(None),
                    }
                }

                if let Some(commits) = self.commits.as_mut() {
                    match commits.try_recv() {
                        Ok(change) => {
                            self.publish(change);
                            // Drain until this bounded FIFO is empty. In
                            // particular, never dispatch a deferred Pull
                            // between members of the same queued commit run.
                            continue;
                        }
                        Err(mpsc::error::TryRecvError::Empty) => {}
                        // Tokio reports Disconnected only after every buffered
                        // change was received. Matrix was the sole sender, so
                        // a surviving capability cannot keep this incarnation
                        // alive once its durable handoff has drained.
                        Err(mpsc::error::TryRecvError::Disconnected) => return Ok(None),
                    }
                }
                if let Some(signal) = self.deferred.take() {
                    return Ok(Some(signal));
                }

                // Do not require Tokio's `macros` feature here. `poll_fn`
                // registers both bounded queues with the executor. When a
                // mailbox message and a commit are both ready, the message is
                // kept in the one-slot deferred field and the commit wins.
                let input = poll_fn(|context| match mailbox_rx.poll_recv(context) {
                    Poll::Ready(Some(signal @ Signal::Message { .. })) => {
                        if let Some(commits) = self.commits.as_mut() {
                            match commits.poll_recv(context) {
                                Poll::Ready(Some(change)) => {
                                    self.deferred = Some(signal);
                                    Poll::Ready(NextInput::Commit(Some(change)))
                                }
                                Poll::Ready(None) => Poll::Ready(NextInput::Commit(None)),
                                Poll::Pending => Poll::Ready(NextInput::Signal(Some(signal))),
                            }
                        } else {
                            Poll::Ready(NextInput::Signal(Some(signal)))
                        }
                    }
                    Poll::Ready(signal) => Poll::Ready(NextInput::Signal(signal)),
                    Poll::Pending => match self.commits.as_mut() {
                        Some(commits) => match commits.poll_recv(context) {
                            Poll::Ready(change) => Poll::Ready(NextInput::Commit(change)),
                            Poll::Pending => Poll::Pending,
                        },
                        None => Poll::Pending,
                    },
                })
                .await;

                match input {
                    NextInput::Signal(signal) => return Ok(signal),
                    NextInput::Commit(Some(change)) => {
                        self.publish(change);
                    }
                    NextInput::Commit(None) => return Ok(None),
                }
            }
        }
    }
}

impl<State, Change> Message<PublisherPull> for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type Reply = Result<PullReply<State, Change>, Infallible>;
    async fn handle(
        &mut self,
        pull: PublisherPull,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.pull(pull))
    }
}
impl<State, Change> Message<PublisherOpen> for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type Reply = Result<signal::Stream<State, Change>, Infallible>;
    async fn handle(
        &mut self,
        _: PublisherOpen,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.open())
    }
}
impl<State, Change> Message<PublisherResize> for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type Reply = Result<Result<Reached, CapacityRefusal>, Infallible>;
    async fn handle(
        &mut self,
        resize: PublisherResize,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.resize(resize.0))
    }
}

impl<State, Change> Subscribable for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type State = State;
    type Change = Change;
    fn state(&self) -> Self::State {
        self.state()
    }
}
impl<State, Change> Publishing for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type State = State;
    type Change = Change;
    fn publish(&mut self, c: Change) -> Reached {
        self.publish(c)
    }
    fn resize(&mut self, c: Capacity) -> Result<Reached, CapacityRefusal> {
        self.resize(c)
    }
    fn open(&mut self) -> signal::Stream<State, Change> {
        self.open()
    }
}

struct Cursor<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    position: Position,
    pending: VecDeque<Change>,
    wake: watch::Receiver<()>,
    pull: WeakActorRef<Publisher<State, Change>>,
    pull_count: PullCount,
}
impl<State, Change> Cursor<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    async fn advance(mut self) -> Option<(Frame<State, Change>, Self)> {
        loop {
            if let Some(change) = self.pending.pop_front() {
                return Some((Frame::Changed(change), self));
            }
            let reply = {
                let actor = self.pull.upgrade()?;
                actor
                    .ask(PublisherPull::after(self.position, self.pull_count.get()))
                    .await
                    .ok()?
            };
            match reply {
                PullReply::Changes { through, changes } => {
                    debug_assert!(!changes.is_empty());
                    self.position = through;
                    self.pending = changes.into();
                }
                PullReply::Lagged { position, state } => {
                    self.position = position;
                    return Some((Frame::Lagged(state), self));
                }
                PullReply::Current => {
                    if self.wake.changed().await.is_err() {
                        return None;
                    }
                }
            }
        }
    }
}
