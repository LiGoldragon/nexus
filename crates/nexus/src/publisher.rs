//! The separate Kameo owner of subscription state and bounded history.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::pin::Pin;

use futures_util::stream::{self, StreamExt};
use kameo::{
    actor::{Actor, ActorRef, Spawn, WeakActorRef},
    message::{Context, Message},
};
use signal::{Following, Frame};
use tokio::sync::watch;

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
pub(crate) struct PublisherPublish<Change>(pub(crate) Change);
pub(crate) struct PublisherOpen;
pub(crate) struct PublisherRead;
pub(crate) struct PublisherResize(pub(crate) Capacity);

/// There is no public or unbound Publisher construction path.
pub(crate) struct PublisherStart<State, Change> {
    state: State,
    capacity: ValidatedCapacity,
    pull_count: PullCount,
    change: PhantomData<fn(Change)>,
}
impl<State, Change> PublisherStart<State, Change> {
    pub(crate) fn new(state: State, capacity: ValidatedCapacity, pull_count: PullCount) -> Self {
        Self {
            state,
            capacity,
            pull_count,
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
    pub(crate) fn start(start: PublisherStart<State, Change>) -> ActorRef<Self> {
        Self::spawn(start)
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
        })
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
impl<State, Change> Message<PublisherPublish<Change>> for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type Reply = Result<Reached, Infallible>;
    async fn handle(
        &mut self,
        change: PublisherPublish<Change>,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.publish(change.0))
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
impl<State, Change> Message<PublisherRead> for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + 'static,
    Change: Clone + Send + 'static,
{
    type Reply = Result<State, Infallible>;
    async fn handle(
        &mut self,
        _: PublisherRead,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.state())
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
