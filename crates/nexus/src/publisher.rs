//! Actor-confined publication for a Matrix.
//!
//! `Publisher` has no shared ownership and no locks. It is a field of its
//! Matrix actor, which is consequently the sole owner of the current record,
//! retained changes, registrations, and capacity. A returned stream retains
//! only its private cursor, a level-triggered wake receiver, and a weak pull
//! port; it cannot keep the actor alive.
//!
//! This first binding is deliberately Matrix-only: an independent owner needs
//! a library-internal typed generic pull-port contract before it can bind this
//! publisher; it is neither Ethos-generated nor a stored or wire value.

use std::collections::VecDeque;
use std::pin::Pin;

use futures_util::stream::{self, StreamExt};
use kameo::actor::WeakActorRef;
use signal::{Following, Frame};
use tokio::sync::watch;

use crate::{
    Capacity, CapacityRefusal, Publishing, Reached, Subscribable,
    matrix::{Matrix, Memorizable, Position, Pull, PullCount, PullReply},
};

/// The Matrix-owned standing record and bounded change history.
pub struct Publisher<Record: Memorizable> {
    position: Position,
    record: Record,
    kept: VecDeque<(Position, Record::Change)>,
    capacity: usize,
    pull_count: PullCount,
    wake: watch::Sender<()>,
    pull: WeakActorRef<Matrix<Record>>,
}

/// One newly opened stream's exact starting point.
pub(crate) struct Registration<Record: Memorizable> {
    pub(crate) position: Position,
    pub(crate) record: Record,
    pub(crate) wake: watch::Receiver<()>,
    pub(crate) pull: WeakActorRef<Matrix<Record>>,
    pub(crate) pull_count: PullCount,
}

pub(crate) struct ValidatedCapacity(usize);

pub(crate) fn checked_capacity(capacity: Capacity) -> Result<ValidatedCapacity, CapacityRefusal> {
    match usize::try_from(capacity.0) {
        Ok(0) => Err(CapacityRefusal::Zero),
        Ok(count) => Ok(ValidatedCapacity(count)),
        Err(_) => Err(CapacityRefusal::Negative),
    }
}

impl<Record: Memorizable> Subscribable for Publisher<Record> {
    type State = Record;
    type Change = Record::Change;

    fn state(&self) -> Self::State {
        self.record()
    }
}

impl<Record: Memorizable> Publishing for Publisher<Record> {
    type State = Record;
    type Change = Record::Change;

    fn publish(&mut self, change: Self::Change) -> Reached {
        Publisher::publish(self, change)
    }

    fn resize(&mut self, capacity: Capacity) -> Result<Reached, CapacityRefusal> {
        Publisher::resize(self, capacity)
    }

    fn open(&mut self) -> signal::Stream<Self::State, Self::Change> {
        Publisher::open(self)
    }
}

impl<Record: Memorizable> Publisher<Record> {
    pub(crate) fn new(
        record: Record,
        capacity: ValidatedCapacity,
        pull_count: PullCount,
        pull: WeakActorRef<Matrix<Record>>,
    ) -> Self {
        let (wake, _) = watch::channel(());
        Self {
            position: Position(0),
            record,
            kept: VecDeque::new(),
            capacity: capacity.0,
            pull_count,
            wake,
            pull,
        }
    }

    pub(crate) fn record(&self) -> Record {
        self.record.clone()
    }

    pub(crate) fn publish(&mut self, change: Record::Change) -> Reached {
        self.position = self.position.next();
        self.record = Record::after(self.record.clone(), change.clone());
        if self.kept.len() == self.capacity {
            self.kept.pop_front();
        }
        self.kept.push_back((self.position, change));
        self.wake.send_replace(());
        self.reached()
    }

    pub(crate) fn resize(&mut self, capacity: Capacity) -> Result<Reached, CapacityRefusal> {
        let capacity = checked_capacity(capacity)?;
        self.capacity = capacity.0;
        while self.kept.len() > self.capacity {
            self.kept.pop_front();
        }
        self.wake.send_replace(());
        Ok(self.reached())
    }

    pub(crate) fn open(&mut self) -> signal::Stream<Record, Record::Change> {
        let registration = self.register();
        let cursor = Cursor {
            position: registration.position,
            pending: VecDeque::new(),
            wake: registration.wake,
            pull: registration.pull,
            pull_count: registration.pull_count,
        };
        let following = stream::unfold(cursor, Cursor::advance);
        let frames: Pin<
            Box<dyn futures_util::Stream<Item = Frame<Record, Record::Change>> + Send>,
        > = Box::pin(stream::iter([Frame::Opened(registration.record)]).chain(following));
        signal::Stream::from(frames)
    }

    pub(crate) fn pull(&self, after: Position, count: usize) -> PullReply<Record> {
        assert!(count > 0, "a Matrix pull must request a positive batch");
        if after == self.position {
            return PullReply::Current;
        }
        let Some((oldest, _)) = self.kept.front() else {
            return PullReply::Lagged {
                position: self.position,
                record: self.record.clone(),
            };
        };
        if after.next() < *oldest {
            return PullReply::Lagged {
                position: self.position,
                record: self.record.clone(),
            };
        }
        let start = usize::try_from(after.0 + 1 - oldest.0).expect("retained position fits usize");
        let changes: Vec<_> = self
            .kept
            .iter()
            .skip(start)
            .take(count)
            .map(|(_, change)| change.clone())
            .collect();
        let through = Position(after.0 + u64::try_from(changes.len()).expect("batch fits u64"));
        PullReply::Changes { through, changes }
    }

    fn register(&self) -> Registration<Record> {
        Registration {
            position: self.position,
            record: self.record.clone(),
            wake: self.wake.subscribe(),
            pull: self.pull.clone(),
            pull_count: self.pull_count,
        }
    }

    fn reached(&self) -> Reached {
        Reached(i64::try_from(self.wake.receiver_count()).unwrap_or(i64::MAX))
    }
}

struct Cursor<Record: Memorizable> {
    position: Position,
    pending: VecDeque<Record::Change>,
    wake: watch::Receiver<()>,
    pull: WeakActorRef<Matrix<Record>>,
    pull_count: PullCount,
}

impl<Record: Memorizable> Cursor<Record> {
    async fn advance(mut self) -> Option<(Frame<Record, Record::Change>, Self)> {
        loop {
            if let Some(change) = self.pending.pop_front() {
                return Some((Frame::Changed(change), self));
            }
            let reply = {
                let actor = self.pull.upgrade()?;
                actor
                    .ask(Pull::after(self.position, self.pull_count.get()))
                    .await
                    .ok()?
            };
            match reply {
                PullReply::Changes { through, changes } => {
                    debug_assert!(!changes.is_empty());
                    self.position = through;
                    self.pending = changes.into();
                }
                PullReply::Lagged { position, record } => {
                    self.position = position;
                    return Some((Frame::Lagged(record), self));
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
