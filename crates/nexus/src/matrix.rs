//! The one Kameo actor that owns a memorized family and its publication.
//!
//! Generated domain `Change` and `Read` messages call the typed operations in
//! this module. The only handwritten Matrix message is the private `Pull`
//! used by subscription streams; it is not a domain envelope.

use std::marker::PhantomData;

use kameo::{
    actor::{Actor, ActorRef, Spawn},
    message::{Context, Message},
    reply::ReplyError,
};

use crate::{
    Capacity, CapacityRefusal, Reached,
    publisher::{Publisher, checked_capacity},
};

/// What a generated record family supplies to its Matrix actor.
///
/// This is the provisional hand-written spelling of the Library-generated
/// contract. Matrix is started on Kameo's dedicated blocking thread, remains
/// the only owner of the backend, and adopts only the exact record returned by
/// a successful commit.
pub trait Memorizable: Clone + Send + Sync + 'static {
    type Change: Clone + Send + Sync + 'static;
    type Backend: Send + 'static;
    type Refusal: ReplyError;

    fn load(backend: &mut Self::Backend) -> Result<Self, Self::Refusal>;
    fn commit(backend: &mut Self::Backend, change: &Self::Change) -> Result<Self, Self::Refusal>;
}

/// A cursor private to a live subscription; never a wire value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Position(pub(crate) u64);

impl Position {
    pub(crate) fn next(self) -> Self {
        Self(self.0.checked_add(1).expect("publisher position exhausted"))
    }
}

/// The Matrix's internal bounded pull request. It is deliberately not a
/// generated domain message.
pub(crate) struct Pull {
    after: Position,
    count: usize,
}

impl Pull {
    pub(crate) fn after(after: Position, count: usize) -> Self {
        Self { after, count }
    }
}

/// One bounded pull reply, copied while Matrix owns the history.
pub(crate) enum PullReply<Record: Memorizable> {
    Changes {
        through: Position,
        changes: Vec<Record::Change>,
    },
    Lagged {
        position: Position,
        record: Record,
    },
    Current,
}

/// Checked arguments for beginning a Matrix actor.
pub struct MatrixStart<Record: Memorizable> {
    backend: Record::Backend,
    capacity: Capacity,
    record: PhantomData<fn() -> Record>,
}

impl<Record: Memorizable> MatrixStart<Record> {
    pub fn new(backend: Record::Backend, capacity: Capacity) -> Result<Self, CapacityRefusal> {
        checked_capacity(capacity)?;
        Ok(Self {
            backend,
            capacity,
            record: PhantomData,
        })
    }
}

/// The single owner of one durable backend and its Publisher.
pub struct Matrix<Record: Memorizable> {
    backend: Record::Backend,
    publisher: Publisher<Record>,
}

impl<Record: Memorizable> Matrix<Record> {
    /// Starts Matrix on Kameo's dedicated blocking thread. Every load, commit,
    /// and publisher transition then runs under this one serialized owner.
    pub fn start(start: MatrixStart<Record>) -> ActorRef<Self> {
        Self::spawn_in_thread(start)
    }

    /// Durably commit `change`, then adopt and publish exactly the returned
    /// record. A refusal changes neither the standing record nor history.
    pub fn change(&mut self, change: &Record::Change) -> Result<Reached, Record::Refusal> {
        let record = Record::commit(
            self.backend
                .as_mut()
                .expect("Matrix owns its backend while it runs"),
            change,
        )?;
        Ok(self.publisher.publish(record, change.clone()))
    }

    /// Returns the exact record Matrix adopted from load or commit.
    pub fn records(&self) -> Record {
        self.publisher.record()
    }

    /// Opens a stream over Matrix's same standing record and bounded history.
    pub fn open(&mut self) -> signal::Stream<Record, Record::Change> {
        self.publisher.open()
    }

    pub fn resize(&mut self, capacity: Capacity) -> Result<Reached, CapacityRefusal> {
        self.publisher.resize(capacity)
    }
}

impl<Record: Memorizable> Message<Pull> for Matrix<Record> {
    type Reply = PullReply<Record>;

    async fn handle(
        &mut self,
        pull: Pull,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.publisher.pull(pull.after, pull.count)
    }
}

impl<Record: Memorizable> Actor for Matrix<Record> {
    type Args = MatrixStart<Record>;
    type Error = Record::Refusal;

    async fn on_start(args: Self::Args, actor_ref: ActorRef<Self>) -> Result<Self, Self::Error> {
        let mut backend = args.backend;
        let record = Record::load(&mut backend)?;
        let publisher = Publisher::new(record, args.capacity, actor_ref.downgrade())
            .expect("MatrixStart checked publisher capacity");
        Ok(Self { backend, publisher })
    }
}
