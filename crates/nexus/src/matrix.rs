//! The one actor that owns a memorized kind's durable store and publication.
//!
//! Domain roots generate the distinct change/read messages and their answers.
//! This module deliberately does not copy those types: it exposes the two
//! operations their local `kameo::Message` implementations call.

use std::future::Future;
use std::marker::PhantomData;

use kameo::actor::{Actor, ActorRef};
use kameo::reply::ReplyError;
use signal::Following;

use crate::{
    Capacity, CapacityRefusal, Publisher, Publishing, Subscribable, publisher::checked_capacity,
};

/// What a generated record family supplies to its Matrix actor.
///
/// A generated record family implements this once. Its generated change
/// message calls [`Matrix::change`], turns the returned refusal into its
/// generated `Failed`, and turns `Ok(())` into `Succeeded`; its generated
/// read message calls [`Matrix::records`]. The library consequently never
/// invents a second domain request or answer envelope.
pub trait Memorizable: Following + Clone + Send + Sync + 'static {
    /// The store that durably owns these records.
    type Backend: Send + 'static;
    /// A refusal while loading or durably changing the records.
    type Refusal: ReplyError;

    /// Loads the records already durable when the actor begins.
    fn load(
        backend: &mut Self::Backend,
    ) -> impl Future<Output = Result<Self, Self::Refusal>> + Send;

    /// Makes `change` durable. It must not report success until the store has
    /// committed it.
    fn commit(
        backend: &mut Self::Backend,
        change: Self::Change,
    ) -> impl Future<Output = Result<(), Self::Refusal>> + Send;
}

/// Checked arguments for beginning a Matrix actor.
///
/// Its fields are private, so the capacity is checked by Publisher's one rule
/// before `Actor::on_start`; start can then fail only with the generated
/// durable refusal.
pub struct MatrixStart<Record: Memorizable> {
    backend: Record::Backend,
    capacity: Capacity,
    record: PhantomData<fn() -> Record>,
}

impl<Record: Memorizable> MatrixStart<Record> {
    /// Makes arguments for an actor that will load from `backend` on start.
    pub fn new(backend: Record::Backend, capacity: Capacity) -> Result<Self, CapacityRefusal> {
        checked_capacity(capacity)?;
        Ok(Self {
            backend,
            capacity,
            record: PhantomData,
        })
    }
}

/// A Kameo actor with one durable backend and one Publisher.
///
/// `Record` may be a generated union for every record kind a Nexus owns; the
/// actor has one backend and keeps no state other than that Publisher.
pub struct Matrix<Record: Memorizable> {
    backend: Record::Backend,
    publisher: Publisher<Record, Record::Change>,
}

impl<Record> Matrix<Record>
where
    Record: Memorizable,
    Record::Change: Clone + Send + Sync + 'static,
{
    /// Commits first, then publishes this successful generated change once.
    /// A durable refusal leaves the Publisher exactly as it stood.
    pub async fn change(&mut self, change: Record::Change) -> Result<(), Record::Refusal> {
        Record::commit(&mut self.backend, change.clone()).await?;
        self.publisher.publish(change);
        Ok(())
    }

    /// Takes owned records from the one standing Publisher state.
    pub fn records(&self) -> Record {
        self.publisher.state()
    }

    /// Opens a typed subscription on the same state that reads return.
    /// Generated watch-message handlers return this stream directly; no
    /// parallel subscription state is kept by Matrix.
    pub fn open(&self) -> signal::Stream<Record, Record::Change> {
        self.publisher.open()
    }
}

impl<Record> Actor for Matrix<Record>
where
    Record: Memorizable,
    Record::Change: Clone + Send + Sync + 'static,
{
    type Args = MatrixStart<Record>;
    type Error = Record::Refusal;

    async fn on_start(args: Self::Args, _actor_ref: ActorRef<Self>) -> Result<Self, Self::Error> {
        let mut backend = args.backend;
        let state = Record::load(&mut backend).await?;
        let publisher = Publisher::create(state, args.capacity)
            .expect("MatrixStart has already used Publisher's capacity rule");
        Ok(Self { backend, publisher })
    }
}
