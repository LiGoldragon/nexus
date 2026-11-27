//! The one Kameo actor that owns a memorized family and its publication.
//!
//! Generated domain `Change` and `Read` messages call the typed operations in
//! this module. The only handwritten Matrix message is the private `Pull`
//! used by subscription streams; it is not a domain envelope.

use std::{marker::PhantomData, num::NonZeroUsize};

use kameo::{
    actor::{Actor, ActorRef, Spawn},
    message::{Context, Message},
    reply::ReplyError,
};

use crate::{
    Capacity, CapacityRefusal, Publishing, Reached,
    publisher::{Publisher, ValidatedCapacity, checked_capacity},
};
use signal::Following;

/// What a generated record family supplies to its Matrix actor.
///
/// This is the provisional hand-written spelling of the Library-generated
/// contract. Matrix is started on Kameo's dedicated blocking thread, remains
/// the only owner of the backend, and adopts only the exact record returned by
/// a successful commit.
pub trait Memorizable: Following<Change: Clone + Send + 'static> + Clone + Send + 'static {
    type Backend: Send + 'static;
    type Refusal: ReplyError;

    fn load(backend: &mut Self::Backend) -> Result<Self, Self::Refusal>;
    fn commit(backend: &mut Self::Backend, change: &Self::Change) -> Result<Self, Self::Refusal>;

    /// Makes the subscription change from precisely the durable record that
    /// commit returned, never from a pre-commit request.
    fn committed_change(record: Self) -> Self::Change;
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

/// A positive bound for one Matrix pull reply.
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

/// Checked arguments for beginning a Matrix actor.
pub struct MatrixStart<Record: Memorizable> {
    backend: Record::Backend,
    capacity: ValidatedCapacity,
    pull_count: PullCount,
    record: PhantomData<fn() -> Record>,
}

impl<Record: Memorizable> MatrixStart<Record> {
    pub fn new(
        backend: Record::Backend,
        capacity: Capacity,
        pull_count: PullCount,
    ) -> Result<Self, CapacityRefusal> {
        let capacity = checked_capacity(capacity)?;
        Ok(Self {
            backend,
            capacity,
            pull_count,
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
        let record = Record::commit(&mut self.backend, change)?;
        let change = Record::committed_change(record);
        Ok(Publishing::publish(&mut self.publisher, change))
    }

    /// Returns the exact record Matrix adopted from load or commit.
    pub fn records(&self) -> Record {
        self.publisher.record()
    }

    /// Opens a stream over Matrix's same standing record and bounded history.
    pub fn open(&mut self) -> signal::Stream<Record, Record::Change> {
        Publishing::open(&mut self.publisher)
    }

    pub fn resize(&mut self, capacity: Capacity) -> Result<Reached, CapacityRefusal> {
        Publishing::resize(&mut self.publisher, capacity)
    }
}

impl<Record: Memorizable> Message<Pull> for Matrix<Record> {
    type Reply = Result<PullReply<Record>, std::convert::Infallible>;

    async fn handle(
        &mut self,
        pull: Pull,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.publisher.pull(pull.after, pull.count))
    }
}

impl<Record: Memorizable> Actor for Matrix<Record> {
    type Args = MatrixStart<Record>;
    type Error = Record::Refusal;

    async fn on_start(args: Self::Args, actor_ref: ActorRef<Self>) -> Result<Self, Self::Error> {
        let mut backend = args.backend;
        let record = Record::load(&mut backend)?;
        let publisher = Publisher::new(
            record,
            args.capacity,
            args.pull_count,
            actor_ref.downgrade(),
        );
        Ok(Self { backend, publisher })
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use signal::Frame;
    use std::io;
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };

    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Entry {
        key: u32,
        value: Option<u32>,
    }

    impl Following for Entry {
        type Change = Self;

        fn after(_: Self, change: Self::Change) -> Self {
            change
        }
    }

    #[derive(Clone)]
    struct Backend {
        durable: Arc<AtomicU32>,
    }

    impl Backend {
        fn entry(&self) -> Entry {
            match self.durable.load(Ordering::SeqCst) {
                0 => entry(1, None),
                stored => entry(1, Some(stored - 1)),
            }
        }
    }

    impl Memorizable for Entry {
        type Backend = Backend;
        type Refusal = io::Error;

        fn load(backend: &mut Self::Backend) -> Result<Self, Self::Refusal> {
            Ok(backend.entry())
        }

        fn commit(
            backend: &mut Self::Backend,
            change: &Self::Change,
        ) -> Result<Self, Self::Refusal> {
            if change.key == 0 {
                return Err(io::Error::other("refused"));
            }
            let committed = Self {
                key: change.key,
                value: change.value.map(|value| value + 100),
            };
            backend.durable.store(
                committed.value.map_or(0, |value| value + 1),
                Ordering::SeqCst,
            );
            Ok(committed)
        }

        fn committed_change(record: Self) -> Self::Change {
            record
        }
    }

    struct TestChange(Entry);
    struct TestOpen;
    struct TestResize(Capacity);
    struct TestRead;

    impl Message<TestChange> for Matrix<Entry> {
        type Reply = bool;

        async fn handle(
            &mut self,
            change: TestChange,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            self.change(&change.0).is_ok()
        }
    }

    impl Message<TestOpen> for Matrix<Entry> {
        type Reply = Result<signal::Stream<Entry, Entry>, std::convert::Infallible>;

        async fn handle(
            &mut self,
            _: TestOpen,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            Ok(self.open())
        }
    }

    impl Message<TestResize> for Matrix<Entry> {
        type Reply = bool;

        async fn handle(
            &mut self,
            resize: TestResize,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            self.resize(resize.0).is_ok()
        }
    }

    impl Message<TestRead> for Matrix<Entry> {
        type Reply = Result<Entry, std::convert::Infallible>;

        async fn handle(
            &mut self,
            _: TestRead,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            Ok(self.records())
        }
    }

    #[derive(Clone)]
    struct Refusing;

    impl Following for Refusing {
        type Change = Self;

        fn after(_: Self, change: Self::Change) -> Self {
            change
        }
    }

    impl Memorizable for Refusing {
        type Backend = ();
        type Refusal = io::Error;

        fn load(_: &mut Self::Backend) -> Result<Self, Self::Refusal> {
            Err(io::Error::other("load refusal"))
        }

        fn commit(_: &mut Self::Backend, _: &Self::Change) -> Result<Self, Self::Refusal> {
            unreachable!("a refused Matrix never accepts messages")
        }

        fn committed_change(record: Self) -> Self::Change {
            record
        }
    }

    fn entry(key: u32, value: Option<u32>) -> Entry {
        Entry { key, value }
    }

    async fn matrix_with(
        backend: Backend,
        capacity: i64,
        pull_count: usize,
    ) -> ActorRef<Matrix<Entry>> {
        let pull_count = PullCount::new(
            std::num::NonZeroUsize::new(pull_count).expect("test pull count is positive"),
        );
        let actor = Matrix::start(
            MatrixStart::new(backend, Capacity(capacity), pull_count)
                .expect("test capacity is valid"),
        );
        actor.wait_for_startup().await;
        actor
    }

    async fn matrix(capacity: i64, pull_count: usize) -> ActorRef<Matrix<Entry>> {
        matrix_with(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
            },
            capacity,
            pull_count,
        )
        .await
    }

    async fn change(actor: &ActorRef<Matrix<Entry>>, requested: Entry) -> bool {
        actor
            .ask(TestChange(requested))
            .await
            .expect("Matrix is live")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_refusal_stops_the_unbound_owner() {
        let actor = Matrix::<Refusing>::start(
            MatrixStart::new((), Capacity(1), PullCount::ONE).expect("valid start"),
        );
        actor.wait_for_startup().await;
        actor.wait_for_shutdown().await;
        assert!(!actor.is_alive());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commits_publish_the_exact_canonical_record_and_confirmed_removal() {
        let actor = matrix(8, 2).await;
        let mut stream = actor.ask(TestOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));

        assert!(change(&actor, entry(1, Some(7))).await);
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(entry(1, Some(107))))
        );
        assert_eq!(
            actor.ask(TestRead).await.expect("read"),
            entry(1, Some(107))
        );

        assert!(change(&actor, entry(1, None)).await);
        assert_eq!(stream.next().await, Some(Frame::Changed(entry(1, None))));
        assert_eq!(actor.ask(TestRead).await.expect("read"), entry(1, None));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_loads_the_exact_durable_record() {
        let backend = Backend {
            durable: Arc::new(AtomicU32::new(1)),
        };
        let first = matrix_with(backend.clone(), 2, 1).await;
        assert!(change(&first, entry(1, Some(9))).await);
        first.kill();
        drop(first);

        let restarted = matrix_with(backend, 2, 1).await;
        let mut stream = restarted.ask(TestOpen).await.expect("open");
        assert_eq!(
            stream.next().await,
            Some(Frame::Opened(entry(1, Some(109))))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refusal_does_not_adopt_or_publish_a_request() {
        let actor = matrix(8, 1).await;
        let mut stream = actor.ask(TestOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));

        assert!(!change(&actor, entry(0, Some(99))).await);
        assert_eq!(actor.ask(TestRead).await.expect("read"), entry(1, Some(0)));
        assert!(matches!(
            actor
                .ask(Pull::after(Position(0), PullCount::ONE.get()))
                .await
                .expect("pull"),
            PullReply::Current
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn configured_single_change_pulls_preserve_each_retained_position() {
        let actor = matrix(8, 1).await;
        let mut stream = actor.ask(TestOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        for value in 1..=3 {
            assert!(change(&actor, entry(1, Some(value))).await);
        }
        for value in 1..=3 {
            assert_eq!(
                stream.next().await,
                Some(Frame::Changed(entry(1, Some(value + 100))))
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_reader_lags_without_delaying_a_prompt_reader() {
        let actor = matrix(2, 1).await;
        let mut slow = actor.ask(TestOpen).await.expect("open slow");
        let mut prompt = actor.ask(TestOpen).await.expect("open prompt");
        assert_eq!(prompt.next().await, Some(Frame::Opened(entry(1, Some(0)))));

        for value in 1..=100 {
            assert!(change(&actor, entry(1, Some(value))).await);
            assert_eq!(
                prompt.next().await,
                Some(Frame::Changed(entry(1, Some(value + 100))))
            );
        }
        assert_eq!(slow.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        assert_eq!(slow.next().await, Some(Frame::Lagged(entry(1, Some(200)))));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn growth_preserves_retained_backlog_and_shrink_repairs_it() {
        let actor = matrix(2, 2).await;
        let mut carried = actor.ask(TestOpen).await.expect("open carried");
        let mut behind = actor.ask(TestOpen).await.expect("open behind");
        assert_eq!(carried.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        for value in 1..=2 {
            assert!(change(&actor, entry(1, Some(value))).await);
        }
        assert!(actor.ask(TestResize(Capacity(8))).await.expect("resize"));
        for value in 3..=8 {
            assert!(change(&actor, entry(1, Some(value))).await);
        }
        assert_eq!(
            carried.next().await,
            Some(Frame::Changed(entry(1, Some(101))))
        );
        assert_eq!(
            carried.next().await,
            Some(Frame::Changed(entry(1, Some(102))))
        );

        assert!(actor.ask(TestResize(Capacity(2))).await.expect("resize"));
        assert_eq!(behind.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        assert_eq!(
            behind.next().await,
            Some(Frame::Lagged(entry(1, Some(108))))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_only_holds_a_weak_owner_port() {
        let actor = matrix(2, 1).await;
        let mut stream = actor.ask(TestOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        let pending = tokio::spawn(async move { stream.next().await });
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        drop(actor);
        assert_eq!(pending.await.expect("stream task"), None);
    }
}
