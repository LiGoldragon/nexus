//! The durable Matrix owner and its separate Publisher actor.

use std::marker::PhantomData;

use kameo::{
    actor::{Actor, ActorRef, Spawn},
    reply::ReplyError,
};
use signal::Following;

use crate::{
    Capacity, CapacityRefusal, Reached,
    publisher::{
        Publisher, PublisherOpen, PublisherPublish, PublisherRead, PublisherResize, PublisherStart,
        PullCount, ValidatedCapacity, checked_capacity,
    },
};

/// What a generated record family supplies to its Matrix actor.
///
/// A record is currently also the publisher state. The generated family must
/// eventually supply its distinct aggregate state and confirmed removal-key
/// conversion; this generic owner does not invent either domain shape.
pub trait Memorizable: Following<Change: Clone + Send + 'static> + Clone + Send + 'static {
    type Backend: Send + 'static;
    type Refusal: ReplyError;

    fn load(backend: &mut Self::Backend) -> Result<Self, Self::Refusal>;
    fn commit(backend: &mut Self::Backend, change: &Self::Change) -> Result<Self, Self::Refusal>;
    fn committed_change(record: Self) -> Self::Change;
}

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
        Ok(Self {
            backend,
            capacity: checked_capacity(capacity)?,
            pull_count,
            record: PhantomData,
        })
    }
}

/// Matrix serializes backend commits. Publisher independently serializes state,
/// retained history, registrations, and all stream pulls.
pub struct Matrix<Record: Memorizable> {
    backend: Record::Backend,
    publisher: ActorRef<Publisher<Record, Record::Change>>,
}

impl<Record: Memorizable> Matrix<Record> {
    pub fn start(start: MatrixStart<Record>) -> ActorRef<Self> {
        Self::spawn_in_thread(start)
    }

    /// Commit once. The bounded Publisher tell applies ordered backpressure;
    /// it never waits for subscribers. A failed tell is owner failure: this
    /// Matrix drops the already-durable change and its supervisor must rebuild
    /// Publisher from a fresh Matrix load.
    pub async fn change(&mut self, change: &Record::Change) -> Result<Record, Record::Refusal> {
        let committed = Record::commit(&mut self.backend, change)?;
        let committed_change = Record::committed_change(committed.clone());
        if self
            .publisher
            .tell(PublisherPublish(committed_change))
            .await
            .is_err()
        {
            // The record is already durable. Publisher supervision observes the
            // stopped child and rebuilds from a fresh Matrix load; never commit
            // this change a second time.
        }
        Ok(committed)
    }

    pub async fn records(&self) -> Record {
        self.publisher
            .ask(PublisherRead)
            .await
            .expect("a stopped Publisher is a supervisor failure")
    }

    pub async fn open(&self) -> signal::Stream<Record, Record::Change> {
        self.publisher
            .ask(PublisherOpen)
            .await
            .expect("a stopped Publisher is a supervisor failure")
    }

    pub async fn resize(&mut self, capacity: Capacity) -> Result<Reached, CapacityRefusal> {
        self.publisher
            .ask(PublisherResize(capacity))
            .await
            .expect("a stopped Publisher is a supervisor failure")
    }
}

impl<Record: Memorizable> Actor for Matrix<Record> {
    type Args = MatrixStart<Record>;
    type Error = Record::Refusal;

    async fn on_start(args: Self::Args, _actor_ref: ActorRef<Self>) -> Result<Self, Self::Error> {
        let mut backend = args.backend;
        let state = Record::load(&mut backend)?;
        let publisher =
            Publisher::start(PublisherStart::new(state, args.capacity, args.pull_count));
        Ok(Self { backend, publisher })
    }
}

#[cfg(test)]
mod tests {
    use crate::publisher::{Position, PublisherPull, PullReply};
    use futures_util::StreamExt;
    use kameo::message::{Context, Message};
    use signal::Frame;
    use std::future::{Future, poll_fn};
    use std::io;
    use std::sync::{
        Arc, Barrier,
        atomic::{AtomicU32, Ordering},
        mpsc,
    };
    use std::task::Poll;
    use std::time::Duration;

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
    struct CommitGate {
        entered: Arc<Barrier>,
        release: Arc<Barrier>,
    }

    #[derive(Clone)]
    struct Backend {
        durable: Arc<AtomicU32>,
        gate: Option<CommitGate>,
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
            if let Some(gate) = &backend.gate {
                gate.entered.wait();
                gate.release.wait();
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
    struct TestPublisher;

    impl Message<TestChange> for Matrix<Entry> {
        type Reply = bool;

        async fn handle(
            &mut self,
            change: TestChange,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            self.change(&change.0).await.is_ok()
        }
    }

    impl Message<TestOpen> for Matrix<Entry> {
        type Reply = Result<signal::Stream<Entry, Entry>, std::convert::Infallible>;

        async fn handle(
            &mut self,
            _: TestOpen,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            Ok(self.open().await.expect("test Publisher is live"))
        }
    }

    impl Message<TestResize> for Matrix<Entry> {
        type Reply = bool;

        async fn handle(
            &mut self,
            resize: TestResize,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            self.resize(resize.0).await.is_ok()
        }
    }

    impl Message<TestPublisher> for Matrix<Entry> {
        type Reply = ActorRef<Publisher<Entry, Entry>>;

        async fn handle(
            &mut self,
            _: TestPublisher,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            self.publisher.clone()
        }
    }

    impl Message<TestRead> for Matrix<Entry> {
        type Reply = Result<Entry, std::convert::Infallible>;

        async fn handle(
            &mut self,
            _: TestRead,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            Ok(self.records().await.expect("test Publisher is live"))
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
                gate: None,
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
            gate: None,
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
        assert!(change(&actor, entry(1, Some(8))).await);
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(entry(1, Some(108))))
        );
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
    async fn publisher_pull_remains_live_while_matrix_commit_is_blocked() {
        // This witnesses generic actor separation only; it is not a generated
        // family or supervisor proof.
        let gate = CommitGate {
            entered: Arc::new(Barrier::new(2)),
            release: Arc::new(Barrier::new(2)),
        };
        let actor = matrix_with(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
                gate: Some(gate.clone()),
            },
            2,
            1,
        )
        .await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");
        let mut stream = actor.ask(TestOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));

        let committing = {
            let actor = actor.clone();
            tokio::spawn(async move { change(&actor, entry(1, Some(5))).await })
        };
        gate.entered.wait();
        assert!(matches!(
            publisher
                .ask(PublisherPull::after(Position(0), PullCount::ONE.get()))
                .await
                .expect("Publisher remains live"),
            PullReply::Current
        ));
        gate.release.wait();
        assert!(committing.await.expect("commit task"));
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(entry(1, Some(105))))
        );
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

    const OWNER_WATCHDOG: Duration = Duration::from_secs(5);

    fn pending_frame(
        mut stream: signal::Stream<Entry, Entry>,
    ) -> (
        mpsc::Receiver<()>,
        mpsc::Receiver<Option<Frame<Entry, Entry>>>,
    ) {
        let (pending_send, pending) = mpsc::sync_channel(1);
        let (finished_send, finished) = mpsc::sync_channel(1);
        tokio::spawn(async move {
            let mut next = Box::pin(stream.next());
            let mut reported_pending = false;
            let frame = poll_fn(|context| match next.as_mut().poll(context) {
                Poll::Pending => {
                    if !reported_pending {
                        reported_pending = true;
                        pending_send.send(()).expect("test receives pending phase");
                    }
                    Poll::Pending
                }
                Poll::Ready(frame) => Poll::Ready(frame),
            })
            .await;
            finished_send
                .send(frame)
                .expect("test receives stream conclusion");
        });
        (pending, finished)
    }

    fn shutdown_phase<Owner: Actor>(
        owner: kameo::actor::WeakActorRef<Owner>,
    ) -> mpsc::Receiver<()> {
        let (finished_send, finished) = mpsc::sync_channel(1);
        tokio::spawn(async move {
            owner.wait_for_shutdown().await;
            finished_send
                .send(())
                .expect("test receives shutdown phase");
        });
        finished
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stopped_publisher_closes_a_pending_stream() {
        let actor = matrix(2, 1).await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");
        let mut stream = publisher.ask(PublisherOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        let (pending, finished) = pending_frame(stream);
        pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("stream next reaches Poll::Pending");
        let shutdown = shutdown_phase(publisher.downgrade());
        publisher.kill();
        drop(publisher);
        shutdown
            .recv_timeout(OWNER_WATCHDOG)
            .expect("Publisher shutdown completes");
        assert_eq!(
            finished
                .recv_timeout(OWNER_WATCHDOG)
                .expect("closed Publisher concludes stream"),
            None
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_matrix_releases_its_publisher_and_pending_stream() {
        let actor = matrix(2, 1).await;
        let mut stream = actor.ask(TestOpen).await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        let (pending, finished) = pending_frame(stream);
        pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("stream next reaches Poll::Pending");
        let shutdown = shutdown_phase(actor.downgrade());
        drop(actor);
        shutdown
            .recv_timeout(OWNER_WATCHDOG)
            .expect("Matrix shutdown completes");
        assert_eq!(
            finished
                .recv_timeout(OWNER_WATCHDOG)
                .expect("dropped Matrix concludes stream"),
            None
        );
    }
}
