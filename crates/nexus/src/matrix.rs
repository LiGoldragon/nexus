//! The durable Matrix owner and its separate Publisher actor.

use std::marker::PhantomData;

use tokio::sync::oneshot;

use kameo::{
    actor::{Actor, ActorRef, Spawn},
    reply::ReplyError,
};
use signal::Following;

use crate::{
    Capacity, CapacityRefusal, Reached,
    publisher::{
        CommitPort, CommitQueueCapacity, MailboxCapacity, Publisher, PublisherCapability,
        PublisherOpen, PublisherResize, PublisherStart, PullCount, ValidatedCapacity,
        checked_capacity,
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
    commit_queue_capacity: CommitQueueCapacity,
    mailbox_capacity: MailboxCapacity,
    publisher_ready: Option<oneshot::Sender<PublisherCapability<Record, Record::Change>>>,
    record: PhantomData<fn() -> Record>,
}

impl<Record: Memorizable> MatrixStart<Record> {
    pub fn new(
        backend: Record::Backend,
        capacity: Capacity,
        pull_count: PullCount,
        commit_queue_capacity: CommitQueueCapacity,
        mailbox_capacity: MailboxCapacity,
    ) -> Result<Self, CapacityRefusal> {
        Ok(Self {
            backend,
            capacity: checked_capacity(capacity)?,
            pull_count,
            commit_queue_capacity,
            mailbox_capacity,
            publisher_ready: None,
            record: PhantomData,
        })
    }
}

/// Matrix serializes backend commits. Publisher independently serializes state,
/// retained history, registrations, and all stream pulls.
pub struct Matrix<Record: Memorizable> {
    backend: Record::Backend,
    // Retains the actual Publisher incarnation for Matrix lifetime.
    _publisher: ActorRef<Publisher<Record, Record::Change>>,
    // Matrix is the sole strong sender; Publisher owns only the receiver.
    commits: CommitPort<Record::Change>,
}

/// Startup returns the durable owner and exactly one capability receiver. The
/// receiver closes on startup refusal; a connection owner may clone the bound
/// capability after receiving it.
pub struct MatrixBinding<Record: Memorizable> {
    actor: ActorRef<Matrix<Record>>,
    publisher: oneshot::Receiver<PublisherCapability<Record, Record::Change>>,
}
impl<Record: Memorizable> MatrixBinding<Record> {
    pub fn actor(&self) -> ActorRef<Matrix<Record>> {
        self.actor.clone()
    }
    pub async fn publisher(
        self,
    ) -> Result<PublisherCapability<Record, Record::Change>, oneshot::error::RecvError> {
        self.publisher.await
    }
}

impl<Record: Memorizable> Matrix<Record> {
    pub fn start(mut start: MatrixStart<Record>) -> MatrixBinding<Record> {
        let (ready, publisher) = oneshot::channel();
        start.publisher_ready = Some(ready);
        let actor = Self::spawn_in_thread(start);
        MatrixBinding { actor, publisher }
    }

    /// Commit once. The bounded Publisher enqueue applies ordered backpressure
    /// only until its dedicated FIFO accepts the change; it never waits for a
    /// subscriber. A failed enqueue is owner failure: this
    /// Matrix drops the already-durable change and its supervisor must rebuild
    /// Publisher from a fresh Matrix load.
    pub async fn change(&mut self, change: &Record::Change) -> Result<Record, Record::Refusal> {
        let committed = Record::commit(&mut self.backend, change)?;
        let committed_change = Record::committed_change(committed.clone());
        if self.commits.enqueue(committed_change).await.is_err() {
            // The record is already durable. Publisher supervision observes the
            // stopped child and rebuilds from a fresh Matrix load; never commit
            // this change a second time.
        }
        Ok(committed)
    }

    /// Backend load is the authoritative durable read; a stopped Publisher
    /// must never stand in for persistence or recovery truth.
    pub fn records(&mut self) -> Result<Record, Record::Refusal> {
        Record::load(&mut self.backend)
    }
}

impl<Record: Memorizable> Actor for Matrix<Record> {
    type Args = MatrixStart<Record>;
    type Error = Record::Refusal;

    async fn on_start(args: Self::Args, _actor_ref: ActorRef<Self>) -> Result<Self, Self::Error> {
        let mut backend = args.backend;
        let state = Record::load(&mut backend)?;
        let binding = Publisher::start(PublisherStart::new(
            state,
            args.capacity,
            args.pull_count,
            args.commit_queue_capacity,
            args.mailbox_capacity,
        ));
        if let Some(ready) = args.publisher_ready {
            let _ = ready.send(PublisherCapability::bound(binding.actor.clone()));
        }
        Ok(Self {
            backend,
            _publisher: binding.actor,
            commits: binding.commits,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::publisher::{Position, PublisherPull, PullReply};
    use futures_util::StreamExt;
    use kameo::message::{Context, Message};
    use signal::Frame;
    use std::future::{Future, IntoFuture, poll_fn};
    use std::io;
    use std::sync::{
        Arc, Barrier,
        atomic::{AtomicU32, Ordering},
        mpsc,
    };
    use std::task::Poll;
    use std::time::Duration;
    use tokio::sync::Notify;

    use super::*;

    #[derive(Clone, Debug)]
    struct Entry {
        key: u32,
        value: Option<u32>,
        // Test-only fold witness, intentionally ignored by record equality.
        folds: Arc<AtomicU32>,
    }
    impl PartialEq for Entry {
        fn eq(&self, other: &Self) -> bool {
            self.key == other.key && self.value == other.value
        }
    }
    impl Eq for Entry {}

    impl Following for Entry {
        type Change = Self;

        fn after(_: Self, change: Self::Change) -> Self {
            change.folds.fetch_add(1, Ordering::SeqCst);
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
        folds: Arc<AtomicU32>,
        // Test-only: only this requested value blocks before persistence.
        gate_value: Option<u32>,
        gate: Option<CommitGate>,
    }

    impl Backend {
        fn entry(&self) -> Entry {
            let value = match self.durable.load(Ordering::SeqCst) {
                0 => None,
                stored => Some(stored - 1),
            };
            Entry {
                key: 1,
                value,
                folds: self.folds.clone(),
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
            if backend.gate_value == change.value {
                if let Some(gate) = &backend.gate {
                    gate.entered.wait();
                    gate.release.wait();
                }
            }
            let committed = Self {
                key: change.key,
                value: change.value.map(|value| value + 100),
                folds: backend.folds.clone(),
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
    struct TestRead;
    struct TestPublisher;

    struct TestHoldPublisher {
        entered: mpsc::SyncSender<()>,
        release: Arc<Notify>,
    }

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

    impl Message<TestHoldPublisher> for Publisher<Entry, Entry> {
        type Reply = Result<(), std::convert::Infallible>;

        async fn handle(
            &mut self,
            hold: TestHoldPublisher,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            hold.entered
                .send(())
                .expect("test waits for publisher hold");
            hold.release.notified().await;
            Ok(())
        }
    }

    impl Message<TestPublisher> for Matrix<Entry> {
        type Reply = ActorRef<Publisher<Entry, Entry>>;

        async fn handle(
            &mut self,
            _: TestPublisher,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            self._publisher.clone()
        }
    }

    impl Message<TestRead> for Matrix<Entry> {
        type Reply = Result<Entry, std::convert::Infallible>;

        async fn handle(
            &mut self,
            _: TestRead,
            _context: &mut Context<Self, Self::Reply>,
        ) -> Self::Reply {
            Ok(self.records().expect("test backend remains readable"))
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
        Entry {
            key,
            value,
            folds: Arc::new(AtomicU32::new(0)),
        }
    }

    async fn matrix_with_queues(
        backend: Backend,
        capacity: i64,
        pull_count: usize,
        commit_queue: usize,
        mailbox: usize,
    ) -> (ActorRef<Matrix<Entry>>, PublisherCapability<Entry, Entry>) {
        let pull_count = PullCount::new(
            std::num::NonZeroUsize::new(pull_count).expect("test pull count is positive"),
        );
        let binding = Matrix::start(
            MatrixStart::new(
                backend,
                Capacity(capacity),
                pull_count,
                CommitQueueCapacity::new(
                    std::num::NonZeroUsize::new(commit_queue).expect("test commit queue"),
                ),
                MailboxCapacity::new(std::num::NonZeroUsize::new(mailbox).expect("test mailbox")),
            )
            .expect("test capacity is valid"),
        );
        let actor = binding.actor();
        actor.wait_for_startup().await;
        let capability = binding
            .publisher()
            .await
            .expect("Publisher startup capability");
        (actor, capability)
    }

    async fn matrix_with(
        backend: Backend,
        capacity: i64,
        pull_count: usize,
    ) -> (ActorRef<Matrix<Entry>>, PublisherCapability<Entry, Entry>) {
        matrix_with_queues(backend, capacity, pull_count, 1, 2).await
    }

    async fn matrix(
        capacity: i64,
        pull_count: usize,
    ) -> (ActorRef<Matrix<Entry>>, PublisherCapability<Entry, Entry>) {
        matrix_with(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
                folds: Arc::new(AtomicU32::new(0)),
                gate_value: None,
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
        let binding = Matrix::<Refusing>::start(
            MatrixStart::new(
                (),
                Capacity(1),
                PullCount::ONE,
                CommitQueueCapacity::new(
                    std::num::NonZeroUsize::new(1).expect("test commit queue"),
                ),
                MailboxCapacity::new(std::num::NonZeroUsize::new(2).expect("test mailbox")),
            )
            .expect("valid start"),
        );
        let actor = binding.actor();
        actor.wait_for_startup().await;
        actor.wait_for_shutdown().await;
        assert!(!actor.is_alive());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commits_publish_the_exact_canonical_record_and_confirmed_removal() {
        let (actor, capability) = matrix(8, 2).await;
        let mut stream = capability.open().await.expect("open");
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
            folds: Arc::new(AtomicU32::new(0)),
            gate_value: None,
            gate: None,
        };
        let (first, _) = matrix_with(backend.clone(), 2, 1).await;
        assert!(change(&first, entry(1, Some(9))).await);
        first.kill();
        drop(first);

        let (restarted, capability) = matrix_with(backend, 2, 1).await;
        let mut stream = capability.open().await.expect("open");
        assert_eq!(
            stream.next().await,
            Some(Frame::Opened(entry(1, Some(109))))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refusal_does_not_adopt_or_publish_a_request() {
        let (actor, capability) = matrix(8, 1).await;
        let mut stream = capability.open().await.expect("open");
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
        let (actor, capability) = matrix(8, 1).await;
        let mut stream = capability.open().await.expect("open");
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
        let (actor, capability) = matrix_with(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
                folds: Arc::new(AtomicU32::new(0)),
                gate_value: Some(5),
                gate: Some(gate.clone()),
            },
            2,
            1,
        )
        .await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");
        let mut stream = capability.open().await.expect("open");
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
    async fn commit_fifo_precedes_flooded_pulls_while_matrix_is_blocked() {
        // This is deliberately a provisional single-record fixture: f92z's
        // generated atomic Vector<Change> transaction is not present yet.
        let gate = CommitGate {
            entered: Arc::new(Barrier::new(2)),
            release: Arc::new(Barrier::new(2)),
        };
        // A one-slot ordinary mailbox makes three real cursor pulls a strict
        // flood, while the commit FIFO remains a distinct one-slot queue.
        let (actor, capability) = matrix_with_queues(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
                folds: Arc::new(AtomicU32::new(0)),
                gate_value: Some(2),
                gate: Some(gate.clone()),
            },
            8,
            1,
            1,
            1,
        )
        .await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");

        let mut caught_up = capability.open().await.expect("open caught-up cursor");
        let mut retained = capability.open().await.expect("open retained cursor");
        assert_eq!(
            caught_up.next().await,
            Some(Frame::Opened(entry(1, Some(0))))
        );
        assert_eq!(
            retained.next().await,
            Some(Frame::Opened(entry(1, Some(0))))
        );
        assert!(change(&actor, entry(1, Some(1))).await);
        assert_eq!(
            caught_up.next().await,
            Some(Frame::Changed(entry(1, Some(101))))
        );

        let (commit_done_send, commit_done) = mpsc::sync_channel(1);
        let committing = actor.clone();
        tokio::spawn(async move {
            commit_done_send
                .send(change(&committing, entry(1, Some(2))).await)
                .expect("test receives durable commit result");
        });
        gate.entered.wait();

        // A lagging real Cursor still receives the already-retained first
        // change while Matrix is synchronously blocked in its second backend
        // commit. This is actor separation, not a generated-family claim.
        let (retained_send, retained_done) = mpsc::sync_channel(1);
        tokio::spawn(async move {
            retained_send
                .send(retained.next().await)
                .expect("test receives retained cursor frame");
        });
        assert_eq!(
            retained_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("retained cursor is served while Matrix blocks"),
            Some(Frame::Changed(entry(1, Some(101))))
        );

        // Open talks to the bound Publisher capability directly, not through
        // the blocked Matrix mailbox. Its state has the first durable change.
        let (opened_send, opened_done) = mpsc::sync_channel(1);
        let opening = capability.clone();
        tokio::spawn(async move {
            opened_send
                .send(opening.open().await)
                .expect("test receives direct open result");
        });
        let mut fresh = opened_done
            .recv_timeout(OWNER_WATCHDOG)
            .expect("direct Publisher open completes while Matrix blocks")
            .expect("Publisher remains live");
        assert_eq!(fresh.next().await, Some(Frame::Opened(entry(1, Some(101)))));
        let mut third = capability.open().await.expect("open third cursor");
        assert_eq!(third.next().await, Some(Frame::Opened(entry(1, Some(101)))));

        // Hold Publisher in a real handler. A raw Pull is queued first for a
        // deterministic priority oracle; the three streams below are all
        // current at position one and then issue actual PublisherPull messages.
        // With mailbox capacity one, at least two stream sends are pending.
        let (hold_entered_send, hold_entered) = mpsc::sync_channel(1);
        let (hold_done_send, hold_done) = mpsc::sync_channel(1);
        let release_publisher = Arc::new(Notify::new());
        let holding_publisher = publisher.clone();
        let holding_release = release_publisher.clone();
        tokio::spawn(async move {
            hold_done_send
                .send(
                    holding_publisher
                        .ask(TestHoldPublisher {
                            entered: hold_entered_send,
                            release: holding_release,
                        })
                        .await
                        .is_ok(),
                )
                .expect("test receives Publisher hold conclusion");
        });
        hold_entered
            .recv_timeout(OWNER_WATCHDOG)
            .expect("Publisher hold handler starts");

        // This first ordinary pull occupies the one-slot mailbox before the
        // cursor flood. It must receive Changes(102), not Current: that is the
        // direct ordering discriminator rather than an eventual-frame check.
        let (raw_pending_send, raw_pending) = mpsc::sync_channel(1);
        let (raw_done_send, raw_done) = mpsc::sync_channel(1);
        let raw_publisher = publisher.clone();
        tokio::spawn(async move {
            let mut ask = Box::pin(
                raw_publisher
                    .ask(PublisherPull::after(Position(1), PullCount::ONE.get()))
                    .into_future(),
            );
            let mut reported_pending = false;
            let reply = poll_fn(|context| match ask.as_mut().poll(context) {
                Poll::Pending => {
                    if !reported_pending {
                        reported_pending = true;
                        raw_pending_send
                            .send(())
                            .expect("test observes queued raw pull");
                    }
                    Poll::Pending
                }
                Poll::Ready(reply) => Poll::Ready(reply),
            })
            .await;
            raw_done_send
                .send(reply)
                .expect("test receives raw pull reply");
        });
        raw_pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("raw pull is pending behind Publisher hold");

        let (caught_pending, caught_done) = pending_frame(caught_up);
        let (fresh_pending, fresh_done) = pending_frame(fresh);
        let (third_pending, third_done) = pending_frame(third);
        caught_pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("first real cursor reaches Poll::Pending");
        fresh_pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("second real cursor reaches Poll::Pending");
        third_pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("third real cursor reaches Poll::Pending");

        gate.release.wait();
        // This return proves the second canonical record entered the dedicated
        // FIFO while the Publisher ordinary mailbox remains occupied. An old
        // Matrix->Publisher mailbox tell would still be stuck behind the pulls.
        assert!(
            commit_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("blocked Matrix commit returns after FIFO enqueue")
        );
        assert!(matches!(
            hold_done.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        release_publisher.notify_one();
        assert!(
            hold_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("Publisher hold finishes")
        );
        match raw_done
            .recv_timeout(OWNER_WATCHDOG)
            .expect("priority raw pull receives a reply")
            .expect("Publisher remains live")
        {
            PullReply::Changes { through, changes } => {
                assert_eq!(through, Position(2));
                assert_eq!(changes, vec![entry(1, Some(102))]);
            }
            PullReply::Current | PullReply::Lagged { .. } => {
                panic!("the dedicated commit FIFO did not beat the queued Pull")
            }
        }
        for done in [caught_done, fresh_done, third_done] {
            assert_eq!(
                done.recv_timeout(OWNER_WATCHDOG)
                    .expect("flooded real cursor receives priority commit"),
                Some(Frame::Changed(entry(1, Some(102))))
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn all_waiting_commits_fold_before_one_waiting_pull_dispatches() {
        // Provisional single-record coverage only: this does not assert f92z
        // whole-transaction semantics, which require generated Vector<Change>.
        let (actor, _) = matrix_with_queues(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
                folds: Arc::new(AtomicU32::new(0)),
                gate_value: None,
                gate: None,
            },
            8,
            2,
            2,
            1,
        )
        .await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");

        let (hold_entered_send, hold_entered) = mpsc::sync_channel(1);
        let (hold_done_send, hold_done) = mpsc::sync_channel(1);
        let release_publisher = Arc::new(Notify::new());
        let holding_publisher = publisher.clone();
        let holding_release = release_publisher.clone();
        tokio::spawn(async move {
            hold_done_send
                .send(
                    holding_publisher
                        .ask(TestHoldPublisher {
                            entered: hold_entered_send,
                            release: holding_release,
                        })
                        .await
                        .is_ok(),
                )
                .expect("test receives Publisher hold conclusion");
        });
        hold_entered
            .recv_timeout(OWNER_WATCHDOG)
            .expect("Publisher hold handler starts");

        // This single pending raw Pull is the dispatch boundary. The two
        // durable commits below must become one ordered reply batch, never a
        // Current reply or a one-record batch followed by another dispatch.
        let (pull_pending_send, pull_pending) = mpsc::sync_channel(1);
        let (pull_done_send, pull_done) = mpsc::sync_channel(1);
        let waiting_publisher = publisher.clone();
        tokio::spawn(async move {
            let mut ask = Box::pin(
                waiting_publisher
                    .ask(PublisherPull::after(Position(0), 2))
                    .into_future(),
            );
            let mut reported_pending = false;
            let reply = poll_fn(|context| match ask.as_mut().poll(context) {
                Poll::Pending => {
                    if !reported_pending {
                        reported_pending = true;
                        pull_pending_send
                            .send(())
                            .expect("test observes waiting raw pull");
                    }
                    Poll::Pending
                }
                Poll::Ready(reply) => Poll::Ready(reply),
            })
            .await;
            pull_done_send
                .send(reply)
                .expect("test receives waiting raw pull reply");
        });
        pull_pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("one raw pull waits behind Publisher hold");

        for value in [1, 2] {
            let (committed_send, committed) = mpsc::sync_channel(1);
            let committing = actor.clone();
            tokio::spawn(async move {
                committed_send
                    .send(change(&committing, entry(1, Some(value))).await)
                    .expect("test receives FIFO enqueue result");
            });
            assert!(
                committed
                    .recv_timeout(OWNER_WATCHDOG)
                    .expect("Matrix returns after bounded FIFO enqueue")
            );
        }
        assert!(matches!(
            hold_done.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        release_publisher.notify_one();
        assert!(
            hold_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("Publisher hold finishes")
        );
        match pull_done
            .recv_timeout(OWNER_WATCHDOG)
            .expect("waiting Pull receives its one reply")
            .expect("Publisher remains live")
        {
            PullReply::Changes { through, changes } => {
                assert_eq!(through, Position(2));
                assert_eq!(changes, vec![entry(1, Some(101)), entry(1, Some(102))]);
            }
            PullReply::Current | PullReply::Lagged { .. } => {
                panic!("a Pull dispatched before all queued commits folded")
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_reader_lags_without_delaying_a_prompt_reader() {
        let (actor, capability) = matrix(2, 1).await;
        let mut slow = capability.open().await.expect("open slow");
        let mut prompt = capability.open().await.expect("open prompt");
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
        let (actor, capability) = matrix(2, 2).await;
        let mut carried = capability.open().await.expect("open carried");
        let mut behind = capability.open().await.expect("open behind");
        assert_eq!(carried.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        for value in 1..=2 {
            assert!(change(&actor, entry(1, Some(value))).await);
        }
        assert!(
            capability
                .resize(Capacity(8))
                .await
                .expect("resize")
                .is_ok()
        );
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

        assert!(
            capability
                .resize(Capacity(2))
                .await
                .expect("resize")
                .is_ok()
        );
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
        let (actor, capability) = matrix(2, 1).await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");
        let mut stream = capability.open().await.expect("open");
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
    async fn explicit_matrix_stop_drains_fifo_then_closes_stream_despite_capability() {
        // A caller's last Matrix ActorRef drop is not a lifecycle signal for
        // Kameo spawn_in_thread: its worker retains a strong ref (the known
        // registry baseline defect). This witnesses the supported explicit
        // stop path, with the bound Publisher capability intentionally alive.
        let folds = Arc::new(AtomicU32::new(0));
        let (actor, capability) = matrix_with(
            Backend {
                durable: Arc::new(AtomicU32::new(1)),
                folds: folds.clone(),
                gate_value: None,
                gate: None,
            },
            2,
            1,
        )
        .await;
        let publisher = actor.ask(TestPublisher).await.expect("publisher");
        let mut stream = capability.open().await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));

        // Hold Publisher after Open. Matrix can still complete the durable
        // change handoff into its sole-sender FIFO, leaving one buffered item
        // to be drained only after Matrix has stopped and dropped that sender.
        let (hold_entered_send, hold_entered) = mpsc::sync_channel(1);
        let (hold_done_send, hold_done) = mpsc::sync_channel(1);
        let release_publisher = Arc::new(Notify::new());
        let holding_publisher = publisher.clone();
        let holding_release = release_publisher.clone();
        tokio::spawn(async move {
            hold_done_send
                .send(
                    holding_publisher
                        .ask(TestHoldPublisher {
                            entered: hold_entered_send,
                            release: holding_release,
                        })
                        .await
                        .is_ok(),
                )
                .expect("test receives Publisher hold conclusion");
        });
        hold_entered
            .recv_timeout(OWNER_WATCHDOG)
            .expect("Publisher hold handler starts");
        let (pending, finished) = pending_frame(stream);
        pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("stream next reaches Poll::Pending");
        let (commit_send, commit_done) = mpsc::sync_channel(1);
        let committing = actor.clone();
        tokio::spawn(async move {
            commit_send
                .send(change(&committing, entry(1, Some(1))).await)
                .expect("test receives FIFO enqueue result");
        });
        assert!(
            commit_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("Matrix returns after FIFO enqueue")
        );

        let matrix_shutdown = shutdown_phase(actor.downgrade());
        let publisher_shutdown = shutdown_phase(publisher.downgrade());
        drop(publisher);
        let (stop_send, stop_done) = mpsc::sync_channel(1);
        let stopping = actor.clone();
        tokio::spawn(async move {
            stop_send
                .send(stopping.stop_gracefully().await.is_ok())
                .expect("test receives Matrix stop signal result");
        });
        assert!(
            stop_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("explicit Matrix stop signal completes")
        );
        matrix_shutdown
            .recv_timeout(OWNER_WATCHDOG)
            .expect("Matrix shutdown completes");

        release_publisher.notify_one();
        assert!(
            hold_done
                .recv_timeout(OWNER_WATCHDOG)
                .expect("Publisher hold finishes")
        );
        publisher_shutdown
            .recv_timeout(OWNER_WATCHDOG)
            .expect("sole CommitPort sender closes Publisher after FIFO drain");
        assert_eq!(
            folds.load(Ordering::SeqCst),
            1,
            "the buffered canonical change was folded before Publisher stopped"
        );
        assert_eq!(
            finished
                .recv_timeout(OWNER_WATCHDOG)
                .expect("closed Publisher concludes pending stream"),
            None
        );
        assert!(capability.open().await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_matrix_releases_its_publisher_and_pending_stream() {
        // Mandatory regression for last-external-Matrix-ref behavior. It is
        // intentionally distinct from explicit-stop R71: the held capability
        // must not retain Matrix. The pinned spawn_in_thread registry graph is
        // known red here until its dependency correction lands.
        let (actor, capability) = matrix(2, 1).await;
        let mut stream = capability.open().await.expect("open");
        assert_eq!(stream.next().await, Some(Frame::Opened(entry(1, Some(0)))));
        let (pending, finished) = pending_frame(stream);
        pending
            .recv_timeout(OWNER_WATCHDOG)
            .expect("stream next reaches Poll::Pending");
        let shutdown = shutdown_phase(actor.downgrade());
        drop(actor);
        shutdown
            .recv_timeout(OWNER_WATCHDOG)
            .expect("last external Matrix ref releases its worker");
        assert_eq!(
            finished
                .recv_timeout(OWNER_WATCHDOG)
                .expect("last external Matrix ref concludes stream"),
            None
        );
        assert!(capability.open().await.is_err());
    }
}
