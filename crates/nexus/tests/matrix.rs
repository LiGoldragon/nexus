//! A downstream generated record family binds its distinct messages directly
//! to Nexus's generic Matrix. `fixtures/generated/matrix.rs` is deliberately
//! absent until the pinned Ethos fixture generation gate materializes it.

#[path = "fixtures/generated/matrix.rs"]
mod generated;

use std::fmt;
use std::sync::{Arc, Mutex};

use futures_util::{FutureExt, StreamExt};
use generated::{Answer, Changed, Family, Read, Record, Refusal, Watch};
use kameo::actor::Spawn;
use kameo::message::{Context, Message};
use nexus::{Capacity, Matrix, MatrixStart, Memorizable};
use signal::{Following, Frame};

#[derive(Clone)]
struct Durable {
    standing: Arc<Mutex<Family>>,
    committed: Arc<Mutex<Vec<Changed>>>,
    refuse: Arc<Mutex<bool>>,
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for Refusal {}

impl Following for Family {
    type Change = Changed;

    fn after(state: Self, change: Self::Change) -> Self {
        match change {
            Changed::Replaced(record) => Family { record },
            Changed::Removed(_) => state,
        }
    }
}

impl Memorizable for Family {
    type Backend = Durable;
    type Refusal = Refusal;

    async fn load(backend: &mut Self::Backend) -> Result<Self, Self::Refusal> {
        Ok(backend.standing.lock().expect("fixture store").clone())
    }

    async fn commit(
        backend: &mut Self::Backend,
        change: Self::Change,
    ) -> Result<(), Self::Refusal> {
        if *backend.refuse.lock().expect("fixture refusal") {
            return Err(Refusal::Unavailable);
        }
        let next = Family::after(
            backend.standing.lock().expect("fixture store").clone(),
            change.clone(),
        );
        *backend.standing.lock().expect("fixture store") = next;
        backend.committed.lock().expect("fixture commits").push(change);
        Ok(())
    }
}

impl Message<Changed> for Matrix<Family> {
    type Reply = Answer;

    async fn handle(
        &mut self,
        changed: Changed,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        match self.change(changed).await {
            Ok(()) => Answer::Succeeded,
            Err(refusal) => Answer::Failed(refusal),
        }
    }
}

impl Message<Read> for Matrix<Family> {
    type Reply = Answer;

    async fn handle(&mut self, _: Read, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        Answer::Records(self.records())
    }
}

impl Message<Watch> for Matrix<Family> {
    type Reply = signal::Stream<Family, Changed>;

    async fn handle(&mut self, _: Watch, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.open()
    }
}

fn backend(record: i64) -> Durable {
    Durable {
        standing: Arc::new(Mutex::new(Family {
            record: Record(record),
        })),
        committed: Arc::new(Mutex::new(Vec::new())),
        refuse: Arc::new(Mutex::new(false)),
    }
}

#[tokio::test]
async fn generated_change_commits_then_publishes_once_and_read_owns_records() {
    let durable = backend(1);
    let commits = Arc::clone(&durable.committed);
    let actor = Matrix::<Family>::spawn(
        MatrixStart::new(durable, Capacity(2)).expect("valid capacity"),
    );
    let mut stream = actor.ask(Watch).send().await.expect("watch reply");
    assert_eq!(stream.next().await, Some(Frame::Opened(Family { record: Record(1) })));

    assert_eq!(
        actor.ask(Changed::Replaced(Record(2))).send().await,
        Ok(Answer::Succeeded)
    );
    assert_eq!(stream.next().await, Some(Frame::Changed(Changed::Replaced(Record(2)))));
    assert_eq!(commits.lock().expect("fixture commits").as_slice(), [Changed::Replaced(Record(2))]);
    assert_eq!(actor.ask(Read::ByType).send().await, Ok(Answer::Records(Family { record: Record(2) })));
}

#[tokio::test]
async fn generated_failure_never_publishes_and_restart_loads_the_durable_record() {
    let durable = backend(1);
    let stored = Arc::clone(&durable.standing);
    let refusal = Arc::clone(&durable.refuse);
    let actor = Matrix::<Family>::spawn(
        MatrixStart::new(durable, Capacity(2)).expect("valid capacity"),
    );
    let mut stream = actor.ask(Watch).send().await.expect("watch reply");
    let _ = stream.next().await;
    *refusal.lock().expect("fixture refusal") = true;
    assert_eq!(actor.ask(Changed::Replaced(Record(2))).send().await, Ok(Answer::Failed(Refusal::Unavailable)));
    assert!(stream.next().now_or_never().is_none(), "a refusal has no publication");
    assert_eq!(actor.ask(Read::ByType).send().await, Ok(Answer::Records(Family { record: Record(1) })));

    *refusal.lock().expect("fixture refusal") = false;
    *stored.lock().expect("fixture store") = Family { record: Record(3) };
    let restarted = Matrix::<Family>::spawn(
        MatrixStart::new(
            Durable { standing: stored, committed: Arc::new(Mutex::new(Vec::new())), refuse: refusal },
            Capacity(2),
        )
        .expect("valid capacity"),
    );
    assert_eq!(restarted.ask(Read::ByType).send().await, Ok(Answer::Records(Family { record: Record(3) })));
}
