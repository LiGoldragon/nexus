//! A generated, test-only record family binds its distinct messages directly
//! to Matrix. The committed generated fixture is a prerequisite at the path
//! below; it must be emitted by the pinned Ethos check, never handwritten.

#[path = "fixtures/generated/matrix.rs"]
mod generated;

use std::fs;
use std::path::PathBuf;

use futures_util::{FutureExt, StreamExt};
use generated::{ChangeAnswer, Changed, Family, Key, Read, Record, Records, Refusal, Watch};
use kameo::actor::Spawn;
use kameo::message::{Context, Message};
use nexus::{Capacity, Matrix, MatrixStart, Memorizable};
use signal::{Following, Frame};

struct Durable(PathBuf);

fn decode(Family(text): Family) -> Option<(Key, Record)> {
    let (key, record) = text.split_once(':')?;
    Some((Key(key.parse().ok()?), Record(record.parse().ok()?)))
}

fn encode(key: Key, record: Record) -> Family {
    Family(format!("{}:{}", key.0, record.0))
}

impl Following for Family {
    type Change = Changed;

    fn after(state: Self, change: Self::Change) -> Self {
        match change {
            Changed::Replaced(record) => encode(Key(record.0), record),
            Changed::Removed(key) if decode(state.clone()).is_some_and(|(current, _)| current == key) => {
                Family(String::new())
            }
            Changed::Removed(_) => state,
        }
    }
}

impl Memorizable for Family {
    type Backend = Durable;
    type Refusal = Refusal;

    async fn load(backend: &mut Self::Backend) -> Result<Self, Self::Refusal> {
        fs::read_to_string(&backend.0).map(Family).map_err(|_| Refusal::Unavailable)
    }

    async fn commit(backend: &mut Self::Backend, change: Self::Change) -> Result<(), Self::Refusal> {
        if matches!(change, Changed::Replaced(Record(-1))) {
            return Err(Refusal::Unavailable);
        }
        let standing = Self::load(backend).await?;
        fs::write(&backend.0, Family::after(standing, change).0).map_err(|_| Refusal::Unavailable)
    }
}

impl Message<Changed> for Matrix<Family> {
    type Reply = ChangeAnswer;

    async fn handle(&mut self, changed: Changed, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        match self.change(changed).await {
            Ok(()) => ChangeAnswer::Succeeded,
            Err(refusal) => ChangeAnswer::Failed(refusal),
        }
    }
}

impl Message<Read> for Matrix<Family> {
    type Reply = Records;

    async fn handle(&mut self, read: Read, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        let records = self.records();
        match read {
            Read::ByType => Records(records),
            Read::ByKey(key) if decode(records.clone()).is_some_and(|(current, _)| current == key) => Records(records),
            Read::ByKey(_) => Records(Family(String::new())),
        }
    }
}

impl Message<Watch> for Matrix<Family> {
    type Reply = signal::Stream<Family, Changed>;

    async fn handle(&mut self, _: Watch, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.open()
    }
}

fn open(path: PathBuf) -> MatrixStart<Family> {
    MatrixStart::new(Durable(path), Capacity(2)).expect("valid capacity")
}

#[tokio::test]
async fn generated_change_commits_before_one_publication_and_read_is_typed() {
    let file = tempfile::NamedTempFile::new().expect("durable file");
    fs::write(file.path(), "1:1").expect("initial durable record");
    let actor = Matrix::<Family>::spawn(open(file.path().to_owned()));
    let mut stream = actor.ask(Watch {}).send().await.expect("watch reply");
    assert_eq!(stream.next().await, Some(Frame::Opened(encode(Key(1), Record(1)))));
    assert_eq!(actor.ask(Changed::Replaced(Record(2))).send().await, Ok(ChangeAnswer::Succeeded));
    assert_eq!(stream.next().await, Some(Frame::Changed(Changed::Replaced(Record(2)))));
    assert_eq!(actor.ask(Read::ByKey(Key(2))).send().await, Ok(Records(encode(Key(2), Record(2)))));
    assert_eq!(actor.ask(Read::ByKey(Key(1))).send().await, Ok(Records(Family(String::new()))));
}

#[tokio::test]
async fn durable_failure_does_not_publish_and_restart_loads_last_success() {
    let file = tempfile::NamedTempFile::new().expect("durable file");
    fs::write(file.path(), "1:1").expect("initial durable record");
    let actor = Matrix::<Family>::spawn(open(file.path().to_owned()));
    let mut stream = actor.ask(Watch {}).send().await.expect("watch reply");
    let _ = stream.next().await;
    assert_eq!(actor.ask(Changed::Replaced(Record(2))).send().await, Ok(ChangeAnswer::Succeeded));
    let _ = stream.next().await;
    assert_eq!(actor.ask(Changed::Replaced(Record(-1))).send().await, Ok(ChangeAnswer::Failed(Refusal::Unavailable)));
    assert!(stream.next().now_or_never().is_none(), "a durable refusal is never published");
    assert_eq!(fs::read_to_string(file.path()).expect("durable bytes"), "2:2");
    actor.stop_gracefully().await.expect("actor stops");
    actor.wait_for_shutdown().await;

    let reopened = Matrix::<Family>::spawn(open(file.path().to_owned()));
    assert_eq!(reopened.ask(Read::ByType).send().await, Ok(Records(encode(Key(2), Record(2)))));
}
