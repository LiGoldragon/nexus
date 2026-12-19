//! The subscription publisher: a stream opens on the state its owner hands it,
//! then tells the newest of each output about a thing in the order each newest
//! arrived; a newer output of the same thing takes the older's place, at the
//! end; no subscriber holds the publisher up. The publisher keeps no state.

use futures_util::StreamExt;
use nexus::{Publisher, Publishing, Reached, Superseding};
use signal::Frame;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Changed,
    Failed,
}

/// An output about a session: the kind of output, the session it is about,
/// and a number that tells one of the same kind and session from another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Output {
    kind: Kind,
    session: char,
    number: u32,
}

impl Output {
    fn changed(session: char, number: u32) -> Self {
        Self {
            kind: Kind::Changed,
            session,
            number,
        }
    }

    fn failed(session: char, number: u32) -> Self {
        Self {
            kind: Kind::Failed,
            session,
            number,
        }
    }
}

impl Superseding for Output {
    fn supersedes<Other: std::borrow::Borrow<Self>>(&self, other: Other) -> bool {
        let other = other.borrow();
        self.kind == other.kind && self.session == other.session
    }
}

/// The state a Nexus keeps and hands to `open`: every output it has made.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Ledger(Vec<Output>);

type Outputs = Publisher<Ledger, Output>;

fn empty() -> Outputs {
    Outputs::default()
}

#[tokio::test]
async fn a_stream_opens_on_the_state_it_is_given() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(vec![Output::changed('A', 0)]));
    assert_eq!(
        stream.next().await,
        Some(Frame::Opened(Ledger(vec![Output::changed('A', 0)])))
    );
}

#[tokio::test]
async fn nothing_published_before_the_open_reaches_the_stream_and_what_follows_does() {
    let publisher = empty();
    let mut ledger = Ledger(Vec::new());
    for session in ['A', 'B'] {
        ledger.0.push(Output::changed(session, 1));
        publisher.publish(Output::changed(session, 1));
    }
    let mut stream = publisher.open(ledger.clone());
    ledger.0.push(Output::changed('C', 1));
    publisher.publish(Output::changed('C', 1));
    assert_eq!(
        stream.next().await,
        Some(Frame::Opened(Ledger(vec![
            Output::changed('A', 1),
            Output::changed('B', 1)
        ])))
    );
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::changed('C', 1)))
    );
}

#[tokio::test]
async fn the_state_is_told_as_given_and_is_not_folded_with_the_changes() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(Vec::new()));
    publisher.publish(Output::changed('A', 1));
    assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::changed('A', 1)))
    );
}

#[tokio::test]
async fn changes_of_different_things_arrive_in_order() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(Vec::new()));
    for session in ['A', 'B', 'C'] {
        publisher.publish(Output::changed(session, 1));
    }
    assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    for session in ['A', 'B', 'C'] {
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(Output::changed(session, 1)))
        );
    }
}

#[tokio::test]
async fn a_superseding_change_takes_the_older_ones_place_at_the_end() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(Vec::new()));
    publisher.publish(Output::changed('A', 1));
    publisher.publish(Output::changed('B', 1));
    publisher.publish(Output::changed('A', 2));
    assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::changed('B', 1)))
    );
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::changed('A', 2)))
    );
}

#[tokio::test]
async fn a_changed_and_a_failed_of_the_same_thing_are_both_kept() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(Vec::new()));
    publisher.publish(Output::changed('A', 1));
    publisher.publish(Output::failed('A', 1));
    publisher.publish(Output::changed('A', 2));
    assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::failed('A', 1)))
    );
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::changed('A', 2)))
    );
    publisher.publish(Output::failed('A', 2));
    assert_eq!(
        stream.next().await,
        Some(Frame::Changed(Output::failed('A', 2)))
    );
}

#[tokio::test]
async fn a_subscriber_that_reads_as_fast_as_changes_come_loses_nothing() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(Vec::new()));
    assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    for number in 1..=100 {
        publisher.publish(Output::changed('A', number));
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(Output::changed('A', number)))
        );
    }
}

#[tokio::test]
async fn a_slow_subscriber_misses_what_was_between_never_the_newest() {
    let publisher = empty();
    let mut slow = publisher.open(Ledger(Vec::new()));
    let mut prompt = publisher.open(Ledger(Vec::new()));
    assert_eq!(prompt.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    for number in 1..=100 {
        assert_eq!(publisher.publish(Output::changed('A', number)), Reached(2));
        assert_eq!(
            prompt.next().await,
            Some(Frame::Changed(Output::changed('A', number)))
        );
    }
    assert_eq!(slow.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    assert_eq!(
        slow.next().await,
        Some(Frame::Changed(Output::changed('A', 100)))
    );
    drop(publisher);
    assert_eq!(slow.next().await, None);
    assert_eq!(prompt.next().await, None);
}

#[tokio::test]
async fn a_waiting_stream_wakes_when_a_change_is_published() {
    let publisher = empty();
    let mut stream = publisher.open(Ledger(Vec::new()));
    assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
    let reading = tokio::spawn(async move { (stream.next().await, stream) });
    tokio::task::yield_now().await;
    publisher.publish(Output::changed('A', 1));
    let (frame, _stream) = reading.await.expect("the reading task");
    assert_eq!(frame, Some(Frame::Changed(Output::changed('A', 1))));
}

#[test]
fn publish_reaches_each_open_stream_and_drops_the_gone() {
    let publisher = empty();
    assert_eq!(publisher.publish(Output::changed('A', 1)), Reached(0));
    let first = publisher.open(Ledger(Vec::new()));
    let second = publisher.open(Ledger(Vec::new()));
    assert_eq!(publisher.publish(Output::changed('A', 2)), Reached(2));
    drop(first);
    assert_eq!(publisher.publish(Output::changed('A', 3)), Reached(1));
    drop(second);
    assert_eq!(publisher.publish(Output::changed('A', 4)), Reached(0));
    assert_eq!(publisher.publish(Output::changed('A', 5)), Reached(0));
}

#[tokio::test]
async fn dropping_the_publisher_ends_each_stream_after_its_entries() {
    let publisher = empty();
    let mut first = publisher.open(Ledger(Vec::new()));
    let mut second = publisher.open(Ledger(Vec::new()));
    publisher.publish(Output::changed('A', 1));
    publisher.publish(Output::failed('B', 1));
    drop(publisher);
    for stream in [&mut first, &mut second] {
        assert_eq!(stream.next().await, Some(Frame::Opened(Ledger(Vec::new()))));
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(Output::changed('A', 1)))
        );
        assert_eq!(
            stream.next().await,
            Some(Frame::Changed(Output::failed('B', 1)))
        );
        assert_eq!(stream.next().await, None);
    }
}
