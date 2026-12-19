//! An emission ends in the outcome the translator answers with, or
//! unobserved: unsubmitted, rejected before the call, or unanswered.

use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::time::Duration;

use nexus_exchange::ValidAdmission;
use nexus_exchange::lane::{Frame, Kind, Lane, LaneReading, LaneWriting};
use nexus_serving::{EmissionLane, Emitting, Rejection, Unobserved};
use signal::{ByteViewable, Signalizable};

const LIMIT: usize = signal::MAXIMUM_SIGNAL_BYTES;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
enum Emission {
    Go(u32),
}

/// An emission outcome: what the translator observed.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
enum Outcome {
    Went(u32),
}

fn lane_within(socket: PathBuf, deadline: Duration) -> EmissionLane {
    EmissionLane::new(
        socket,
        ValidAdmission {
            deadline,
            retry_delay: Duration::from_millis(5),
        },
    )
}

fn lane(socket: PathBuf) -> EmissionLane {
    lane_within(socket, Duration::from_secs(1))
}

fn fixture(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "nexus-serving-emission-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("fixture directory");
    directory
}

/// A translator that reads one emission and answers it with `answer`, or
/// closes without an answer.
fn translator(socket: &std::path::Path, answer: Option<Frame>) -> std::thread::JoinHandle<()> {
    let listener = UnixListener::bind(socket).expect("translator socket");
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("Nexus connection");
        let request = stream.read_lane_frame(LIMIT).expect("emission request");
        assert_eq!(
            (request.lane, request.kind),
            (Lane::EmissionSignal, Kind::Request)
        );
        if let Some(answer) = answer {
            stream
                .write_lane_frame(&answer, LIMIT)
                .expect("emission answer");
        }
    })
}

/// The outcome the Nexus reads for `Go(3)` from a translator answering
/// `answer`, or how it went unobserved.
fn emitted(name: &str, answer: Option<Frame>) -> Result<Outcome, Unobserved> {
    let directory = fixture(name);
    let socket = directory.join("probe-translator.sock");
    let answering = translator(&socket, answer);
    let outcome = lane(socket).emit::<_, Outcome>(&Emission::Go(3));
    answering.join().expect("translator");
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
    outcome
}

fn emission_frame(kind: Kind, payload: Vec<u8>) -> Frame {
    Frame {
        lane: Lane::EmissionSignal,
        kind,
        payload,
    }
}

#[test]
fn an_answered_emission_is_the_translators_outcome() {
    let answer = Outcome::Went(3).signalize().expect("outcome");
    assert_eq!(
        emitted(
            "answered",
            Some(emission_frame(Kind::Answered, answer.bytes().to_vec()))
        ),
        Ok(Outcome::Went(3))
    );
}

#[test]
fn an_unreached_translator_leaves_the_emission_unsubmitted() {
    let directory = fixture("unreached");
    let outcome = lane(directory.join("absent.sock")).emit::<_, Outcome>(&Emission::Go(3));
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
    assert_eq!(outcome, Err(Unobserved::Unsubmitted));
}

#[test]
fn a_rejection_the_translator_answers_is_the_emission_rejected() {
    for rejection in [Rejection::Unadmitted, Rejection::Undecodable] {
        let answer = rejection.signalize().expect("rejection");
        assert_eq!(
            emitted(
                "rejected",
                Some(emission_frame(Kind::Failed, answer.bytes().to_vec()))
            ),
            Err(Unobserved::Rejected(rejection))
        );
    }
}

#[test]
fn a_lost_or_unreadable_answer_leaves_the_emission_unanswered() {
    for (name, answer) in [
        ("closed", None),
        (
            "unreadable",
            Some(emission_frame(Kind::Answered, vec![1, 2, 3])),
        ),
        (
            "unreadable-rejection",
            Some(emission_frame(Kind::Failed, b"awaiting settings".to_vec())),
        ),
        (
            "misdirected",
            Some(Frame {
                lane: Lane::PublicText,
                kind: Kind::Answered,
                payload: b"Went.3".to_vec(),
            }),
        ),
    ] {
        assert_eq!(emitted(name, answer), Err(Unobserved::Unanswered), "{name}");
    }
}

/// The Nexus waits for an answer's first byte with no time of its own: the
/// frame deadline bounds a frame once begun, not the call.
#[test]
fn an_answer_that_begins_after_the_frame_deadline_is_still_read() {
    let directory = fixture("slow");
    let socket = directory.join("probe-translator.sock");
    let listener = UnixListener::bind(&socket).expect("translator socket");
    let answering = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("Nexus connection");
        stream.read_lane_frame(LIMIT).expect("emission request");
        std::thread::sleep(Duration::from_millis(900));
        let answer = Outcome::Went(3).signalize().expect("outcome");
        stream
            .write_lane_frame(
                &emission_frame(Kind::Answered, answer.bytes().to_vec()),
                LIMIT,
            )
            .expect("emission answer");
    });
    let outcome =
        lane_within(socket, Duration::from_millis(300)).emit::<_, Outcome>(&Emission::Go(3));
    answering.join().expect("translator");
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
    assert_eq!(outcome, Ok(Outcome::Went(3)));
}

/// An answer larger than Signal's largest frame is refused before its body,
/// and the emission is unanswered.
#[test]
fn an_answer_that_outgrows_signals_largest_frame_leaves_the_emission_unanswered() {
    use std::io::{Read, Write};
    let directory = fixture("outgrown");
    let socket = directory.join("probe-translator.sock");
    let listener = UnixListener::bind(&socket).expect("translator socket");
    let answering = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("Nexus connection");
        stream.read_lane_frame(LIMIT).expect("emission request");
        let outgrown = u32::try_from(signal::MAXIMUM_SIGNAL_BYTES + 1024).expect("length");
        stream
            .write_all(&outgrown.to_be_bytes())
            .expect("an outgrown prefix");
        let mut until_closed = Vec::new();
        let _ = stream.read_to_end(&mut until_closed);
    });
    let started = std::time::Instant::now();
    let outcome = lane(socket).emit::<_, Outcome>(&Emission::Go(3));
    let elapsed = started.elapsed();
    answering.join().expect("translator");
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
    assert_eq!(outcome, Err(Unobserved::Unanswered));
    assert!(
        elapsed < Duration::from_millis(500),
        "read no body: {elapsed:?}"
    );
}
