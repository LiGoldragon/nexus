//! An emission ends in the outcome the translator answers with, or
//! unobserved: unsubmitted, rejected before the call, or unanswered.

mod support;

use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use nexus::{Acknowledged, MetaQuery, MetaResponse};
use nexus_exchange::lane::{Frame, Kind, Lane, LaneReading, LaneWriting};
use nexus_exchange::{ComponentName, ComponentTitle, Named, UnixAdmission};
use nexus_querying::{Patience, Querying, QueryingConnection};
use nexus_serving::{
    EmissionLane, Emitting, Listening, MetaAnswering, MetaConnection, MetaServing, Rejection,
    Reply, Unobserved,
};
use signal::{
    ByteViewable, ContractDigest, Contracted, Delivery, FrameCapacity, Handshake, Signalizable,
};

const LIMIT: usize = signal::MAXIMUM_SIGNAL_BYTES;
const TEST_BACKSTOP: Duration = Duration::from_secs(5);

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
enum Emission {
    Go(u32),
}

/// An emission outcome: what the translator observed.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
enum Outcome {
    Went(u32),
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Inspect;

impl Contracted for Inspect {
    const CONTRACT_DIGEST: ContractDigest =
        Handshake::of_source("Library [] [ Inspect.{} ]").contract_digest;
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Inspected;

impl Contracted for Inspected {
    const CONTRACT_DIGEST: ContractDigest =
        Handshake::of_source("Library [] [ Inspected.{} ]").contract_digest;
}

struct Meta;

impl Named for Meta {
    fn name() -> ComponentName {
        ComponentName("probe".into())
    }

    fn title() -> ComponentTitle {
        ComponentTitle("Probe".into())
    }
}

impl MetaAnswering for Meta {
    type Component = Self;
    type Query = Inspect;
    type Response = Inspected;
    type State = ();
    type Change = ();

    fn answer(&self, _: Inspect) -> Reply<Inspected, (), ()> {
        Reply::Once(Inspected)
    }

    fn subscribed(_: signal::Frame<(), ()>) -> Inspected {
        Inspected
    }
}

type Readiness = QueryingConnection<MetaQuery<Inspect, Inspected>, MetaResponse<Inspected>>;

struct Probe {
    lane: Arc<EmissionLane>,
    admission: UnixAdmission,
    runtime: tokio::runtime::Runtime,
    started: mpsc::Receiver<()>,
}

impl Probe {
    fn new(socket: PathBuf, deadline: Duration) -> Self {
        let admission = UnixAdmission::new(deadline, Duration::from_millis(5)).expect("admission");
        let (starting, started) = mpsc::channel();
        Self {
            lane: Arc::new(EmissionLane::new(socket, admission, move |_| {
                starting.send(()).expect("start observed");
            })),
            admission,
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("runtime"),
            started,
        }
    }

    fn listening(&self) -> (Readiness, tokio::task::JoinHandle<()>) {
        let bound = support::Bound::<Meta>::new();
        let client = UnixStream::connect(&bound.listeners.paths().meta).unwrap();
        let server = bound.listeners.accept_meta().unwrap();
        let serving = self.runtime.spawn(MetaConnection::<Meta>::serve(
            server,
            Arc::new(Meta),
            self.admission,
            Arc::clone(&self.lane),
        ));
        let mut control = Readiness::greeted(
            client,
            Patience::Until(std::time::Instant::now() + TEST_BACKSTOP),
            FrameCapacity::default(),
        )
        .expect("greeting");
        control.open(MetaQuery::listening()).expect("Listening");
        assert!(matches!(
            control.delivery().expect("answer"),
            Some(Delivery::Answer(MetaResponse::Acknowledged(
                Acknowledged {}
            ))),
        ));
        self.started.recv_timeout(TEST_BACKSTOP).expect("startup");
        (control, serving)
    }

    fn emit(&self) -> Result<Outcome, Unobserved> {
        self.lane.emit(&Emission::Go(3))
    }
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

/// Runs a fixture translator within test bounds, including when the Nexus
/// never opens its emission connection.
fn translating(
    socket: &std::path::Path,
    answer: impl FnOnce(UnixStream) + Send + 'static,
) -> std::thread::JoinHandle<()> {
    let listener = UnixListener::bind(socket).expect("translator socket");
    listener.set_nonblocking(true).expect("nonblocking");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fixture runtime");
        let mut stream = runtime.block_on(async move {
            let listener = tokio::net::UnixListener::from_std(listener).expect("async listener");
            let (stream, _) = tokio::time::timeout(TEST_BACKSTOP, listener.accept())
                .await
                .expect("Nexus connects before the test backstop")
                .expect("Nexus connection");
            stream.into_std().expect("fixture stream")
        });
        stream.set_nonblocking(false).expect("blocking");
        stream
            .set_read_timeout(Some(TEST_BACKSTOP))
            .expect("read timeout");
        stream
            .set_write_timeout(Some(TEST_BACKSTOP))
            .expect("write timeout");
        let request = stream.read_lane_frame(LIMIT).expect("emission request");
        assert_eq!(
            (request.lane, request.kind),
            (Lane::EmissionSignal, Kind::Request)
        );
        answer(stream);
    })
}

/// A translator that answers one emission or closes without an answer.
fn translator(socket: &std::path::Path, answer: Option<Frame>) -> std::thread::JoinHandle<()> {
    translating(socket, move |mut stream| {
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
    let probe = Probe::new(socket, Duration::from_secs(1));
    let _listening = probe.listening();
    let outcome = probe.emit();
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
    let probe = Probe::new(directory.join("absent.sock"), Duration::from_secs(1));
    let _listening = probe.listening();
    let outcome = probe.emit();
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
    assert_eq!(outcome, Err(Unobserved::Unsubmitted));
}

#[test]
fn only_the_readiness_connection_gates_emissions_and_each_listening_starts_again() {
    let directory = fixture("readiness");
    let socket = directory.join("probe-translator.sock");
    let probe = Probe::new(socket.clone(), Duration::from_secs(1));

    let bound = UnixListener::bind(&socket).expect("socket bound, no Listening");
    bound.set_nonblocking(true).expect("nonblocking");
    assert_eq!(probe.emit(), Err(Unobserved::Unsubmitted));
    assert_eq!(
        bound.accept().expect_err("no emission sent").kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(bound);
    std::fs::remove_file(&socket).expect("unlink");

    let (control, serving) = probe.listening();
    assert_eq!(probe.emit(), Err(Unobserved::Unsubmitted));
    let answer = Outcome::Went(3).signalize().expect("outcome");
    let answering = translator(
        &socket,
        Some(emission_frame(Kind::Answered, answer.bytes().to_vec())),
    );
    assert_eq!(
        probe.emit(),
        Ok(Outcome::Went(3)),
        "Unsubmitted did not end readiness"
    );
    answering.join().expect("translator");

    drop(control);
    probe.runtime.block_on(async {
        tokio::time::timeout(TEST_BACKSTOP, serving)
            .await
            .expect("readiness ends before the test backstop")
            .expect("readiness EOF");
    });
    assert_eq!(probe.emit(), Err(Unobserved::Unsubmitted));

    let _reconnected = probe.listening();
    assert!(
        probe.started.try_recv().is_err(),
        "each Listening starts once"
    );
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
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
    let answering = translating(&socket, |mut stream| {
        std::thread::sleep(Duration::from_millis(900));
        let answer = Outcome::Went(3).signalize().expect("outcome");
        stream
            .write_lane_frame(
                &emission_frame(Kind::Answered, answer.bytes().to_vec()),
                LIMIT,
            )
            .expect("emission answer");
    });
    let probe = Probe::new(socket, Duration::from_millis(300));
    let _listening = probe.listening();
    let outcome = probe.emit();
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
    let answering = translating(&socket, |mut stream| {
        let outgrown = u32::try_from(signal::MAXIMUM_SIGNAL_BYTES + 1024).expect("length");
        stream
            .write_all(&outgrown.to_be_bytes())
            .expect("an outgrown prefix");
        let mut until_closed = Vec::new();
        let _ = stream.read_to_end(&mut until_closed);
    });
    let probe = Probe::new(socket, Duration::from_secs(1));
    let _listening = probe.listening();
    let started = std::time::Instant::now();
    let outcome = probe.emit();
    let elapsed = started.elapsed();
    answering.join().expect("translator");
    std::fs::remove_dir_all(directory).expect("fixture cleanup");
    assert_eq!(outcome, Err(Unobserved::Unanswered));
    assert!(
        elapsed < Duration::from_millis(500),
        "read no body: {elapsed:?}"
    );
}
