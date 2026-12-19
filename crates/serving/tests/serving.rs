//! A Nexus that writes only its bodies is served whole: every exchange is one
//! connection, and its meta socket and its public socket each answer once or
//! with every frame of a stream, then end the exchange and the connection; a
//! change the Nexus makes on one meta exchange reaches a subscription open on
//! another, a second query on one connection ends it faulted, and closing a
//! connection abandons its subscription.

mod support;

use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_channel::mpsc::{UnboundedSender, unbounded};
use nexus::{MetaQuery, MetaResponse};
use nexus_exchange::{
    ComponentName, ComponentTitle, ExchangeError, Named, UnixAdmission, ValueWriting,
};
use nexus_querying::{ExchangeFollowing, Patience, Querying, QueryingConnection};
use nexus_serving::{
    ConnectionServing, EmissionLane, Listening, MetaAnswering, MetaConnection, MetaServing,
    PeerAdmitting, PublicConnection, PublicServing, Reply, SubscriptionClosing,
};
use signal::{
    Conclusion, ContractDigest, Contracted, Delivery, ExchangeFault, FrameCapacity, FrameReading,
    Greeting, Handshake, HandshakeReceipt,
};

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
enum Query {
    Count(u32),
    Follow,
    Set(u32),
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq)]
enum Response {
    Counted(u32),
    Followed(signal::Frame<u32, u32>),
}

impl Contracted for Query {
    const CONTRACT_DIGEST: ContractDigest =
        Handshake::of_source("Signal [] [ Count.Integer Follow Set.Integer ] [] []")
            .contract_digest;
}

impl Contracted for Response {
    const CONTRACT_DIGEST: ContractDigest =
        Handshake::of_source("Signal [] [] [ Counted.Integer Followed ] []").contract_digest;
}

impl Greeting for Query {
    const GREETING: ContractDigest =
        Handshake::composed(Query::CONTRACT_DIGEST, &[Response::CONTRACT_DIGEST]);
}

struct Counter;

impl Named for Counter {
    fn name() -> ComponentName {
        ComponentName("counter".into())
    }

    fn title() -> ComponentTitle {
        ComponentTitle("Counter Nexus".into())
    }
}

#[derive(Clone)]
struct CounterNexus;

impl PeerAdmitting for CounterNexus {
    type Authority = ();

    fn peer(&self, _caller: Option<&shared_translator::Caller>) {}
}

/// A Nexus's meta side: its one setting, and the subscriptions following it.
#[derive(Default)]
struct SettingNexus {
    setting: Mutex<u32>,
    following: Mutex<Vec<UnboundedSender<signal::Frame<u32, u32>>>>,
}

type Frames = std::pin::Pin<Box<dyn futures_util::Stream<Item = signal::Frame<u32, u32>> + Send>>;

/// A count is answered once; a follow opens on the setting and carries each
/// change a set makes, on whichever exchange it is made.
impl MetaAnswering for SettingNexus {
    type Component = Counter;
    type Query = Query;
    type Response = Response;
    type State = u32;
    type Change = u32;

    fn answer(&self, input: Query) -> Reply<Response, u32, u32> {
        match input {
            Query::Count(count) => Reply::Once(Response::Counted(count * 2)),
            Query::Follow => {
                let setting = self.setting.lock().expect("setting");
                let (sender, frames) = unbounded();
                sender
                    .unbounded_send(signal::Frame::Opened(*setting))
                    .expect("opened");
                self.following.lock().expect("following").push(sender);
                Reply::Subscribed(signal::Stream::from(Box::pin(frames) as Frames))
            }
            Query::Set(value) => {
                let mut setting = self.setting.lock().expect("setting");
                *setting = value;
                self.following
                    .lock()
                    .expect("following")
                    .retain(|sender| sender.unbounded_send(signal::Frame::Changed(value)).is_ok());
                Reply::Once(Response::Counted(value))
            }
        }
    }

    fn subscribed(frame: signal::Frame<u32, u32>) -> Response {
        Response::Followed(frame)
    }
}

impl SettingNexus {
    /// Ends every subscription: each stream finishes, and its exchange ends.
    fn finish(&self) {
        self.following.lock().expect("following").clear();
    }

    /// How many subscriptions still follow the setting: a stream the
    /// connection dropped is followed no more.
    fn followed(&self) -> usize {
        self.following
            .lock()
            .expect("following")
            .iter()
            .filter(|sender| !sender.is_closed())
            .count()
    }
}

fn admission() -> UnixAdmission {
    UnixAdmission::new(Duration::from_millis(500), Duration::from_millis(5)).expect("admission")
}

impl PublicServing for CounterNexus {
    type Component = Counter;
    type Query = Query;
    type Response = Response;
    type Output = Response;
    type State = u32;
    type Change = u32;
    type Configuration = ();
    type Authority = ();
    type Grant = ();
    type Input = Query;

    fn configuration(&self) -> Arc<()> {
        Arc::new(())
    }

    fn admitted(
        &self,
        _authority: &(),
        caller: Option<&shared_translator::Caller>,
        query: Query,
    ) -> (Self::Grant, Query) {
        assert_eq!(
            caller.map(|caller| caller.process_id.0),
            Some(i64::from(std::process::id())),
            "the serving path carries the fixture client's kernel PID"
        );
        ((), query)
    }

    fn answer(
        &self,
        _grant: Self::Grant,
        input: Query,
        _configuration: Arc<()>,
    ) -> Reply<Response, u32, u32> {
        match input {
            Query::Count(count) | Query::Set(count) => Reply::Once(Response::Counted(count + 1)),
            Query::Follow => {
                let frames = futures_util::stream::iter::<[signal::Frame<u32, u32>; 2]>([
                    signal::Frame::Opened(0),
                    signal::Frame::Changed(1),
                ]);
                Reply::Subscribed(signal::Stream::from(Box::pin(frames)
                    as std::pin::Pin<
                        Box<dyn futures_util::Stream<Item = signal::Frame<u32, u32>> + Send>,
                    >))
            }
        }
    }

    fn carried(&self, _grant: &Self::Grant, _closing: &Arc<SubscriptionClosing>) {}

    fn answered(output: Response) -> Response {
        output
    }

    fn subscribed(frame: signal::Frame<u32, u32>) -> Response {
        Response::Followed(frame)
    }
}

fn greeted(stream: std::os::unix::net::UnixStream) -> QueryingConnection<Query, Response> {
    QueryingConnection::<Query, Response>::greeted(
        stream,
        Patience::Progress(Duration::from_millis(500)),
        FrameCapacity::from(4096),
    )
    .expect("greeted")
}

/// The next delivery ends the exchange as `conclusion` says, and the
/// connection closes with it.
fn concluded(querying: &mut impl Querying<Response: std::fmt::Debug>, conclusion: Conclusion) {
    match querying.delivery().expect("end") {
        Some(Delivery::End(ending)) => assert_eq!(ending, conclusion),
        other => panic!("the exchange ends, got {other:?}"),
    }
    assert!(
        querying.delivery().expect("closed").is_none(),
        "the connection closes with its exchange"
    );
}

/// The next delivery ends the exchange Completed, and the connection closes.
fn ended(querying: &mut impl Querying<Response: std::fmt::Debug>) {
    concluded(querying, Conclusion::Completed);
}

fn answer(delivery: Option<Delivery<Response>>) -> Response {
    match delivery {
        Some(Delivery::Answer(response)) => response,
        other => panic!("an answer was delivered, got {other:?}"),
    }
}

type MetaExchange = QueryingConnection<MetaQuery<Query, Response>, MetaResponse<Response>>;

fn meta_stream(
    runtime: &tokio::runtime::Runtime,
    nexus: &Arc<SettingNexus>,
) -> std::os::unix::net::UnixStream {
    let bound = support::Bound::<Counter>::new();
    let client = UnixStream::connect(&bound.listeners.paths().meta).unwrap();
    let server = bound.listeners.accept_meta().unwrap();
    runtime.spawn(MetaConnection::<SettingNexus>::serve(
        server,
        Arc::clone(nexus),
        admission(),
        Arc::new(EmissionLane::new("unused.sock".into(), admission(), |_| {})),
    ));
    client
}

fn meta(runtime: &tokio::runtime::Runtime, nexus: &Arc<SettingNexus>) -> MetaExchange {
    MetaExchange::greeted(
        meta_stream(runtime, nexus),
        Patience::Progress(Duration::from_millis(500)),
        FrameCapacity::default(),
    )
    .expect("meta greeted")
}

fn meta_answer(delivery: Option<Delivery<MetaResponse<Response>>>) -> Response {
    match delivery {
        Some(Delivery::Answer(MetaResponse::Output(output))) => output,
        other => panic!("a meta output was delivered, got {other:?}"),
    }
}

#[test]
fn the_meta_socket_does_not_accept_the_bare_contract_greeting() {
    let runtime = runtime();
    let result = QueryingConnection::<Query, Response>::greeted(
        meta_stream(&runtime, &Arc::new(SettingNexus::default())),
        Patience::Progress(Duration::from_millis(500)),
        FrameCapacity::default(),
    );
    assert!(matches!(
        result,
        Err(ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(digest)))
            if digest == <MetaQuery<Query, Response>>::GREETING
    ));
}

/// A connection to the public socket of a counter Nexus, served on
/// `runtime`, greeted.
fn public(runtime: &tokio::runtime::Runtime) -> QueryingConnection<Query, Response> {
    let bound = support::Bound::<Counter>::new();
    let client = UnixStream::connect(&bound.listeners.paths().public).unwrap();
    let accepted = bound.listeners.accept_public(&CounterNexus).unwrap();
    runtime.spawn(PublicConnection::<CounterNexus>::serve(
        accepted,
        CounterNexus,
        admission(),
    ));
    greeted(client)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

#[test]
fn the_meta_socket_answers_a_query_once_then_ends_it_and_the_connection() {
    let runtime = runtime();
    let nexus = Arc::new(SettingNexus::default());
    let mut querying = meta(&runtime, &nexus);
    querying
        .open(MetaQuery::Input(Query::Count(4)))
        .expect("open");
    assert_eq!(
        meta_answer(querying.delivery().expect("delivery")),
        Response::Counted(8)
    );
    ended(&mut querying);
    let mut again = meta(&runtime, &nexus);
    again
        .open(MetaQuery::Input(Query::Count(1)))
        .expect("open again");
    let mut answers = Vec::new();
    again
        .follow(|response| {
            let MetaResponse::Output(output) = response else {
                panic!("expected an output");
            };
            answers.push(output);
            Ok::<_, ExchangeError>(())
        })
        .expect("followed to its end");
    assert_eq!(answers, [Response::Counted(2)]);
}

#[test]
fn a_meta_subscription_carries_each_change_made_on_another_connection_until_it_ends() {
    let runtime = runtime();
    let nexus = Arc::new(SettingNexus::default());
    let mut following = meta(&runtime, &nexus);
    following
        .open(MetaQuery::Input(Query::Follow))
        .expect("follow");
    assert_eq!(
        meta_answer(following.delivery().expect("opened")),
        Response::Followed(signal::Frame::Opened(0))
    );
    let mut setting = meta(&runtime, &nexus);
    setting.open(MetaQuery::Input(Query::Set(7))).expect("set");
    assert_eq!(
        meta_answer(setting.delivery().expect("set answered")),
        Response::Counted(7)
    );
    ended(&mut setting);
    assert_eq!(
        meta_answer(following.delivery().expect("changed")),
        Response::Followed(signal::Frame::Changed(7))
    );
    nexus.finish();
    ended(&mut following);
}

#[test]
fn the_public_socket_answers_once_or_with_every_frame_then_ends_the_exchange() {
    let runtime = runtime();
    let mut counting = public(&runtime);
    counting.open(Query::Count(2)).expect("count");
    assert_eq!(
        answer(counting.delivery().expect("delivery")),
        Response::Counted(3)
    );
    ended(&mut counting);
    let mut following = public(&runtime);
    following.open(Query::Follow).expect("follow");
    assert_eq!(
        answer(following.delivery().expect("opened")),
        Response::Followed(signal::Frame::Opened(0))
    );
    assert_eq!(
        answer(following.delivery().expect("changed")),
        Response::Followed(signal::Frame::Changed(1))
    );
    ended(&mut following);
}

#[test]
fn a_public_exchange_carries_the_callers_kernel_credentials() {
    let runtime = runtime();
    let mut querying = public(&runtime);
    querying.open(Query::Set(8)).expect("query");
    assert_eq!(
        answer(querying.delivery().expect("delivery")),
        Response::Counted(9)
    );
    ended(&mut querying);
}

/// A connection carries one exchange: a second query on it breaks the
/// protocol, and the exchange ends faulted, naming it.
#[test]
fn a_second_query_on_one_connection_ends_its_exchange_faulted() {
    let runtime = runtime();
    let nexus = Arc::new(SettingNexus::default());
    let mut following = meta(&runtime, &nexus);
    following
        .open(MetaQuery::Input(Query::Follow))
        .expect("follow");
    assert_eq!(
        meta_answer(following.delivery().expect("opened")),
        Response::Followed(signal::Frame::Opened(0))
    );
    following
        .open(MetaQuery::Input(Query::Count(1)))
        .expect("a second query");
    concluded(
        &mut following,
        Conclusion::Faulted(ExchangeFault::QueryRepeated),
    );
}

/// Closing the connection abandons its subscription: the Nexus's stream is
/// dropped, and the subscription follows the setting no more.
#[test]
fn closing_the_connection_abandons_its_subscription() {
    let runtime = runtime();
    let nexus = Arc::new(SettingNexus::default());
    let mut following = meta(&runtime, &nexus);
    following
        .open(MetaQuery::Input(Query::Follow))
        .expect("follow");
    assert_eq!(
        meta_answer(following.delivery().expect("opened")),
        Response::Followed(signal::Frame::Opened(0))
    );
    assert_eq!(nexus.followed(), 1);
    drop(following);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while nexus.followed() > 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(nexus.followed(), 0, "the abandoned stream is dropped");
}

/// A fake Nexus that has already answered the greeting with `receipt`, and the
/// querying end's attempt to be greeted by it. The Greet frame the querying
/// end wrote is read back from the Nexus's end, so the greeting was sent.
fn greeted_by(
    receipt: HandshakeReceipt,
) -> Result<QueryingConnection<Query, Response>, ExchangeError> {
    let (nexus, client) = std::os::unix::net::UnixStream::pair().expect("pair");
    let capacity = FrameCapacity::from(4096);
    nexus
        .write_value(
            &Delivery::<Response>::Greeted(receipt),
            Duration::from_millis(500),
            capacity,
        )
        .expect("receipt written");
    let outcome = QueryingConnection::<Query, Response>::greeted(
        client,
        Patience::Progress(Duration::from_millis(500)),
        capacity,
    );
    let mut reader = &nexus;
    reader.read_frame(capacity).expect("the greeting was sent");
    outcome
}

#[test]
fn a_nexus_that_greets_with_another_contracts_digest_is_refused() {
    let own = <Query as Greeting>::greeting().contract_digest;
    let other = ContractDigest(own.0.wrapping_add(1));
    match greeted_by(HandshakeReceipt::Greeted(other)) {
        Err(ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(refused))) => {
            assert_eq!(refused, other)
        }
        Err(other) => panic!("the greeting is refused as a mismatch, got {other:?}"),
        Ok(_) => panic!("a Nexus of another contract settled the connection"),
    }
}

#[test]
fn a_nexus_that_echoes_the_contracts_digest_settles_the_connection() {
    let own = <Query as Greeting>::greeting().contract_digest;
    assert!(greeted_by(HandshakeReceipt::Greeted(own)).is_ok());
}
