//! The asynchronous serving and querying APIs meet on real Unix streams.

use std::cell::Cell;
use std::time::Duration;

use futures_channel::mpsc::unbounded;
use futures_util::{StreamExt, stream};
use nexus_exchange::ExchangeError;
use nexus_querying::{AsyncQueryingConnection, Patience};
use nexus_serving::AsyncServingConnection;
use signal::{
    ContractDigest, Dispatch, FrameCapacity, Greeting, Handshake, HandshakeReceipt, Restorable,
    Signal, Signalizable,
};
use tokio::net::UnixStream;

const FRAME_DEADLINE: Duration = Duration::from_secs(1);
const TEST_BACKSTOP: Duration = Duration::from_secs(5);
const QUERY_DIGEST: ContractDigest = Handshake::of_source("Input.[ Read.Integer ]").contract_digest;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Query(u32);

impl Greeting for Query {
    const GREETING: ContractDigest = Handshake::composed(
        QUERY_DIGEST,
        &[Handshake::of_source("Output.[ ReadValue.Integer ]").contract_digest],
    );
}

// Only the output declaration changes; the archived query layout does not.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct RevisedQuery(u32);

impl Greeting for RevisedQuery {
    const GREETING: ContractDigest = Handshake::composed(
        QUERY_DIGEST,
        &[Handshake::of_source("Output.[ ValueRead.Integer ]").contract_digest],
    );
}

#[tokio::test]
async fn one_async_query_yields_ordered_answers_and_completes() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (mut server, mut client) = UnixStream::pair().expect("bind Unix stream pair");
        let handled = Cell::new(0);
        let serving = async {
            AsyncServingConnection::<Query, u32, _>::greeted(
                &mut server,
                FRAME_DEADLINE,
                FrameCapacity::default(),
            )
            .await?
            .exchange(|Query(value)| {
                handled.set(handled.get() + 1);
                async move { stream::iter([value, value + 2, value + 1]) }
            })
            .await
        };
        let querying = async {
            let mut exchange = AsyncQueryingConnection::<Query, u32, _>::greeted(
                &mut client,
                Patience::Progress(FRAME_DEADLINE),
                FrameCapacity::default(),
            )
            .await?
            .open(Query(5))
            .await?;

            for expected in [5, 7, 6] {
                assert_eq!(exchange.next_answer().await?, Some(expected));
            }
            // Unlike EOF, the explicit End(Completed) is a successful None.
            assert_eq!(exchange.next_answer().await?, None);
            assert_eq!(exchange.next_answer().await?, None);
            Ok::<_, ExchangeError>(())
        };
        let (served, queried) = tokio::join!(serving, querying);
        served.expect("serve the exchange");
        queried.expect("query to completion");
        assert_eq!(handled.get(), 1);
    })
    .await
    .expect("complete the exchange before the test backstop");
}

async fn crossed<ServerQuery, ClientQuery>()
where
    ServerQuery: Greeting,
    ClientQuery: Greeting,
    Dispatch<ServerQuery>: rkyv::Archive,
    Signal<Dispatch<ServerQuery>>: Restorable<Dispatch<ServerQuery>>,
    Dispatch<ClientQuery>: Signalizable,
{
    let (server, client) = UnixStream::pair().expect("bind Unix stream pair");
    let handled = Cell::new(0);
    let serving = async {
        AsyncServingConnection::<ServerQuery, u32, _>::greeted(
            server,
            FRAME_DEADLINE,
            FrameCapacity::default(),
        )
        .await?
        .exchange(|_| {
            handled.set(handled.get() + 1);
            async { stream::empty() }
        })
        .await
    };
    let querying = AsyncQueryingConnection::<ClientQuery, u32, _>::greeted(
        client,
        Patience::Progress(FRAME_DEADLINE),
        FrameCapacity::default(),
    );
    let (served, greeted) = tokio::join!(serving, querying);
    let expected = ServerQuery::GREETING;
    assert!(matches!(
        served,
        Err(ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(actual)))
            if actual == expected
    ));
    assert!(matches!(
        greeted,
        Err(ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(actual)))
            if actual == expected
    ));
    assert_eq!(handled.get(), 0);
}

#[tokio::test]
async fn crossed_async_contract_versions_refuse_before_handling_in_either_direction() {
    assert_ne!(Query::GREETING, RevisedQuery::GREETING);
    tokio::time::timeout(TEST_BACKSTOP, async {
        crossed::<Query, RevisedQuery>().await;
        crossed::<RevisedQuery, Query>().await;
    })
    .await
    .expect("refuse both mismatches before the test backstop");
}

#[tokio::test]
async fn an_async_peer_that_leaves_drops_the_pending_response_stream() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (server, client) = UnixStream::pair().expect("bind Unix stream pair");
        let (pending, responses) = unbounded();
        let serving = async {
            AsyncServingConnection::<Query, u32, _>::greeted(
                server,
                FRAME_DEADLINE,
                FrameCapacity::default(),
            )
            .await?
            .exchange(|Query(value)| async move { stream::iter([value]).chain(responses) })
            .await
        };
        let querying = async {
            let mut exchange = AsyncQueryingConnection::<Query, u32, _>::greeted(
                client,
                Patience::Progress(FRAME_DEADLINE),
                FrameCapacity::default(),
            )
            .await?
            .open(Query(9))
            .await?;

            assert_eq!(exchange.next_answer().await?, Some(9));
            drop(exchange);
            Ok::<_, ExchangeError>(())
        };
        let (served, queried) = tokio::join!(serving, querying);
        served.expect("finish serving on peer drop");
        queried.expect("read the first answer before leaving");
        assert!(pending.is_closed(), "leaving drops the response stream");
    })
    .await
    .expect("notice peer drop before the test backstop");
}
