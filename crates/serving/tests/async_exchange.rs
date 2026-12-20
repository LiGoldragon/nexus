//! The asynchronous serving and querying APIs meet on real Unix streams.

use std::cell::Cell;
use std::future::pending;
use std::io::ErrorKind;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use futures_channel::mpsc::unbounded;
use futures_util::{StreamExt, poll, stream};
use nexus_exchange::{
    AsyncFrameReading, AsyncValueWriting, ExchangeError, Unasked, ValueRestoring,
};
use nexus_querying::{AsyncQueryingConnection, AsyncQueryingExchange, Patience};
use nexus_serving::{AsyncExchangeEnd, AsyncServingConnection};
use signal::{
    Conclusion, Contracted, Delivery, Dispatch, ExchangeFault, FrameCapacity, FrameError,
    HandshakeReceipt, Restorable, Signal, Signalizable,
};
use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
use tokio::net::UnixStream;
use tokio::sync::oneshot;

const FRAME_DEADLINE: Duration = Duration::from_secs(1);
const TEST_BACKSTOP: Duration = Duration::from_secs(5);

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Query(u32);

impl Contracted for Query {
    const CONTRACT_SOURCE: &'static str = "Signal [] [ Read.Integer ] [ ReadValue.Integer ] []";
}

// Only the contract identity changes; the archived query layout does not.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct RevisedQuery(u32);

impl Contracted for RevisedQuery {
    const CONTRACT_SOURCE: &'static str = "Signal [] [ Read.Integer ] [ ValueRead.Integer ] []";
}

#[tokio::test]
async fn one_async_query_yields_ordered_answers_and_completes() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (server, client) = UnixStream::pair().expect("bind Unix stream pair");
        let handled = Cell::new(0);
        let serving = async {
            AsyncServingConnection::<Query, u32, _>::greeted(
                server,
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
                client,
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
        assert_eq!(
            served.expect("serve the exchange"),
            AsyncExchangeEnd::Completed
        );
        queried.expect("query to completion");
        assert_eq!(handled.get(), 1);
    })
    .await
    .expect("complete the exchange before the test backstop");
}

async fn crossed<ServerQuery, ClientQuery>()
where
    ServerQuery: Contracted,
    ClientQuery: Contracted,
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
    let expected = ServerQuery::contract_digest();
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
    assert_ne!(Query::contract_digest(), RevisedQuery::contract_digest());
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
        assert_eq!(
            served.expect("finish serving on peer drop"),
            AsyncExchangeEnd::PeerDeparted
        );
        queried.expect("read the first answer before leaving");
        assert!(pending.is_closed(), "leaving drops the response stream");
    })
    .await
    .expect("notice peer drop before the test backstop");
}

type Serving = AsyncServingConnection<Query, u32, DuplexStream>;

async fn written<T: Signalizable>(socket: &mut DuplexStream, value: &T) {
    socket
        .write_value_async(value, FRAME_DEADLINE, FrameCapacity::default())
        .await
        .expect("write frame");
}

async fn restored<T: rkyv::Archive>(socket: &mut DuplexStream) -> T
where
    Signal<T>: Restorable<T>,
{
    socket
        .read_frame_within_async(TEST_BACKSTOP, FrameCapacity::default())
        .await
        .expect("read frame")
        .expect("one frame")
        .restored::<T>()
        .expect("restore frame")
}

async fn greeted_pair() -> (Serving, DuplexStream) {
    let (server, mut peer) = duplex(1024);
    let (serving, ()) = tokio::join!(
        Serving::greeted(server, FRAME_DEADLINE, FrameCapacity::default()),
        async {
            let greeting = Query::greeting();
            let expected = greeting.contract_digest;
            written(&mut peer, &Dispatch::<Query>::Greet(greeting)).await;
            assert!(matches!(
                restored::<Delivery<u32>>(&mut peer).await,
                Delivery::Greeted(HandshakeReceipt::Greeted(found)) if found == expected
            ));
        },
    );
    (serving.expect("matched greeting"), peer)
}

/// A manually served wire peer, to control which deliveries are sent.
async fn opened_query() -> (AsyncQueryingExchange<u32, DuplexStream>, DuplexStream) {
    let (mut peer, client) = duplex(1024);
    let (querying, ()) = tokio::join!(
        async {
            AsyncQueryingConnection::<Query, u32, _>::greeted(
                client,
                Patience::Progress(FRAME_DEADLINE),
                FrameCapacity::default(),
            )
            .await?
            .open(Query(4))
            .await
        },
        async {
            let Dispatch::Greet(greeting) = restored::<Dispatch<Query>>(&mut peer).await else {
                panic!("greeting expected");
            };
            written(
                &mut peer,
                &Delivery::<u32>::Greeted(Query::receipt(&greeting)),
            )
            .await;
            assert!(matches!(
                restored::<Dispatch<Query>>(&mut peer).await,
                Dispatch::Query(Query(4))
            ));
        },
    );
    (querying.expect("query opened"), peer)
}

#[tokio::test]
async fn peer_departure_drops_the_pending_handler() {
    struct PendingHandler<'a>(&'a Cell<bool>);
    impl Drop for PendingHandler<'_> {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    tokio::time::timeout(TEST_BACKSTOP, async {
        let (serving, mut peer) = greeted_pair().await;
        let dropped = Cell::new(false);
        let (handling, started) = oneshot::channel();
        let (served, ()) = tokio::join!(
            serving.exchange(|query| {
                assert!(matches!(query, Query(4)));
                async {
                    let _pending_handler = PendingHandler(&dropped);
                    handling.send(()).expect("tell the peer");
                    pending::<stream::Empty<u32>>().await
                }
            }),
            async {
                written(&mut peer, &Dispatch::Query(Query(4))).await;
                started.await.expect("handler was polled before departure");
                drop(peer);
            }
        );
        assert_eq!(
            served.expect("peer departure"),
            AsyncExchangeEnd::PeerDeparted
        );
        assert!(dropped.get());
    })
    .await
    .expect("departure ends the exchange before the backstop");
}

#[tokio::test]
async fn eof_after_an_answer_but_before_end_is_not_completion() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (mut exchange, mut peer) = opened_query().await;
        written(&mut peer, &Delivery::Answer(7_u32)).await;
        drop(peer);
        assert_eq!(exchange.next_answer().await.expect("answer"), Some(7));
        assert!(matches!(
            exchange.next_answer().await,
            Err(ExchangeError::Unexpected(Unasked::ClosedBeforeEnd))
        ));
    })
    .await
    .expect("read the incomplete exchange before the backstop");
}

#[tokio::test]
async fn canceling_an_answer_read_does_not_report_peer_departure() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (mut exchange, peer) = opened_query().await;
        {
            let read = exchange.next_answer();
            let mut read = pin!(read);
            assert!(poll!(read.as_mut()).is_pending());
        }
        assert!(matches!(
            exchange.next_answer().await,
            Err(ExchangeError::AnswerReadUnavailable)
        ));
        drop(peer);
    })
    .await
    .expect("read cancellation is reported before the backstop");
}

#[tokio::test(start_paused = true)]
async fn the_query_deadline_starts_after_its_first_byte() {
    let (serving, mut peer) = greeted_pair().await;
    let handled = Cell::new(false);
    let mut served = pin!(serving.exchange(|_| async {
        handled.set(true);
        stream::empty()
    }));
    assert!(poll!(served.as_mut()).is_pending());
    tokio::time::advance(FRAME_DEADLINE * 2).await;
    assert!(poll!(served.as_mut()).is_pending());
    peer.write_all(&[0]).await.expect("begin a query frame");
    assert!(poll!(served.as_mut()).is_pending());
    tokio::time::advance(FRAME_DEADLINE / 2).await;
    assert!(poll!(served.as_mut()).is_pending());
    tokio::time::advance(FRAME_DEADLINE / 2 + Duration::from_millis(1)).await;
    assert!(matches!(
        poll!(served.as_mut()),
        Poll::Ready(Err(ExchangeError::DeadlineElapsed))
    ));
    assert!(!handled.get());
}

#[tokio::test]
async fn a_short_frame_is_an_io_error_not_idle_departure() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (serving, mut peer) = greeted_pair().await;
        peer.write_all(&[0]).await.expect("begin a query frame");
        drop(peer);
        let served = serving.exchange(|_| async { stream::empty() }).await;
        assert!(matches!(
            served,
            Err(ExchangeError::Frame(FrameError::Io(error))) if error.kind() == ErrorKind::UnexpectedEof
        ));
    })
    .await
    .expect("report a short frame before the backstop");
}

#[tokio::test]
async fn a_query_before_the_greeting_ends_with_greeting_expected() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (server, mut peer) = duplex(1024);
        written(&mut peer, &Dispatch::Query(Query(7))).await;
        assert!(matches!(
            Serving::greeted(server, FRAME_DEADLINE, FrameCapacity::default()).await,
            Err(ExchangeError::Fault(ExchangeFault::GreetingExpected))
        ));
        assert!(matches!(
            restored::<Delivery<u32>>(&mut peer).await,
            Delivery::End(Conclusion::Faulted(ExchangeFault::GreetingExpected))
        ));
    })
    .await
    .expect("reject a query before greeting within the backstop");
}

#[tokio::test]
async fn a_second_query_ends_the_pending_exchange_with_query_repeated() {
    tokio::time::timeout(TEST_BACKSTOP, async {
        let (serving, mut peer) = greeted_pair().await;
        let (started, handling) = oneshot::channel();
        let (served, ()) = tokio::join!(
            serving.exchange(|_| async {
                started.send(()).expect("handler started");
                stream::pending()
            }),
            async {
                written(&mut peer, &Dispatch::Query(Query(7))).await;
                handling.await.expect("the first query reached its handler");
                written(&mut peer, &Dispatch::Query(Query(9))).await;
                assert!(matches!(
                    restored::<Delivery<u32>>(&mut peer).await,
                    Delivery::End(Conclusion::Faulted(ExchangeFault::QueryRepeated))
                ));
            }
        );
        assert!(matches!(
            served,
            Err(ExchangeError::Fault(ExchangeFault::QueryRepeated))
        ));
    })
    .await
    .expect("fault the second query within the backstop");
}

#[tokio::test(start_paused = true)]
async fn the_greeting_deadline_starts_after_its_first_byte() {
    let (server, mut peer) = duplex(1024);
    let mut greeted = pin!(Serving::greeted(
        server,
        FRAME_DEADLINE,
        FrameCapacity::default()
    ));
    assert!(poll!(greeted.as_mut()).is_pending());
    tokio::time::advance(FRAME_DEADLINE * 2).await;
    assert!(poll!(greeted.as_mut()).is_pending());
    peer.write_all(&[0]).await.expect("begin a greeting frame");
    assert!(poll!(greeted.as_mut()).is_pending());
    tokio::time::advance(FRAME_DEADLINE / 2).await;
    assert!(poll!(greeted.as_mut()).is_pending());
    tokio::time::advance(FRAME_DEADLINE / 2 + Duration::from_millis(1)).await;
    assert!(matches!(
        poll!(greeted.as_mut()),
        Poll::Ready(Err(ExchangeError::DeadlineElapsed))
    ));
}
