# Upgrades

## nexus 0.13.0, nexus-exchange and nexus-querying 0.7.0, nexus-serving 0.8.0 — every exchange is one connection

Every exchange is one connection, dialed by the side that begins it
(vision:nexus:1). All four crates move to signal 12.0.0, whose exchange
layer carries one exchange on each connection, and to the translator crate on
it.

- `nexus-querying`: `Querying::open` puts the connection's one query and
  returns `()`; `ExchangeFollowing::follow` takes no exchange. A second query
  is a second connection.
- `nexus-serving`: `PublicConnection` and `MetaConnection` read the greeting,
  then the one query, answer it on a task of its own, and end the connection
  with the exchange. Meanwhile they read the connection only to learn that
  the peer closed it, which abandons a subscription; a frame after the query
  ends the exchange `Faulted` with `GreetingRepeated`, `QueryRepeated` or
  `UnreadableQuery`. Nothing in the bodies a Nexus writes changes.
- `nexus-exchange`: `ExchangeError::Unexpected` carries `Unasked`, declared
  in `ethos/exchange.ethos`, in place of a text: `EndedBeforeGreeting`,
  `AnsweredBeforeGreeting`, `ClosedBeforeGreeting`, `GreetedAgain` or
  `ClosedBeforeEnd`. The words are the translator's.
- `nexus`: the signal pin alone.

To upgrade: repin all four crates and signal together. A client or test that
opened several exchanges on one connection dials one connection for each,
and reads `Delivery::Answer(response)` and `Delivery::End(conclusion)`.

## nexus 0.12.0 and nexus-serving 0.7.0 — a Nexus keeps nobody out

A Nexus runs for its owner and keeps nobody out; security is the host's,
by its users, its kernel and the modes of the runtime directory a socket is
made in (vision:nexus:0, "A Nexus keeps nobody out").

- `nexus` drops `SocketAuthority` and `Permissive`, the socket authority
  that admitted only the owning user on a privileged socket. No socket was
  bound through it.
- The meta socket serves every connection; it no longer refuses a peer that
  is not the paired translator. `PeerMatching::require_peer` is gone.
- The public socket serves every connection. `PeerAdmitting::peer` returns
  `Self::Authority`, not `Option<Self::Authority>`: the authority of any
  caller other than the paired translator, a peer the Nexus has bound or one
  it has not. Nothing is "rejected unconfigured public peer" any more. The
  paired translator is still known by its pidfd, since its connections carry
  the callers of its CLIs.

`nexus-exchange` and `nexus-querying` are unchanged at 0.6.0.
`ARCHITECTURE.md` now tells the emission's `Unobserved` ending of 0.11.0,
which it still told as the lane failure.

To adopt: repin `nexus` and `nexus-serving` from this revision, remove any
use of `SocketAuthority` and `Permissive`, and have `PeerAdmitting::peer`
answer every caller with an authority; a Nexus that kept unbound peers out
gives them an authority of their own and answers what they may not do as a
typed reply.

## nexus 0.11.0, nexus-exchange, nexus-querying and nexus-serving 0.6.0 — an emission ends in its outcome or Unobserved

The numbers pass over 0.10.0 and 0.4.0 and 0.5.0, which two unmerged
branches (`loom-r98-nexus-serving-0.5`, `events-1cd583`) already carry.

**Unobserved is the nexus crate's.** `crates/nexus/ethos/library.ethos`
declares, as vision:nexus:1 has them,

    Rejection.[ Unadmitted Undecodable ]
    Unobserved.[ Unsubmitted Rejected.Rejection Unanswered ]

and `nexus` exports both, so a Signal imports `nexus:[ Unobserved ]` and
answers it as one of its outputs. `Unsubmitted`: no translator took the
emission whole. `Rejected`: the translator refused it before the call,
`Unadmitted` when it would not take it, `Undecodable` when it could not read
it. In both, nothing was done. `Unanswered`: the connection ended before an
outcome was read, and the call may have been made. None of them carries text.

**The lane failure is gone.** `nexus-exchange` no longer declares
`LaneFault`, `LaneFailure` or the trait `LaneFailing`, and `nexus-serving`
no longer re-exports them; it re-exports `nexus::{Rejection, Unobserved}`.
`Emitting::emit::<Emission, Outcome>` returns `Result<Outcome, Unobserved>`;
the outcome is the Emission's own and bears no lane-failed variant. A
`Failed` frame on the emission lane carries the Signal of a `Rejection`; one
that does not restore, like an answer that does not restore, is
`Unanswered`.

To adopt: repin the four crates from this revision. Each Nexus's Emission
outcome drops its `LaneFailed.LaneFailure` variant and its `LaneFailing`
impl; where it emits, it takes `Result<Outcome, Unobserved>`, and where the
Signal answers a caller, an `Unobserved` reaches him as the Signal's own
`Unobserved` output. Its translator, on translator-serving 0.5.0, answers a
refused emission with the Signal of its `Rejection`.

## nexus-exchange, nexus-querying and nexus-serving 0.3.0 — the meta socket serves a stream, the Memory file is named from Named

**The meta socket serves a stream.** A meta connection is served on the
runtime as a public one is, within the bootstrap admission's bounds (its
deadline and frame capacity): every exchange on a task of its own, its
answer on the blocking pool, given once or as every frame of a
`signal::Stream`, then ended with `Delivery::End`. A meta Subscribe of the
configuration therefore stays open after its `Opened` frame and carries each
change the Nexus makes, and a translator's own setting changes, which it
carries into the subscription on its side, have an open stream to reach.
`MetaAnswering` is hand-written now (its answer is `Reply`, generic over the
Nexus's own types, which Ethos cannot name) and leaves `serving.ethos`:

```rust
pub trait MetaAnswering: Send + Sync + 'static {
    type Component: Named;
    type Query: Contracted + Send + 'static;
    type Response: Send + 'static;
    type State: Send + 'static;
    type Change: Send + 'static;
    fn answer(&self, query: Self::Query) -> Reply<Self::Response, Self::State, Self::Change>;
    fn subscribed(frame: signal::Frame<Self::State, Self::Change>) -> Self::Response;
}
```

`Listening::serve_next_meta` and the blocking `MetaServing::serve_meta_connection`
are gone. `Listening::accept_meta()` accepts the next meta connection from
the paired translator (any other is reported and closed), and
`MetaConnection::<Answering>::serve(stream, Arc<Answering>, admission)`
(trait `MetaServing`) is the future that serves it, spawned on the runtime
as `PublicConnection::serve` is. Meta connections are served side by side,
so a Configure is answered while a Subscribe stays open.

**The Memory file is named from Named.** `nexus-exchange` declares
`MemoryFile` (a `String`) and the trait `MemoryNaming` (`memory_file`) on
`ComponentName`, `<name>.memory`, beside the socket names, and hand-writes
`MemoryPlacing::memory_path::<Component>()` for a `Place`: the file in the
place's state directory. Every Nexus takes its Memory's path from there.

All three crates move to 0.3.0 together, one revision; `nexus-querying`
changes no code. `nexus` stays 0.9.0 at `d020a62`.

To adopt: repin the three crates to this repository's revision, together,
and take the build base that registers them. Implement `MetaAnswering` with
`Component`, `State` and `Change` and answer with `Reply::Once(response)`, or
`Reply::Subscribed(stream)` for a Subscribe (a Nexus with no meta
subscription names `State` and `Change` as `std::convert::Infallible` and
matches the uninhabited frame in `subscribed`). Replace the meta thread's
`serve_next_meta` loop with `accept_meta` and spawn
`MetaConnection::serve` on the runtime. A Nexus that hand-wrote its Memory
path takes `MemoryPlacing` from `nexus-exchange`.

## nexus-exchange, nexus-querying and nexus-serving 0.2.0 — every exchange ends, the lane failure is typed, the Nexus bootstrap is shared

Every exchange ends with `Delivery::End`. A one-answer exchange, on the
public socket (`Reply::Once`) and on the meta socket (`MetaServing`), is
answered with its one `Delivery::Answer` and then ended
`Ending::completed`, as a subscription is ended after its last frame, so a
querying end reads any exchange the same way and needs no knowledge of which
answer is a frame. `nexus-querying` adds `ExchangeFollowing::follow(exchange,
answered)`, which hands each answer of one exchange on until its end: an end
Completed is `Ok`; a fault, a connection closed before the end, or a delivery
for another exchange is the error. `nexus-exchange`'s lane `Kind` gains
`Ended` (byte 3): a translator answers a text request with each answer as
`Answered` and then one `Ended`, or with `Failed` carrying the failure's
text, so its client reads until the end and not until the connection closes.

`nexus-exchange` declares, in `crates/exchange/ethos/exchange.ethos`,
`LaneFault` (a `String`), `LaneFailure.[ Unsubmitted Declined Unanswered ]`,
each carrying a `LaneFault`, and the trait `LaneFailing` (`fn
lane_failed(lane_failure: LaneFailure) -> Self`). A failed emission lane is
one variant every emission outcome carries, apart from its domain refusals:
`Unsubmitted`, the request was not written whole and the effect did not
happen; `Declined`, the translator answered the emission with a failure frame
before acting; `Unanswered`, the request was sent and no answer was read, so
the effect may have happened.

`nexus-serving` drops `EmissionFailure`. `Emitting::emit::<Emission,
Outcome>` returns `Outcome`, which bears `LaneFailing`, in place of
`Result<Outcome, EmissionFailure>`: every lane fault is
`Outcome::lane_failed`. It declares, in `crates/serving/ethos/serving.ethos`,
`InstanceId` (a `String`) and `NexusBootstrap.{ Place Admission PeerIdentity
InstanceId }`, the one frame a Nexus starts with, which the pair launcher in
`translator-serving` writes; `BootstrapReading::read_bootstrap` reads it from
any reader within Signal's largest frame. Its archive is the bytes of a
Nexus's own bootstrap of those four fields, so a Nexus that declared its own
reads the shared one unchanged. `nexus-serving` re-exports `LaneFailing`,
`LaneFailure` and `LaneFault`. `nexus` stays 0.9.0 at `d020a62`.

To adopt: repin the three crates to this repository's revision, together,
and take the build base that registers them. A querying end that read one
answer reads on to the exchange's end, or calls `follow`; a translator takes
`translator-serving` 0.2.0, which does. Give each emission outcome a
`LaneFailed.LaneFailure` variant (importing `nexus_exchange:[ LaneFailure ]`
in its Ethos) and `impl LaneFailing` returning it; match it where the
`Result` was matched. Read the Nexus's bootstrap as `NexusBootstrap` in place
of its own.

## nexus-exchange, nexus-querying and nexus-serving 0.1.1 — the socket paths are the exchange's

`SocketPaths<Component>` (`From<&Place>` for a `Named` component: `public`,
`meta`, `translator`, `meta_translator`) moves from `nexus-serving` into
`nexus-exchange`, unchanged, so a client end takes a translator's socket path
from it without linking the serving's tokio. It is hand-written: a declared
Ethos type takes no type parameter and archives no path. `nexus-serving`
re-exports it as `nexus_serving::SocketPaths`, so a consumer naming it there
changes nothing. `nexus-querying` changes no code; it moves with
`nexus-exchange`, so a consumer locks one revision of the three. `nexus`
stays 0.9.0 at `d020a62`.

To adopt: repin the three crates to this repository's revision, together, and
take the build base that registers them.

## nexus-exchange, nexus-querying and nexus-serving 0.1.0 — the serving every Nexus shares

The repository is a workspace of four crates, each with its own version, on
the build base (`flake.nix` takes `github:LiGoldragon/build-base`; `Cargo.nix`
and `crate-hashes.json` are committed). `nexus` itself moves to
`crates/nexus` and is unchanged at 0.9.0; a consumer pinning it by revision
keeps `d020a62`.

The serving, the sockets and the text are written once, for every Nexus; a
Nexus hand-writes only its own bodies. Three crates are added, each a
dependency set of its own, so the Nexus process links no `datom-codec` and no
`protos`:

- `nexus-exchange`, what both sides of a Nexus socket share. Declared in
  `crates/exchange/ethos/exchange.ethos`: `ComponentName`, `ComponentTitle`,
  the four socket names and `SocketNames`, `Lane`, `Kind`, `Admission` and its
  three integers, and the traits `Named` (`name`, `title`) and `SocketNaming`
  (`ComponentName` names `<name>.sock`, `<name>-meta.sock`,
  `<name>-translator.sock`, `<name>-meta-translator.sock`). Hand-written:
  `ValidAdmission` (`TryFrom<&Admission>`), `ExchangeError`, and the blocking
  exchange layer as traits, `EndingFrameReading::read_frame_or_end`,
  `IdleFrameReading::read_frame_after_idle`, `ValueRestoring::restored`,
  `ValueWriting::write_value`, `RetryingAccept::accept_with_retry`; the
  `lane` module, the translator's lane frames (`Frame`, `TransportError`,
  `IncompleteSubmission`, `HEADER_BYTES`, `LaneReading`, `IdleLaneReading`,
  `LaneWriting`, `PeerCalling`, `Textual`). Its `datom` feature is the one
  per-consumer feature; the build base holds it as the named sets `plain` and
  `datom`.
- `nexus-querying`, the client end: `Patience` and `QueryingConnection<Q, R>`
  bearing `Querying` (`greeted`, `open`, `delivery`).
- `nexus-serving`, the daemon side. Declared in
  `crates/serving/ethos/serving.ethos`: `Closing`, `Continuation`,
  `EmissionFailure` and the trait `MetaAnswering` (`answer`). Hand-written:
  `SocketPaths<Component>` (`From<&Place>` for a `Named` component),
  `OwnedListener` (`SocketBinding`), `PairedPeer` (`PeerMatching`:
  `capture`, `matches`, `require_peer`), `Listeners<Component>`
  (`Listening`: `bind` binds the meta socket alone, `stage_public`,
  `publish_public`, `serve_next_meta`, `accept_public`) with
  `AcceptedPublic<Authority>` and `PeerAdmitting`, `MetaServing` (the blocking
  meta exchange loop), `PublicConnection<Nexus>` (`ConnectionServing::serve`)
  for a Nexus bearing `PublicServing` and `TransportBounded`, `Reply`,
  `SubscriptionClosing` (`Closable`), `AsyncFrameReading` and
  `AsyncValueWriting`, and `EmissionLane` (`Emitting::emit`).

What a Nexus writes: `MetaAnswering::answer` for a meta query;
`PublicServing` for its public socket (`configuration`, `admitted`, `answer`
on the blocking pool, `carried` for a subscription, `answered`,
`subscribed`); `PeerAdmitting` for the peers it binds; `Named` for its name.
The wire is Capsule Nexus's as it was: the exchange layer's frames, the lane
header and the emission lane are unchanged. A diagnostic names the Nexus by
its `ComponentTitle`; `ExchangeError` and `TransportError` display as
`Nexus exchange error` and `Nexus transport error`.

Pins: signal 11.2.0 (`4f5cbb9`), translator 0.5.2 (`29601a3`, feature
`unix`), tokio 1.53.1, futures-util 0.3.34, rkyv 0.8; ethos-zero 30.0.1
(`2999292`) generates and checks both Ethos files. To adopt: depend on the
three crates at one revision of this repository, and register them in the
build base.

## 0.9.0 — Publishing sets the capacity

`Publishing` gains `resize!{ [ Capacity ] [ Result<Reached CapacityRefusal> ] }`,
generated as `fn resize(&mut self, input: Capacity) -> Result<Reached,
CapacityRefusal>`. It sets the capacity of a Publisher with open streams and
yields `Reached`, the streams it moved; a capacity below one is refused as
`create` refuses it, and the capacity stays. Every open stream follows the new
capacity: one whose backlog fits is carried over exactly, one further behind is
handed `Lagged` with the state as it stands and goes on, exact after it.

The Publisher now keeps the last `Capacity` changes itself, under the lock its
state is held under, and wakes its streams on a `tokio::sync::watch`
announcement, in place of a broadcast channel. The frames a stream yields are
unchanged. To deploy: repin `nexus`; an implementor of `Publishing` other than
`Publisher` adds `resize`.

## 0.8.0 — Following moves to signal

`nexus::Following` is removed; the same trait is `signal::Following`, declared
in signal 11.2.0 (4f5cbb9), which nexus now pins. The Publisher bears the same
bounds, `State: Following<Change = Change>`, with signal's trait. To deploy:
repin `signal` to 4f5cbb9 with `nexus` and import `Following` from `signal` in
place of `nexus`. Behaviour is unchanged.

## 0.7.0 — a capacity below one is refused, not a panic

`Publisher::new` is gone. A Publisher is made by `Publishing::create(state,
Capacity)`, which answers `Result<Publisher, CapacityRefusal>`:
`CapacityRefusal.[ Zero Negative ]` is declared in `ethos/library.ethos`. To
deploy: replace `Publisher::new(state, capacity)` with
`Publisher::<State, Change>::create(state, capacity)` and handle the refusal.

## 0.6.0 — the subscription Publisher; nexus takes Ethos

Added: `Publisher<State, Change>`, the one current published state of a
subscription and the streams that follow it, built with
`Publisher::new(state, Capacity)`; it implements `Publishing` (`publish`,
`open`) and `Subscribable` (`state`) for any `State: Following<Change =
Change>`. Added with it, declared in `ethos/library.ethos` and generated by
ethos-zero 30.0.0 (b97d952): `Capacity`, `Reached`, and the traits
`Subscribable`, `Following` and `Publishing`.

nexus now has a build script, which asserts the committed
`src/generated/library.rs` is what ethos-zero generates from
`ethos/library.ethos`, and a `datom` feature (datom-codec 09a0526, protos
c93b598) under which the generated kinds derive the Datom codec's traits.

New dependencies: `signal` 11.1.0 at b145ddb, for `signal::Frame` and
`signal::Stream`; `tokio` 1.53.1 (`sync`);
`futures-util` 0.3.34. The minimum Rust is 1.89, as signal and ethos-zero
require.

Nothing breaks: every existing type is unchanged. A consumer that answers a
subscription repins `nexus` and `signal` together, so one signal sits in its
graph.
