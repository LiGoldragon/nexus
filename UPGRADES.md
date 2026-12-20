# Upgrades

## serving 0.13.16, exchange 0.13.4, querying 0.12.4, nexus 0.19.5 — discard the staged Matrix on startup

`Bootstrapped::read_matrix` uses Signal 18.1.7 through `MatrixKeeper` to
remove an abandoned `.next` and restore only the final Matrix. A cleanup
error is reported without suppressing the final read. With only a staged
file, startup removes it, returns `NotFound`, and neither binds nor
replies. Ordinary reads leave a staged write alone. Wire and Matrix
formats are unchanged.

## serving 0.13.15, exchange 0.13.3 — clarify startup and check the Matrix boundary

Clarify daemon startup's typed listener handoff and the meta socket's
readiness wire. Policy for an absent Matrix is still open; existing
behavior is unchanged. The suite now checks that bytes after an otherwise
valid Matrix prevent both binding and readiness. The emission fixtures
are bounded. No runtime or wire changes.

## serving 0.13.14 — bootstrap replies are receive-only outside serving

Read a reply with `FrameBody::restore_bootstrap_reply` from
`BootstrapReplyRestoring`, which observes a `BootstrapMember`. The
wire type is no longer public; the Nexus binding its two sockets through
`MatrixStartup::bind_listeners` is the only serving path that writes
`NexusListening`. The wire is unchanged. A reply attempt reports the
socket write's own refusal, and `ReplyDropped` includes the descriptor
duplication error when no reply was attempted.

## exchange 0.13.2, querying 0.12.3, serving 0.13.13 — async exchange

Use `AsyncServingConnection::greeted` and `exchange` to await the query and
stream answers without the blocking answer adapter. Enable querying's
`asynchronous` feature for `AsyncQueryingConnection`: greet, open one query,
and read `next_answer` through the explicit end. Either side accepts a
borrowed stream; close it after completion, failure or cancellation. The
listener, its credentials and admission permit stay with the caller.

Async frame traits now live behind exchange's `asynchronous` feature; the
serving crate still re-exports them. Existing blocking querying and the
public and meta serving adapters keep their APIs and wire behavior.

## serving 0.13.12 — close the readiness handoff

Close fd 0 after decoding a standard-input bootstrap. A decoded startup
that is dropped before the reply is attempted reports `ReplyDropped`;
a non-socket input reports `ReplyNotSent` with `ENOTSOCK` and startup continues.

Use the shared `TranslatorBootstrap` (and `TextLimits`, `NodeLimit` and
`DepthLimit`); only that bootstrap can acknowledge translator readiness.
`MetaConnection::serve` takes the opaque `AcceptedMeta` from
`Listeners::accept_meta`. Pass `AcceptedPublic` from `Listeners::accept_public`
to `PublicConnection::serve`; read the accepted authority and caller via
`authority()` and `caller()`. Component answer and peer-admission traits
remain extensible. The low-level socket binder remains usable by the
translator but cannot construct either accepted connection. The bootstrap
and reply wire formats are unchanged.

## serving 0.13.11 — restore the Matrix before binding

Replace direct `Bootstrapped::bind_listeners` with
`Bootstrapped::read_matrix::<Component, Matrix>`, followed by
`MatrixStartup::bind_listeners`. Put the precompiled, typed Signal file at
`<name>-matrix.signal` in the bootstrap place's state directory. If the
archive is refused, including when its value will not decode, report the
path and the Signal file refusal and end without binding or replying.
After binding, use the returned Matrix and keeper. An unset setting in a
restored Matrix does not prevent startup; answer the input that needs it
with the Nexus's own output.
No bootstrap, reply or shared Matrix file format changes.

## serving 0.13.10 — both sockets bind at startup

Validate the Nexus's startup configuration before calling
`Bootstrapped::bind_listeners`. It binds meta and public without waiting for
a Configure, then writes one `BootstrapReply::NexusListening`. Neither
`stage_public` nor `publish_public` remains. A failed bind sends no reply;
the meta socket is removed if the public bind fails. The bootstrap value,
reply wire format, and Matrix format are unchanged.

## serving 0.13.9 — every Bootstrap is answered

`Bootstrapped::<Bootstrap>::read` and `bind_listeners` are the only path
to Nexus listeners; `BootstrapReading` and `Listening::bind` are gone.
The child replies on its bootstrap connection with no readiness mark or
ancillary descriptor. Update the launcher and both members together.
The bootstrap value and Matrix format are unchanged.

## nexus 0.19.4 and serving 0.13.8 — the shared meta wire

Remove `Listening` and `Acknowledged` from the Nexus's own meta Signal, and
drop the two former readiness traits. The library wraps the meta input and
output in `MetaQuery<Input, Output>` and `MetaResponse<Output>`; only that
contract is greeted on the meta socket. Update direct meta clients and the
paired translator together. Public replies have no readiness branch, and
public accepts retain the user when the kernel has no matchable process.
Neither the bootstrap frame nor the Matrix format changes.

## serving 0.13.7 — paired startup

Use `Bootstrapped::<Bootstrap>::read` and `bind_listeners` for a paired
Nexus. `publish_public` now reports the typed reply itself; the old raw-byte
reply is gone. Update the pair launcher and both members together. The
bootstrap frame itself and the Matrix format are unchanged.

## nexus 0.19.3 and serving 0.13.5 — Ethos Zero 52.0.3

The flake and build dependency take Ethos Zero 52.0.3. The Nexus retains
the hand-borne ConfigurationState digest from its Library declaration; the
same digest is borne for every argument. Any consumer whose generated Matrix
now reaches an applied head may have a different Matrix digest and owns that
format upgrade.

## nexus 0.19.2, exchange 0.13.1, querying 0.12.2, serving 0.13.4

- The library gets public caller credentials once, at accept. Serving takes
  the whole accepted connection; an unnamed caller is served, and matches no
  peer set on meta. `admitted` prepares every query and `carried` registers
  the subscription without refusing it. A refusal is a response of the Nexus.
- Use `UnixAdmission::try_from(&admission)` with the bootstrap wire value and
  `AdmissionAccess` for the times. There is no separate checked Nexus value.
- The translator opens a lasting Listening exchange on the Nexus's meta
  Signal. Acknowledged starts the Nexus's startup effects. Losing that
  connection stops admission of new emissions; an Unsubmitted does not. Wire
  framing is unchanged; a Nexus adopting these two meta variants changes its
  meta greeting and must move its translator and meta CLI with it.
- The hand-declared ConfigurationState digest is pinned by a test for two
  arguments. No Matrix format or public contract digest changes in Nexus.

## nexus-exchange 0.13.0, nexus 0.19.1, nexus-serving 0.13.3, nexus-querying 0.12.1 — the Matrix file, a peer found, and a Publisher that holds no state

Every crate moves from signal 18.0.0 (1ba7c85) to signal 18.1.1
(646e2a6d72518fd2e7e0cff709086c8a40cbf55e), which adds `signal::SignalFile`,
`SignalFileReading`, `SignalFileWriting` and `SignalFileRefusal` and removes
`Frame::Lagged` and `ExchangeFault::Lagged`. nexus-exchange and nexus-serving
move `shared-translator` from translator 0.14.0 (6c878ba) to translator 0.14.2
(74b3d64a1f31715070ffe0c8ff9fc480a453da92), the root crate on that signal;
its API is 0.14.1's. Ethos Zero stays 52.0.1 (ffd49c2). nexus-exchange moves a
subversion, 0.12.1 to 0.13.0, because it defines the Matrix file's format; the
others are revisions: nexus 0.19.0 to 0.19.1, nexus-serving 0.13.2 to 0.13.3,
nexus-querying 0.12.0 to 0.12.1 (a repin).

Pins:

| | Before | After |
|---|---|---|
| signal | 18.0.0, 1ba7c856c48da8bea78868ddb0026eea5d091a16 | 18.1.1, 646e2a6d72518fd2e7e0cff709086c8a40cbf55e |
| translator (`shared-translator`) | 0.14.0, 6c878ba8cc8ab7ae1de89b3a5dbd7a91f62cbcd1 | 0.14.2, 74b3d64a1f31715070ffe0c8ff9fc480a453da92 |
| Ethos Zero | 52.0.1, ffd49c26c51d53ac1fd7d0cab50c383ac4ac3405 | unchanged |

Greetings (`Contracted::CONTRACT_DIGEST`) that moved: none moved. One is new,
`nexus_exchange::MatrixFile`: 6203310015640858342. The digest of
`ComponentName` and of every other type is as before. A contract whose
greeting reaches a signal type that changed with signal 18.1.1 moves with it;
this repository declares none that does.

`ConfigurationState<Configuration>`'s hand-borne digest moves, from a bare
number composed with `Configuration::CONTRACT_DIGEST` to the digest of its
written source, the one type of a Library as a generated declaration is
digested (notion applied-type-digest 0.2.0, A digest borne by hand):
`Handshake::of_source("Library\n[]\n[ ConfigurationState<Configuration>.{
Configuration Boolean } ]\n")`, -6747489772880741291 for every argument. Its
bound `Configuration: Contracted` goes.

What goes:

- Every arm and doc on `Lagged`: nothing in these crates produced or matched it,
  and signal no longer has it.
- The Publisher's state and its fold: `Publisher` no longer holds the state, no
  longer bears `Subscribable`, and no longer folds a change into it with
  `signal::Following::after`. The bound `State: Following` goes with them.
  `Publishing::create` goes; `Publisher` is `Default`.

What is new:

- `nexus::Publishing::open(&self, state: State) -> signal::Stream<State,
  Change>` takes the state the Nexus keeps and opens the stream on it,
  `Opened(state)`, then each newest change. The one owner of the state calls
  `open` and `publish` in its own order, so a change published after the state
  was read is in the mailbox, and none before it. `publish(change) -> Reached`
  is as before. `Subscribable::state` stays in the Library, borne by the Nexus
  that keeps the state. The impl bounds: `State: Send + 'static`,
  `Change: Superseding + Clone + Send + Sync + 'static`.
- The Matrix file, in nexus-exchange: one signal file in the place's state
  directory, `<name>-matrix.signal`, the ending written once in
  `MatrixNaming::matrix_file` for every Nexus. New names:
  `MatrixFile` (generated, `String`), `MatrixNaming::matrix_file`,
  `MatrixPlacing::matrix_path(&Place, ComponentName) -> PathBuf`, and
  `MatrixKeeper`: `MatrixKeeper::from(PathBuf)`, `path()`,
  `read::<Matrix>()` and `write(&Matrix)`, through `signal::SignalFile`. A read
  refuses a file whose digest is not the Matrix type's own and hands back the
  `SignalFileRefusal` (`Foreign { found }`, or `Unreadable` for an absent file)
  for the Nexus to report; that the Nexus does not start is its own decision.
  A write is whole, to `<file>.next`, then renamed into place. `<name>.memory`
  is unchanged.
- A peer, found, in nexus-exchange: `PeerPlacing::peer_socket_path(&Place,
  ComponentName) -> PathBuf`, `<runtime of the Place>/<peer>.sock` by the
  peer's name brought in from its contract. `SocketPaths::public` is now this
  path, so the public socket's path is made in one place.

How each consumer upgrades:

- Each Nexus that matches `Lagged` drops the arm; signal 18.1.1 has no such
  variant, and it was no longer produced since nexus 0.19.0.
- Each Nexus that used `Publisher::create(state)` keeps its state itself, builds
  the Publisher with `Publisher::default()`, and passes the state to
  `open(state)`. It folds each change into its own state, and calls `publish`
  with that change, in one step under its own lock or on its one thread; it
  reads the state and calls `open` in one step. It implements `Subscribable`
  itself if it uses `state`.
- A Nexus that kept a Matrix of its own in another file adopts `MatrixKeeper`
  at `place.matrix_path(Component::name())` when it moves its Matrix to a
  signal file, in its own subversion with the upgrade from its old file.
- A Nexus that dialed a peer by a path of its own dials
  `place.peer_socket_path(peer_name)`, the name taken from the peer's contract.
- Repin signal, translator and the four crates together.

## nexus-exchange 0.12.1 and nexus-serving 0.13.2 — the start, the bounds and the reach of a Nexus

The Bootstrap a Nexus starts with is `{ Place Admission }`; the Admission is two
times; every frame a Nexus admits is bounded by Signal's own
`MAXIMUM_SIGNAL_BYTES`; and every public connection is served under the
authority the Nexus gives its own caller's kernel credentials, with no paired
translator told apart. Pins are unchanged: signal 18.0.0 (1ba7c85), translator
0.14.0 (6c878ba), Ethos Zero 52.0.1 (ffd49c2). `nexus` stays 0.19.0.
nexus-querying is untouched and stays 0.12.0. Each is a revision, by vision
versioning: no Matrix format changes. The generated files of nexus-exchange and nexus-serving are regenerated.

Greetings that moved (`Contracted::CONTRACT_DIGEST`):

| Type | Before | After |
|---|---|---|
| `nexus_serving::NexusBootstrap`, now `Bootstrap` | 4089566593428898789 | -7276244714331850277 |
| `nexus_exchange::Admission` | -7936513795098256278 | -7384829136888613630 |

A contract whose greeting reaches `Bootstrap` or `Admission` moves with them.

What is renamed:

- `NexusBootstrap` is `Bootstrap`, with `place` and `admission` alone.
- `Admission.{ FrameDeadlineMilliseconds FrameCapacityBytes
  RetryDelayMilliseconds }` is `Admission.{ FrameDeadline RetryDelay }`;
  `FrameDeadline` and `RetryDelay` are `Integer`, in milliseconds as before.
  Fields: `frame_deadline`, `retry_delay`.

What goes:

- `InstanceId` and `NexusBootstrap.peer_identity` and `.instance_id`.
- The frame capacity: `FrameCapacityBytes`, `ValidAdmission::frame_capacity`
  and the capacity that `TransportBounded` named. Every frame is bounded by
  `signal::MAXIMUM_SIGNAL_BYTES`.
- `TransportBounded` (`transport_timeout`, `frame_capacity`), and the bound on
  `PublicServing::Configuration`, which is now `Send + Sync + 'static` only.
  The public and meta sockets read a frame once begun within the Admission's
  frame deadline, handed from the Bootstrap.
- `PairedPeer`, `PeerMatching`, `PeerAdmitting::translator()`,
  `Listeners::translator()`, and the `PeerIdentity` taken at `Listeners::bind`.
- The `timeout` and `capacity` parameters of `Emitting::emit`, and
  `From<PathBuf> for EmissionLane`.

What is new:

- `RUNTIME_DIRECTORY_MODE` (0o700) and `RuntimeDirectory::prepared`, which
  `Listeners::bind` calls first: the place's runtime directory is made, with
  its parents if absent, and its mode set to 0700 at each start, whatever it
  was. Every socket of a Nexus is in it.
- `EmissionLane::new(translator_socket, admission)`: the lane holds the
  admission's frame deadline, which bounds only writing the request and
  reading a frame once begun. The Nexus waits for the answer's first byte with
  no time of its own; an answer that outgrows Signal's largest frame is
  `Unobserved::Unanswered`.

What each consumer must change:

- The pair launcher in translator writes `Bootstrap.{ Place Admission }`: no
  peer identity and no instance identifier, and an Admission of
  `{ frame_deadline retry_delay }` with no capacity. `translator`'s
  `unix::Admission::new` still asks for a capacity; this crate hands it
  `signal::MAXIMUM_SIGNAL_BYTES` in `ValidAdmission::try_from`, a place the
  translator should follow by dropping the capacity from its own admission.
- Each daemon reading `NexusBootstrap` reads `Bootstrap`, and no longer reads a
  peer identity or an instance identifier from it.
- `Listeners::bind(&place, admission)` takes no translator identity.
- Each `PeerAdmitting` body deletes `translator()`; `peer(&caller)` is now every
  public connection's authority, the translator's included. It matches the
  caller to a peer the Nexus keeps from meta, or serves it as its own user.
- Each `Emitting` caller builds its lane with `EmissionLane::new(socket,
  listeners.admission())` and calls `emit(&emission)`.
- Each `TransportBounded` impl is deleted; `PublicConnection::serve` and
  `MetaConnection::serve` take the `ValidAdmission` where `serve` took the
  configuration (`PublicConnection::serve(stream, authority, nexus,
  admission)`).
- Every `ValidAdmission` built by hand loses `frame_capacity`.

To upgrade: repin nexus-exchange 0.12.1 and nexus-serving 0.13.2 together; the translator pair launcher and every daemon
change together with them.

## nexus 0.19.0, nexus-serving 0.13.1 — the subscriber's mailbox

`Publisher<State, Change>` keeps its name and its one current state, read by
`Subscribable::state`, but holds a mailbox for each open stream instead of a
queue of kept changes with a capacity. A mailbox holds the newest of each
output about a thing; a newer one of the same takes the older's place, at the
end; the outputs are told in the order each newest arrived. No capacity: a slow
subscriber misses what was between, never the newest. nexus-serving 0.13.1
changes only its requirement on nexus; nexus-exchange and nexus-querying are
untouched. No greeting moves: `Reached`, `Rejection` and `Unobserved` keep
their digests.

- **Breaking, in Rust:** `Capacity`, `CapacityRefusal` and
  `Publishing::resize` are removed, with their exports. `Publishing::create`
  takes the state alone and answers `Self`, not `Result<Self, CapacityRefusal>`.
- **Breaking, in behaviour:** `Frame::Lagged` is no longer produced by a
  `Publisher`; a stream is `Opened(state)`, then `Changed(change)` for each
  mailbox entry. A subscriber that handles `Lagged` keeps the arm harmlessly.
- **Breaking, in Rust:** the implementations of `Subscribable` and `Publishing`
  require `Change: Superseding + Clone + Send + Sync + 'static`.
- New: `Superseding`, in the Library, with
  `supersedes<N: Borrow<Self>>(&self, other: N) -> bool`: whether this change is
  the same output about the same thing as that one, so it takes its place.
  Each Nexus writes it for its change, e.g. a `Changed` of session A
  supersedes a `Changed` of session A, and not a `Failed` of session A.

To upgrade: repin nexus 0.19.0 and nexus-serving 0.13.1 together; write
`impl Superseding for` each change; call `Publisher::create(state)` without a
capacity and delete every `resize`, `Capacity` and `CapacityRefusal`.

## nexus 0.18.0, nexus-exchange and nexus-querying 0.12.0, nexus-serving 0.13.0 — on Signal 18.0.0, translator 0.14.0 and Ethos Zero 52.0.1

Every crate takes signal 18.0.0 (1ba7c85); nexus-exchange and nexus-serving
take translator 0.14.0 (6c878ba) as `shared-translator`; nexus builds against
and the flake's `generated` checks run Ethos Zero 52.0.1 (ffd49c2). The four
committed generated files are regenerated at it.

- **Breaking, in Rust:** `nexus::DIGEST`, `nexus_exchange::DIGEST`,
  `nexus_querying::DIGEST` and `nexus_serving::DIGEST` are removed, the
  serving crate-root digest with them. Every generated type bears its own
  `::signal::Contracted`, read as `Contracted::CONTRACT_DIGEST`.
- **Breaking, in Rust:** the bounds that mean the greeting move from
  `Contracted` to `Greeting`: `QueryingConnection<Q, R>` takes `Q: Greeting`,
  and `PublicServing::Query` and `MetaAnswering::Query` are `Greeting + Send +
  'static`. A Query that greets writes `impl Greeting` beside its `impl
  Contracted`, with `GREETING` the digest it greeted with.
- New: `ConfigurationState<Configuration>` bears `Contracted` when its
  `Configuration` does: a fixed digest of its own, composed with
  `Configuration::CONTRACT_DIGEST`.

To upgrade: repin these crates together with signal 18.0.0, translator 0.14.0
at 6c878ba and Ethos Zero 52.0.1 at ffd49c2; replace every read of a `DIGEST`
with `Contracted::CONTRACT_DIGEST`; bound a query by `Greeting` where it
greets.

## nexus 0.17.0, nexus-exchange and nexus-querying 0.11.0, nexus-serving 0.12.0 — on signal 16.0.0

Every crate takes signal 16.0.0 (f8483cd), whose `DIGEST` is generated;
nexus-exchange and nexus-serving take translator 0.13.0 at ec49803 as
`shared-translator`, which is on the same signal. Nothing else changes: no
source, no generated file. Signal's major moves, so a graph that holds these
crates holds signal 16.0.0.

Each `DIGEST` that composes `signal::DIGEST`, directly or through
`shared_translator`, moves with it:

- `nexus_exchange::DIGEST`: -4333875095925934928 to -3286297581664197024;
- `nexus_querying::DIGEST`: -1236851422125182231 to 50094721665910093;
- `nexus_serving::DIGEST`: 2168083207305049674 to -216043409158101539.

`nexus::DIGEST` imports nothing and keeps 5226117158430910724. No greeting
changes: these are Libraries, and no contract greets with them yet.

To upgrade: repin these crates together with signal 16.0.0 and translator
0.13.0 at ec49803, the revision nexus-exchange and nexus-serving name.

## nexus 0.16.0, nexus-exchange and nexus-querying 0.10.0, nexus-serving 0.11.0 — each namespace exports its DIGEST

Every crate takes signal 15.0.0 (8f608d2). nexus, nexus-exchange and
nexus-serving take datom-codec 0.41.0 (f95ddde) under `datom`, and
nexus-exchange and nexus-serving take translator 0.12.0 (79043b0) as
`shared-translator`; nexus-querying takes neither. Each generated file is
regenerated with ethos-zero 41.0.0 (ab7a180). Each crate root exports
`pub const DIGEST: signal::ContractDigest`, so a contract that imports from
it composes its digest:

- `nexus::DIGEST`, the Library's digest, which every contract importing
  `:nexus:Unobserved` composes;
- `nexus_exchange::DIGEST` and `nexus_querying::DIGEST`, each crate's
  Library;
- `nexus_serving::DIGEST`. The root re-exports its own Library's types and
  the Nexus library's `Rejection` and `Unobserved`, so it composes the
  serving Library's digest, then `nexus::DIGEST`.

Every one of these is a Library, so no `Contracted` impl is generated and
no greeting changes until a contract regenerates against them. Ethos-zero
reports the `:crate:` imports of hand-written Rust as omissions and composes
no edge for them: `:crate:configuration`, `:crate:situation`,
`:crate:lane` and `:crate:patience`.

`Patience` moved from the nexus-querying root into a module of its own, and
`querying.ethos` imports it from `:crate:patience:`. Its path,
`nexus_querying::Patience`, is unchanged.

Breaking, in Rust: Signal's major moves, and under `datom` the codec
traits are 0.41.0's. To upgrade, repin these crates together with signal
15.0.0, datom-codec f95ddde, protos e1d7e966 and translator 0.12.0 at
79043b0, the revision nexus-exchange and nexus-serving name. A
hand-written `Contracted` impl writes
`const CONTRACT_DIGEST: ContractDigest = Handshake::of_source(ETHOS).contract_digest;`,
which greets as before.

## nexus-querying and nexus-exchange 0.9.1 — the querying side compares the digest the Nexus echoes

Before, any `Greeted` receipt settled a querying connection. Now a `Greeted`
carrying a digest other than the querying side's own is refused as
`ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(<the
Nexus's digest>))`, as a Nexus's own refusal is. The wire and the API are
unchanged.

To upgrade: nothing.

## nexus-serving 0.10.1 — restart at a socket left by a dead process

`OwnedListener::bind` now recovers a Unix stream socket left in the runtime
directory after SIGTERM, SIGKILL or a crash. On a bind collision it probes
the socket without blocking: connection refused identifies a stale socket;
a live listener, even with a full backlog, stays in place. A regular file or
symlink is not a stale socket. Normal shutdown still removes only the file
the listener bound.

To upgrade: nothing. No migration, no sidecar file and no manual socket
removal is needed, and the runtime directory needs nothing new.

## nexus 0.15.0, nexus-exchange and nexus-querying 0.9.0, nexus-serving 0.10.0 — the hand-written traits declared in Ethos

The last fourteen hand-written traits of the nexus crates are declared in
their crate's Library Ethos and generated by ethos-zero 36.0.0 (e6081fcc), as
every trait a Nexus uses is (vision:long-nexus:0). Ethos can say each of them
only with its signature changed, as below. Every trait keeps its path. The
crates take translator 0.11.0 (834a40c), whose `Preparable` and
`AdmissionAccess` are declared the same way.

- nexus-exchange (`ethos/exchange.ethos`): `MemoryPlacing`,
  `EndingFrameReading`, `IdleFrameReading`, `lane::Textual`,
  `lane::LaneReading` and `lane::IdleLaneReading`.
- nexus (`ethos/library.ethos`): `Relocated`, `Configurable`, `Identifying`,
  `Situated`, `Situating`, and the private `ReadsKernelIdentity`, which stays
  unexported.
- nexus-querying (`ethos/querying.ethos`): `Querying`.
- nexus-serving (`ethos/serving.ethos`): `BootstrapReading`.

What changed:

- A foreign input is a std conversion bound, so a caller passes what it
  passed before: `read_frame_or_end` takes `Into<FrameCapacity>`;
  `read_frame_after_idle` takes `Into<Duration>` and `Into<FrameCapacity>`;
  `read_lane_frame` takes `Into<usize>`; `read_lane_frame_after_idle` takes
  `Into<Duration>` and `Into<usize>`; `Querying::greeted` takes
  `Into<UnixStream>`, `Into<Patience>` and `Into<FrameCapacity>`;
  `Situating::situated` takes `Into<StoreIdentity>`; `Identifying::of` takes
  `AsRef<Path>`; `Relocated::admits` takes two `AsRef<str>`;
  `Identifying::is_same_file` takes `Borrow<Self>`; `Situated::bearing` takes
  `Borrow<StoreIdentity>`; `BootstrapReading::read_bootstrap` takes its
  `Read` by value (`&mut input` is still one).
- Ethos has no unit inside a `Result`, so each is a declared empty struct:
  `Configurable::ordinary_configure_if_unset` returns
  `Result<Applied, ConfigurationTransitionError>` (`nexus::Applied`), and
  `Querying::open` returns `Result<Opened, ExchangeError>`
  (`nexus_exchange::Opened`, re-exported as `nexus_querying::Opened`; it is
  declared in exchange, since querying has no datom feature).
- A borrowed yield is owned: `Textual::text` yields `String` (a `Frame`
  checks its text without copying it, privately); `Relocated::origin` and
  `destination`, `Identifying::path`, `Situated::boot_identity` and
  `host_identity` yield `String`; `Situated::store` yields `StoreIdentity`;
  `Situated::bound_socket_vector` yields `Vec<String>`.
- `Configurable<A: Clone>`: `desired_configuration` yields an owned `A`.
- `MemoryPlacing::memory_path` takes the component's `ComponentName` in place
  of a type parameter.
- `IdleLaneReading::read_lane_frame_after_idle` takes the stream as its first
  input (a static function with `Self`), not as `self`.
- usize and u64 yields keep their types, through `:core:primitive:[ … ]`.

To upgrade, in a Nexus:

- `place.memory_path::<X>()` becomes `place.memory_path(X::name())`.
- A Configurable caller takes `desired_configuration()` owned, and an
  `ordinary_configure_if_unset` whose `Ok(())` was matched or returned
  matches `Ok(Applied {})` or maps it.
- A `Querying::open` whose `Result<(), _>` was returned as is returns
  `open(query).map(|_| ())`, or writes `open(query)?;`.
- An integer literal passed where `Into<usize>` or `Into<FrameCapacity>` is
  taken is suffixed (`read_lane_frame(128usize)`), since a literal is not
  inferred through a bound.
- A stream read with `read_lane_frame_after_idle` is passed as its first
  argument: `UnixStream::read_lane_frame_after_idle(stream, progress, limit)`.

Every other call compiles as it was.

## nexus 0.14.0, nexus-exchange and nexus-querying 0.8.0, nexus-serving 0.9.0 — one codec for the whole train

The nexus crates take the datom-codec, protos and signal every crate of the
train takes: signal 13.0.0, datom-codec 0.40.0 (740e59ca), protos 0.37.0 (e1d7e966), and
translator 6b01be2 (translator 0.9.0). Before, they held
datom-codec 0.33.1 beside signal 12.0.0's 0.35.0, two traits in one datom
build. The graph now holds one of each.

- The generated files are regenerated with ethos-zero 36.0.0 (e6081fcc), the
  build dependency that proves `library.rs`; crate imports in the Ethos take
  the leading colon (`:shared_translator:[ … ]`, `:crate:lane:[ … ]`).
- The generation checks call the generator in its current form,
  `Generate.{ [ «file» ] «dir» }`.

To upgrade: take this signal, nexus and translator together, with the same
datom-codec and protos.

## nexus 0.13.1, nexus-exchange and nexus-querying 0.7.1, nexus-serving 0.8.1 — four traits declared in Ethos

Every trait a Nexus uses is declared in Ethos (vision:long-nexus:0). Four
hand-written traits are now declared in their crate's Library Ethos and
generated by ethos-zero: `Relocating` (nexus, `ethos/library.ethos`),
`PeerCalling` (nexus-exchange, `ethos/exchange.ethos`), `Remaining`
(nexus-querying, its first Ethos, `ethos/querying.ethos`) and
`TransportBounded` (nexus-serving, `ethos/serving.ethos`). Each keeps its
signature and its path: `nexus::Relocating`, `nexus_exchange::lane::PeerCalling`,
`nexus_querying::Remaining` and `nexus_serving::TransportBounded`. A generated
method names its inputs by position, so `Relocating::declared` takes origin,
then destination.

To upgrade: repin; nothing a Nexus writes changes.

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
