# Architecture

The `nexus` crate owns universal Nexus types and trait-borne behavior. Domain
nouns remain in each component's authored Signal and Sema contracts. The
serving every Nexus shares is in the workspace's other crates (see "Shared
serving" below); actor and runner mechanics remain each component's.

`ConfigurationState<Configuration>` is persisted by a component in the same
Sema boundary as its typed configuration. `Configurable<Configuration>` names
the permitted transitions. Ordinary Configure does not set the historical
meta marker; only a successful meta Configure does. Only a meta operation can
reverse that marker.

`desired_configuration` is the persisted configuration. The active process
uses the snapshot loaded at startup; settings that determine bound resources
take effect on restart. The stable Sema discovery path is an executable-owned
default and is never part of mutable configuration. This prevents a Configure
request from redirecting the next start to an empty database and losing the
component's existing domain state.

A Nexus keeps nobody out. At each start, before it binds, it makes its place's
runtime directory, with its parents if absent, and sets its mode to 0700
(`RUNTIME_DIRECTORY_MODE`), its user's alone; every socket of the Nexus is in
it, and who may reach them is the host's: its users, its kernel and that
mode. No socket refuses a caller. The public socket serves every connection
under `PeerAdmitting::peer(&caller)`, the caller being the connection's own
kernel credentials (SO_PEERCRED): each Nexus's body matches them to a peer it
keeps from meta, or serves the caller as its own user. The translator is not a
distinct peer, and no Caller is carried in a signal.

`Unobserved` and `Rejection` are how an emission ends when it ends in no
outcome: `Unsubmitted`, no translator took it whole; `Rejected`, the
translator refused it before the call, `Unadmitted` or `Undecodable`;
`Unanswered`, the connection ended before an outcome was read, and the call
may have been made. A Signal imports `nexus:[ Unobserved ]` and answers it as
one of its outputs.

`Situation`, `Situating` and `Situated` are the observed half of a Nexus's
own metadata. `ConfigurationState` says where a Nexus intends to listen;
`Situation` says where one actually listened and which store file it actually
opened, written once both sockets are bound and never read back as
configuration. A store is portable and its configuration is not, so a copy
opened elsewhere would bind socket paths belonging to the Nexus still running
where the original lives; `is_carried` is how the copy recognises itself.

A kind enters this crate on its second implementation, never on its first. What
a library may own is what every instance must do identically and getting wrong
would be a defect rather than a design choice; a trait with no capability and no
data-bearing implementor is a note, not a kind.

The documents for Nexus and Sema remain undesigned, so this crate defines no
document grammar.

## Subscription publishing

A Signal that answers with a stream (`Stream<State Change>` in its Ethos) is
answered from a `Publisher<State, Change>`. The Nexus keeps its state itself,
and `Subscribable::state` is borne by the Nexus that keeps it; the Publisher
holds only the mailboxes and rebuilds no state. The answering side tells the
state whole at `Subscribed`, as the Nexus keeps it, then each newest change.
The Publisher is generic over the state and change and its fields are its own,
so it is the one hand-written type of this concern; every trait it bears and
the `Reached` it speaks in are declared in `ethos/library.ethos` and
generated. `signal::Following`, declared in signal beside `Frame` and `Stream`,
is the subscriber's: it folds each `Changed` into its copy, and the answering
side uses it no more.

Each stream has a mailbox, written once here for every Nexus. A mailbox holds
the newest of each output about a thing: one `Changed` of a session, one
`Failed` of a session. What makes two outputs the same thing is the change's own
`Superseding::supersedes`, declared in the Ethos and written by each Nexus for
its change: it answers whether this change takes the place of that one. A
mailbox has no capacity: it is bounded by the things there are.

- `publish(change)` puts the change into every live mailbox: the entry it
  supersedes, if the mailbox holds one, is removed, and the change is pushed at
  the end; the stream is woken. It waits for no subscriber and yields
  `Reached`, the number of open streams it was put in. A stream whose
  subscriber has gone is dropped from the Publisher at this publish.
- `open(state)` registers a new mailbox. Its frames are `Opened(state)`, the
  state as the Nexus handed it, then `Changed(change)` for each entry of the
  mailbox, taken from the front: the order each newest arrived, as fast as the
  subscriber reads.
- The one owner of the state calls `open` and `publish` in its own order, under
  its own lock or on its one thread: it reads the state and opens in one step,
  it changes the state and publishes in one step. A change published after the
  state was read is then in the mailbox, and none before it.
- A slow subscriber misses what was between, never the newest; none is dropped
  for being slow, and none slows another or the Nexus. A wake-up is a `Notify`
  permit, so a change put in between a stream's look and its wait is not lost.
- When the Publisher is dropped each stream finishes after the entries its
  mailbox still holds; a subscription is one exchange, and the serving side
  ends it with the exchange's `Delivery::End`.

`Change` is `Clone` (a change goes once per subscriber) and `Send + Sync +
'static`, as the shared lock and the boxed stream require, and bears
`Superseding`; `State` is `Send + 'static`. Those bounds are on the
Publisher's implementation, not on the Ethos traits.

## Shared serving

The serving, the sockets and the text are written once, for every Nexus, and
each Nexus hand-writes only its own bodies. A dependency set that differs by
consumer is a crate of its own:

- `nexus-exchange` is what both sides of a socket share: the socket names a
  Nexus's `ComponentName` gives and its Memory file, `<name>.memory` in its
  place's state directory (`MemoryPlacing::memory_path`); its Matrix file, the
  one signal file `<name>-matrix.signal` in the same directory
  (`MatrixNaming::matrix_file`, `MatrixPlacing::matrix_path`), which the
  `MatrixKeeper` reads and writes through `signal::SignalFile`: a read refuses a
  file whose digest is not the Matrix type's own, handing the
  `SignalFileRefusal` back for the Nexus to report, and a write is whole,
  through the `.next` sibling renamed into place; what follows the name is
  written once, for every Nexus; the public socket of a peer in the same place,
  `<runtime of the Place>/<peer>.sock`, by the peer's name brought in from its
  contract (`PeerPlacing::peer_socket_path`), the one path to a peer; the
  bootstrap `Admission` a pair launcher
  hands both processes, two times, `FrameDeadline` and `RetryDelay`, in
  milliseconds, and the shared checked `UnixAdmission`, the blocking half of
  `signal`'s exchange layer, the translator's lane frames, whose text
  answers end with one `Ended` or `Failed` frame. Its `datom`
  feature is the one per-consumer feature: the translator's text side may
  build it, the Nexus process never does.
- `nexus-querying` is the querying end of a connection, `QueryingConnection`,
  which a translator or a test greets and opens its one exchange on, for
  every exchange is one connection, dialed by the side that begins it;
  `ExchangeFollowing` reads that exchange's answers until its end.
  The optional `asynchronous` feature enables `AsyncQueryingConnection`,
  which opens one exchange and reads its answers through an explicit end.
  `AsyncServingConnection` greets and serves one exchange on the same
  async framing from `nexus-exchange`, without a blocking answering task.
  Both use the Signal greeting and may borrow a stream, leaving accept-time
  authority and admission permits with its owner. The public and meta
  serving adapters use the same greeting before splitting the socket.
- `nexus-serving` is the daemon side. `MatrixStartup::bind_listeners` makes the
  runtime directory its user's alone and binds both the meta and public
  sockets at startup, without waiting for a Configure; neither refuses a
  caller. The public socket
  serves every connection under the authority the Nexus's `PeerAdmitting`
  gives the connection's own kernel credentials. `PublicConnection` serves
  each accepted public connection on the runtime, and `MetaConnection` each
  meta connection, the same serving: a frame once begun is read within the
  bootstrap admission's frame deadline and within Signal's own largest frame,
  `signal::MAXIMUM_SIGNAL_BYTES`, for every Nexus alike, with the greeting
  first, then the connection's one query, its exchange on a
  task of its own, its attempt on the blocking pool, answered once or with
  each frame of a `signal::Stream` as one `Delivery::Answer`; every
  exchange, a one-answer exchange after its answer and a subscription after
  its last frame, ends with `Delivery::End`, and the connection with it.
  Meanwhile the connection is read only to learn that the peer closed it,
  which abandons the exchange; a frame after the query ends it faulted. A
  meta Subscribe of the configuration is such a stream: it stays open,
  carrying each change the Nexus makes. The meta socket has one greeting
  and one wire contract: `MetaQuery` and `MetaResponse` carry the component
  input and output or the translator-only Listening and Acknowledged. The
  translator wraps the meta CLI's typed input; the wrapper itself is not
  read as text. The emission lane, holding the admission's frame deadline, sends one external
  effect to the translator as a Signal value and reads its outcome back, or
  how it went `Unobserved`: the frame deadline bounds only writing the request
  and reading a frame once begun, the Nexus waits for the answer's first byte
  with no time of its own (a call's time is inside its emission), and an
  answer that outgrows Signal's largest frame is `Unanswered`. A `Failed`
  frame on the emission lane carries the Signal of a `Rejection`.
  `Bootstrap` is the one frame a Nexus starts with, written by the pair
  launcher: its `Place` and its `Admission`. It has no ancillary descriptor
  or readiness mark. `Bootstrapped::read` reads the frame and retains a local
  duplicate of the input for the reply; the child closes fd 0 after decoding.
  The Nexus's initial Matrix is
  compiled before startup, outside the daemon. `Bootstrapped::read_matrix`
  uses the component name and the bootstrap place to restore it once
  through `MatrixKeeper`: discard the `.next` sibling before reading the
  final file, then check the digest, restore the value, and require nothing
  after it. The sibling is never read or promoted. Ordinary reads do not
  remove it. If a present archive is refused, the child reports why
  and ends, leaving the file as it was, without binding or replying. Startup
  policy for an absent archive is open; currently the reader returns
  `NotFound`. The reply duty reports if dropped without an attempt.
  A setting absent in a restored Matrix does not postpone binding; an
  input that needs it is answered by the Nexus's own output.
  `MatrixStartup::bind_listeners` returns the listeners, the restored
  Matrix and its keeper, and
  writes one `BootstrapReply::NexusListening` Signal frame on the bootstrap
  connection only after both binds succeed. If the public bind fails, the
  meta listener is dropped. A reply to a file or pipe is refused by the
  socket write itself, and its `ENOTSOCK` is reported without stopping startup.
  The translator replies with `TranslatorAcknowledged` after its two
  listeners bind and its Listening is acknowledged. The Admission and both
  replies are outside every Nexus's public and meta contracts. The reply's
  wire type is private to serving; the launcher restores only a
  `BootstrapMember` observation from a frame.

A Nexus implements `MetaAnswering`, `PublicServing`, `PeerAdmitting` and
`Named` with its own bodies. Whatever Ethos can declare
is declared in `crates/exchange/ethos/exchange.ethos` and
`crates/serving/ethos/serving.ethos`; what is hand-written is what Ethos
cannot name: sockets, locks and channels, futures, generic methods over
another contract's query, generic wire types such as `MetaQuery` and
`MetaResponse`, and a live `signal::Stream`.
