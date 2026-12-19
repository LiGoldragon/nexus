//! The subscription publisher: a mailbox for each stream that follows a state
//! its owner keeps.
//!
//! A Nexus that answers a subscription keeps its state itself, and it holds a
//! [`Publisher`] beside it. The Publisher keeps no state and folds none: it
//! holds only the mailboxes. Each change the Nexus makes it publishes, and
//! the Publisher puts it into the mailbox of every open stream. A stream
//! opens on the state the Nexus hands [`Publishing::open`], told whole as
//! `Opened`, then carries what its mailbox holds.
//!
//! The one owner of the state calls `open` and `publish` in its own order,
//! under its own lock or on its one thread: it reads the state and opens in
//! one step, and it changes the state and publishes in one step. A change
//! published after the state was read is then in the mailbox, and none
//! before it.
//!
//! A mailbox holds the newest of each output about a thing: a change that
//! [`Superseding::supersedes`] one the mailbox holds takes its place, at the
//! end. The changes are told in the order each newest arrived, as fast as the
//! subscriber reads. There is no queue and no capacity: a mailbox is bounded
//! by the things there are, so a slow subscriber misses what was between,
//! never the newest, and holds up neither the Nexus nor another subscriber.
//! A stream whose subscriber has gone is dropped from the Publisher at the
//! next publish. When the Publisher is dropped each stream finishes after the
//! changes its mailbox still holds; a subscription is one exchange, and its
//! end is the exchange's.
//!
//! The Publisher's fields are its own and it is generic over its state and
//! change, so it is written here by hand; every trait it bears, and the
//! [`Reached`] it speaks in, are declared in `ethos/library.ethos`.

use std::collections::VecDeque;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use futures_util::stream::{self, StreamExt};
use signal::Frame;
use tokio::sync::Notify;

use crate::generated::{Publishing, Reached, Superseding};

/// The mailbox of each open stream of a subscription to a state of type
/// `State`, whose changes are of type `Change`. It holds no state.
pub struct Publisher<State, Change> {
    /// A stream holds its mailbox; one whose stream has gone cannot be
    /// upgraded and is dropped at the next publish.
    mailboxes: Mutex<Vec<Weak<Mailbox<Change>>>>,
    state: PhantomData<fn() -> State>,
}

/// The newest of each output a subscriber has not yet read, and what wakes
/// its stream.
struct Mailbox<Change> {
    held: Mutex<Held<Change>>,
    /// Holds one permit when notified with no stream waiting, so a change put
    /// in between a stream's look and its wait is not lost.
    arrival: Notify,
}

struct Held<Change> {
    /// Oldest first: the order each newest arrived.
    entries: VecDeque<Change>,
    /// The Publisher is gone: nothing more will arrive.
    closed: bool,
}

impl<Change> Mailbox<Change> {
    fn empty() -> Self {
        Self {
            held: Mutex::new(Held {
                entries: VecDeque::new(),
                closed: false,
            }),
            arrival: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Held<Change>> {
        self.held
            .lock()
            .expect("a mailbox is poisoned only by a holder that panicked")
    }

    /// Wakes the stream, now or when it next waits.
    fn announce(&self) {
        self.arrival.notify_one();
    }

    /// Nothing more will arrive; the stream finishes after what is held.
    fn close(&self) {
        self.lock().closed = true;
        self.announce();
    }
}

impl<Change: Superseding> Mailbox<Change> {
    /// Takes the change in at the end, in the place of the entry it
    /// supersedes if the mailbox holds one.
    fn put(&self, change: Change) {
        {
            let mut held = self.lock();
            held.entries.retain(|entry| !change.supersedes(entry));
            held.entries.push_back(change);
        }
        self.announce();
    }
}

/// Where a stream stands: the mailbox it reads.
struct Cursor<Change> {
    mailbox: Arc<Mailbox<Change>>,
}

impl<Change> Cursor<Change> {
    /// The next entry taken from the front of the mailbox and the cursor
    /// after it, or `None` when the Publisher is gone and the mailbox is
    /// empty.
    async fn advance<State>(self) -> Option<(Frame<State, Change>, Self)> {
        loop {
            let (taken, finished) = {
                let mut held = self.mailbox.lock();
                let taken = held.entries.pop_front();
                let finished = taken.is_none() && held.closed;
                (taken, finished)
            };
            match (taken, finished) {
                (Some(change), _) => return Some((Frame::Changed(change), self)),
                // The serving side ends the exchange, Completed.
                (None, true) => return None,
                (None, false) => self.mailbox.arrival.notified().await,
            }
        }
    }
}

impl<State, Change> Publisher<State, Change> {
    /// The mailboxes, locked against publishing and opening until the guard
    /// is dropped.
    fn hold(&self) -> MutexGuard<'_, Vec<Weak<Mailbox<Change>>>> {
        self.mailboxes
            .lock()
            .expect("a publisher's mailboxes are poisoned only by a holder that panicked")
    }
}

impl<State, Change> Default for Publisher<State, Change> {
    /// A publisher with no stream open.
    fn default() -> Self {
        Self {
            mailboxes: Mutex::new(Vec::new()),
            state: PhantomData,
        }
    }
}

impl<State, Change> Drop for Publisher<State, Change> {
    /// Each stream finishes after the entries its mailbox still holds.
    fn drop(&mut self) {
        let mailboxes = self
            .mailboxes
            .get_mut()
            .expect("a publisher's mailboxes are poisoned only by a holder that panicked");
        for mailbox in mailboxes.iter().filter_map(Weak::upgrade) {
            mailbox.close();
        }
    }
}

impl<State, Change> Publishing for Publisher<State, Change>
where
    State: Send + 'static,
    Change: Superseding + Clone + Send + Sync + 'static,
{
    type State = State;
    type Change = Change;

    /// Puts the change into every live mailbox, wakes each stream and drops
    /// each whose subscriber has gone. It waits for no subscriber.
    fn publish(&self, change: Change) -> Reached {
        let mut reached = 0_i64;
        self.hold().retain(|mailbox| {
            let Some(mailbox) = mailbox.upgrade() else {
                return false;
            };
            mailbox.put(change.clone());
            reached += 1;
            true
        });
        Reached(reached)
    }

    /// A stream that opens on `state`, as the owner keeps it, and then
    /// carries each change published after this call.
    fn open(&self, state: State) -> signal::Stream<State, Change> {
        let mailbox = Arc::new(Mailbox::empty());
        self.hold().push(Arc::downgrade(&mailbox));
        let following = stream::unfold(Cursor { mailbox }, Cursor::advance::<State>);
        let frames: Pin<Box<dyn stream::Stream<Item = Frame<State, Change>> + Send>> =
            Box::pin(stream::iter([Frame::Opened(state)]).chain(following));
        signal::Stream::from(frames)
    }
}
