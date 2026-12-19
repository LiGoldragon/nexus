//! The subscription publisher: one current state, and a mailbox for each
//! stream that follows it.
//!
//! A Nexus that answers a subscription holds its state in a [`Publisher`] and
//! reads it from there; it keeps no second copy. Each change it makes is
//! published: folded into the state with [`Following::after`], the fold
//! [`signal`] declares for every subscription state, and put into the mailbox
//! of every open stream. A stream opens on the state as it stands, then
//! carries what its mailbox holds.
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
//! [`Reached`] it speaks in, are declared in `ethos/library.ethos`. The bound
//! `State: Following` asserts that the state a [`signal::Stream`] carries
//! bears signal's [`Following`].

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use futures_util::stream::{self, StreamExt};
use signal::{Following, Frame};
use tokio::sync::Notify;

use crate::generated::{Publishing, Reached, Subscribable, Superseding};

/// The one current published state of a subscription, and the mailbox of
/// each open stream.
pub struct Publisher<State, Change> {
    published: Mutex<Published<State, Change>>,
}

/// What publishing and opening take at once, under one lock: the state, and
/// the mailboxes of the streams open when it was last published to.
struct Published<State, Change> {
    /// Empty only while a change is being folded in.
    state: Option<State>,
    /// A stream holds its mailbox; one whose stream has gone cannot be
    /// upgraded and is dropped at the next publish.
    mailboxes: Vec<Weak<Mailbox<Change>>>,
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

/// The published state, locked against publishing until the guard is dropped.
fn hold<State, Change>(
    published: &Mutex<Published<State, Change>>,
) -> MutexGuard<'_, Published<State, Change>> {
    published
        .lock()
        .expect("a publisher's state is poisoned only by a fold that panicked")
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

impl<State: Clone, Change> Published<State, Change> {
    /// A copy of the state as it stands.
    fn standing(&self) -> State {
        self.state
            .clone()
            .expect("a publisher's state is taken only while a change is folded in")
    }
}

impl<State, Change> Drop for Publisher<State, Change> {
    /// Each stream finishes after the entries its mailbox still holds.
    fn drop(&mut self) {
        let published = self
            .published
            .get_mut()
            .expect("a publisher's state is poisoned only by a fold that panicked");
        for mailbox in published.mailboxes.iter().filter_map(Weak::upgrade) {
            mailbox.close();
        }
    }
}

impl<State, Change> Subscribable for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + Sync + 'static,
    Change: Superseding + Clone + Send + Sync + 'static,
{
    type State = State;
    type Change = Change;

    fn state(&self) -> State {
        hold(&self.published).standing()
    }
}

impl<State, Change> Publishing for Publisher<State, Change>
where
    State: Following<Change = Change> + Clone + Send + Sync + 'static,
    Change: Superseding + Clone + Send + Sync + 'static,
{
    type State = State;
    type Change = Change;

    /// A publisher of `state`, with no stream open.
    fn create(state: State) -> Self {
        Self {
            published: Mutex::new(Published {
                state: Some(state),
                mailboxes: Vec::new(),
            }),
        }
    }

    /// Folds the change into the state and puts it into every live mailbox,
    /// under the one lock a stream opens under, so a stream is handed exactly
    /// the changes after the state it opened on; it wakes each stream and
    /// drops each whose subscriber has gone. It waits for no subscriber.
    fn publish(&self, change: Change) -> Reached {
        let mut published = hold(&self.published);
        let state = published
            .state
            .take()
            .expect("a publisher's state is taken only while a change is folded in");
        published.state = Some(State::after(state, change.clone()));
        let mut reached = 0_i64;
        published.mailboxes.retain(|mailbox| {
            let Some(mailbox) = mailbox.upgrade() else {
                return false;
            };
            mailbox.put(change.clone());
            reached += 1;
            true
        });
        Reached(reached)
    }

    fn open(&self) -> signal::Stream<State, Change> {
        // The mailbox is registered and the state read under the lock publish
        // keeps under, so the stream follows from exactly that state.
        let (cursor, state) = {
            let mut published = hold(&self.published);
            let mailbox = Arc::new(Mailbox::empty());
            published.mailboxes.push(Arc::downgrade(&mailbox));
            (Cursor { mailbox }, published.standing())
        };
        let following = stream::unfold(cursor, Cursor::advance::<State>);
        let frames: Pin<Box<dyn stream::Stream<Item = Frame<State, Change>> + Send>> =
            Box::pin(stream::iter([Frame::Opened(state)]).chain(following));
        signal::Stream::from(frames)
    }
}
