//! Actor-confined, bounded subscription history.
//!
//! Streams retain a position and a level-triggered wake receiver only. They
//! never retain the standing state: their actor pulls batches from this owner.

use std::collections::VecDeque;

use tokio::sync::watch;

pub(crate) struct History<State, Change> {
    position: u64,
    state: State,
    kept: VecDeque<(u64, Change)>,
    capacity: usize,
    wake: watch::Sender<()>,
}

pub(crate) struct Registration<State> {
    pub(crate) position: u64,
    pub(crate) opened: State,
    pub(crate) wake: watch::Receiver<()>,
}

pub(crate) enum Pulled<State, Change> {
    Changes { through: u64, changes: Vec<Change> },
    Lagged { position: u64, state: State },
    Current,
}

impl<State, Change> History<State, Change> {
    pub(crate) fn new(state: State, capacity: usize) -> Self {
        let (wake, _) = watch::channel(());
        Self {
            position: 0,
            state,
            kept: VecDeque::new(),
            capacity,
            wake,
        }
    }

    pub(crate) fn register(&self) -> Registration<State>
    where
        State: Clone,
    {
        Registration {
            position: self.position,
            opened: self.state.clone(),
            wake: self.wake.subscribe(),
        }
    }

    pub(crate) fn publish(&mut self, state: State, change: Change) {
        self.position += 1;
        self.state = state;
        if self.kept.len() == self.capacity {
            self.kept.pop_front();
        }
        self.kept.push_back((self.position, change));
        self.wake.send_replace(());
    }

    pub(crate) fn resize(&mut self, capacity: usize) {
        self.capacity = capacity;
        while self.kept.len() > capacity {
            self.kept.pop_front();
        }
        self.wake.send_replace(());
    }

    /// Delivers at most `limit` retained changes after `position`, or a fresh
    /// standing state when that position has fallen outside the retained run.
    pub(crate) fn pull_after(&self, position: u64, limit: usize) -> Pulled<State, Change>
    where
        State: Clone,
        Change: Clone,
    {
        if position == self.position {
            return Pulled::Current;
        }
        let Some((oldest, _)) = self.kept.front() else {
            return Pulled::Lagged {
                position: self.position,
                state: self.state.clone(),
            };
        };
        if position.saturating_add(1) < *oldest {
            return Pulled::Lagged {
                position: self.position,
                state: self.state.clone(),
            };
        }
        let start = usize::try_from(position + 1 - oldest).expect("retained position");
        let changes: Vec<_> = self
            .kept
            .iter()
            .skip(start)
            .take(limit)
            .map(|(_, change)| change.clone())
            .collect();
        let through = position + u64::try_from(changes.len()).expect("batch length");
        Pulled::Changes { through, changes }
    }
}

#[cfg(test)]
mod tests {
    use super::{History, Pulled};

    #[test]
    fn bounded_pull_reaches_every_retained_change_in_batches() {
        let mut history = History::new(0, 3);
        for change in 1..=3 {
            history.publish(change, change);
        }
        assert!(
            matches!(history.pull_after(0, 2), Pulled::Changes { through: 2, changes } if changes == [1, 2])
        );
        assert!(
            matches!(history.pull_after(2, 2), Pulled::Changes { through: 3, changes } if changes == [3])
        );
    }

    #[test]
    fn overflow_and_resize_repair_with_the_authoritative_state() {
        let mut history = History::new(0, 3);
        for change in 1..=4 {
            history.publish(change, change);
        }
        assert!(matches!(
            history.pull_after(0, 3),
            Pulled::Lagged {
                position: 4,
                state: 4
            }
        ));
        history.resize(1);
        assert!(matches!(
            history.pull_after(2, 3),
            Pulled::Lagged {
                position: 4,
                state: 4
            }
        ));
    }
}
