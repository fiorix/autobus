//! What was handed to the store and has not come back yet.
//!
//! When a cluster stops, all epochs of a node can wait for the disk at the
//! same time, and for each of them others ask. So nobody can go through all
//! that waits for the sake of one: whatever has to be found without its ticket
//! is listed beside it.

use std::collections::{BTreeMap, HashSet};
use std::ops::Deref;

use autobus_core::id::EpochKey;
use autobus_core::peer::Origin;
use autobus_core::store::Ticket;

use crate::Pending;
use crate::range::Work;

#[derive(Debug, Default)]
pub(crate) struct Waiting {
    // All but the ranges.
    others: BTreeMap<Ticket, Counted<Pending>>,
    // Who waits for the end of which epoch, for each fence and each seal among
    // them. They come and go together: one that stayed behind would leave a
    // coordinator without an answer for good.
    ends: HashSet<(EpochKey, Origin)>,
    // Only so many are let in.
    ranges: BTreeMap<Ticket, Counted<Work>>,
}

impl Waiting {
    pub fn insert(&mut self, ticket: Ticket, pending: Pending) {
        self.ends.extend(pending.end());
        if let Pending::Range(work) = pending {
            self.ranges.insert(ticket, Counted(work));
        } else {
            self.others.insert(ticket, Counted(pending));
        }
    }

    pub fn remove(&mut self, ticket: Ticket) -> Option<Pending> {
        if let Some(Counted(work)) = self.ranges.remove(&ticket) {
            return Some(Pending::Range(work));
        }
        let Counted(pending) = self.others.remove(&ticket)?;
        if let Some(end) = pending.end() {
            self.ends.remove(&end);
        }
        Some(pending)
    }

    /// Whether the end of an epoch is on its way to the one who asks for it.
    pub fn is_ending(&self, key: EpochKey, origin: Origin) -> bool {
        self.ends.contains(&(key, origin))
    }

    pub fn ranges(&self) -> impl ExactSizeIterator<Item = &Work> {
        self.ranges.values().map(Deref::deref)
    }

    /// Nothing comes back any more. Leaves the ranges to be answered.
    pub fn give_up(&mut self) -> impl Iterator<Item = Work> + use<> {
        let ranges = std::mem::take(self).ranges;
        ranges.into_values().map(|Counted(work)| work)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.others.len() + self.ranges.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0 && self.ends.is_empty()
    }
}

/// One that waits. In tests, every look at one counts.
#[derive(Debug)]
struct Counted<T>(T);

impl<T> Deref for Counted<T> {
    type Target = T;

    fn deref(&self) -> &T {
        #[cfg(test)]
        LOOKS.with(|looks| looks.set(looks.get() + 1));
        &self.0
    }
}

#[cfg(test)]
thread_local! {
    static LOOKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How often this thread has looked at one that waits, since the last call.
#[cfg(test)]
pub(crate) fn looks() -> usize {
    LOOKS.take()
}
