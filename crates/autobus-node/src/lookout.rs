//! When whoever runs a node is told that its store lacks records.
//!
//! A bad disk can lose block after block, and a word on each would bury the
//! first. So it is told how much is missed by then, once a minute at the most,
//! and only if that is more than was known. Once nothing is missed any more,
//! that is told too.

use std::time::Duration;

use autobus_core::id::EpochKey;
use autobus_core::time::MonoTime;

/// How long nobody hears anything new once something was told.
const LOOK_AGAIN: Duration = Duration::from_secs(60);

/// How long to the next look after one that found nothing to tell. It goes
/// through every epoch, and a store can say something new all the time.
const REST: Duration = Duration::from_secs(1);

/// What the store of a node lacks of the records that it had.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Lacks {
    /// Of how many epochs it lacks something.
    pub epochs: u64,
    /// The first of them.
    pub first: EpochKey,
}

#[derive(Debug)]
pub(crate) struct Lookout {
    // How many epochs were told, or fewer if some are whole again.
    known: u64,
    // The store said something since the last look, or there was none yet.
    is_news: bool,
    // No look before that.
    from: MonoTime,
}

impl Lookout {
    /// For a node that starts. What its store found by then is news.
    pub fn new(now: MonoTime) -> Self {
        Self {
            known: 0,
            is_news: true,
            from: now,
        }
    }

    /// The store lacks something else than before.
    pub fn on_store(&mut self) {
        self.is_news = true;
    }

    /// When to look at all that the store lacks, if at all.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        (self.is_news || self.known > 0).then_some(self.from)
    }

    /// Takes what a look at `now` found. Returns it if it is to be told.
    pub fn on_look(&mut self, now: MonoTime, found: Option<Lacks>) -> Option<Option<Lacks>> {
        let epochs = found.map_or(0, |lacks| lacks.epochs);
        let is_told = epochs > self.known || (epochs == 0 && self.known > 0);
        self.known = epochs;
        self.is_news = false;
        let is_quiet = epochs == 0 && !is_told;
        self.from = now + if is_quiet { REST } else { LOOK_AGAIN };
        is_told.then_some(found)
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, ShardId};

    use super::*;

    fn lacks(epochs: u64) -> Option<Lacks> {
        let first = EpochKey {
            generation: GenerationId([1; 16]),
            shard: ShardId(3),
            epoch: Epoch::FIRST,
        };
        (epochs > 0).then_some(Lacks { epochs, first })
    }

    fn at(seconds: u64) -> MonoTime {
        MonoTime::ZERO + Duration::from_secs(seconds)
    }

    #[test]
    fn a_store_that_lacks_nothing_is_looked_at_once() {
        let mut lookout = Lookout::new(at(5));
        assert_eq!(lookout.next_deadline(), Some(at(5)));
        assert_eq!(lookout.on_look(at(5), None), None);
        assert_eq!(lookout.next_deadline(), None);
    }

    #[test]
    fn more_is_told_after_a_minute_and_the_end_as_well() {
        let mut lookout = Lookout::new(at(0));
        assert_eq!(lookout.on_look(at(0), None), None);
        lookout.on_store();
        // Nothing was told so far, so this does not wait.
        assert_eq!(lookout.next_deadline(), Some(at(1)));
        assert_eq!(lookout.on_look(at(60), lacks(2)), Some(lacks(2)));
        for (after, epochs, is_told) in [
            (120, 2, false),
            (180, 5, true),
            // Some are whole again, which is no news before all are.
            (240, 3, false),
            (300, 4, true),
            (360, 0, true),
        ] {
            assert_eq!(lookout.next_deadline(), Some(at(after)));
            let told = lookout.on_look(at(after), lacks(epochs));
            assert_eq!(told, is_told.then_some(lacks(epochs)), "{after}");
        }
        assert_eq!(lookout.next_deadline(), None);
        lookout.on_store();
        assert_eq!(lookout.next_deadline(), Some(at(420)));
    }
}
