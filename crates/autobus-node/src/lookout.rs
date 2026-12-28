//! When whoever runs a node is told that its store lacks records.
//!
//! A bad disk can lose block after block, and a word on each would bury the
//! first. So it is told how much is missed by then, once a minute at the most,
//! and only if something is missed that was not before. Once nothing is missed
//! any more, that is told too.

use std::collections::BTreeSet;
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
    pub epochs: usize,
    /// One of them that it did not lack anything of before.
    pub one: EpochKey,
}

#[derive(Debug)]
pub(crate) struct Lookout {
    // What the last look found.
    known: BTreeSet<EpochKey>,
    // Something changed since the last look, or there was none yet.
    is_news: bool,
    // No look before that.
    from: MonoTime,
}

impl Lookout {
    /// For a node that starts. What its store found by then is news.
    pub fn new(now: MonoTime) -> Self {
        Self {
            known: BTreeSet::new(),
            is_news: true,
            from: now,
        }
    }

    /// The store may lack something else than before.
    pub fn on_news(&mut self) {
        self.is_news = true;
    }

    /// When to look at all that the store lacks, if at all.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        (self.is_news || !self.known.is_empty()).then_some(self.from)
    }

    /// Takes the epochs that lack something at `now`. Returns what is to be
    /// told of that, if anything is: `None` in it says that nothing is missed.
    pub fn on_look(&mut self, now: MonoTime, found: BTreeSet<EpochKey>) -> Option<Option<Lacks>> {
        let epochs = found.len();
        let one = found.difference(&self.known).next().copied();
        let told = match one {
            Some(one) => Some(Some(Lacks { epochs, one })),
            None => (found.is_empty() && !self.known.is_empty()).then_some(None),
        };
        let is_quiet = found.is_empty() && told.is_none();
        self.from = now + if is_quiet { REST } else { LOOK_AGAIN };
        self.known = found;
        self.is_news = false;
        told
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, ShardId};

    use super::*;

    fn key(shard: u32) -> EpochKey {
        EpochKey {
            generation: GenerationId([1; 16]),
            shard: ShardId(shard),
            epoch: Epoch::FIRST,
        }
    }

    fn at(seconds: u64) -> MonoTime {
        MonoTime::ZERO + Duration::from_secs(seconds)
    }

    #[test]
    fn a_store_that_lacks_nothing_is_looked_at_once() {
        let mut lookout = Lookout::new(at(5));
        assert_eq!(lookout.next_deadline(), Some(at(5)));
        assert_eq!(lookout.on_look(at(5), BTreeSet::new()), None);
        assert_eq!(lookout.next_deadline(), None);
    }

    #[test]
    fn what_was_not_missed_before_is_told_after_a_minute_and_the_end_as_well() {
        let mut lookout = Lookout::new(at(0));
        assert_eq!(lookout.on_look(at(0), BTreeSet::new()), None);
        lookout.on_news();
        // Nothing was told so far, so this does not wait.
        assert_eq!(lookout.next_deadline(), Some(at(1)));
        let lacks = |epochs, shard| {
            Some(Some(Lacks {
                epochs,
                one: key(shard),
            }))
        };
        let looks: [(&[u32], _); 7] = [
            (&[1, 2], lacks(2, 1)),
            (&[1, 2], None),
            (&[1, 2, 3, 4, 5], lacks(5, 3)),
            // Some are whole again, which is no news before all are.
            (&[1, 2, 3], None),
            // As many as before, but not the same ones.
            (&[2, 3, 4], lacks(3, 4)),
            (&[7], lacks(1, 7)),
            (&[], Some(None)),
        ];
        let mut now = at(60);
        for (shards, told) in looks {
            let found = shards.iter().copied().map(key).collect();
            assert_eq!(lookout.on_look(now, found), told, "{shards:?}");
            now = now + Duration::from_secs(60);
            let again = (!shards.is_empty()).then_some(now);
            assert_eq!(lookout.next_deadline(), again, "{shards:?}");
        }
        lookout.on_news();
        assert_eq!(lookout.next_deadline(), Some(now));
    }
}
