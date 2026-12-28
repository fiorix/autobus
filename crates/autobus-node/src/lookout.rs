//! When whoever runs a node is told that its store lacks records.
//!
//! A bad disk can lose block after block, and a word on each would bury the
//! first. So it is told how much is missed by then, once a minute at the most,
//! and only if something is missed that was not before. Once nothing is missed
//! any more, that is told too.
//!
//! A copy can take less than that minute. What was missed in between is told
//! as well, or nobody would hear of a disk that goes on losing records.

use std::collections::BTreeSet;
use std::time::Duration;

use autobus_core::id::EpochKey;
use autobus_core::registry::Command;
use autobus_core::time::MonoTime;

/// How long nobody hears anything new once something was told.
const LOOK_AGAIN: Duration = Duration::from_secs(60);

/// What the store of a node lacks of the records that it had.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Lacks {
    /// Of how many epochs it lacks something, or did since the last word.
    pub epochs: usize,
    /// One of them that it did not lack anything of before.
    pub one: EpochKey,
}

/// What to look at.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Scope {
    /// Every epoch that there is.
    All,
    /// Those that lacked something the last time. There can be very many
    /// epochs, and whatever joins these is noticed at once.
    Known(BTreeSet<EpochKey>),
}

#[derive(Debug)]
pub(crate) struct Lookout {
    // What the last look found.
    known: BTreeSet<EpochKey>,
    // What else lacked something since then, if only for a moment.
    noticed: BTreeSet<EpochKey>,
    // Something may be missing that nobody has noticed.
    is_unsure: bool,
    // No look before that.
    from: MonoTime,
}

impl Lookout {
    /// For a node that starts. Nobody has noticed yet what its store found by
    /// then.
    pub fn new(now: MonoTime) -> Self {
        Self {
            known: BTreeSet::new(),
            noticed: BTreeSet::new(),
            is_unsure: true,
            from: now,
        }
    }

    /// The store lacks something of `key` that somebody may ask for.
    pub fn on_lacking(&mut self, key: EpochKey) {
        if !self.known.contains(&key) {
            self.noticed.insert(key);
        }
    }

    /// Takes what the node is about to say of its copies. The registry can
    /// have more on record for it than its store ever knew of, and no event of
    /// the store tells that. `is_lacking` answers as for
    /// [`on_lacking`](Self::on_lacking).
    pub fn on_compared(&mut self, said: &Command, is_lacking: impl Fn(EpochKey) -> bool) {
        let Command::Compared { epochs, whole, .. } = said else {
            return;
        };
        // It says nothing of what was on record before the process started.
        self.is_unsure |= whole.is_some();
        for key in epochs.iter().map(|word| word.key) {
            if is_lacking(key) {
                self.on_lacking(key);
            }
        }
    }

    /// When to look at what the store lacks, if at all.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        let is_well = self.known.is_empty() && self.noticed.is_empty();
        (self.is_unsure || !is_well).then_some(self.from)
    }

    /// What to look at then.
    pub fn scope(&self) -> Scope {
        if self.is_unsure {
            Scope::All
        } else {
            Scope::Known(self.known.clone())
        }
    }

    /// Takes the epochs of [`scope`](Self::scope) that lack something at `now`.
    /// Returns what is to be told of that, if anything is: `None` in it says
    /// that nothing is missed.
    pub fn on_look(&mut self, now: MonoTime, found: BTreeSet<EpochKey>) -> Option<Option<Lacks>> {
        let mut found = found;
        found.append(&mut self.noticed);
        let epochs = found.len();
        let one = found.difference(&self.known).next().copied();
        let told = match one {
            Some(one) => Some(Some(Lacks { epochs, one })),
            None => (found.is_empty() && !self.known.is_empty()).then_some(None),
        };
        if told.is_some() || !found.is_empty() {
            self.from = now + LOOK_AGAIN;
        }
        self.known = found;
        self.is_unsure = false;
        told
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, Incarnation, NodeId, ShardId, Slot};

    use super::*;

    fn key(shard: u32) -> EpochKey {
        EpochKey {
            generation: GenerationId([1; 16]),
            shard: ShardId(shard),
            epoch: Epoch::FIRST,
        }
    }

    fn keys(shards: &[u32]) -> BTreeSet<EpochKey> {
        shards.iter().copied().map(key).collect()
    }

    fn at(seconds: u64) -> MonoTime {
        MonoTime::ZERO + Duration::from_secs(seconds)
    }

    fn lacks(epochs: usize, shard: u32) -> Option<Option<Lacks>> {
        let one = key(shard);
        Some(Some(Lacks { epochs, one }))
    }

    // A node that has started, and found nothing wrong.
    fn lookout() -> Lookout {
        let mut lookout = Lookout::new(at(0));
        assert_eq!(lookout.scope(), Scope::All);
        assert_eq!(lookout.on_look(at(0), keys(&[])), None);
        lookout
    }

    #[test]
    fn a_store_that_lacks_nothing_is_looked_at_once() {
        let mut lookout = Lookout::new(at(5));
        assert_eq!(lookout.next_deadline(), Some(at(5)));
        assert_eq!(lookout.on_look(at(5), keys(&[])), None);
        assert_eq!(lookout.next_deadline(), None);
    }

    #[test]
    fn what_was_not_missed_before_is_told_after_a_minute_and_the_end_as_well() {
        let mut lookout = lookout();
        // What is noticed, what still lacks something by the next look, and
        // what is told then.
        let looks: [(&[u32], &[u32], _); 8] = [
            (&[1, 2], &[], lacks(2, 1)),
            (&[], &[1, 2], None),
            (&[2, 3, 4, 5], &[1, 2], lacks(5, 3)),
            // Some are whole again, which is no news before all are.
            (&[], &[1, 2, 3], None),
            // As many as before, but not the same ones.
            (&[4], &[2, 3], lacks(3, 4)),
            (&[7], &[], lacks(1, 7)),
            // It was whole for a moment, which nobody was told.
            (&[7], &[], Some(None)),
            (&[7], &[], lacks(1, 7)),
        ];
        let mut now = at(60);
        for (noticed, left, told) in looks {
            for key in keys(noticed) {
                lookout.on_lacking(key);
            }
            assert_eq!(lookout.next_deadline().map(|at| at.max(now)), Some(now));
            let Scope::Known(known) = lookout.scope() else {
                panic!("not all of them");
            };
            assert!(keys(left).is_subset(&known), "{left:?}");
            let heard = lookout.on_look(now, keys(left));
            assert_eq!(heard, told, "{noticed:?}, {left:?}");
            now = now + LOOK_AGAIN;
        }
        assert_eq!(lookout.next_deadline(), Some(now));
        assert_eq!(lookout.on_look(now, keys(&[])), Some(None));
        assert_eq!(lookout.next_deadline(), None);
        lookout.on_lacking(key(1));
        assert_eq!(lookout.next_deadline(), Some(now + LOOK_AGAIN));
    }

    #[test]
    fn what_the_node_says_of_its_copies_is_noticed_if_it_lacks_them() {
        let said = |shards: &[u32], whole| Command::Compared {
            holder: Incarnation {
                generation: GenerationId([1; 16]),
                node: NodeId(1),
                boot_slot: Slot(1),
            },
            epochs: Vec::from_iter(keys(shards).into_iter().map(|key| {
                autobus_core::registry::Lacks {
                    key,
                    ranges: Vec::new(),
                    seen: Slot(0),
                }
            })),
            whole,
        };
        let mut lookout = lookout();
        lookout.on_compared(&said(&[1, 2], None), |_| false);
        assert_eq!(lookout.next_deadline(), None);
        lookout.on_compared(&said(&[1, 2], None), |found| found == key(2));
        assert_eq!(lookout.scope(), Scope::Known(keys(&[])));
        assert_eq!(lookout.on_look(at(1), keys(&[])), lacks(1, 2));
        // It has said everything now, but not what an earlier process said.
        lookout.on_compared(&said(&[], Some(Slot(5))), |_| false);
        assert_eq!(lookout.scope(), Scope::All);
    }
}
