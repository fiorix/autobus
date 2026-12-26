//! What this node lacks of what the registry has on record for it.
//!
//! A disk loses records without a word, and one that was set back to an old
//! copy lacks whatever was written since. So a node that has started holds
//! everything that is on record for it against what its store has found, and
//! tells the registry what is missing. It does that again whenever something
//! new is on record for it, and when the store finds more. Until it has told
//! everything once, its copies do not count as ones that are surely there.
//!
//! What it says of an epoch takes the place of what it said before, so it is
//! enough to say it whenever it is something else than what is on record.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{EpochKey, Incarnation, NodeId, ShardId, Slot};
use autobus_core::range::{OffsetRange, joined};
use autobus_core::registry::{Command, EpochView, Lacks, MAX_LACKS, RegistryView, ShardView};
use autobus_core::time::MonoTime;

/// How long to wait for more to say, counted from the last news and from the
/// first. After a start the sequencers say one after the other how far the
/// process before had got, and one proposal can answer them all.
const QUIET: Duration = Duration::from_secs(1);
const LONGEST: Duration = Duration::from_secs(5);

/// How long what was said may take to come on record before it is said again.
/// It does no harm there twice.
const SAY_AGAIN: Duration = Duration::from_secs(5);

/// The most epochs that go into one proposal. It stays well below what one
/// entry of the registry's log can carry.
const MAX_WORDS: usize = 1_024;

/// Answers what the store lacks of an epoch, see
/// [`LocalStore::lacks`](autobus_core::store::LocalStore::lacks).
pub(crate) type StoreLacks<'a> = &'a dyn Fn(EpochKey, &[OffsetRange]) -> Vec<OffsetRange>;

/// What this node has yet to tell of its copies.
pub(crate) struct Compare {
    boot: Incarnation,
    // Each shard as it was last compared. As long as it is the same there is
    // nothing new on record.
    seen: Vec<Arc<ShardView>>,
    // Shards of which something else is to be said than is on record.
    differs: BTreeSet<ShardId>,
    // Since when there is something to say, and when the last news came.
    since: Option<(MonoTime, MonoTime)>,
    // What was said last, and when to say it again if it is not on record.
    said: Option<Said>,
    // Whether the registry takes this node's word now.
    heard: bool,
}

struct Said {
    // The epochs, each with the word that was on record before.
    words: Vec<(EpochKey, Slot)>,
    whole: bool,
    again: MonoTime,
}

impl Compare {
    /// For the process `boot`.
    pub(crate) fn new(boot: Incarnation) -> Self {
        Self {
            boot,
            seen: Vec::new(),
            differs: BTreeSet::new(),
            since: None,
            said: None,
            heard: false,
        }
    }

    /// When to call [`on_timeout`](Self::on_timeout) at the latest.
    pub(crate) fn next_deadline(&self) -> Option<MonoTime> {
        let (first, last) = self.since.filter(|_| self.heard)?;
        let ready = (first + LONGEST).min(last + QUIET);
        let said = self.said.as_ref();
        Some(said.map_or(ready, |said| said.again.max(ready)))
    }

    /// Takes in a new state of the registry. Returns what to propose.
    pub(crate) fn on_view(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        store: StoreLacks<'_>,
    ) -> Option<Command> {
        let mut news = false;
        for (at, shard) in view.shards.iter().enumerate() {
            let seen = self.seen.get(at);
            if seen.is_none_or(|seen| !Arc::ptr_eq(seen, shard)) {
                self.look(shard, store);
                news = true;
            }
        }
        if news {
            self.seen.clone_from(&view.shards);
        }
        self.heard = view.active_generation() == Some(self.boot.generation)
            && !view.is_shut_out(self.boot)
            && view.incarnation(self.boot.node) == Some(self.boot);
        self.step(now, view, news, store)
    }

    /// The store has more to say of `key` than before, or less.
    pub(crate) fn on_store(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        key: EpochKey,
        store: StoreLacks<'_>,
    ) -> Option<Command> {
        let shard = view.shard(key.shard)?;
        self.look(shard, store);
        self.step(now, view, true, store)
    }

    /// Does what is due.
    pub(crate) fn on_timeout(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        store: StoreLacks<'_>,
    ) -> Option<Command> {
        self.step(now, view, false, store)
    }

    // Sees whether there is something to say of `shard`.
    fn look(&mut self, shard: &ShardView, store: StoreLacks<'_>) {
        let mut words = shard.epochs.iter();
        if words.any(|epoch| word(epoch, self.boot.node, store).is_some()) {
            self.differs.insert(shard.shard);
        } else {
            self.differs.remove(&shard.shard);
        }
    }

    fn step(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        news: bool,
        store: StoreLacks<'_>,
    ) -> Option<Command> {
        let me = self.boot.node;
        let is_compared = view.nodes.get(&me).is_some_and(|node| node.compared);
        if !self.heard || (is_compared && self.differs.is_empty()) {
            self.since = None;
            self.said = None;
            return None;
        }
        // An epoch has another word on record now, or it is gone. If that is
        // not what was said, it differs and is said again.
        let is_new = |(key, seen): &(EpochKey, Slot)| {
            let epoch = view.epoch(*key);
            epoch.is_none_or(|epoch| epoch.lacks_said(me) != *seen)
        };
        self.said = self.said.take().filter(|said| {
            let is_on_record = said.words.iter().all(is_new) && (is_compared || !said.whole);
            !is_on_record
        });
        let (first, last) = self.since.unwrap_or((now, now));
        self.since = Some((first, if news { now } else { last }));
        if self.next_deadline().is_some_and(|at| now < at) {
            return None;
        }
        let shards = self.differs.iter().filter_map(|shard| view.shard(*shard));
        let mut words = shards
            .flat_map(|shard| &shard.epochs)
            .filter_map(|epoch| word(epoch, me, store));
        let epochs: Vec<Lacks> = words.by_ref().take(MAX_WORDS).collect();
        let whole = !is_compared && words.next().is_none();
        self.since = Some((now, now));
        self.said = Some(Said {
            words: epochs.iter().map(|word| (word.key, word.seen)).collect(),
            whole,
            again: now + SAY_AGAIN,
        });
        Some(Command::Compared {
            holder: self.boot,
            epochs,
            whole: whole.then_some(view.applied),
        })
    }
}

// What there is to say of `epoch`, if it is something else than what is on
// record.
fn word(epoch: &EpochView, node: NodeId, store: StoreLacks<'_>) -> Option<Lacks> {
    let ranges = epoch.on_record(node);
    let seen = epoch.lacks_said(node);
    let concerns = epoch.replica(node).is_some() || !ranges.is_empty() || seen.0 > 0;
    if !concerns {
        return None;
    }
    // What the store names beside that is damaged as well, and would come on
    // record as good.
    let lacks = joined(epoch.kept(store(epoch.key, &ranges)), MAX_LACKS);
    (lacks != epoch.lacks(node)).then_some(Lacks {
        key: epoch.key,
        ranges: lacks,
        seen,
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use autobus_core::id::Offset;
    use autobus_core::range::{LossRange, intersect, union, without};
    use autobus_core::registry::{Lacking, NodeState, Phase};

    use super::*;
    use crate::holdings::tests::{at, boot, key, me, offset, range, recovered, view, with_node};

    // This node with a store that lacks what it is told to, and a registry
    // that takes what the node says.
    struct Rig {
        compare: Compare,
        view: RegistryView,
        now: u64,
        lacks: RefCell<BTreeMap<EpochKey, Vec<OffsetRange>>>,
        asked: RefCell<BTreeSet<EpochKey>>,
        said: Option<Command>,
    }

    impl Rig {
        fn new(view: RegistryView, lacks: &[(u32, OffsetRange)]) -> Self {
            let mut rig = Self {
                compare: Compare::new(me()),
                view: view.clone(),
                now: 0,
                lacks: RefCell::default(),
                asked: RefCell::default(),
                said: None,
            };
            for (epoch, range) in lacks {
                rig.lose(*epoch, *range);
            }
            rig.show(view);
            rig
        }

        fn lose(&mut self, epoch: u32, range: OffsetRange) {
            let mut lacks = self.lacks.borrow_mut();
            let lacks = lacks.entry(key(epoch)).or_default();
            lacks.push(range);
            *lacks = union(std::mem::take(lacks));
        }

        fn call(&mut self, call: impl FnOnce(&mut Self, StoreLacks<'_>) -> Option<Command>) {
            let lacks = self.lacks.take();
            let asked = self.asked.take();
            let asked = RefCell::new(asked);
            let store = |key: EpochKey, _: &[OffsetRange]| {
                asked.borrow_mut().insert(key);
                lacks.get(&key).cloned().unwrap_or_default()
            };
            let said = call(self, &store);
            assert!(self.said.is_none() || said.is_none(), "one at a time");
            self.said = self.said.take().or(said);
            self.lacks.replace(lacks);
            self.asked = asked;
            // Nothing stays due after it was done, or the host would never
            // rest.
            let due = self.compare.next_deadline();
            assert!(due.is_none_or(|due| due > at(self.now)), "{due:?}");
        }

        fn show(&mut self, view: RegistryView) {
            self.view = view;
            self.call(|rig, store| rig.compare.on_view(at(rig.now), &rig.view, store));
        }

        fn found(&mut self, epoch: u32) {
            self.call(|rig, store| {
                rig.compare
                    .on_store(at(rig.now), &rig.view, key(epoch), store)
            });
        }

        fn wait(&mut self, ms: u64) {
            self.now += ms;
            self.call(|rig, store| rig.compare.on_timeout(at(rig.now), &rig.view, store));
        }

        // What was said since the last look: the epochs, and the slot
        // through which the node has compared.
        fn said(&mut self) -> Option<(Vec<Lacks>, Option<Slot>)> {
            match self.said.take()? {
                Command::Compared {
                    holder,
                    epochs,
                    whole,
                } => {
                    assert_eq!(holder, me());
                    assert!(epochs.iter().all(Lacks::is_sound), "{epochs:?}");
                    Some((epochs, whole))
                }
                other => panic!("unexpected {other:?}"),
            }
        }

        // Puts what was said on record, as the registry does.
        fn apply(&mut self) -> Option<(Vec<Lacks>, Option<Slot>)> {
            let said = self.said();
            let (words, whole) = said.clone()?;
            let mut view = self.view.clone();
            view.applied = Slot(view.applied.0 + 1);
            let mut is_late = false;
            for word in words {
                let shard = Arc::make_mut(&mut view.shards[word.key.shard.0 as usize]);
                let mut epochs = shard.epochs.iter_mut();
                let epoch = epochs.find(|epoch| epoch.key == word.key).expect("known");
                if epoch.lacks_said(me().node) != word.seen {
                    is_late = true;
                    continue;
                }
                let epoch = Arc::make_mut(epoch);
                epoch.lacking.retain(|said| said.node != me().node);
                epoch.lacking.push(Lacking {
                    node: me().node,
                    ranges: word.ranges,
                    at: view.applied,
                });
            }
            let node = Arc::make_mut(&mut view.nodes).get_mut(&me().node);
            node.expect("this node").compared |= whole.is_some() && !is_late;
            self.show(view);
            said
        }

        fn change(&mut self, change: impl FnOnce(&mut RegistryView)) {
            let mut view = self.view.clone();
            view.applied = Slot(view.applied.0 + 1);
            change(&mut view);
            self.show(view);
        }

        fn change_epoch(&mut self, at: usize, change: impl FnOnce(&mut EpochView)) {
            self.change(|view| {
                let shard = Arc::make_mut(&mut view.shards[0]);
                change(Arc::make_mut(&mut shard.epochs[at]));
            });
        }
    }

    fn word(epoch: u32, ranges: &[OffsetRange], seen: u64) -> Lacks {
        Lacks {
            key: key(epoch),
            ranges: ranges.to_vec(),
            seen: Slot(seen),
        }
    }

    #[test]
    fn a_node_that_has_everything_says_so_once() {
        let mut rig = Rig::new(view(vec![recovered(1), recovered(2)]), &[]);
        assert_eq!(rig.said(), None);
        rig.wait(999);
        assert_eq!(rig.said(), None);
        rig.wait(1);
        assert_eq!(rig.apply(), Some((vec![], Some(Slot(40)))));
        assert_eq!(rig.compare.next_deadline(), None);
        assert_eq!(*rig.asked.borrow(), BTreeSet::from([key(1), key(2)]));
        rig.wait(60_000);
        assert_eq!(rig.said(), None);
    }

    #[test]
    fn what_a_store_lacks_is_said_until_it_is_on_record() {
        let mut rig = Rig::new(
            view(vec![recovered(1), recovered(2)]),
            &[(2, range(3, 4)), (2, range(9, 9))],
        );
        rig.wait(1_000);
        let whole = Some(Slot(40));
        let lacks = [range(3, 4), range(9, 9)];
        assert_eq!(rig.said(), Some((vec![word(2, &lacks, 0)], whole)));
        // It got lost on the way.
        rig.wait(4_999);
        assert_eq!(rig.said(), None);
        rig.wait(1);
        assert_eq!(rig.apply(), Some((vec![word(2, &lacks, 0)], whole)));
        assert_eq!(rig.compare.next_deadline(), None);

        // The store finds more, and then a copy is made of all of it.
        rig.lose(1, range(10, 10));
        rig.found(1);
        rig.wait(1_000);
        let more = [range(10, 10)];
        assert_eq!(rig.apply(), Some((vec![word(1, &more, 0)], None)));
        rig.lacks.borrow_mut().remove(&key(2));
        rig.found(2);
        rig.wait(1_000);
        assert_eq!(rig.apply(), Some((vec![word(2, &[], 41)], None)));
        assert_eq!(rig.compare.next_deadline(), None);
        // The same again is no news.
        rig.found(1);
        rig.found(2);
        assert_eq!(rig.compare.next_deadline(), None);
    }

    #[test]
    fn a_word_that_came_late_is_said_again() {
        let mut rig = Rig::new(view(vec![recovered(1)]), &[(1, range(3, 4))]);
        rig.wait(1_000);
        assert!(rig.said().is_some());
        // What the process before said arrives first.
        rig.change_epoch(0, |epoch| {
            epoch.lacking = vec![Lacking {
                node: me().node,
                ranges: vec![range(3, 3)],
                at: Slot(41),
            }];
        });
        rig.wait(1_000);
        assert_eq!(rig.said(), None, "the first can still count");
        rig.wait(4_000);
        let again = vec![word(1, &[range(3, 4)], 41)];
        assert_eq!(rig.apply(), Some((again, Some(Slot(41)))));
        assert_eq!(rig.compare.next_deadline(), None);
    }

    #[test]
    fn news_is_waited_for_but_not_for_ever() {
        let mut rig = Rig::new(view(vec![recovered(1)]), &[]);
        for _ in 0..6 {
            rig.wait(700);
            rig.change_epoch(0, |epoch| epoch.last_transition_ms += 1);
        }
        assert_eq!((rig.now, rig.said()), (4_200, None));
        rig.wait(799);
        assert_eq!(rig.said(), None);
        rig.wait(1);
        assert_eq!(rig.apply(), Some((vec![], Some(Slot(46)))));

        // More comes on record for the process before: that was not compared.
        rig.change(|view| {
            let node = Arc::make_mut(&mut view.nodes).get_mut(&me().node);
            node.expect("this node").compared = false;
        });
        rig.wait(1_000);
        assert_eq!(rig.apply(), Some((vec![], Some(Slot(48)))));
        assert_eq!(rig.compare.next_deadline(), None);
    }

    #[test]
    fn nobody_is_told_of_records_that_nobody_asks_for() {
        let end_at_ten = |epoch: &mut EpochView| {
            epoch.durable = vec![offset(20); 3];
            epoch.floor = offset(2);
            let decision = epoch.decision.as_mut().expect("an end");
            decision.losses = vec![LossRange::bounded(range(5, 6))];
        };
        let mut epoch = recovered(1);
        end_at_ten(&mut epoch);
        // Of the last epoch this node never had anything.
        let mut other = recovered(2);
        other.replicas[2] = boot(4, 4);
        let mut rig = Rig::new(view(vec![epoch, other]), &[(1, range(1, 30))]);
        rig.wait(1_000);
        let kept = [range(3, 4), range(7, 10)];
        let said = (vec![word(1, &kept, 0)], Some(Slot(40)));
        assert_eq!(rig.apply(), Some(said));
        assert_eq!(*rig.asked.borrow(), BTreeSet::from([key(1)]));

        // While the epoch is open, all that the store had counts.
        let mut open = recovered(1);
        (open.phase, open.decision) = (Phase::Open, None);
        open.durable = vec![Offset::ZERO; 3];
        open.locations.clear();
        let mut rig = Rig::new(view(vec![open]), &[(1, range(1, 30))]);
        rig.wait(1_000);
        let said = (vec![word(1, &[range(1, 30)], 0)], Some(Slot(40)));
        assert_eq!(rig.apply(), Some(said));
    }

    #[test]
    fn stretches_that_are_too_many_are_said_as_fewer() {
        let mut epoch = recovered(1);
        epoch.decision.as_mut().expect("an end").end = offset(100);
        let mut holes: Vec<OffsetRange> = (1..=9).map(|at| range(at * 10, at * 10)).collect();
        holes.push(range(32, 32));
        let holes: Vec<_> = holes.into_iter().map(|hole| (1, hole)).collect();
        let mut rig = Rig::new(view(vec![epoch]), &holes);
        rig.wait(1_000);
        let (words, _) = rig.apply().expect("a word");
        assert_eq!(words[0].ranges.len(), MAX_LACKS);
        assert!(words[0].ranges.contains(&range(30, 40)), "{words:?}");
        let left = without(&words[0].ranges, &[range(1, 100)]);
        assert_eq!(left, []);
        let said = |hole: &(u32, OffsetRange)| {
            let mut words = words[0].ranges.iter();
            words.any(|range| intersect(*range, hole.1) == Some(hole.1))
        };
        assert!(holes.iter().all(said));
        assert_eq!(rig.compare.next_deadline(), None);
    }

    #[test]
    fn more_words_than_fit_go_one_after_the_other() {
        let count = MAX_WORDS as u32 + 1;
        let epochs = (1..=count).map(recovered).collect();
        let lacks: Vec<_> = (1..=count).map(|at| (at, range(2, 2))).collect();
        let mut rig = Rig::new(view(epochs), &lacks);
        rig.wait(1_000);
        let (words, whole) = rig.apply().expect("the first words");
        assert_eq!((words.len(), whole), (MAX_WORDS, None));
        rig.wait(1_000);
        let last = vec![word(count, &[range(2, 2)], 0)];
        assert_eq!(rig.apply(), Some((last, Some(Slot(41)))));
        assert_eq!(rig.compare.next_deadline(), None);
    }

    #[test]
    fn a_node_that_is_shut_out_says_nothing() {
        let blocked = |view: &mut RegistryView, state| {
            let nodes = Arc::make_mut(&mut view.nodes);
            nodes.get_mut(&me().node).expect("this node").state = state;
        };
        let out = with_node(vec![recovered(1)], |node| node.state = NodeState::Blocked);
        let mut rig = Rig::new(out, &[(1, range(2, 2))]);
        rig.wait(60_000);
        assert_eq!((rig.said(), rig.compare.next_deadline()), (None, None));
        rig.change(|view| blocked(view, NodeState::Active));
        rig.wait(1_000);
        assert!(rig.said().is_some());
        // Nor does a process whose node has started again.
        rig.change(|view| {
            let nodes = Arc::make_mut(&mut view.nodes);
            nodes.get_mut(&me().node).expect("this node").boot = Some(Slot(35));
        });
        rig.wait(60_000);
        assert_eq!((rig.said(), rig.compare.next_deadline()), (None, None));
    }
}
