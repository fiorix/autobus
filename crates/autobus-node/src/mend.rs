//! Making copies good again of which this node lacks records.
//!
//! What a store finds damaged or gone in a recovered epoch it has its replica
//! copy from another node, piece by piece. It takes it only from one that
//! surely has it: one that is up, has compared its copies since it started
//! and does not lack the records itself. The store keeps the good records it
//! has and writes what is missing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{EpochKey, Incarnation, NodeId, Slot};
use autobus_core::range::{OffsetRange, intersect, without};
use autobus_core::registry::{EpochView, NodeState, Phase, RegistryView, ShardView};
use autobus_core::time::MonoTime;
use autobus_core::wire::{DecisionRef, RangeCall, RangeDone, RangeError, RangeReply, Repair};

use crate::compare::StoreLacks;
use crate::piece::Piece;

/// The calls made here are numbered from this one up to those of
/// [`Holdings`](crate::holdings::Holdings). The coordinator counts from one.
const FIRST_CALL: u64 = 1 << 62;

/// How long a piece may take, and how much longer its answer is waited for.
const TIMEOUT: Duration = Duration::from_secs(60);
const GRACE: Duration = Duration::from_secs(5);

/// When to ask again after a piece was not copied.
const ASK_AGAIN: Duration = Duration::from_secs(5);

/// How long those that could not help with an epoch are left alone, once
/// there is nobody else to ask.
const REST: Duration = Duration::from_secs(60);

/// The copies this node has yet to make good.
pub(crate) struct Mend {
    boot: Incarnation,
    // Each shard as it was last gone through.
    seen: Vec<Arc<ShardView>>,
    // Recovered epochs of which the store lacks something.
    todo: BTreeSet<EpochKey>,
    // The processes that were asked for one of them in vain, and when it is
    // their turn again. Whoever comes up in the meantime is asked at once.
    failed: BTreeMap<EpochKey, BTreeSet<Incarnation>>,
    rests: BTreeMap<EpochKey, MonoTime>,
    // The piece that is being copied, from whom, and since when.
    asked: Option<(Repair, MonoTime)>,
    ask_at: Option<MonoTime>,
    calls: u64,
    piece: Piece,
    copied: u64,
}

impl Mend {
    /// For the process `boot`.
    pub(crate) fn new(boot: Incarnation) -> Self {
        Self {
            boot,
            seen: Vec::new(),
            todo: BTreeSet::new(),
            failed: BTreeMap::new(),
            rests: BTreeMap::new(),
            asked: None,
            ask_at: None,
            calls: 0,
            piece: Piece::default(),
            copied: 0,
        }
    }

    /// How many records the copies had that were made here.
    pub(crate) fn copied(&self) -> u64 {
        self.copied
    }

    /// Whether `reply` answers a call that was made here.
    pub(crate) fn asked(reply: &RangeReply) -> bool {
        (FIRST_CALL..FIRST_CALL << 1).contains(&reply.call.id)
    }

    /// When to call [`on_timeout`](Self::on_timeout) at the latest. Where
    /// nobody has what is lacking, only another state of the registry
    /// changes that.
    pub(crate) fn next_deadline(&self) -> Option<MonoTime> {
        if let Some((_, since)) = &self.asked {
            return Some(*since + TIMEOUT + GRACE);
        }
        self.ask_at.or_else(|| self.rests.values().min().copied())
    }

    /// Takes in a new state of the registry. Returns the copy to make next.
    pub(crate) fn on_view(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        store: StoreLacks<'_>,
    ) -> Option<Repair> {
        let mut changed = false;
        for (at, shard) in view.shards.iter().enumerate() {
            let seen = self.seen.get(at);
            if seen.is_none_or(|seen| !Arc::ptr_eq(seen, shard)) {
                changed = true;
                for epoch in &shard.epochs {
                    self.look(epoch, store);
                }
            }
        }
        if changed {
            self.seen.clone_from(&view.shards);
            let todo = &mut self.todo;
            todo.retain(|key| view.epoch(*key).is_some());
            self.failed.retain(|key, _| todo.contains(key));
            self.rests.retain(|key, _| todo.contains(key));
        }
        self.step(now, view, store)
    }

    /// The store has more to say of `key` than before, or less.
    pub(crate) fn on_store(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        key: EpochKey,
        store: StoreLacks<'_>,
    ) -> Option<Repair> {
        self.look(view.epoch(key)?, store);
        self.step(now, view, store)
    }

    /// Takes the answer to a call that was made here.
    pub(crate) fn on_reply(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        reply: &RangeReply,
        store: StoreLacks<'_>,
    ) -> Option<Repair> {
        let (repair, since) = self.asked.take_if(|(asked, _)| asked.call == reply.call)?;
        let took = now.saturating_since(since);
        let (key, range) = (repair.call.key, repair.call.range);
        // As long as the store was at it, others have it to themselves.
        self.ask_at = Some(now + took);
        let epoch = view.epoch(key);
        let lacks = epoch.map(|epoch| lacking(epoch, self.boot.node, store));
        let mut lacks = lacks.iter().flatten();
        match reply.result {
            Ok(RangeDone::Verified(_)) if !lacks.any(|hole| intersect(*hole, range).is_some()) => {
                self.copied += range.len();
                self.piece.took(range, took);
                self.failed.remove(&key);
                self.rests.remove(&key);
            }
            // Nobody is to blame: the state of the registry went on, or there
            // is too much to do.
            Err(
                RangeError::Behind { .. }
                | RangeError::Stale
                | RangeError::Trimmed { .. }
                | RangeError::Busy
                | RangeError::RepairBusy,
            ) => self.ask_at = Some(now + ASK_AGAIN),
            Err(RangeError::Full) => self.ask_at = Some(now + REST),
            _ => {
                if matches!(reply.result, Err(RangeError::OutOfTime)) {
                    self.piece.halve(range);
                }
                self.in_vain(now, &repair);
            }
        }
        if let Some(epoch) = epoch {
            self.look(epoch, store);
        }
        self.step(now, view, store)
    }

    /// Does what is due.
    pub(crate) fn on_timeout(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        store: StoreLacks<'_>,
    ) -> Option<Repair> {
        let over = |(_, since): &mut (Repair, MonoTime)| now >= *since + TIMEOUT + GRACE;
        if let Some((repair, _)) = self.asked.take_if(over) {
            self.piece.halve(repair.call.range);
            self.in_vain(now, &repair);
        }
        self.step(now, view, store)
    }

    fn in_vain(&mut self, now: MonoTime, repair: &Repair) {
        self.ask_at = Some(now + ASK_AGAIN);
        let failed = self.failed.entry(repair.call.key).or_default();
        failed.insert(repair.source);
    }

    // Sees whether there is something to copy for `epoch`.
    fn look(&mut self, epoch: &EpochView, store: StoreLacks<'_>) {
        let ended = epoch.phase == Phase::Recovered;
        if ended && !lacking(epoch, self.boot.node, store).is_empty() {
            self.todo.insert(epoch.key);
        } else {
            self.todo.remove(&epoch.key);
            self.failed.remove(&epoch.key);
            self.rests.remove(&epoch.key);
        }
    }

    // One piece at a time, and a pause after each, so that the disks are left
    // to the clients.
    fn step(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        store: StoreLacks<'_>,
    ) -> Option<Repair> {
        self.ask_at = self.ask_at.filter(|at| now < *at);
        let failed = &mut self.failed;
        self.rests.retain(|key, until| {
            let rests = now < *until;
            if !rests {
                failed.remove(key);
            }
            rests
        });
        let is_heard = view.active_generation() == Some(self.boot.generation)
            && !view.is_shut_out(self.boot)
            && view.incarnation(self.boot.node) == Some(self.boot);
        if self.asked.is_some() || self.ask_at.is_some() || !is_heard {
            return None;
        }
        let me = self.boot.node;
        for key in &self.todo {
            let Some(epoch) = view.epoch(*key) else {
                continue;
            };
            let Some(decision) = &epoch.decision else {
                continue;
            };
            let failed = self.failed.get(key);
            let mut is_open = false;
            let holes = lacking(epoch, me, store);
            let next = holes.iter().find_map(|hole| {
                source(view, epoch, me, *hole, &mut |boot| {
                    let failed = failed.is_some_and(|failed| failed.contains(&boot));
                    is_open |= failed;
                    !failed
                })
            });
            let Some((source, range)) = next else {
                // Those that failed may do better later. If nobody has the
                // records at all, there is nothing to wait for.
                if is_open {
                    self.rests.entry(*key).or_insert(now + REST);
                }
                continue;
            };
            let call = RangeCall {
                id: FIRST_CALL + self.calls,
                to: self.boot,
                key: *key,
                required_slot: epoch.recovered.unwrap_or(Slot(0)).max(decision.decided_at),
                decision: Some(DecisionRef {
                    decided_at: decision.decided_at,
                    version: decision.version,
                }),
                range: self.piece.of(range),
                timeout_ms: TIMEOUT.as_secs() * 1_000,
            };
            let repair = Repair { call, source };
            self.calls += 1;
            self.asked = Some((repair, now));
            return Some(repair);
        }
        None
    }
}

/// The epochs of which the store of `node` lacks something.
pub(crate) fn epochs_lacking(
    view: &RegistryView,
    node: NodeId,
    store: StoreLacks<'_>,
) -> impl Iterator<Item = EpochKey> {
    let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
    let lacking = epochs.filter(move |epoch| !lacking(epoch, node, store).is_empty());
    lacking.map(|epoch| epoch.key)
}

/// Whether the store of `node` lacks something of the epoch `key`.
pub(crate) fn is_lacking(
    view: &RegistryView,
    node: NodeId,
    store: StoreLacks<'_>,
    key: EpochKey,
) -> bool {
    let epoch = view.epoch(key);
    epoch.is_some_and(|epoch| !lacking(epoch, node, store).is_empty())
}

// What the store lacks of `epoch` that somebody may still ask for.
fn lacking(epoch: &EpochView, node: NodeId, store: StoreLacks<'_>) -> Vec<OffsetRange> {
    let ranges = epoch.on_record(node);
    let is_member = epoch.replica(node).is_some();
    if !is_member && ranges.is_empty() {
        return Vec::new();
    }
    let lacks = epoch.kept(store(epoch.key, &ranges));
    if is_member {
        return lacks;
    }
    // Its store can have taken more, of a copy that was broken off. Nobody
    // counts on that, and it may be given nothing new by now.
    let within = |range| lacks.iter().filter_map(move |hole| intersect(*hole, range));
    ranges.iter().flat_map(|range| within(*range)).collect()
}

// The best node that surely has the first record of `hole`, and how much of
// it that node has. `may` says whether a node is to be asked.
fn source(
    view: &RegistryView,
    epoch: &EpochView,
    me: NodeId,
    hole: OffsetRange,
    may: &mut dyn FnMut(Incarnation) -> bool,
) -> Option<(Incarnation, OffsetRange)> {
    let zone = view.nodes.get(&me).and_then(|node| node.zone.as_ref());
    let mut best = None;
    for (id, node) in view.nodes.iter() {
        let boot = view
            .incarnation(*id)
            .filter(|boot| Some(boot.generation) == view.active_generation());
        let gone = matches!(node.state, NodeState::Blocked | NodeState::Removed);
        let Some(boot) = boot.filter(|boot| !view.is_banned(*boot)) else {
            continue;
        };
        if *id == me || gone || !node.up || !node.compared {
            continue;
        }
        let has = without(&epoch.on_record(*id), epoch.lacks(*id));
        let mut has = has.iter().filter_map(|has| intersect(*has, hole));
        let Some(range) = has.find(|has| has.first() == hole.first()) else {
            continue;
        };
        if !may(boot) {
            continue;
        }
        let rank = (zone.is_none() || node.zone.as_ref() != zone, *id);
        if best.as_ref().is_none_or(|(known, _, _)| rank < *known) {
            best = Some((rank, boot, range));
        }
    }
    best.map(|(_, boot, range)| (boot, range))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use autobus_core::id::NodeKey;
    use autobus_core::range::{LossRange, union};
    use autobus_core::registry::{Lacking, Location, NodeView, RepairReceipt};

    use super::*;
    use crate::holdings::tests::{at, boot, key, me, offset, range, recovered, view};

    // Nodes 1 and 2 with everything, node 4 with nothing, and this node with
    // a store that lacks `lacks` of each epoch that is named.
    struct Rig {
        mend: Mend,
        view: RegistryView,
        now: u64,
        lacks: RefCell<BTreeMap<EpochKey, Vec<OffsetRange>>>,
        copy: Option<Repair>,
    }

    impl Rig {
        fn new(epochs: Vec<EpochView>, lacks: &[(u32, OffsetRange)]) -> Self {
            let mut view = view(epochs);
            let nodes = Arc::make_mut(&mut view.nodes);
            let mine = nodes[&me().node].clone();
            for node in [1, 2, 4] {
                let other = NodeView {
                    key: NodeKey([node as u8; 32]),
                    boot: Some(Slot(node)),
                    compared: true,
                    ..mine.clone()
                };
                nodes.insert(NodeId(node), other);
            }
            let mut rig = Self {
                mend: Mend::new(me()),
                view: view.clone(),
                now: 0,
                lacks: RefCell::default(),
                copy: None,
            };
            for (epoch, range) in lacks {
                let mut all = rig.lacks.borrow_mut();
                let all = all.entry(key(*epoch)).or_default();
                all.push(*range);
                *all = union(std::mem::take(all));
            }
            rig.show(view);
            rig
        }

        fn call(&mut self, call: impl FnOnce(&mut Self, StoreLacks<'_>) -> Option<Repair>) {
            let lacks = self.lacks.take();
            let store =
                |key: EpochKey, _: &[OffsetRange]| lacks.get(&key).cloned().unwrap_or_default();
            let copy = call(self, &store);
            assert!(self.copy.is_none() || copy.is_none(), "one at a time");
            self.copy = self.copy.take().or(copy);
            self.lacks.replace(lacks);
            let due = self.mend.next_deadline();
            assert!(due.is_none_or(|due| due > at(self.now)), "{due:?}");
        }

        fn show(&mut self, view: RegistryView) {
            self.view = view;
            self.call(|rig, store| rig.mend.on_view(at(rig.now), &rig.view, store));
        }

        fn wait(&mut self, ms: u64) {
            self.now += ms;
            self.call(|rig, store| rig.mend.on_timeout(at(rig.now), &rig.view, store));
        }

        fn node(&mut self, node: u64, change: impl FnOnce(&mut NodeView)) {
            let mut view = self.view.clone();
            let nodes = Arc::make_mut(&mut view.nodes);
            change(nodes.get_mut(&NodeId(node)).expect("a node"));
            self.show(view);
        }

        // From whom which stretch of which epoch is copied since the last
        // look, if any.
        fn copies(&mut self) -> Option<(u64, u32, OffsetRange)> {
            let copy = self.copy?;
            let ours = RangeReply {
                call: copy.call,
                result: Err(RangeError::Io),
            };
            assert!(Mend::asked(&ours) && !crate::holdings::Holdings::asked(&ours));
            assert_eq!(copy.call.to, me());
            let from = copy.source.node.0;
            assert_eq!(copy.source, boot(from, from));
            Some((from, copy.call.key.epoch.get(), copy.call.range))
        }

        fn answer(&mut self, result: Result<(), RangeError>) {
            let call = self.copy.take().expect("a copy that is made").call;
            if result.is_ok() {
                let mut lacks = self.lacks.borrow_mut();
                let lacks = lacks.get_mut(&call.key).expect("known");
                *lacks = without(lacks, &[call.range]);
            }
            let receipt = RepairReceipt {
                key: call.key,
                decided_at: Slot(20),
                holder: me(),
                ranges: vec![call.range],
            };
            let result = result.map(|()| RangeDone::Verified(receipt));
            let reply = RangeReply { call, result };
            self.call(|rig, store| rig.mend.on_reply(at(rig.now), &rig.view, &reply, store));
        }
    }

    fn lacks(node: u64, range: OffsetRange) -> Lacking {
        Lacking {
            node: NodeId(node),
            ranges: vec![range],
            at: Slot(30),
        }
    }

    #[test]
    fn what_a_store_lacks_is_copied_hole_by_hole() {
        let holes = [(1, range(2, 3)), (1, range(7, 7)), (2, range(1, 10))];
        let mut rig = Rig::new(vec![recovered(1), recovered(2), recovered(3)], &holes);
        assert_eq!(rig.copies(), Some((1, 1, range(2, 3))));
        rig.now += 40;
        rig.answer(Ok(()));
        assert_eq!(rig.copies(), None, "the disk rests as long as it worked");
        rig.wait(40);
        assert_eq!(rig.copies(), Some((1, 1, range(7, 7))));
        rig.now += 40;
        rig.answer(Ok(()));
        rig.wait(40);
        assert_eq!(rig.copies(), Some((1, 2, range(1, 10))));
        rig.now += 40;
        rig.answer(Ok(()));
        rig.wait(40);
        assert_eq!((rig.copies(), rig.mend.next_deadline()), (None, None));
        assert!(rig.mend.todo.is_empty());
        assert_eq!(rig.mend.copied(), 13);
    }

    #[test]
    fn a_copy_comes_from_a_node_that_surely_has_it() {
        let mut epoch = recovered(1);
        epoch.lacking = vec![lacks(1, range(1, 4)), lacks(2, range(6, 10))];
        let mut rig = Rig::new(vec![epoch], &[(1, range(3, 9))]);
        assert_eq!(rig.copies(), Some((2, 1, range(3, 5))));
        rig.answer(Ok(()));
        rig.wait(1);
        assert_eq!(rig.copies(), Some((1, 1, range(6, 9))));

        // One that is down, or has not compared since it started, or is not
        // to be asked, is waited for.
        type Change = fn(&mut NodeView);
        let changes: [(Change, Change); 3] = [
            (|node| node.up = false, |node| node.up = true),
            (|node| node.compared = false, |node| node.compared = true),
            (
                |node| node.state = NodeState::Blocked,
                |node| node.state = NodeState::Active,
            ),
        ];
        for (away, back) in changes {
            let mut epoch = recovered(1);
            epoch.lacking = vec![lacks(1, range(1, 10))];
            epoch.replicas[0] = boot(5, 5);
            let mut rig = Rig::new(vec![epoch], &[]);
            rig.node(2, away);
            rig.lacks.borrow_mut().insert(key(1), vec![range(3, 4)]);
            rig.call(|rig, store| rig.mend.on_store(at(0), &rig.view, key(1), store));
            rig.wait(600_000);
            assert_eq!((rig.copies(), rig.mend.next_deadline()), (None, None));
            rig.node(2, back);
            assert_eq!(rig.copies(), Some((2, 1, range(3, 4))));
        }
    }

    #[test]
    fn a_node_that_could_not_help_is_asked_again_after_the_others() {
        let mut rig = Rig::new(
            vec![recovered(1), recovered(2)],
            &[(1, range(3, 4)), (2, range(5, 5))],
        );
        assert_eq!(rig.copies(), Some((1, 1, range(3, 4))));
        rig.answer(Err(RangeError::Corrupt(range(3, 3))));
        rig.wait(4_999);
        assert_eq!(rig.copies(), None);
        rig.wait(1);
        assert_eq!(rig.copies(), Some((2, 1, range(3, 4))));
        rig.answer(Err(RangeError::Io));
        rig.wait(5_000);
        // The other epoch goes on meanwhile.
        assert_eq!(rig.copies(), Some((1, 2, range(5, 5))));
        rig.answer(Ok(()));
        rig.wait(59_999);
        assert_eq!(rig.copies(), None);
        rig.wait(1);
        assert_eq!(rig.copies(), Some((1, 1, range(3, 4))));

        // A state that went on is nobody's fault, and a copy that is said to
        // be made and is not there is.
        rig.answer(Err(RangeError::Stale));
        rig.wait(5_000);
        assert_eq!(rig.copies(), Some((1, 1, range(3, 4))));
        let call = rig.copy.take().expect("a copy").call;
        let receipt = RepairReceipt {
            key: call.key,
            decided_at: Slot(20),
            holder: me(),
            ranges: vec![call.range],
        };
        let reply = RangeReply {
            call,
            result: Ok(RangeDone::Verified(receipt)),
        };
        rig.call(|rig, store| rig.mend.on_reply(at(rig.now), &rig.view, &reply, store));
        rig.wait(5_000);
        assert_eq!(rig.copies(), Some((2, 1, range(3, 4))));
        // One that never answers is given up on, and its answer then counts
        // for nothing.
        rig.wait(64_999);
        assert!(rig.mend.asked.is_some());
        rig.wait(1);
        assert!(rig.mend.asked.is_none());
        rig.answer(Err(RangeError::Full));
        assert!(rig.mend.ask_at.is_none_or(|at_| at_ <= at(rig.now + 5_000)));
    }

    /// Those that failed are left alone for a while, and nobody else is.
    #[test]
    fn whoever_comes_up_is_asked_at_once() {
        let mut rig = Rig::new(vec![recovered(1)], &[]);
        rig.node(2, |node| node.up = false);
        rig.lacks.borrow_mut().insert(key(1), vec![range(3, 4)]);
        rig.call(|rig, store| rig.mend.on_store(at(0), &rig.view, key(1), store));
        assert_eq!(rig.copies(), Some((1, 1, range(3, 4))));
        rig.answer(Err(RangeError::Corrupt(range(3, 3))));
        rig.wait(5_000);
        assert_eq!(rig.copies(), None, "there is nobody else");
        rig.now += 10_000;
        rig.node(2, |node| node.up = true);
        assert_eq!(rig.copies(), Some((2, 1, range(3, 4))));
        rig.answer(Err(RangeError::Io));
        rig.wait(5_000);
        assert_eq!(rig.copies(), None);
        // One that has started again may have more.
        rig.now += 10_000;
        rig.node(1, |node| node.boot = Some(Slot(15)));
        assert_eq!(rig.copy.expect("a copy").source, boot(1, 15));
        rig.answer(Err(RangeError::Io));
        // The pause is over a minute after there was nobody left at first.
        rig.wait(34_999);
        assert_eq!(rig.copies(), None);
        rig.wait(1);
        assert!(rig.copy.is_some());
    }

    #[test]
    fn a_long_hole_is_copied_in_pieces() {
        let mut epoch = recovered(1);
        epoch.decision.as_mut().expect("an end").end = offset(5_000);
        epoch.durable = vec![offset(5_000); 3];
        let mut rig = Rig::new(vec![epoch], &[(1, range(1, 5_000))]);
        assert_eq!(rig.copies(), Some((1, 1, range(1, 1_024))));
        rig.answer(Ok(()));
        rig.wait(1);
        assert_eq!(rig.copies(), Some((1, 1, range(1_025, 3_072))));
        rig.answer(Err(RangeError::OutOfTime));
        rig.wait(5_000);
        assert_eq!(rig.copies(), Some((2, 1, range(1_025, 2_048))));
    }

    #[test]
    fn a_copy_of_no_member_is_made_good_as_far_as_it_is_on_record() {
        // It took more of the epoch than anybody was told of, and lost some
        // on both sides of where the record ends.
        let mut epoch = recovered(1);
        epoch.replicas[2] = boot(5, 5);
        epoch.locations.push(Location {
            node: me().node,
            range: range(1, 6),
        });
        let mut rig = Rig::new(vec![epoch], &[(1, range(5, 7)), (1, range(9, 9))]);
        rig.node(3, |node| node.state = NodeState::Draining);
        assert_eq!(rig.copies(), Some((1, 1, range(5, 6))));
        rig.answer(Ok(()));
        rig.wait(600_000);
        assert_eq!((rig.copies(), rig.mend.next_deadline()), (None, None));
        assert!(rig.mend.todo.is_empty());
    }

    #[test]
    fn nothing_is_copied_that_nobody_asks_for() {
        // Not before the epoch is recovered: until then others see to it.
        let mut decided = recovered(1);
        decided.phase = Phase::Decided;
        // What is trimmed, lost or behind the end.
        let mut cut = recovered(2);
        cut.floor = offset(2);
        cut.decision.as_mut().expect("an end").losses = vec![LossRange::bounded(range(5, 6))];
        cut.durable = vec![offset(20); 3];
        let holes = [
            (1, range(1, 2)),
            (2, range(1, 2)),
            (2, range(5, 6)),
            (2, range(11, 20)),
        ];
        let mut rig = Rig::new(vec![decided, cut], &holes);
        rig.wait(600_000);
        assert_eq!((rig.copies(), rig.mend.next_deadline()), (None, None));

        // Nor by a process whose node is shut out.
        let mut rig = Rig::new(vec![recovered(1)], &[]);
        rig.node(3, |node| node.state = NodeState::Blocked);
        rig.lacks.borrow_mut().insert(key(1), vec![range(3, 4)]);
        rig.call(|rig, store| rig.mend.on_store(at(0), &rig.view, key(1), store));
        assert_eq!(rig.copies(), None);
        rig.node(3, |node| node.state = NodeState::Draining);
        assert_eq!(rig.copies(), Some((1, 1, range(3, 4))));
    }
}
