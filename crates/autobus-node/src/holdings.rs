//! What this node holds of recovered epochs without being on record for it.
//!
//! An epoch can be recovered while one of its members is away. The member
//! comes back with everything it had, and nobody knows: no reader asks it,
//! and once the others have lost a record, it would be given up although it
//! is here. So a node that runs goes through the recovered epochs of which
//! its store may have something, has the store read back and check what the
//! registry does not list, and tells the registry.
//!
//! What is listed stays listed across restarts, so a stretch is told once,
//! and a long history costs a node that starts nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{EpochKey, Incarnation};
use autobus_core::range::{OffsetRange, intersect, union, without};
use autobus_core::registry::{Command, EpochView, Phase, RegistryView, RepairReceipt, ShardView};
use autobus_core::time::MonoTime;
use autobus_core::wire::{DecisionRef, RangeCall, RangeDone, RangeError, RangeReply};

use crate::piece::Piece;

/// How long an answer is waited for, and then once more before the store is
/// asked again: it may still be reading.
const VERIFY_TIMEOUT: Duration = Duration::from_secs(60);

/// When to ask again after there was no answer that settles anything.
const ASK_AGAIN: Duration = Duration::from_secs(5);

/// How long what was told may take to come on record before it is told
/// again, with what was found since.
const TELL_AGAIN: Duration = Duration::from_secs(30);

/// The most epochs that wait to be told of. They go out in one proposal.
const MAX_FOUND: usize = 256;

/// The calls made here are numbered from this one, so that their answers
/// are not taken for answers to the coordinator, which counts from one.
const FIRST_CALL: u64 = 1 << 63;

/// What is to be done.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Output {
    /// The node's own replica verifies a stretch.
    Verify(RangeCall),
    /// The registry is told of copies.
    Tell(Vec<Command>),
}

/// The epochs this node has yet to look into, and what came of the others.
pub(crate) struct Holdings {
    boot: Incarnation,
    // Epochs of which the store has copies, whether or not this node was a
    // member.
    copied: BTreeSet<EpochKey>,
    // Each shard as it was last gone through. As long as it is the same
    // there is nothing new in it.
    seen: Vec<Arc<ShardView>>,
    // Epochs that may have something to tell.
    todo: BTreeSet<EpochKey>,
    // What the store said it does not have. It is not asked for that again
    // in this process, unless a copy was made since.
    absent: BTreeMap<EpochKey, Vec<OffsetRange>>,
    // The number of the first call after a copy was last made. What an
    // earlier one says is there or lacking can be older than that. And of
    // the first after the store last said that it lacks something: what an
    // earlier one says is there can be older than that as well.
    filled: BTreeMap<EpochKey, u64>,
    denied: BTreeMap<EpochKey, u64>,
    // What the store has and the registry does not list yet, and which of
    // it was told.
    found: BTreeMap<EpochKey, RepairReceipt>,
    told: BTreeMap<EpochKey, Vec<OffsetRange>>,
    tell_at: Option<MonoTime>,
    // What the store is at, and since when.
    asked: Option<(RangeCall, MonoTime)>,
    ask_at: Option<MonoTime>,
    calls: u64,
    piece: Piece,
    // Whether the registry takes this node's word now.
    heard: bool,
}

impl Holdings {
    /// For the process `boot`, whose store had copies of `copied` when it
    /// was opened.
    pub(crate) fn new(boot: Incarnation, copied: impl IntoIterator<Item = EpochKey>) -> Self {
        Self {
            boot,
            copied: copied.into_iter().collect(),
            seen: Vec::new(),
            todo: BTreeSet::new(),
            absent: BTreeMap::new(),
            denied: BTreeMap::new(),
            filled: BTreeMap::new(),
            found: BTreeMap::new(),
            told: BTreeMap::new(),
            tell_at: None,
            asked: None,
            ask_at: None,
            calls: 0,
            piece: Piece::default(),
            heard: false,
        }
    }

    /// Whether `reply` answers a call that was made here.
    pub(crate) fn asked(reply: &RangeReply) -> bool {
        reply.call.id >= FIRST_CALL
    }

    /// When to call [`on_timeout`](Self::on_timeout) at the latest.
    pub(crate) fn next_deadline(&self) -> Option<MonoTime> {
        let answer = self.asked.map(|(_, since)| since + VERIFY_TIMEOUT);
        let ask = self
            .ask_at
            .filter(|_| self.heard && self.asked.is_none() && !self.todo.is_empty());
        let tell = self
            .tell_at
            .filter(|_| self.heard && !self.found.is_empty());
        [answer, ask, tell].into_iter().flatten().min()
    }

    /// Takes in a new state of the registry.
    pub(crate) fn on_view(&mut self, now: MonoTime, view: &RegistryView, out: &mut Vec<Output>) {
        let mut changed = self.seen.len() != view.shards.len();
        for (at, shard) in view.shards.iter().enumerate() {
            if self
                .seen
                .get(at)
                .is_some_and(|seen| Arc::ptr_eq(seen, shard))
            {
                continue;
            }
            changed = true;
            for epoch in &shard.epochs {
                self.look(epoch);
            }
        }
        if changed {
            self.seen.clone_from(&view.shards);
            let known = |key: &EpochKey| view.epoch(*key).is_some();
            self.copied.retain(known);
            self.todo.retain(known);
            self.absent.retain(|key, _| known(key));
            self.denied.retain(|key, _| known(key));
            self.filled.retain(|key, _| known(key));
            self.found.retain(|key, _| known(key));
        }
        self.step(now, view, out);
    }

    /// Takes the answer to a call that was made here.
    pub(crate) fn on_reply(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        reply: RangeReply,
        out: &mut Vec<Output>,
    ) {
        let RangeReply { call, result } = reply;
        let since = self.asked.filter(|(asked, _)| *asked == call);
        let took = since.map(|(_, since)| now.saturating_since(since));
        if let Some(took) = took {
            self.asked = None;
            // As long as the store was at it, others have it to themselves.
            self.ask_at = Some(now + took);
        }
        let after = |news: &BTreeMap<EpochKey, u64>| {
            let first = news.get(&call.key);
            first.is_none_or(|first| call.id >= *first)
        };
        match result {
            // It proves itself, also when it was not waited for any more.
            Ok(RangeDone::Verified(receipt))
                if self.proves(&call, &receipt) && after(&self.denied) =>
            {
                if let Some(took) = took {
                    self.piece.took(call.range, took);
                }
                let found = self.found.entry(call.key).or_insert(RepairReceipt {
                    ranges: Vec::new(),
                    ..receipt
                });
                found.ranges.push(call.range);
                found.ranges = union(std::mem::take(&mut found.ranges));
            }
            // This counts whenever it comes, and as far as it goes: a block
            // that is damaged can have some of the piece before.
            Err(RangeError::Unavailable(gap) | RangeError::Corrupt(gap)) if after(&self.filled) => {
                self.denied.insert(call.key, FIRST_CALL + self.calls);
                let absent = self.absent.entry(call.key).or_default();
                // A gap elsewhere says nothing of the stretch, and asking
                // the same again would bring the same.
                let there = intersect(gap, call.range).is_some();
                absent.push(if there { gap } else { call.range });
                *absent = union(std::mem::take(absent));
                // What was found in the stretch before is looked at again.
                // So is all else where a block is damaged: it can have more
                // on the other side of a copy, and only one side is named.
                if matches!(result, Err(RangeError::Corrupt(_))) {
                    self.found.remove(&call.key);
                } else if let Some(found) = self.found.get_mut(&call.key) {
                    found.ranges = without(&found.ranges, &[call.range]);
                }
            }
            _ if took.is_none() => return,
            Err(RangeError::OutOfTime) => self.out_of_time(now, call.range),
            _ => self.ask_at = Some(now + ASK_AGAIN),
        }
        // What was found may be on record by now, lie in a declared loss or
        // be gone again.
        if let Some(epoch) = view.epoch(call.key) {
            self.look(epoch);
        }
        self.step(now, view, out);
    }

    /// Does what is due.
    pub(crate) fn on_timeout(&mut self, now: MonoTime, view: &RegistryView, out: &mut Vec<Output>) {
        if let Some((call, since)) = self.asked
            && now >= since + VERIFY_TIMEOUT
        {
            self.asked = None;
            self.out_of_time(now, call.range);
        }
        self.step(now, view, out);
    }

    /// The store made a copy of a stretch of `key` for somebody. All that was
    /// said of the epoch before counts no more, either way.
    pub(crate) fn copied(
        &mut self,
        now: MonoTime,
        view: &RegistryView,
        key: EpochKey,
        out: &mut Vec<Output>,
    ) {
        self.copied.insert(key);
        self.absent.remove(&key);
        self.found.remove(&key);
        self.filled.insert(key, FIRST_CALL + self.calls);
        self.denied.insert(key, FIRST_CALL + self.calls);
        if let Some(epoch) = view.epoch(key) {
            self.look(epoch);
        }
        self.step(now, view, out);
    }

    fn out_of_time(&mut self, now: MonoTime, asked: OffsetRange) {
        self.piece.halve(asked);
        self.ask_at = Some(now + VERIFY_TIMEOUT);
    }

    fn proves(&self, call: &RangeCall, receipt: &RepairReceipt) -> bool {
        receipt.key == call.key
            && receipt.holder == self.boot
            && call
                .decision
                .is_some_and(|decision| decision.decided_at == receipt.decided_at)
            && receipt.ranges.iter().any(|range| range.covers(&call.range))
    }

    // Sees whether there is something to ask or to tell about `epoch`.
    fn look(&mut self, epoch: &EpochView) {
        let missing = self.missing(epoch);
        if let Some(found) = self.found.get_mut(&epoch.key) {
            let still = found.ranges.iter().flat_map(|range| {
                let parts = missing.iter().filter_map(|part| intersect(*range, *part));
                parts.collect::<Vec<_>>()
            });
            let absent = self.absent.get(&epoch.key);
            found.ranges = without(&union(still.collect()), absent.map_or(&[], Vec::as_slice));
            if found.ranges.is_empty() {
                self.found.remove(&epoch.key);
            }
        }
        if self.unasked(epoch, &missing).is_empty() {
            self.todo.remove(&epoch.key);
        } else {
            self.todo.insert(epoch.key);
        }
    }

    // What is retained of `epoch` and not on record as held by this node,
    // if the epoch is recovered and this node may hold anything of it.
    fn missing(&self, epoch: &EpochView) -> Vec<OffsetRange> {
        let node = self.boot.node;
        // Also in an earlier generation: the store of the node goes on.
        let member = epoch.replica(node).is_some();
        let Some(retained) = epoch.retained() else {
            return Vec::new();
        };
        // Also when it is to store nothing new: what it has can be the last
        // copy one day.
        let copied = self.copied.contains(&epoch.key);
        if epoch.phase != Phase::Recovered || !(member || copied) {
            return Vec::new();
        }
        let listed = epoch.locations.iter().filter(|copy| copy.node == node);
        without(&retained, &union(listed.map(|copy| copy.range).collect()))
    }

    // The part of `missing` that the store was not asked about yet.
    fn unasked(&self, epoch: &EpochView, missing: &[OffsetRange]) -> Vec<OffsetRange> {
        let absent = self.absent.get(&epoch.key).into_iter().flatten();
        let found = self.found.get(&epoch.key);
        let found = found.into_iter().flat_map(|receipt| &receipt.ranges);
        without(missing, &union(absent.chain(found).copied().collect()))
    }

    fn step(&mut self, now: MonoTime, view: &RegistryView, out: &mut Vec<Output>) {
        self.heard = view.active_generation() == Some(self.boot.generation)
            && !view.is_shut_out(self.boot)
            && view
                .nodes
                .get(&self.boot.node)
                .is_some_and(|node| node.boot == Some(self.boot.boot_slot));
        if !self.heard {
            return;
        }
        self.ask(now, view, out);
        self.tell(now, out);
    }

    // One piece at a time, and a pause after each, so that a node that comes
    // back to a long history leaves its store to its clients.
    fn ask(&mut self, now: MonoTime, view: &RegistryView, out: &mut Vec<Output>) {
        if self.ask_at.is_some_and(|at| now >= at) {
            self.ask_at = None;
        }
        if self.asked.is_some() || self.ask_at.is_some() || self.found.len() >= MAX_FOUND {
            return;
        }
        while let Some(key) = self.todo.first().copied() {
            let next = view.epoch(key).and_then(|epoch| {
                let range = *self.unasked(epoch, &self.missing(epoch)).first()?;
                Some((epoch.decision.as_ref()?, self.piece.of(range)))
            });
            let Some((decision, range)) = next else {
                self.todo.remove(&key);
                continue;
            };
            let call = RangeCall {
                id: FIRST_CALL + self.calls,
                to: self.boot,
                key,
                required_slot: decision.decided_at,
                decision: Some(DecisionRef {
                    decided_at: decision.decided_at,
                    version: decision.version,
                }),
                range,
                timeout_ms: VERIFY_TIMEOUT.as_secs() * 1_000,
            };
            self.calls += 1;
            self.asked = Some((call, now));
            out.push(Output::Verify(call));
            return;
        }
    }

    // One proposal at a time. What is found while one is out goes with the
    // next, which follows as soon as nothing of the last is left to tell.
    fn tell(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        let found = &self.found;
        self.told.retain(|key, told| {
            let left = found
                .get(key)
                .into_iter()
                .flat_map(|receipt| &receipt.ranges);
            left.flat_map(|range| told.iter().map(|told| intersect(*range, *told)))
                .any(|both| both.is_some())
        });
        if self.told.is_empty() {
            self.tell_at = None;
        }
        if self.found.is_empty() || self.tell_at.is_some_and(|at| now < at) {
            return;
        }
        self.tell_at = Some(now + TELL_AGAIN);
        let told = self.found.iter();
        self.told = told
            .map(|(key, receipt)| (*key, receipt.ranges.clone()))
            .collect();
        let commands = self.found.iter().map(|(key, receipt)| Command::Repaired {
            key: *key,
            receipts: vec![receipt.clone()],
        });
        out.push(Output::Tell(commands.collect()));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use autobus_core::id::{
        ClusterId, Epoch, GenerationId, NodeId, NodeKey, Offset, ReplicaId, Roles, ShardId, Slot,
    };
    use autobus_core::range::LossRange;
    use autobus_core::registry::{ClusterView, Decision, Location, NodeState, NodeView, Settings};

    use super::*;

    const GENERATION: GenerationId = GenerationId([1; 16]);

    pub(crate) fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    pub(crate) fn range(first: u64, last: u64) -> OffsetRange {
        OffsetRange::new(offset(first), offset(last)).expect("range")
    }

    pub(crate) fn at(ms: u64) -> MonoTime {
        MonoTime::ZERO + Duration::from_millis(ms)
    }

    pub(crate) fn boot(node: u64, slot: u64) -> Incarnation {
        Incarnation {
            generation: GENERATION,
            node: NodeId(node),
            boot_slot: Slot(slot),
        }
    }

    // This process: the third node, which was assigned at boot 3 and has
    // started again since.
    pub(crate) fn me() -> Incarnation {
        boot(3, 30)
    }

    pub(crate) fn key(epoch: u32) -> EpochKey {
        EpochKey {
            generation: GENERATION,
            shard: ShardId(0),
            epoch: Epoch::new(epoch).expect("epoch"),
        }
    }

    // Epoch `number` of nodes 1 to 3, recovered with the end at 10 and on
    // record at the first two.
    pub(crate) fn recovered(number: u32) -> EpochView {
        let copy = |node| Location {
            node: NodeId(node),
            range: range(1, 10),
        };
        EpochView {
            key: key(number),
            sequencer: boot(1, 1),
            replicas: (1..=3).map(|node| boot(node, node)).collect(),
            dedup_window_ms: 0,
            created: Slot(8),
            floor: Offset::ZERO,
            superseded: Some(Slot(9)),
            phase: Phase::Recovered,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: offset(10),
            durable: vec![offset(10); 3],
            decision: Some(Decision {
                decided_at: Slot(20),
                version: 0,
                end: offset(10),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: None,
            }),
            stopped: true,
            recovered: Some(Slot(21)),
            locations: vec![copy(1), copy(2)],
            lacking: Vec::new(),
            evidence: Arc::default(),
        }
    }

    // The same with `end` records.
    fn long(number: u32, end: u64) -> EpochView {
        let mut epoch = recovered(number);
        epoch.decision.as_mut().expect("a decision").end = offset(end);
        epoch
    }

    pub(crate) fn view(epochs: Vec<EpochView>) -> RegistryView {
        let node = NodeView {
            replica: ReplicaId(3),
            rebind: None,
            key: NodeKey([3; 32]),
            url: String::new(),
            zone: None,
            roles: Roles::STORAGE,
            weight: 1,
            state: NodeState::Active,
            up: true,
            boot: Some(me().boot_slot),
            binary: None,
            stopped: false,
            compared: false,
            suspected_by: BTreeMap::new(),
            banned: Vec::new(),
            changed: Slot(0),
            full: false,
        };
        RegistryView {
            applied: Slot(40),
            time_ms: 0,
            tick_seq: 0,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([1; 16]),
                cluster_version: 1,
                generations: vec![GENERATION],
                begins: vec![Slot(0)],
                destroyed: std::collections::BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1,
                max_dedup_window_ms: 0,
                settings: Settings::default(),
                voters: Vec::new(),
                change: None,
                configured: Slot(0),
                elected: Slot(0),
                rebalance: None,
            }),
            nodes: Arc::new(BTreeMap::from([(NodeId(3), node)])),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: vec![Arc::new(ShardView {
                shard: ShardId(0),
                current: None,
                epochs: epochs.into_iter().map(Arc::new).collect(),
                high_water: None,
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })],
        }
    }

    pub(crate) fn with_node(
        epochs: Vec<EpochView>,
        edit: impl FnOnce(&mut NodeView),
    ) -> RegistryView {
        let mut view = view(epochs);
        let nodes = Arc::make_mut(&mut view.nodes);
        edit(nodes.get_mut(&NodeId(3)).expect("this node"));
        view
    }

    // `epoch` with `ranges` on record as held by this node too.
    fn listed(mut epoch: EpochView, ranges: &[OffsetRange]) -> EpochView {
        epoch.locations.extend(ranges.iter().map(|range| Location {
            node: NodeId(3),
            range: *range,
        }));
        epoch
    }

    // The module with the time and the view it has last seen.
    struct Rig {
        holdings: Holdings,
        view: RegistryView,
        now: u64,
        out: Vec<Output>,
    }

    impl Rig {
        fn new(copied: &[EpochKey], view: RegistryView) -> Self {
            let mut rig = Self {
                holdings: Holdings::new(me(), copied.iter().copied()),
                view: view.clone(),
                now: 0,
                out: Vec::new(),
            };
            rig.show(view);
            rig
        }

        fn show(&mut self, view: RegistryView) {
            self.view = view;
            self.holdings
                .on_view(at(self.now), &self.view, &mut self.out);
            self.is_not_due();
        }

        fn wait(&mut self, ms: u64) {
            self.now += ms;
            self.holdings
                .on_timeout(at(self.now), &self.view, &mut self.out);
            self.is_not_due();
        }

        fn reply(&mut self, call: RangeCall, result: Result<RangeDone, RangeError>) {
            let reply = RangeReply { call, result };
            assert!(Holdings::asked(&reply));
            self.holdings
                .on_reply(at(self.now), &self.view, reply, &mut self.out);
            self.is_not_due();
        }

        fn verified(&mut self, call: RangeCall) {
            let receipt = RepairReceipt {
                key: call.key,
                decided_at: call.decision.expect("a decision").decided_at,
                holder: call.to,
                ranges: vec![call.range],
            };
            self.reply(call, Ok(RangeDone::Verified(receipt)));
        }

        // Nothing stays due after it was done, or the host would never rest.
        fn is_not_due(&self) {
            let due = self.holdings.next_deadline();
            assert!(due.is_none_or(|due| due > at(self.now)), "{due:?}");
        }

        // The one call that was made since the last look, if any.
        fn call(&mut self) -> Option<RangeCall> {
            match std::mem::take(&mut self.out)[..] {
                [] => None,
                [Output::Verify(call)] => Some(call),
                ref other => panic!("expected one call, got {other:?}"),
            }
        }

        // What was told since the last look, by epoch, in one proposal.
        fn told(&mut self) -> Vec<(u32, Vec<OffsetRange>)> {
            let told = std::mem::take(&mut self.out).into_iter();
            let mut told = told.filter_map(|output| match output {
                Output::Tell(commands) => Some(commands),
                Output::Verify(_) => None,
            });
            let commands = told.next().unwrap_or_default();
            assert_eq!(told.next(), None, "one proposal at a time");
            let receipts = commands.into_iter().map(|command| match command {
                Command::Repaired { key, receipts } => {
                    let [receipt] = &receipts[..] else {
                        panic!("one receipt for each epoch, got {receipts:?}");
                    };
                    assert_eq!((receipt.key, receipt.holder), (key, me()));
                    (key.epoch.get(), receipt.ranges.clone())
                }
                other => panic!("unexpected {other:?}"),
            });
            receipts.collect()
        }
    }

    #[test]
    fn a_member_that_is_not_listed_has_its_store_checked_and_tells_once() {
        let mut rig = Rig::new(&[], view(vec![recovered(1)]));
        let call = rig.call().expect("a call");
        assert_eq!((call.to, call.key), (me(), key(1)));
        assert_eq!((call.range, call.required_slot), (range(1, 10), Slot(20)));
        rig.verified(call);
        assert_eq!(rig.told(), [(1, vec![range(1, 10)])]);
        // It is told again for as long as it does not show, at a pace.
        rig.wait(29_999);
        assert_eq!(rig.told(), []);
        rig.wait(1);
        assert_eq!(rig.told(), [(1, vec![range(1, 10)])]);
        rig.show(view(vec![listed(recovered(1), &[range(1, 10)])]));
        rig.wait(60_000);
        assert_eq!(rig.out, []);
        assert_eq!(rig.holdings.next_deadline(), None);
    }

    #[test]
    fn what_a_node_has_from_an_earlier_generation_is_looked_for_too() {
        let before = GenerationId([9; 16]);
        let mut epoch = recovered(1);
        epoch.key.generation = before;
        epoch.sequencer.generation = before;
        for replica in &mut epoch.replicas {
            replica.generation = before;
        }
        let key = epoch.key;
        let mut view = view(vec![epoch]);
        let cluster = Arc::make_mut(&mut view.cluster);
        cluster.generations = vec![before, GENERATION];
        let mut rig = Rig::new(&[], view);
        let call = rig.call().expect("a call");
        assert_eq!((call.to, call.key, call.range), (me(), key, range(1, 10)));
        rig.verified(call);
        assert_eq!(rig.told(), [(1, vec![range(1, 10)])]);
    }

    #[test]
    fn a_start_with_everything_on_record_asks_the_store_nothing() {
        let epochs = (1..=100).map(|n| listed(recovered(n), &[range(1, 10)]));
        let mut rig = Rig::new(&[key(5)], view(epochs.collect()));
        rig.wait(60_000);
        assert_eq!(rig.out, []);
        assert_eq!(rig.holdings.next_deadline(), None);
    }

    #[test]
    fn only_what_is_retained_and_not_listed_is_asked_for() {
        // Offsets 4 and 5 are declared lost, and 8 to 10 are on record.
        let mut epoch = listed(recovered(1), &[range(8, 10)]);
        epoch.decision.as_mut().expect("a decision").losses = vec![LossRange::bounded(range(4, 5))];
        let mut rig = Rig::new(&[], view(vec![epoch]));
        let lower = rig.call().expect("a call");
        assert_eq!(lower.range, range(1, 3));
        rig.verified(lower);
        let [Output::Verify(upper), Output::Tell(_)] = rig.out[..] else {
            panic!("expected a call and a proposal, got {:?}", rig.out);
        };
        assert_eq!(upper.range, range(6, 7));
        assert_eq!(rig.told(), [(1, vec![range(1, 3)])]);
        // What comes while a proposal is out goes with the next.
        rig.verified(upper);
        assert_eq!(rig.told(), []);
        rig.wait(30_000);
        assert_eq!(rig.told(), [(1, vec![range(1, 3), range(6, 7)])]);
    }

    #[test]
    fn an_epoch_that_is_not_recovered_is_left_to_its_coordinator() {
        let mut epoch = recovered(1);
        epoch.phase = Phase::Decided;
        let mut rig = Rig::new(&[key(1)], view(vec![epoch]));
        assert_eq!(rig.call(), None);
        rig.show(view(vec![recovered(1)]));
        assert!(rig.call().is_some());
    }

    #[test]
    fn a_copy_for_somebody_else_is_told_of_whatever_the_node_is_to_do_now() {
        let mut epoch = recovered(1);
        epoch.replicas = vec![boot(1, 1), boot(2, 2), boot(4, 4)];
        // Nothing says that the store has any of it.
        let mut rig = Rig::new(&[], view(vec![epoch.clone()]));
        assert_eq!(rig.call(), None);
        // It is made while this process runs.
        rig.holdings.copied(at(0), &rig.view, key(1), &mut rig.out);
        assert!(rig.call().is_some());
        // It was there when the process started, and the node is to store
        // nothing any more.
        let bare = with_node(vec![epoch], |node| node.roles = Roles::SEQUENCER);
        assert!(Rig::new(&[key(1)], bare).call().is_some());
    }

    #[test]
    fn what_the_store_does_not_have_is_not_asked_for_again() {
        let mut rig = Rig::new(&[], view(vec![recovered(1)]));
        let whole = rig.call().expect("a call");
        rig.reply(whole, Err(RangeError::Unavailable(range(4, 6))));
        let lower = rig.call().expect("a call");
        assert_eq!(lower.range, range(1, 3));
        rig.verified(lower);
        let [Output::Verify(upper), Output::Tell(_)] = rig.out[..] else {
            panic!("expected a call and a proposal, got {:?}", rig.out);
        };
        assert_eq!(upper.range, range(7, 10));
        rig.out.clear();
        // The damage can reach out of what was asked for, or lie elsewhere.
        // What was found before is looked at again.
        rig.reply(upper, Err(RangeError::Corrupt(range(1, 2))));
        let left = rig.call().expect("a call");
        assert_eq!(left.range, range(1, 3));
        rig.verified(left);
        rig.out.clear();
        rig.show(view(vec![listed(recovered(1), &[range(1, 3)])]));
        rig.wait(60_000);
        assert_eq!(rig.out, []);
        // Unless somebody has it make a copy.
        rig.holdings
            .copied(at(rig.now), &rig.view, key(1), &mut rig.out);
        assert_eq!(rig.call().map(|call| call.range), Some(range(4, 10)));
    }

    #[test]
    fn what_is_found_while_the_registry_decides_is_told_once_it_has() {
        let mut rig = Rig::new(&[], view(vec![recovered(1)]));
        let whole = rig.call().expect("a call");
        rig.reply(whole, Err(RangeError::Unavailable(range(4, 6))));
        let lower = rig.call().expect("a call");
        rig.verified(lower);
        let [Output::Verify(upper), Output::Tell(_)] = rig.out[..] else {
            panic!("expected a call and a proposal, got {:?}", rig.out);
        };
        rig.out.clear();
        rig.verified(upper);
        assert_eq!(rig.told(), []);
        // A state in which it does not show yet changes nothing.
        rig.show(view(vec![recovered(1), recovered(2)]));
        assert!(rig.out.iter().all(|out| matches!(out, Output::Verify(_))));
        rig.out.clear();
        rig.show(view(vec![
            listed(recovered(1), &[range(1, 3)]),
            recovered(2),
        ]));
        assert_eq!(rig.told(), [(1, vec![range(7, 10)])]);
    }

    #[test]
    fn nothing_is_done_while_the_registry_takes_no_word_from_this_boot() {
        let blocked: fn(&mut NodeView) = |node| node.state = NodeState::Blocked;
        let removed: fn(&mut NodeView) = |node| node.state = NodeState::Removed;
        let banned: fn(&mut NodeView) = |node| node.banned = vec![me()];
        let older: fn(&mut NodeView) = |node| node.boot = Some(Slot(3));
        for edit in [blocked, removed, banned, older] {
            let mut rig = Rig::new(&[], with_node(vec![recovered(1)], edit));
            rig.wait(60_000);
            assert_eq!(rig.out, []);
            assert_eq!(rig.holdings.next_deadline(), None);
            // It begins once its boot is on record.
            rig.show(view(vec![recovered(1)]));
            let call = rig.call().expect("a call");
            // And stops where it is when that changes.
            rig.show(with_node(vec![recovered(1)], edit));
            rig.verified(call);
            rig.wait(60_000);
            assert_eq!(rig.out, []);
            assert_eq!(rig.holdings.next_deadline(), None);
        }
        let mut other = view(vec![recovered(1)]);
        Arc::make_mut(&mut other.cluster).generations = vec![GENERATION, GenerationId([2; 16])];
        assert_eq!(Rig::new(&[], other).out, []);
    }

    #[test]
    fn a_store_that_does_not_answer_is_asked_again_for_less() {
        let mut rig = Rig::new(&[], view(vec![long(1, 5_000)]));
        let first = rig.call().expect("a call");
        assert_eq!((first.range, first.timeout_ms), (range(1, 1_024), 60_000));
        // It had no room: nothing was looked at yet.
        rig.reply(first, Err(RangeError::Busy));
        rig.wait(4_999);
        assert_eq!(rig.call(), None);
        rig.wait(1);
        let second = rig.call().expect("a call");
        assert_eq!(second.range, first.range);
        // It says nothing at all. It may be at it still, and has as long
        // again before it is asked for the half.
        rig.wait(60_000);
        rig.wait(59_999);
        assert_eq!(rig.call(), None);
        rig.wait(1);
        let third = rig.call().expect("a call");
        assert_eq!(third.range, range(1, 512));
        rig.reply(third, Err(RangeError::OutOfTime));
        rig.wait(60_000);
        let fourth = rig.call().expect("a call");
        assert_eq!(fourth.range, range(1, 256));
        // What it says of the first now is as good as in time.
        rig.verified(second);
        assert_eq!(rig.told(), [(1, vec![range(1, 1_024)])]);
        // The gap was seen after that. What else was found in that stretch
        // is checked again, and the first answer counts no more.
        rig.reply(fourth, Err(RangeError::Unavailable(range(200, 200))));
        assert_eq!(rig.call().map(|call| call.range), Some(range(1, 199)));
        rig.verified(second);
        rig.wait(30_000);
        assert_eq!(rig.told(), [(1, vec![range(257, 1_024)])]);
    }

    #[test]
    fn what_the_store_lacks_counts_also_when_it_says_so_late() {
        let mut rig = Rig::new(&[], view(vec![long(1, 1_024)]));
        let first = rig.call().expect("a call");
        rig.wait(60_000);
        rig.wait(60_000);
        let lower = rig.call().expect("a call");
        assert_eq!(lower.range, range(1, 512));
        rig.verified(lower);
        let next = rig.out.iter().find_map(|output| match output {
            Output::Verify(call) => Some(*call),
            Output::Tell(_) => None,
        });
        let upper = next.expect("a call");
        rig.told();
        rig.reply(first, Err(RangeError::Corrupt(range(100, 100))));
        rig.verified(upper);
        rig.wait(30_000);
        for (_, ranges) in rig.told() {
            assert!(!ranges.iter().any(|range| range.contains(offset(100))));
        }
        // A copy fills the gap. That it was there is no news then.
        rig.holdings
            .copied(at(rig.now), &rig.view, key(1), &mut rig.out);
        let mut held = Vec::new();
        for _ in 0..200 {
            for output in std::mem::take(&mut rig.out) {
                match output {
                    Output::Verify(call) => {
                        rig.verified(call);
                        rig.reply(first, Err(RangeError::Corrupt(range(100, 100))));
                    }
                    Output::Tell(_) => {
                        rig.out = vec![output];
                        held = rig.told();
                    }
                }
            }
            rig.wait(1_000);
        }
        assert_eq!(held, [(1, vec![range(1, 1_024)])]);
    }

    #[test]
    fn a_damaged_block_takes_back_what_it_has_of_the_piece_before() {
        // The last of these offsets are in one block with the first of the
        // next piece. It read well the first time.
        let mut rig = Rig::new(&[], view(vec![long(1, 4_096)]));
        let mut told = Vec::new();
        for _ in 0..200 {
            for output in std::mem::take(&mut rig.out) {
                match output {
                    Output::Verify(call) if call.range.first() == offset(1_025) => {
                        rig.reply(call, Err(RangeError::Corrupt(range(1_000, 1_030))));
                    }
                    Output::Verify(call) => rig.verified(call),
                    Output::Tell(_) => {
                        rig.out = vec![output];
                        told = rig.told();
                    }
                }
            }
            rig.wait(1_000);
        }
        assert_eq!(told, [(1, vec![range(1, 999), range(1_031, 4_096)])]);
    }

    #[test]
    fn a_damaged_block_takes_back_what_it_has_on_the_other_side_of_a_copy() {
        // It has 1,000 to 1,030, and a copy has taken over 1,010 to 1,024.
        // What the store names ends at the copy.
        let mut rig = Rig::new(&[], view(vec![long(1, 4_096)]));
        let mut told = Vec::new();
        let mut broken = false;
        for _ in 0..200 {
            for output in std::mem::take(&mut rig.out) {
                match output {
                    Output::Verify(call) => {
                        broken |= call.range.first() == offset(1_025);
                        let gone = [range(1_000, 1_009), range(1_025, 1_030)];
                        let gone = gone
                            .iter()
                            .find(|gone| intersect(**gone, call.range).is_some());
                        match gone.filter(|_| broken) {
                            Some(gone) => rig.reply(call, Err(RangeError::Corrupt(*gone))),
                            None => rig.verified(call),
                        }
                    }
                    Output::Tell(_) => {
                        rig.out = vec![output];
                        told = rig.told();
                    }
                }
            }
            rig.wait(1_000);
        }
        let left = vec![range(1, 999), range(1_010, 1_024), range(1_031, 4_096)];
        assert_eq!(told, [(1, left)]);
    }

    #[test]
    fn what_the_store_lacks_counts_also_when_a_copy_was_made_meanwhile() {
        // The first check is given up, and those after it find all intact.
        let mut rig = Rig::new(&[], view(vec![long(1, 1_024)]));
        let first = rig.call().expect("a call");
        rig.wait(60_000);
        rig.wait(60_000);
        let lower = rig.call().expect("a call");
        rig.told();
        // It finds a damaged record at last, and somebody else has the store
        // copy another one before that is heard.
        rig.verified(lower);
        rig.holdings
            .copied(at(rig.now), &rig.view, key(1), &mut rig.out);
        rig.reply(first, Err(RangeError::Corrupt(range(100, 100))));
        rig.out.retain(|output| matches!(output, Output::Verify(_)));
        let mut told = Vec::new();
        for _ in 0..200 {
            for output in std::mem::take(&mut rig.out) {
                match output {
                    Output::Verify(call) if call.range.contains(offset(100)) => {
                        rig.reply(call, Err(RangeError::Corrupt(range(100, 100))));
                    }
                    Output::Verify(call) => rig.verified(call),
                    Output::Tell(_) => {
                        rig.out = vec![output];
                        told.extend(rig.told());
                    }
                }
            }
            rig.wait(1_000);
        }
        assert!(!told.is_empty());
        for (_, ranges) in told {
            let gone = ranges.iter().any(|range| range.contains(offset(100)));
            assert!(!gone, "{ranges:?}");
        }
    }

    #[test]
    fn short_epochs_are_no_measure_for_a_long_one() {
        let long = long(101, 10_000_000);
        let epochs = (1..=100).map(recovered).chain([long]).collect();
        let mut rig = Rig::new(&[], view(epochs));
        for _ in 0..1_000 {
            for output in std::mem::take(&mut rig.out) {
                if let Output::Verify(call) = output {
                    if call.key == key(101) {
                        assert_eq!(call.range, range(1, crate::piece::FIRST));
                        return;
                    }
                    rig.verified(call);
                }
            }
            rig.wait(1);
        }
        panic!("the long one was not reached");
    }

    #[test]
    fn a_long_epoch_is_checked_in_pieces_that_leave_the_store_to_others() {
        // The store reads 50 records in a millisecond, or 2 of an epoch
        // whose blocks are full of other shards.
        for rate in [50, 2] {
            let end = 1_000_000;
            let mut rig = Rig::new(&[], view(vec![long(1, end)]));
            let (mut busy, mut longest, mut calls) = (0, 0, 0);
            let mut told = Vec::new();
            while told != [(1, vec![range(1, end)])] {
                let next = rig.holdings.next_deadline().expect("something is due");
                let out = std::mem::take(&mut rig.out);
                let mut call = None;
                for output in out {
                    match output {
                        Output::Verify(made) => call = Some(made),
                        Output::Tell(_) => {
                            rig.out = vec![output];
                            told = rig.told();
                        }
                    }
                }
                match call {
                    Some(call) => {
                        let range = call.range;
                        let takes = (range.last().get() - range.first().get() + 1) / rate + 1;
                        busy += takes;
                        longest = longest.max(takes);
                        calls += 1;
                        rig.now += takes;
                        rig.verified(call);
                    }
                    None => {
                        let due = (0..).find(|ms| at(rig.now + ms) >= next);
                        rig.wait(due.expect("a time"));
                    }
                }
            }
            assert!(longest <= 4_000, "{longest} ms for one piece");
            assert!(rig.now >= 2 * busy - longest, "{busy} of {} ms", rig.now);
            assert!(calls <= 10 + busy / 500, "{calls} calls in {busy} ms");
        }
    }

    #[test]
    fn a_receipt_that_is_not_about_the_call_proves_nothing() {
        let mut rig = Rig::new(&[], view(vec![recovered(1)]));
        let call = rig.call().expect("a call");
        let receipt = RepairReceipt {
            key: call.key,
            decided_at: Slot(20),
            holder: me(),
            ranges: vec![call.range],
        };
        let others = [
            RepairReceipt {
                key: key(2),
                ..receipt.clone()
            },
            RepairReceipt {
                decided_at: Slot(19),
                ..receipt.clone()
            },
            RepairReceipt {
                holder: boot(3, 3),
                ..receipt.clone()
            },
            RepairReceipt {
                ranges: vec![range(1, 9)],
                ..receipt
            },
        ];
        let mut call = Some(call);
        for other in others {
            rig.reply(call.expect("a call"), Ok(RangeDone::Verified(other)));
            assert_eq!(rig.out, []);
            rig.wait(5_000);
            call = rig.call();
        }
    }

    #[test]
    fn a_long_history_goes_out_a_payload_at_a_time() {
        let epochs = MAX_FOUND as u32 + 40;
        let mut on_record = BTreeSet::new();
        let shown = |on_record: &BTreeSet<u32>| {
            let all = (1..=epochs).map(|n| match on_record.contains(&n) {
                true => listed(recovered(n), &[range(1, 10)]),
                false => recovered(n),
            });
            view(all.collect())
        };
        let mut rig = Rig::new(&[], shown(&on_record));
        let mut proposals = Vec::new();
        let mut calls = 0;
        while on_record.len() < epochs as usize {
            // The registry takes its time: the store is through long before.
            let mut waiting = Vec::new();
            loop {
                let out = std::mem::take(&mut rig.out);
                if out.is_empty() {
                    break;
                }
                for output in out {
                    match output {
                        Output::Verify(call) => {
                            calls += 1;
                            rig.verified(call);
                        }
                        Output::Tell(commands) => waiting.push(commands),
                    }
                }
            }
            if waiting.is_empty() {
                rig.wait(30_000);
                continue;
            }
            for commands in waiting {
                proposals.push(commands.len());
                on_record.extend(commands.iter().map(|command| match command {
                    Command::Repaired { key, .. } => key.epoch.get(),
                    other => panic!("unexpected {other:?}"),
                }));
            }
            rig.show(shown(&on_record));
        }
        assert_eq!(calls, epochs, "each is asked for once");
        assert!(proposals.iter().all(|count| *count <= MAX_FOUND));
        assert!(proposals.len() <= 4, "{proposals:?}");
    }
}
