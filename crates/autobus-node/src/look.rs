//! Who has a stretch of an epoch, asked of the nodes themselves.
//!
//! The registry knows who should have it, and what nodes said they lack.
//! Before an operator gives records up, every node that may hold them reads
//! them once more. One that finds a part damaged names it, and is asked about
//! the rest.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use autobus_core::id::{EpochKey, Incarnation, NodeId, Slot};
use autobus_core::ingress::Holding;
use autobus_core::range::{OffsetRange, intersect, union, without};
use autobus_core::registry::RegistryView;
use autobus_core::time::MonoTime;
use autobus_core::wire::{DecisionRef, RangeCall, RangeDone, RangeError, RangeReply};

/// The calls made here are numbered from this one up to those of
/// [`Mend`](crate::mend::Mend). The coordinator counts from one.
pub(crate) const FIRST_CALL: u64 = 1 << 61;

/// How long all of it may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// When to ask a node again that is busy or behind.
const ASK_AGAIN: Duration = Duration::from_millis(250);

/// How often one node is asked. A disk with more holes than that has no
/// answer.
const MAX_CALLS: u32 = 64;

/// The calls of all looks, numbered one after the other.
#[derive(Debug, Default)]
pub(crate) struct Calls(u64);

/// One question that is being answered.
pub(crate) struct Look {
    key: EpochKey,
    required: Slot,
    decision: DecisionRef,
    until: MonoTime,
    nodes: BTreeMap<NodeId, Asked>,
}

struct Asked {
    boot: Incarnation,
    // What it was not asked about yet, and what it has.
    todo: Vec<OffsetRange>,
    has: Vec<OffsetRange>,
    call: Option<RangeCall>,
    again: MonoTime,
    count: u32,
    is_silent: bool,
}

impl Asked {
    fn is_done(&self) -> bool {
        self.is_silent || (self.call.is_none() && self.todo.is_empty())
    }
}

impl Look {
    /// A look for `range` of the epoch `key`, or `None` while the epoch has
    /// no end.
    pub(crate) fn new(
        now: MonoTime,
        view: &RegistryView,
        key: EpochKey,
        range: OffsetRange,
    ) -> Option<Self> {
        let epoch = view.epoch(key)?;
        let decision = epoch.decision.as_ref()?;
        // Nobody has what is trimmed, lost or behind the end.
        let kept = epoch.kept(vec![range]);
        let generation = view.active_generation()?;
        let may_hold = |range: &OffsetRange| epoch.may_hold(*range);
        let nodes: BTreeSet<NodeId> = kept.iter().flat_map(may_hold).collect();
        let nodes = nodes.into_iter().map(|node| {
            let boot = view.incarnation(node);
            let up = view.nodes.get(&node).is_some_and(|node| node.up);
            let hears =
                |boot: &Incarnation| boot.generation == generation && !view.is_shut_out(*boot);
            let boot = boot.filter(|boot| up && hears(boot));
            let asked = Asked {
                boot: boot.unwrap_or(Incarnation {
                    generation,
                    node,
                    boot_slot: Slot(0),
                }),
                todo: kept.clone(),
                has: Vec::new(),
                call: None,
                again: now,
                count: 0,
                is_silent: boot.is_none(),
            };
            (node, asked)
        });
        Some(Self {
            key,
            required: epoch.recovered.unwrap_or(Slot(0)).max(decision.decided_at),
            decision: DecisionRef {
                decided_at: decision.decided_at,
                version: decision.version,
            },
            until: now + TIMEOUT,
            nodes: nodes.collect(),
        })
    }

    /// Whether `reply` answers a call of a look.
    pub(crate) fn asked(reply: &RangeReply) -> bool {
        (FIRST_CALL..FIRST_CALL << 1).contains(&reply.call.id)
    }

    /// When to call [`step`](Self::step) at the latest.
    pub(crate) fn next_deadline(&self) -> MonoTime {
        let nodes = self.nodes.values();
        let waits = nodes.filter(|asked| !asked.is_done() && asked.call.is_none());
        let again = waits.map(|asked| asked.again).min();
        again.map_or(self.until, |again| again.min(self.until))
    }

    /// The calls that are due.
    pub(crate) fn step(&mut self, now: MonoTime, calls: &mut Calls) -> Vec<RangeCall> {
        let mut out = Vec::new();
        for asked in self.nodes.values_mut() {
            if now >= self.until && !asked.is_done() {
                asked.is_silent = true;
            }
            if asked.is_done() || asked.call.is_some() || now < asked.again {
                continue;
            }
            if asked.count >= MAX_CALLS {
                asked.is_silent = true;
                continue;
            }
            let Some(range) = asked.todo.pop() else {
                continue;
            };
            let call = RangeCall {
                id: FIRST_CALL + calls.0,
                to: asked.boot,
                key: self.key,
                required_slot: self.required,
                decision: Some(self.decision),
                range,
                timeout_ms: self.until.saturating_since(now).as_millis() as u64,
            };
            calls.0 += 1;
            asked.count += 1;
            asked.call = Some(call);
            out.push(call);
        }
        out
    }

    /// Takes an answer, if it is one to a call of this look.
    pub(crate) fn on_reply(&mut self, now: MonoTime, reply: &RangeReply) {
        let asked = self.nodes.get_mut(&reply.call.to.node);
        let Some(asked) = asked.filter(|asked| asked.call == Some(reply.call)) else {
            return;
        };
        asked.call = None;
        let range = reply.call.range;
        match &reply.result {
            Ok(RangeDone::Verified(receipt))
                if receipt.holder == asked.boot
                    && receipt.ranges.iter().any(|held| held.covers(&range)) =>
            {
                asked.has.push(range);
            }
            // One part is named. What the rest is like is still to be asked.
            Err(RangeError::Unavailable(gap) | RangeError::Corrupt(gap))
                if intersect(*gap, range).is_some() =>
            {
                asked.todo.extend(without(&[range], &[*gap]));
            }
            Err(RangeError::Busy | RangeError::RepairBusy | RangeError::Behind { .. }) => {
                asked.todo.push(range);
                asked.again = now + ASK_AGAIN;
            }
            _ => asked.is_silent = true,
        }
    }

    /// What every node said, once all of them did or their time is up.
    pub(crate) fn finish(&self) -> Option<Vec<Holding>> {
        if !self.nodes.values().all(Asked::is_done) {
            return None;
        }
        let said = self.nodes.iter().map(|(node, asked)| Holding {
            node: *node,
            has: (!asked.is_silent).then(|| union(asked.has.clone())),
        });
        Some(said.collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use autobus_core::range::LossRange;
    use autobus_core::registry::{EpochView, NodeState, Phase, RepairReceipt};

    use super::*;
    use crate::holdings::tests::{at, boot, key, me, range, recovered, view};

    // Nodes 1 and 2 have the epoch on record, and so has node 3 as a member.
    fn nodes(epoch: EpochView) -> RegistryView {
        let mut view = view(vec![epoch]);
        let nodes = Arc::make_mut(&mut view.nodes);
        let mine = nodes[&me().node].clone();
        for node in [1, 2, 4] {
            let mut other = mine.clone();
            other.boot = Some(Slot(node));
            nodes.insert(NodeId(node), other);
        }
        view
    }

    struct Rig {
        look: Look,
        calls: Calls,
        now: u64,
        out: Vec<RangeCall>,
    }

    impl Rig {
        fn new(view: &RegistryView, range: OffsetRange) -> Self {
            let look = Look::new(at(0), view, key(1), range).expect("it has an end");
            let mut rig = Self {
                look,
                calls: Calls::default(),
                now: 0,
                out: Vec::new(),
            };
            rig.wait(0);
            rig
        }

        fn wait(&mut self, ms: u64) {
            self.now += ms;
            let now = at(self.now);
            self.out.extend(self.look.step(now, &mut self.calls));
            let is_done = self.look.finish().is_some();
            assert!(is_done || self.look.next_deadline() > now);
        }

        // Has `node` answer what it was asked, by `answer`, until it is asked
        // no more. Returns what it was asked about.
        fn answer(
            &mut self,
            node: u64,
            answer: impl Fn(OffsetRange) -> Result<(), RangeError>,
        ) -> Vec<OffsetRange> {
            let mut asked = Vec::new();
            while let Some(at_) = self.out.iter().position(|call| call.to.node.0 == node) {
                let call = self.out.remove(at_);
                asked.push(call.range);
                let receipt = RepairReceipt {
                    key: call.key,
                    decided_at: Slot(20),
                    holder: call.to,
                    ranges: vec![call.range],
                };
                let result = answer(call.range).map(|()| RangeDone::Verified(receipt));
                let reply = RangeReply { call, result };
                assert!(Look::asked(&reply) && !crate::mend::Mend::asked(&reply));
                assert!(!crate::holdings::Holdings::asked(&reply));
                self.look.on_reply(at(self.now), &reply);
                self.wait(0);
            }
            asked
        }

        fn said(&self) -> Option<Vec<(u64, Option<Vec<OffsetRange>>)>> {
            let said = self.look.finish()?;
            let said = said.into_iter().map(|held| (held.node.0, held.has));
            Some(said.collect())
        }
    }

    // A store that has all but `holes`, and names the first.
    fn without_some(holes: &[OffsetRange]) -> impl Fn(OffsetRange) -> Result<(), RangeError> {
        move |range| {
            let hole = holes.iter().find(|hole| intersect(**hole, range).is_some());
            hole.map_or(Ok(()), |hole| Err(RangeError::Corrupt(*hole)))
        }
    }

    #[test]
    fn every_node_that_may_have_it_says_which_parts_it_has() {
        let mut rig = Rig::new(&nodes(recovered(1)), range(2, 9));
        assert_eq!(rig.answer(1, |_| Ok(())), [range(2, 9)]);
        assert_eq!(rig.said(), None);
        let holes = [range(3, 3), range(6, 7)];
        rig.answer(2, without_some(&holes));
        rig.answer(3, without_some(&[range(1, 10)]));
        let parts = vec![range(2, 2), range(4, 5), range(8, 9)];
        let said = vec![
            (1, Some(vec![range(2, 9)])),
            (2, Some(parts)),
            (3, Some(vec![])),
        ];
        assert_eq!(rig.said(), Some(said));
        assert!(rig.out.is_empty(), "node 4 is not on record: {:?}", rig.out);
    }

    #[test]
    fn a_node_that_does_not_say_is_not_taken_to_have_nothing() {
        let mut down = nodes(recovered(1));
        let known = Arc::make_mut(&mut down.nodes);
        known.get_mut(&NodeId(1)).expect("node 1").up = false;
        let mut rig = Rig::new(&down, range(2, 9));
        // One that is busy is asked again, and one that is not done when the
        // time is up said nothing, also not of what it has.
        assert_eq!(rig.answer(2, |_| Err(RangeError::Busy)), [range(2, 9)]);
        rig.wait(249);
        assert!(rig.out.iter().all(|call| call.to.node.0 == 3));
        rig.wait(1);
        assert_eq!(rig.answer(2, |_| Ok(())), [range(2, 9)]);
        rig.wait(29_749);
        assert_eq!(rig.said(), None);
        rig.wait(1);
        let said = vec![(1, None), (2, Some(vec![range(2, 9)])), (3, None)];
        assert_eq!(rig.said(), Some(said));

        // Nor is one whose disk fails, or that names a gap elsewhere.
        for error in [RangeError::Io, RangeError::Corrupt(range(1, 1))] {
            let mut rig = Rig::new(&nodes(recovered(1)), range(2, 9));
            for node in 1..=3 {
                rig.answer(node, |_| Err(error));
            }
            assert_eq!(rig.said(), Some(vec![(1, None), (2, None), (3, None)]));
        }
        // Nor one with more holes than anybody wants to hear of.
        let mut long = recovered(1);
        let end = autobus_core::id::Offset::new(1_000).expect("offset");
        long.decision.as_mut().expect("an end").end = end;
        long.durable = vec![end; 3];
        let mut rig = Rig::new(&nodes(long), range(1, 1_000));
        let odd = |range: OffsetRange| {
            let first = range.first().get() | 1;
            let hole = crate::holdings::tests::range(first, first);
            let is_in = first <= range.last().get();
            if is_in {
                Err(RangeError::Corrupt(hole))
            } else {
                Ok(())
            }
        };
        assert_eq!(rig.answer(3, odd).len(), MAX_CALLS as usize);
        for node in [1, 2] {
            rig.answer(node, |_| Ok(()));
        }
        assert_eq!(rig.said().expect("all have answered")[2], (3, None));
    }

    #[test]
    fn nobody_is_asked_about_what_nobody_can_have() {
        let mut epoch = recovered(1);
        let decision = epoch.decision.as_mut().expect("an end");
        decision.losses = vec![LossRange::bounded(range(3, 4))];
        epoch.floor = autobus_core::id::Offset::new(1).expect("offset");
        let mut rig = Rig::new(&nodes(epoch.clone()), range(1, 30));
        let mut asked = rig.answer(1, |_| Ok(()));
        asked.sort_unstable();
        assert_eq!(asked, [range(2, 2), range(5, 10)]);
        // Of a stretch that is lost already nobody is named.
        assert_eq!(
            Rig::new(&nodes(epoch.clone()), range(3, 4)).said(),
            Some(vec![])
        );
        // And an epoch without an end has none to give up.
        (epoch.phase, epoch.decision) = (Phase::Open, None);
        assert!(Look::new(at(0), &nodes(epoch), key(1), range(1, 2)).is_none());

        // A node that is shut out is on record, and nothing is asked of it.
        let mut out = nodes(recovered(1));
        let known = Arc::make_mut(&mut out.nodes);
        known.get_mut(&NodeId(1)).expect("node 1").state = NodeState::Blocked;
        let mut rig = Rig::new(&out, range(2, 9));
        assert_eq!(rig.answer(1, |_| Ok(())), []);
        for node in [2, 3] {
            rig.answer(node, |_| Ok(()));
        }
        assert_eq!(rig.said().expect("all have answered")[0], (1, None));
        assert_eq!(rig.look.nodes[&NodeId(2)].boot, boot(2, 2));
    }
}
