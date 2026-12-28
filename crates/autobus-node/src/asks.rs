//! What other nodes are asked about epochs that end, and how much of it at
//! once.
//!
//! When a whole cluster starts again, a node has something to ask about all of
//! its epochs at the same moment. The queue of a link has room for far less,
//! and what the voters say to each other goes through the same one. Full of
//! such requests it would keep them from agreeing on anything, so that no epoch
//! ever ended and all were asked about again and again. So only so many are out
//! at one node, and the others wait here for their turn.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use autobus_core::id::{EpochKey, NodeId};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Reply, Request};

/// How many may be out at one node. The queue of a link takes several times as
/// many, but whatever is ahead of the voters' messages there holds them up, and
/// a seal has two answers, which share a queue with them on the way back.
const MOST: usize = 128;

/// How long one counts as out if nothing answers it. Much longer than an answer
/// takes from a node with a lot to do: with room for more before the first are
/// answered, the queues there would only grow.
const OUT: Duration = Duration::from_secs(5);

/// How long a node is asked nothing more after a request did not leave.
const UNSENT_PAUSE: Duration = Duration::from_millis(500);

/// How long one may wait here. An answer to a call is waited for from when it
/// was made, so one that leaves late might as well not leave.
const LATE: Duration = Duration::from_secs(3);

/// What the answer to a request is known by.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Ask {
    Seal(EpochKey),
    Stop(EpochKey),
    Call(u64),
}

impl Ask {
    fn of(request: &Request) -> Option<Self> {
        match request {
            Request::Seal(seal) => Some(Self::Seal(seal.member.key)),
            Request::Stop(stop) => Some(Self::Stop(stop.key)),
            Request::Verify(call) => Some(Self::Call(call.id)),
            Request::Repair(repair) => Some(Self::Call(repair.call.id)),
            Request::Store(_) | Request::Commit(_) | Request::Fetch(_) | Request::Count(_) => None,
        }
    }

    // A fence is only the first half of what a seal is answered with.
    fn answered_by(reply: &Reply) -> Option<Self> {
        match reply {
            Reply::Sealed(answer) => Some(Self::Seal(answer.fence.key)),
            Reply::SealBehind { member, .. } => Some(Self::Seal(member.key)),
            Reply::Stopped { key, .. }
            | Reply::StopBehind { key, .. }
            | Reply::Exited { key, .. } => Some(Self::Stop(*key)),
            Reply::Range(reply) => Some(Self::Call(reply.call.id)),
            Reply::Fenced(_) | Reply::Store { .. } | Reply::Durable { .. } => None,
        }
    }
}

#[derive(Debug, Default)]
struct Asked {
    // With the time at which each left.
    out: BTreeMap<Ask, MonoTime>,
    // In the order in which they came, with the time of that.
    waiting: VecDeque<(MonoTime, Ask)>,
    // What those ask, as it was put last.
    listed: BTreeMap<Ask, Request>,
    // Nothing leaves before this.
    paused: Option<MonoTime>,
}

impl Asked {
    fn has_room(&mut self, now: MonoTime, most: usize) -> bool {
        if self.paused.is_some_and(|until| now < until) {
            return false;
        }
        self.paused = None;
        if self.out.len() >= most {
            self.out.retain(|_, left| now.saturating_since(*left) < OUT);
        }
        self.out.len() < most
    }
}

/// What is out at each node, and what waits for that.
#[derive(Debug)]
pub(crate) struct Asks {
    nodes: BTreeMap<NodeId, Asked>,
    most: usize,
}

impl Default for Asks {
    fn default() -> Self {
        Self::with_most(MOST)
    }
}

impl Asks {
    /// With room for `most` at each node.
    pub(crate) fn with_most(most: usize) -> Self {
        Self {
            nodes: BTreeMap::new(),
            most,
        }
    }

    /// Returns `request` if it may leave now. Otherwise it is kept, unless the
    /// same is on its way already.
    pub(crate) fn ask(&mut self, now: MonoTime, to: NodeId, request: Request) -> Option<Request> {
        let Some(ask) = Ask::of(&request) else {
            return Some(request);
        };
        let asked = self.nodes.entry(to).or_default();
        if asked.waiting.is_empty() && asked.has_room(now, self.most) {
            asked.out.insert(ask, now);
            return Some(request);
        }
        if !asked.out.contains_key(&ask) && asked.listed.insert(ask, request).is_none() {
            asked.waiting.push_back((now, ask));
        }
        None
    }

    /// `request` did not leave for `to`. Its link is gone, or takes no more
    /// for now.
    pub(crate) fn unsent(&mut self, now: MonoTime, to: NodeId, request: &Request) {
        if let Some(ask) = Ask::of(request)
            && let Some(asked) = self.nodes.get_mut(&to)
        {
            asked.out.remove(&ask);
            asked.paused = Some(now + UNSENT_PAUSE);
        }
    }

    /// A connection with `node` is gone, and answers with it.
    pub(crate) fn link_down(&mut self, node: NodeId) {
        if let Some(asked) = self.nodes.get_mut(&node) {
            asked.out.clear();
        }
    }

    /// `node` said something that may be an answer.
    pub(crate) fn answered(&mut self, node: NodeId, reply: &Reply) {
        if let Some(ask) = Ask::answered_by(reply)
            && let Some(asked) = self.nodes.get_mut(&node)
        {
            asked.out.remove(&ask);
        }
    }

    /// Takes the next one that may leave, with whether it still should: it may
    /// have waited too long. Those that are not `wanted` any more are dropped.
    /// Their epoch may be over, and then nobody would answer them.
    pub(crate) fn next(
        &mut self,
        now: MonoTime,
        wanted: impl Fn(&Request) -> bool,
    ) -> Option<(NodeId, Request, bool)> {
        self.nodes.iter_mut().find_map(|(node, asked)| {
            while !asked.waiting.is_empty() && asked.has_room(now, self.most) {
                let (since, ask) = asked.waiting.pop_front()?;
                let request = asked.listed.remove(&ask)?;
                if !wanted(&request) {
                    continue;
                }
                let is_late = matches!(ask, Ask::Call(_)) && now.saturating_since(since) >= LATE;
                if !is_late {
                    asked.out.insert(ask, now);
                }
                return Some((*node, request, !is_late));
            }
            None
        })
    }

    /// When there is room for one that waits even if nobody answers.
    pub(crate) fn next_deadline(&self) -> Option<MonoTime> {
        let held_up = self.nodes.values();
        let held_up = held_up.filter(|asked| !asked.waiting.is_empty());
        held_up
            .filter_map(|asked| {
                let first = asked.out.values().min().map(|left| *left + OUT);
                asked.paused.or(first)
            })
            .min()
    }
}

#[cfg(test)]
impl Asks {
    /// How many wait, and the most that are out at one node.
    pub(crate) fn count(&self) -> (usize, usize) {
        let nodes = self.nodes.values();
        let out = nodes.clone().map(|asked| asked.out.len());
        let waiting = nodes.map(|asked| asked.waiting.len());
        (waiting.sum(), out.max().unwrap_or(0))
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Member, Slot};
    use autobus_core::registry::{FenceReceipt, SealAnswer};
    use autobus_core::wire::{RangeCall, Seal, Stop};

    use super::*;
    use crate::holdings::tests::{key, me, range};

    const FIRST: NodeId = NodeId(2);
    const SECOND: NodeId = NodeId(3);

    fn at(ms: u64) -> MonoTime {
        MonoTime::from_millis(ms)
    }

    fn member(epoch: u32) -> Member {
        Member {
            key: key(epoch),
            replica: me(),
            sequencer: me(),
        }
    }

    fn seal(epoch: u32, slot: u64) -> Request {
        Request::Seal(Seal {
            member: member(epoch),
            required_slot: Slot(slot),
        })
    }

    fn call(id: u64) -> Request {
        Request::Verify(RangeCall {
            id,
            to: me(),
            key: key(1),
            required_slot: Slot(1),
            decision: None,
            range: range(1, 1),
            timeout_ms: 1,
        })
    }

    fn fence(epoch: u32) -> FenceReceipt {
        FenceReceipt {
            key: key(epoch),
            member: me(),
            answered_by: me(),
            applied: Slot(1),
        }
    }

    fn sealed(epoch: u32) -> Reply {
        Reply::Sealed(SealAnswer {
            fence: fence(epoch),
            tail: None,
        })
    }

    // Asks `FIRST` for as many seals as may be out, from epoch 1 on.
    fn full(now: MonoTime) -> Asks {
        let mut asks = Asks::default();
        for epoch in 1..=MOST as u32 {
            let request = seal(epoch, 1);
            assert_eq!(asks.ask(now, FIRST, request.clone()), Some(request));
        }
        asks
    }

    // All that leaves at `now`.
    fn leaving(asks: &mut Asks, now: MonoTime) -> Vec<(NodeId, Request, bool)> {
        std::iter::from_fn(|| asks.next(now, |_| true)).collect()
    }

    #[test]
    fn with_room_everything_leaves_at_once_also_if_it_is_asked_again() {
        let mut asks = Asks::default();
        for _ in 0..3 {
            for epoch in 1..=MOST as u32 / 2 {
                let request = seal(epoch, 1);
                assert_eq!(asks.ask(at(0), FIRST, request.clone()), Some(request));
            }
        }
        assert_eq!(leaving(&mut asks, at(0)), []);
        assert_eq!(asks.next_deadline(), None);
    }

    #[test]
    fn what_has_no_room_waits_for_an_answer_and_keeps_its_place() {
        let mut asks = full(at(0));
        let first = MOST as u32 + 1;
        for epoch in [first, first + 1, first, first + 2] {
            assert_eq!(asks.ask(at(1), FIRST, seal(epoch, 1)), None);
        }
        // What is out is not asked for a second time, and another node has
        // room of its own.
        assert_eq!(asks.ask(at(1), FIRST, seal(1, 1)), None);
        assert_eq!(asks.ask(at(1), SECOND, seal(1, 1)), Some(seal(1, 1)));
        assert_eq!(leaving(&mut asks, at(2)), []);
        // It is put as it was asked last.
        assert_eq!(asks.ask(at(2), FIRST, seal(first + 1, 9)), None);
        // Neither the first half of an answer makes room, nor what another
        // node says, nor what nobody asked.
        asks.answered(FIRST, &Reply::Fenced(fence(1)));
        asks.answered(SECOND, &sealed(1));
        asks.answered(FIRST, &sealed(first + 5));
        assert_eq!(leaving(&mut asks, at(3)), []);
        asks.answered(FIRST, &sealed(7));
        assert_eq!(leaving(&mut asks, at(4)), [(FIRST, seal(first, 1), true)]);
        // Whoever comes now is behind those that wait, room or not.
        asks.answered(FIRST, &sealed(8));
        assert_eq!(asks.ask(at(5), FIRST, seal(first + 3, 1)), None);
        for epoch in 9..12 {
            asks.answered(FIRST, &sealed(epoch));
        }
        let rest = [(first + 1, 9), (first + 2, 1), (first + 3, 1)];
        let rest = rest.map(|(epoch, slot)| (FIRST, seal(epoch, slot), true));
        assert_eq!(leaving(&mut asks, at(6)), rest);
    }

    #[test]
    fn what_nobody_wants_any_more_takes_no_place() {
        let mut asks = full(at(0));
        let first = MOST as u32 + 1;
        for epoch in first..first + 5 {
            assert_eq!(asks.ask(at(1), FIRST, seal(epoch, 1)), None);
        }
        asks.answered(FIRST, &sealed(1));
        let wanted = |request: &Request| {
            [first + 2, first + 4]
                .map(|it| seal(it, 1))
                .contains(request)
        };
        let next = asks.next(at(2), wanted);
        assert_eq!(next, Some((FIRST, seal(first + 2, 1), true)));
        assert_eq!(asks.next(at(2), wanted), None);
        assert_eq!(asks.count(), (2, MOST));
        asks.answered(FIRST, &sealed(2));
        let next = asks.next(at(2), wanted);
        assert_eq!(next, Some((FIRST, seal(first + 4, 1), true)));
        // One that was dropped can be asked again.
        asks.answered(FIRST, &sealed(3));
        assert_eq!(asks.ask(at(3), FIRST, seal(first, 1)), Some(seal(first, 1)));
    }

    #[test]
    fn each_kind_of_request_has_its_answers() {
        let stop = |epoch| {
            Request::Stop(Stop {
                key: key(epoch),
                sequencer: me(),
                required_slot: Slot(1),
            })
        };
        let behind = Reply::SealBehind {
            member: member(1),
            applied: Slot(1),
        };
        let stopped = Reply::StopBehind {
            key: key(1),
            sequencer: me(),
            applied: Slot(1),
        };
        for (request, other, reply) in [
            (seal(1, 1), stop(1), behind),
            (stop(1), seal(1, 1), stopped),
        ] {
            let mut asks = Asks::default();
            for asked in [request, other.clone()] {
                assert!(asks.ask(at(0), FIRST, asked).is_some());
            }
            asks.answered(FIRST, &reply);
            let left: Vec<_> = asks.nodes[&FIRST].out.keys().copied().collect();
            assert_eq!(left, Vec::from_iter(Ask::of(&other)));
        }
    }

    #[test]
    fn without_an_answer_there_is_room_after_a_while() {
        let mut asks = full(at(0));
        assert_eq!(asks.next_deadline(), None);
        assert_eq!(asks.ask(at(10), FIRST, seal(1_000, 1)), None);
        assert_eq!(asks.next_deadline(), Some(at(5_000)));
        assert_eq!(leaving(&mut asks, at(4_999)), []);
        let left = [(FIRST, seal(1_000, 1), true)];
        assert_eq!(leaving(&mut asks, at(5_000)), left);
        assert_eq!(asks.next_deadline(), None);
    }

    #[test]
    fn a_link_that_takes_nothing_is_left_alone_for_a_while() {
        let mut asks = full(at(0));
        assert_eq!(asks.ask(at(0), FIRST, seal(1_000, 1)), None);
        asks.unsent(at(10), FIRST, &seal(5, 1));
        let due = at(10) + UNSENT_PAUSE;
        assert_eq!(asks.next_deadline(), Some(due));
        // Not even what comes up now, for which there is room.
        assert_eq!(asks.ask(at(11), FIRST, seal(1_001, 1)), None);
        assert_eq!(leaving(&mut asks, at(12)), []);
        assert_eq!(leaving(&mut asks, due).len(), 1);
    }

    #[test]
    fn answers_do_not_come_over_a_link_that_is_gone() {
        let mut asks = full(at(0));
        for epoch in 1_000..1_010 {
            assert_eq!(asks.ask(at(0), FIRST, seal(epoch, 1)), None);
        }
        asks.link_down(SECOND);
        assert_eq!(leaving(&mut asks, at(1)), []);
        asks.link_down(FIRST);
        assert_eq!(leaving(&mut asks, at(1)).len(), 10);
    }

    #[test]
    fn a_call_that_waited_too_long_takes_no_room() {
        let mut asks = full(at(0));
        for (id, since) in [(1, 0), (2, 1)] {
            assert_eq!(asks.ask(at(since), FIRST, call(id)), None);
        }
        assert_eq!(asks.ask(at(0), FIRST, seal(1_000, 1)), None);
        asks.answered(FIRST, &sealed(1));
        let left = leaving(&mut asks, at(0) + LATE);
        assert_eq!(left, [(FIRST, call(1), false), (FIRST, call(2), true)]);
        asks.answered(FIRST, &sealed(2));
        // How long a seal waits makes no difference to its answer.
        let left = leaving(&mut asks, at(10) + LATE);
        assert_eq!(left, [(FIRST, seal(1_000, 1), true)]);
    }
}
