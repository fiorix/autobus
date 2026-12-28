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
use autobus_core::wire::{RangeCall, Repair, Reply, Request};

use crate::look;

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
            Request::Verify(call) => Self::call(call.id),
            Request::Repair(repair) => Self::call(repair.call.id),
            Request::Store(_) | Request::Commit(_) | Request::Fetch(_) | Request::Count(_) => None,
        }
    }

    // A fence is only the first half of what a seal is answered with. It frees
    // no place.
    fn answered_by(reply: &Reply) -> Option<Self> {
        match reply {
            Reply::Sealed(answer) => Some(Self::Seal(answer.fence.key)),
            Reply::SealBehind { member, .. } => Some(Self::Seal(member.key)),
            Reply::Stopped { key, .. }
            | Reply::StopBehind { key, .. }
            | Reply::Exited { key, .. } => Some(Self::Stop(*key)),
            Reply::Range(reply) => Self::call(reply.call.id),
            Reply::Fenced(_) | Reply::Store { .. } | Reply::Durable { .. } => None,
        }
    }

    // Everybody but the coordinator numbers its calls from there on. Those take
    // no turns here, and what is said to them is no answer to one that does.
    fn call(id: u64) -> Option<Self> {
        (id < look::FIRST_CALL).then_some(Self::Call(id))
    }
}

/// The call in `request`, if it is one.
pub(crate) fn call_in(request: &Request) -> Option<&RangeCall> {
    match request {
        Request::Verify(call) | Request::Repair(Repair { call, .. }) => Some(call),
        _ => None,
    }
}

// When a request left, and on which connection, once the transport has said.
#[derive(Clone, Copy, Debug)]
struct Left {
    at: MonoTime,
    link: Option<u64>,
}

impl Left {
    fn is_over(&self, now: MonoTime) -> bool {
        now.saturating_since(self.at) >= OUT
    }
}

#[derive(Debug, Default)]
struct Asked {
    out: BTreeMap<Ask, Left>,
    // In the order in which they came.
    waiting: VecDeque<Ask>,
    // What those ask, as it was put last.
    listed: BTreeMap<Ask, Request>,
    // Nothing leaves before this.
    paused: Option<MonoTime>,
    // Since when it could have answered and has not, and whether it was said that
    // those which wait are to be counted as asked.
    owes: Option<MonoTime>,
    is_told: bool,
    // When something was let leave last, whether it then did or not.
    last: Option<MonoTime>,
}

impl Asked {
    fn has_room(&mut self, now: MonoTime, most: usize) -> bool {
        if self.paused.is_some_and(|until| now < until) {
            return false;
        }
        self.paused = None;
        if self.out.len() >= most {
            self.out.retain(|_, left| !left.is_over(now));
        }
        self.out.len() < most
    }

    // Whether an answer to something can still come.
    fn is_awaited(&self, now: MonoTime) -> bool {
        self.out.values().any(|left| !left.is_over(now))
    }

    // Something is asked, and nothing waits. If that is the first for a while,
    // the silence of the node until now says nothing. One whose link is gone is
    // asked again and again.
    fn wakes(&mut self, now: MonoTime) {
        let last = self.last;
        if last.is_some_and(|last| now.saturating_since(last) >= OUT * 2) {
            (self.owes, self.is_told) = (None, false);
        }
    }

    fn leaves(&mut self, now: MonoTime, ask: Ask) {
        self.last = Some(now);
        self.out.insert(
            ask,
            Left {
                at: now,
                link: None,
            },
        );
        self.owes.get_or_insert(now);
    }

    fn is_deaf(&self, now: MonoTime) -> bool {
        let owes = self.owes;
        owes.is_some_and(|since| now.saturating_since(since) >= OUT)
    }

    fn calls(&self) -> impl Iterator<Item = RangeCall> {
        self.listed.values().filter_map(call_in).copied()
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
        // One that had no answer in time is asked for once more.
        if asked.out.get(&ask).is_some_and(|left| left.is_over(now)) {
            asked.out.remove(&ask);
        }
        if asked.waiting.is_empty() && asked.has_room(now, self.most) {
            asked.wakes(now);
            asked.leaves(now, ask);
            return Some(request);
        }
        if !asked.out.contains_key(&ask) && asked.listed.insert(ask, request).is_none() {
            asked.waiting.push_back(ask);
        }
        None
    }

    /// `request`, which this let leave for `to`, did not. Its link is gone, or
    /// takes no more for now.
    pub(crate) fn unsent(&mut self, now: MonoTime, to: NodeId, request: &Request) {
        if let Some(ask) = Ask::of(request)
            && let Some(asked) = self.nodes.get_mut(&to)
        {
            asked.out.remove(&ask);
            asked.paused = Some(now + UNSENT_PAUSE);
        }
    }

    /// `request` left for `to` on connection `link`.
    pub(crate) fn sent(&mut self, to: NodeId, request: &Request, link: u64) {
        if let Some(ask) = Ask::of(request)
            && let Some(asked) = self.nodes.get_mut(&to)
            && let Some(left) = asked.out.get_mut(&ask)
        {
            left.link = Some(link);
        }
    }

    /// Connection `link` with `node` is gone, and with it the answers to what
    /// left on it.
    pub(crate) fn link_down(&mut self, node: NodeId, link: u64) {
        if let Some(asked) = self.nodes.get_mut(&node) {
            asked.out.retain(|_, left| left.link != Some(link));
        }
    }

    /// `node` said something that may be an answer. If it counted as deaf until
    /// then, this returns the calls that wait only for their turn from now on.
    pub(crate) fn answered(
        &mut self,
        now: MonoTime,
        node: NodeId,
        reply: &Reply,
    ) -> Vec<RangeCall> {
        let ask = Ask::answered_by(reply);
        if ask.is_none() && !matches!(reply, Reply::Fenced(_)) {
            return Vec::new();
        }
        let Some(asked) = self.nodes.get_mut(&node) else {
            return Vec::new();
        };
        let was_deaf = asked.is_deaf(now);
        if let Some(ask) = ask {
            asked.out.remove(&ask);
        }
        asked.owes = asked.is_awaited(now).then_some(now);
        asked.is_told = false;
        // Many can wait, and most answers come from a node that is not deaf.
        if was_deaf {
            asked.calls().collect()
        } else {
            Vec::new()
        }
    }

    /// Whether `node` answers nothing of what it is asked. What waits for it
    /// then waits for its answers just as well as what left.
    pub(crate) fn is_deaf(&self, now: MonoTime, node: NodeId) -> bool {
        let asked = self.nodes.get(&node);
        asked.is_some_and(|asked| asked.is_deaf(now))
    }

    /// The calls that wait for nodes which have become deaf since this was
    /// asked last.
    pub(crate) fn unheard(&mut self, now: MonoTime) -> Vec<RangeCall> {
        let mut calls = Vec::new();
        for asked in self.nodes.values_mut() {
            if !asked.is_told && !asked.waiting.is_empty() && asked.is_deaf(now) {
                asked.is_told = true;
                calls.extend(asked.calls());
            }
        }
        calls
    }

    /// Takes the next one that may leave. Those that are not `wanted` any more
    /// are dropped. Their epoch may be over, and then nobody would answer them.
    pub(crate) fn next(
        &mut self,
        now: MonoTime,
        wanted: impl Fn(&Request) -> bool,
    ) -> Option<(NodeId, Request)> {
        self.nodes.iter_mut().find_map(|(node, asked)| {
            while !asked.waiting.is_empty() && asked.has_room(now, self.most) {
                let ask = asked.waiting.pop_front()?;
                let request = asked.listed.remove(&ask)?;
                if !wanted(&request) {
                    continue;
                }
                asked.leaves(now, ask);
                return Some((*node, request));
            }
            None
        })
    }

    /// When there is room for one that waits, or its node counts as deaf, even
    /// if nobody answers.
    pub(crate) fn next_deadline(&self) -> Option<MonoTime> {
        let held_up = self.nodes.values();
        let held_up = held_up.filter(|asked| !asked.waiting.is_empty());
        held_up
            .filter_map(|asked| {
                let first = asked.out.values().map(|left| left.at + OUT).min();
                let deaf = asked.owes.filter(|_| !asked.is_told);
                let deaf = deaf.map(|since| since + OUT);
                [asked.paused.or(first), deaf].into_iter().flatten().min()
            })
            .min()
    }
}

#[cfg(test)]
impl Asks {
    /// The requests that wait for their turn, and not for a node that answers
    /// nothing.
    pub(crate) fn in_turn(&self) -> impl Iterator<Item = &Request> {
        let nodes = self.nodes.values().filter(|asked| !asked.is_told);
        nodes.flat_map(|asked| asked.listed.values())
    }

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

    use autobus_core::wire::{RangeError, RangeReply, Seal, Stop};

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

    // What a holder says to the call in `request`.
    fn answered(request: &Request) -> Reply {
        let call = *call_in(request).expect("a call");
        let result = Err(RangeError::Busy);
        Reply::Range(Box::new(RangeReply { call, result }))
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
    fn leaving(asks: &mut Asks, now: MonoTime) -> Vec<(NodeId, Request)> {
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
        asks.answered(at(0), FIRST, &Reply::Fenced(fence(1)));
        asks.answered(at(0), SECOND, &sealed(1));
        asks.answered(at(0), FIRST, &sealed(first + 5));
        assert_eq!(leaving(&mut asks, at(3)), []);
        asks.answered(at(0), FIRST, &sealed(7));
        assert_eq!(leaving(&mut asks, at(4)), [(FIRST, seal(first, 1))]);
        // Whoever comes now is behind those that wait, room or not.
        asks.answered(at(0), FIRST, &sealed(8));
        assert_eq!(asks.ask(at(5), FIRST, seal(first + 3, 1)), None);
        for epoch in 9..12 {
            asks.answered(at(0), FIRST, &sealed(epoch));
        }
        let rest = [(first + 1, 9), (first + 2, 1), (first + 3, 1)];
        let rest = rest.map(|(epoch, slot)| (FIRST, seal(epoch, slot)));
        assert_eq!(leaving(&mut asks, at(6)), rest);
    }

    #[test]
    fn what_nobody_wants_any_more_takes_no_place() {
        let mut asks = full(at(0));
        let first = MOST as u32 + 1;
        for epoch in first..first + 5 {
            assert_eq!(asks.ask(at(1), FIRST, seal(epoch, 1)), None);
        }
        asks.answered(at(0), FIRST, &sealed(1));
        let wanted = |request: &Request| {
            [first + 2, first + 4]
                .map(|it| seal(it, 1))
                .contains(request)
        };
        let next = asks.next(at(2), wanted);
        assert_eq!(next, Some((FIRST, seal(first + 2, 1))));
        assert_eq!(asks.next(at(2), wanted), None);
        assert_eq!(asks.count(), (2, MOST));
        asks.answered(at(0), FIRST, &sealed(2));
        let next = asks.next(at(2), wanted);
        assert_eq!(next, Some((FIRST, seal(first + 4, 1))));
        // One that was dropped can be asked again.
        asks.answered(at(0), FIRST, &sealed(3));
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
            asks.answered(at(0), FIRST, &reply);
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
        let left = [(FIRST, seal(1_000, 1))];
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
        for epoch in 1..=MOST as u32 {
            let link = if epoch <= 7 { 11 } else { 12 };
            asks.sent(FIRST, &seal(epoch, 1), link);
        }
        for epoch in 1_000..1_010 {
            assert_eq!(asks.ask(at(0), FIRST, seal(epoch, 1)), None);
        }
        // Neither another node's, nor another one with this node.
        asks.link_down(SECOND, 11);
        asks.link_down(FIRST, 10);
        assert_eq!(leaving(&mut asks, at(1)), []);
        asks.link_down(FIRST, 11);
        assert_eq!(leaving(&mut asks, at(1)).len(), 7);
        asks.link_down(FIRST, 12);
        assert_eq!(leaving(&mut asks, at(1)).len(), 3);
        assert_eq!(asks.count(), (0, 10));
    }

    #[test]
    fn one_without_an_answer_is_not_taken_for_one_that_is_out() {
        let mut asks = full(at(0));
        assert_eq!(asks.ask(at(10), FIRST, seal(1_000, 1)), None);
        // While others wait it does so as well, and leaves after them.
        assert_eq!(asks.ask(at(4_999), FIRST, seal(1, 2)), None);
        assert_eq!(asks.ask(at(5_000), FIRST, seal(1, 3)), None);
        let left = [(FIRST, seal(1_000, 1)), (FIRST, seal(1, 3))];
        assert_eq!(leaving(&mut asks, at(5_000)), left);
        // Without others too, however much room there is.
        let mut asks = Asks::default();
        assert_eq!(asks.ask(at(0), FIRST, seal(1, 1)), Some(seal(1, 1)));
        assert_eq!(asks.ask(at(4_800), FIRST, seal(2, 1)), Some(seal(2, 1)));
        asks.unsent(at(4_800), FIRST, &seal(2, 1));
        assert_eq!(asks.ask(at(5_000), FIRST, seal(1, 1)), None);
        assert_eq!(leaving(&mut asks, at(5_300)), [(FIRST, seal(1, 1))]);
    }

    #[test]
    fn what_waits_for_a_node_that_answers_nothing_is_told_once() {
        let calls = |ids: &[u64]| -> Vec<RangeCall> {
            let calls = ids.iter().map(|id| call(*id));
            calls.filter_map(|it| call_in(&it).copied()).collect()
        };
        let mut asks = full(at(0));
        assert_eq!(asks.ask(at(10), SECOND, seal(1, 1)), Some(seal(1, 1)));
        for request in [seal(1_000, 1), call(1), call(2)] {
            assert_eq!(asks.ask(at(10), FIRST, request), None);
        }
        assert_eq!(asks.unheard(at(4_999)), []);
        assert!(!asks.is_deaf(at(4_999), FIRST));
        assert_eq!(asks.next_deadline(), Some(at(5_000)));
        assert_eq!(asks.unheard(at(5_000)), calls(&[1, 2]));
        assert!(asks.is_deaf(at(5_000), FIRST));
        assert_eq!(asks.unheard(at(5_001)), []);
        // What it says to others is no answer to that.
        let other = answered(&call(look::FIRST_CALL));
        assert_eq!(asks.answered(at(5_002), FIRST, &other), []);
        assert!(asks.is_deaf(at(5_002), FIRST));
        // It answers after all, if only a part. From then on they wait for their
        // turn again.
        let part = Reply::Fenced(fence(1));
        assert_eq!(asks.answered(at(6_000), FIRST, &part), calls(&[1, 2]));
        assert!(!asks.is_deaf(at(6_000), FIRST));
        assert_eq!(asks.answered(at(6_001), FIRST, &part), []);
        assert_eq!(asks.unheard(at(6_001)), []);
        // More leave, and there is silence once more.
        let leave = |asks: &mut Asks, now| asks.next(now, |_| true).map(|(_, request)| request);
        assert_eq!(leave(&mut asks, at(6_002)), Some(seal(1_000, 1)));
        assert_eq!(leave(&mut asks, at(6_002)), Some(call(1)));
        assert_eq!(asks.unheard(at(11_001)), []);
        assert_eq!(asks.unheard(at(11_002)), calls(&[2]));
        // What did not leave is no sign of life either.
        let mut asks = full(at(0));
        assert_eq!(asks.ask(at(10), FIRST, call(1)), None);
        for epoch in 1..=MOST as u32 {
            asks.unsent(at(20), FIRST, &seal(epoch, 1));
        }
        assert_eq!(asks.unheard(at(5_000)), calls(&[1]));
        // And whoever has answered everything owes nothing.
        let mut asks = Asks::default();
        assert_eq!(asks.ask(at(0), FIRST, seal(1, 1)), Some(seal(1, 1)));
        assert_eq!(asks.answered(at(1), FIRST, &sealed(1)), []);
        assert!(!asks.is_deaf(at(60_000), FIRST));
    }

    #[test]
    fn a_node_that_was_asked_nothing_for_a_while_has_time_to_answer() {
        // It is asked for something at the start, and at a minute for more than
        // has room.
        let deaf_from = |between: &dyn Fn(&mut Asks)| {
            let mut asks = Asks::default();
            assert_eq!(asks.ask(at(0), FIRST, call(1)), Some(call(1)));
            asks.sent(FIRST, &call(1), 11);
            between(&mut asks);
            for id in 1_000..1_000 + MOST as u64 {
                assert!(asks.ask(at(60_000), FIRST, call(id)).is_some());
            }
            assert_eq!(asks.ask(at(60_000), FIRST, call(2)), None);
            let mut times = (60_000..70_000).step_by(1_000);
            times.find(|now| asks.is_deaf(at(*now), FIRST))
        };
        assert_eq!(deaf_from(&|_| {}), Some(65_000));
        assert_eq!(deaf_from(&|asks| asks.link_down(FIRST, 11)), Some(65_000));
        let unsent = |asks: &mut Asks| asks.unsent(at(1), FIRST, &call(1));
        assert_eq!(deaf_from(&unsent), Some(65_000));
        // One stays without an answer, and later ones have theirs.
        let another = |asks: &mut Asks| {
            assert!(asks.ask(at(50_000), FIRST, call(3)).is_some());
            assert_eq!(asks.answered(at(50_001), FIRST, &answered(&call(3))), []);
        };
        assert_eq!(deaf_from(&another), Some(65_000));
    }

    #[test]
    fn a_node_is_deaf_as_long_as_it_answers_nothing_whatever_leaves_for_it() {
        // Its link is gone, and what is to leave comes back each time.
        let mut asks = Asks::default();
        for ms in (0..20_000).step_by(500) {
            assert_eq!(asks.is_deaf(at(ms), FIRST), ms >= 5_000, "{ms}");
            assert!(asks.ask(at(ms), FIRST, call(ms)).is_some());
            asks.unsent(at(ms), FIRST, &call(ms));
        }
        // Nothing comes back, and the only one that waits leaves when those
        // before it count as lost.
        let mut asks = full(at(0));
        assert_eq!(asks.ask(at(1), FIRST, call(1)), None);
        assert_eq!(asks.next(at(5_000), |_| true), Some((FIRST, call(1))));
        assert!(asks.is_deaf(at(5_000), FIRST));
        asks.answered(at(5_001), FIRST, &answered(&call(1)));
        assert!(!asks.is_deaf(at(5_001), FIRST));
        // Nobody looked for a long time, and more than one waits.
        let mut asks = full(at(0));
        for id in [1, 2] {
            assert_eq!(asks.ask(at(1), FIRST, call(id)), None);
        }
        assert_eq!(asks.unheard(at(60_000)).len(), 2);
        assert_eq!(asks.next(at(60_000), |_| true), Some((FIRST, call(1))));
        assert!(asks.is_deaf(at(60_000), FIRST));
        assert_eq!(asks.in_turn().count(), 0);
    }

    #[test]
    fn what_others_ask_takes_no_turns() {
        let other = call(look::FIRST_CALL);
        let mut asks = full(at(0));
        assert_eq!(asks.ask(at(1), FIRST, other.clone()), Some(other.clone()));
        let mut asks = Asks::default();
        asks.unsent(at(1), FIRST, &other);
        // Nor does it say anything of the link that the rest could go by.
        assert_eq!(asks.ask(at(2), FIRST, seal(1, 1)), Some(seal(1, 1)));
    }
}
