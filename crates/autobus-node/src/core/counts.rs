//! Asks the stores of the cluster what they have of the queues.
//!
//! A count goes to a node for each stretch, and to several nodes at a time.
//! What a node cannot tell another one is asked for. In the open epoch of a
//! shard that this node has no part in, the sequencer says first what is
//! committed, as for a read.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::hash::shard_of;
use autobus_core::id::{EpochKey, NodeId, Offset, ShardId};
use autobus_core::ingress::ReadError;
use autobus_core::peer::{LinkClass, PeerMessage};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{CommitReport, Phase, RegistryClient};
use autobus_core::store::{
    CountOf, CountOp, CountPage, LocalStore, Started, StoreError, StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Count, RangeDone, RangeError, Request};
use autobus_shard::reader::check_cursor;
use autobus_shard::released::{Released, released};
use autobus_shard::replica::Replica;

use super::{
    ASK_COMMIT_AGAIN, Clock, Core, Fetching, Outbound, Question, READ_CALLS, STORE_READ_BUDGET,
    Status, call_of,
};
use crate::count::{About, Counted, Stretch, Tally};
use crate::remote::{holders, next_copy};

/// Names one count between the host and the core.
pub type CountId = u64;

/// How long a count may take. With a full log every page of a list has
/// work for each disk, for several seconds.
const COUNT_FOR: Duration = Duration::from_secs(30);

/// How many counts run at a time, and how many of them for a list.
const MAX_COUNTS: usize = 16;
const MAX_LISTS: usize = 2;

/// How long a node that has no time for a count is left alone, and so is a
/// stretch that nobody can tell for the moment.
const BUSY_FOR: Duration = Duration::from_millis(50);

/// How often all who have a stretch are asked, if what they say may pass.
/// While an epoch closes its members turn everybody away, for as long as it
/// takes to find that a node is gone.
const MAX_ROUNDS: u32 = 200;

/// How many stretches that only a busy node can tell are passed over in the
/// search for one to ask a free node for.
const LOOK_AHEAD: usize = if cfg!(test) { 2 } else { 64 };

/// How long a sequencer has to say what is committed. Then the count goes on
/// without it and says so.
const SAYS_WITHIN: Duration = Duration::from_secs(2);

/// About how many shards a sequencer is asked at a time. These questions
/// share their links with the publishes.
const MAX_ASKED: usize = if cfg!(test) { 1 } else { 256 };

/// One count under way.
pub(super) struct Counting {
    tally: Tally,
    // The shards for which it is not known yet what is committed, and
    // nobody has been asked.
    open: BTreeSet<ShardId>,
    // Those for which the sequencer was asked, by the number of the question,
    // and when that is repeated.
    asked: BTreeMap<u64, Asked>,
    again: MonoTime,
    // What each node was asked for. A store counts for one at a time.
    out: BTreeMap<NodeId, (Fetching, Stretch, CountOf)>,
    busy: BTreeMap<NodeId, MonoTime>,
    // Stretches that nobody can tell for the moment.
    paused: Vec<(MonoTime, Stretch)>,
    until: MonoTime,
}

struct Asked {
    shard: ShardId,
    sequencer: NodeId,
    until: MonoTime,
}

impl Counting {
    /// The questions to nodes that are not answered.
    pub fn waiting(&mut self) -> impl Iterator<Item = &mut Fetching> {
        self.out.values_mut().map(|(from, ..)| from)
    }

    // The questions about commits it waits for.
    #[cfg(test)]
    pub fn asked(&self) -> impl Iterator<Item = u64> {
        self.asked.keys().copied()
    }

    /// When something is to be done without any answer.
    pub fn due(&self) -> MonoTime {
        let asks = !self.open.is_empty() || !self.asked.is_empty();
        let late = self.out.values().map(|(from, ..)| from.until());
        let paused = self.paused.iter().map(|(until, _)| *until);
        let busy = self.busy.values().copied().chain(paused);
        let again = asks.then_some(self.again);
        let times = late.chain(busy).chain(again).chain([self.until]);
        times.min().unwrap_or(self.until)
    }
}

impl<S: LocalStore, R: RegistryClient, C: Clock> Core<S, R, C> {
    /// Starts one count. Its answer is collected with
    /// [`take_counts`](Self::take_counts).
    pub fn count(&mut self, id: CountId, about: About) {
        self.tick();
        let is_list = matches!(about, About::Names(..));
        let next = self.count_next.values();
        let next = next.filter(|(about, _)| matches!(about, About::Names(..)));
        let lists = self.counts.values().filter(|count| count.tally.is_list());
        let lists = lists.count() + next.count();
        let all = self.counts.len() + self.count_next.len();
        let is_full = all >= MAX_COUNTS || (is_list && lists >= MAX_LISTS);
        if self.status != Status::Running || !self.in_contact(self.now) || is_full {
            self.counted.push((id, Err(ReadError::Unavailable)));
            return;
        }
        self.count_next.insert(id, (about, self.now + COUNT_FOR));
        self.fresh_next.push(Question::Count(id));
        self.prove_fresh();
    }

    // The view has everything that was decided before the count was asked
    // for, or nobody could prove that.
    pub(super) fn begin_count(&mut self, id: CountId, proved: bool) {
        let Some((about, until)) = self.count_next.remove(&id) else {
            return;
        };
        if !proved {
            self.counted.push((id, Err(ReadError::Unavailable)));
            return;
        }
        let view = Arc::clone(&self.view);
        let shards = view.cluster.shard_count;
        let open: BTreeSet<ShardId> = match &about {
            About::Queue(queue, cursor) => {
                let shard = shard_of(queue, shards);
                let known = cursor.zip(view.shard(shard));
                let checked = known.map_or(Ok(()), |(cursor, shard)| {
                    check_cursor(&view, shard, &cursor)
                });
                if let Err(error) = checked {
                    self.counted.push((id, Err(error)));
                    return;
                }
                BTreeSet::from([shard])
            }
            About::Names(_, 0) => {
                self.counted.push((id, Err(ReadError::InvalidRequest)));
                return;
            }
            About::Names(..) => (0..shards).map(ShardId).collect(),
        };
        let count = Counting {
            tally: Tally::new(about),
            open,
            asked: BTreeMap::new(),
            again: self.now,
            out: BTreeMap::new(),
            busy: BTreeMap::new(),
            paused: Vec::new(),
            until,
        };
        self.counts.insert(id, count);
        self.step_count(id);
    }

    /// Answers of counts that finished since the last call.
    pub fn take_counts(&mut self) -> Vec<(CountId, Result<Counted, ReadError>)> {
        std::mem::take(&mut self.counted)
    }

    /// Nobody waits for this count any more.
    pub fn drop_count(&mut self, id: CountId) {
        self.count_next.remove(&id);
        self.counts.remove(&id);
    }

    // Ends every count without an answer.
    pub(super) fn end_counts(&mut self) {
        for (_, result) in &mut self.counted {
            *result = Err(ReadError::Unavailable);
        }
        let next = std::mem::take(&mut self.count_next).into_keys();
        let ended = std::mem::take(&mut self.counts).into_keys().chain(next);
        let ended = ended.map(|id| (id, Err(ReadError::Unavailable)));
        self.counted.extend(ended);
    }

    // Goes on with every count that has something to do by now.
    pub(super) fn poll_counts(&mut self) {
        let now = self.now;
        let due = self.counts.iter().filter(|(_, count)| now >= count.due());
        let due: Vec<CountId> = due.map(|(id, _)| *id).collect();
        for id in due {
            // The store has had its time. An answer that comes later finds
            // nobody waiting.
            let me = self.config.node;
            let own = self.counts.get(&id).and_then(|count| count.out.get(&me));
            if own.is_some_and(|(from, ..)| now >= from.until()) {
                self.on_counted(id, me, Err(RangeError::OutOfTime));
            } else {
                self.step_count(id);
            }
        }
    }

    // The sequencer of a shard said what is committed.
    pub(super) fn count_from(&mut self, asked: u64, report: &CommitReport) {
        let mut counts = self.counts.iter();
        let Some((&id, _)) = counts.find(|(_, count)| count.asked.contains_key(&asked)) else {
            return;
        };
        let shard = report.key.shard;
        // One about an epoch that is over does not say where it ends today.
        if self.view.shard(shard).and_then(|shard| shard.current) == Some(report.key) {
            let found = self.released(shard, Some((report.key, report.committed)));
            if let Some(count) = self.counts.get_mut(&id) {
                count.asked.remove(&asked);
                count.tally.add(&self.view.cluster.generations, found);
            }
            self.step_count(id);
        }
    }

    // The count that waits for this answer of a node, or of the own store.
    pub(super) fn count_of(&self, wanted: impl Fn(&Fetching) -> bool) -> Option<(CountId, NodeId)> {
        let mut out = self
            .counts
            .iter()
            .flat_map(|(id, count)| count.out.iter().map(move |(node, out)| (*id, *node, out)));
        out.find(|(.., (from, ..))| wanted(from))
            .map(|(id, node, _)| (id, node))
    }

    // `node` answered, or will not any more.
    fn on_counted(&mut self, id: CountId, node: NodeId, result: Result<CountPage, RangeError>) {
        let shards = self.view.cluster.shard_count;
        let Some(count) = self.counts.get_mut(&id) else {
            return;
        };
        let Some((_, mut stretch, of)) = count.out.remove(&node) else {
            return;
        };
        match result {
            Ok(page) => count.tally.on_page(stretch, &of, shards, node, page),
            Err(RangeError::Busy) => {
                count.busy.insert(node, self.now + BUSY_FOR);
                count.tally.todo.push_front(stretch);
            }
            // It knows of a trim that this node has yet to hear of. What is
            // behind that is still to be counted.
            Err(RangeError::Trimmed { floor }) if floor >= stretch.range.first() => {
                let rest = OffsetRange::after(floor, stretch.range.last());
                let rest = rest.map(|rest| stretch.part(rest));
                count.tally.todo.extend(rest);
            }
            Err(error) => {
                let epoch = self.view.epoch(stretch.key);
                let is_over = epoch.is_none_or(|epoch| epoch.phase == Phase::Recovered);
                // It may only be ahead of this node or behind it, or on its
                // way from one epoch to the next.
                let passes = match error {
                    RangeError::Behind { .. } | RangeError::Stale | RangeError::Unfinished => true,
                    RangeError::Unavailable(_) => !is_over,
                    _ => false,
                };
                let turned = match passes {
                    true => &mut stretch.turned,
                    false => &mut stretch.failed,
                };
                turned.insert(node);
                count.tally.todo.push_front(stretch);
            }
        }
        // The store of this node takes one question at a time. Whoever it
        // turned away goes first, or a list would keep it to the end.
        if node == self.config.node {
            let waits = |(other, count): (&CountId, &mut Counting)| {
                (*other != id && count.busy.remove(&node).is_some()).then_some(*other)
            };
            let waiting: Vec<CountId> = self.counts.iter_mut().filter_map(waits).collect();
            waiting.into_iter().for_each(|other| self.step_count(other));
        }
        self.step_count(id);
    }

    // What is released of a shard, as a read would find it, and what waits.
    fn released(&self, shard: ShardId, reported: Option<(EpochKey, Offset)>) -> Released {
        let committed = self.committed_for(shard, reported);
        let found = self.view.shard(shard);
        found.map_or_else(Released::default, |shard| {
            released(shard, committed, &self.vouched(shard))
        })
    }

    // The same, if its sequencer does not say what is committed.
    fn released_at_least(&self, shard: ShardId) -> Released {
        let mut found = self.released(shard, None);
        found.waiting += 1;
        found
    }

    fn step_count(&mut self, id: CountId) {
        let Some(mut count) = self.counts.remove(&id) else {
            return;
        };
        let now = self.now;
        if now >= count.until {
            self.counted.push((id, Ok(self.cut_short(count))));
            return;
        }
        let is_next = count.asked.is_empty() && !count.open.is_empty();
        if is_next || now >= count.again {
            self.ask_sequencers(&mut count);
        }
        let paused = count.paused.extract_if(.., |(until, _)| now >= *until);
        count.tally.todo.extend(paused.map(|(_, stretch)| stretch));
        self.ask_stores(&mut count);
        let knows_all = count.open.is_empty() && count.asked.is_empty();
        let has_all = count.out.is_empty() && count.paused.is_empty();
        if knows_all && has_all && count.tally.todo.is_empty() {
            self.counted.push((id, Ok(count.tally.finish())));
            return;
        }
        self.counts.insert(id, count);
    }

    // What was counted when the time was up. The rest is said to be missing.
    fn cut_short(&self, mut count: Counting) -> Counted {
        let asked = count.asked.into_values().map(|asked| asked.shard);
        for shard in asked.chain(count.open) {
            let found = self.released_at_least(shard);
            count.tally.add(&self.view.cluster.generations, found);
        }
        let out = count.out.into_values().map(|(_, stretch, _)| stretch);
        let paused = count.paused.into_iter().map(|(_, stretch)| stretch);
        let left = std::mem::take(&mut count.tally.todo).into_iter();
        for stretch in left.chain(out).chain(paused) {
            count.tally.give_up(&stretch);
        }
        count.tally.finish()
    }

    // Who has to be asked what is committed in the open epoch of `shard`. A
    // member hears of a commit a moment after it is acknowledged, and never if
    // the sequencer is gone in between. But nothing is acknowledged that it
    // has not stored, so as long as it knows all of that to be committed there
    // is nothing to ask.
    fn knows_best(&self, shard: ShardId) -> Option<(EpochKey, NodeId)> {
        let (key, sequencer) = self.sequenced_elsewhere(shard)?;
        let is_member = self.view.epoch(key)?.replica(self.config.node).is_some();
        let replica = self.process.as_ref().map(|process| &process.replica);
        let has_all = |replica: &Replica| replica.open_stored(key) <= replica.open_committed(key);
        let knows_all = is_member && replica.is_some_and(has_all);
        (!knows_all).then_some((key, sequencer))
    }

    // Repeats what is not answered, asks what there is room for, and takes
    // in the shards of which this node knows enough by now.
    fn ask_sequencers(&mut self, count: &mut Counting) {
        let now = self.now;
        let view = Arc::clone(&self.view);
        let mut silent = BTreeSet::new();
        let mut waiting = BTreeMap::<NodeId, usize>::new();
        for (id, asked) in std::mem::take(&mut count.asked) {
            match self.knows_best(asked.shard) {
                Some((key, to)) if to == asked.sequencer && now < asked.until => {
                    self.send_ask(id, key, to);
                    *waiting.entry(to).or_default() += 1;
                    count.asked.insert(id, asked);
                }
                known => {
                    silent.extend(known.map(|(_, to)| to).filter(|to| *to == asked.sequencer));
                    count.open.insert(asked.shard);
                }
            }
        }
        for shard in std::mem::take(&mut count.open) {
            let found = match self.knows_best(shard) {
                None => self.released(shard, None),
                Some((_, to)) if silent.contains(&to) => self.released_at_least(shard),
                Some((key, sequencer)) => {
                    let asked = waiting.entry(sequencer).or_default();
                    if *asked == MAX_ASKED {
                        count.open.insert(shard);
                        continue;
                    }
                    *asked += 1;
                    self.read_seq += 1;
                    self.send_ask(self.read_seq, key, sequencer);
                    let until = now + SAYS_WITHIN;
                    let asked = Asked {
                        shard,
                        sequencer,
                        until,
                    };
                    count.asked.insert(self.read_seq, asked);
                    continue;
                }
            };
            count.tally.add(&view.cluster.generations, found);
        }
        count.again = now + ASK_COMMIT_AGAIN;
    }

    // Asks every node that has something to tell and nothing else to do.
    fn ask_stores(&mut self, count: &mut Counting) {
        let now = self.now;
        let me = self.config.node;
        let view = Arc::clone(&self.view);
        let shards = view.cluster.shard_count;
        count.busy.retain(|_, until| now < *until);
        let mut later = Vec::new();
        while later.len() < LOOK_AHEAD
            && count.out.len() + count.busy.len() < view.nodes.len()
            && let Some(mut stretch) = count.tally.todo.pop_front()
        {
            // An epoch that the cluster has forgotten is trimmed.
            let shard = view.shard(stretch.key.shard);
            let Some((shard, epoch)) = shard.and_then(|s| Some((s, s.epoch(stretch.key)?))) else {
                continue;
            };
            // What was trimmed in the meantime is gone, and so are the copies
            // that were on record.
            if epoch.floor >= stretch.range.first() {
                let Some(rest) = OffsetRange::after(epoch.floor, stretch.range.last()) else {
                    continue;
                };
                stretch = stretch.part(rest);
            }
            let saved = self.saved_commits.get(&stretch.key).copied();
            let found = holders(&view, epoch, stretch.range, me, saved);
            let found = self.slow.last(found, now);
            let is_out =
                |node: &NodeId| stretch.failed.contains(node) || stretch.turned.contains(node);
            let mut left = found.filter(|holder| !is_out(&holder.boot.node)).peekable();
            if left.peek().is_none() {
                if !stretch.turned.is_empty() && stretch.rounds < MAX_ROUNDS {
                    stretch.turned.clear();
                    stretch.rounds += 1;
                    count.paused.push((now + BUSY_FOR, stretch));
                } else if let Some(at) = next_copy(epoch, stretch.range, &stretch.failed)
                    && let Some(rest) = OffsetRange::new(at, stretch.range.last())
                    && let Some(end) = Offset::new(at.get() - 1)
                    && let Some(front) = OffsetRange::new(stretch.range.first(), end)
                {
                    count.tally.give_up(&stretch.part(front));
                    // Others have that, and each is new to it.
                    let mut rest = stretch.part(rest);
                    rest.turned.clear();
                    rest.rounds = 0;
                    count.tally.todo.push_front(rest);
                } else {
                    count.tally.give_up(&stretch);
                }
                continue;
            }
            let is_free = |node| !count.out.contains_key(&node) && !count.busy.contains_key(&node);
            let Some(holder) = left.find(|holder| is_free(holder.boot.node)) else {
                later.push(stretch);
                continue;
            };
            let node = holder.boot.node;
            if let Some(rest) = OffsetRange::after(holder.through, stretch.range.last()) {
                count.tally.todo.push_front(stretch.part(rest));
                let part = OffsetRange::new(stretch.range.first(), holder.through);
                stretch = part.map_or(stretch.clone(), |part| stretch.part(part));
            }
            let of = count.tally.question(shards);
            let until = now + STORE_READ_BUDGET;
            if node != me {
                self.read_seq += 1;
                let call = READ_CALLS | self.read_seq;
                let from = Fetching::Peer {
                    id: call,
                    holder: node,
                    link: None,
                    asked: now,
                    until,
                };
                let call = call_of(
                    call,
                    shard,
                    stretch.key,
                    stretch.range,
                    holder.boot,
                    STORE_READ_BUDGET,
                );
                self.outbound.extend(call.map(|call| Outbound::To {
                    to: node,
                    class: LinkClass::Bulk,
                    message: PeerMessage::Request(Request::Count(Count {
                        call,
                        of: of.clone(),
                    })),
                }));
                count.out.insert(node, (from, stretch, of));
                continue;
            }
            let op = CountOp {
                key: stretch.key,
                after: Offset::new(stretch.range.first().get() - 1).unwrap_or(Offset::ZERO),
                through: stretch.range.last(),
                of: of.clone(),
                deadline: until,
            };
            match self.store.submit(StoreOp::Count(op), now) {
                Ok(Started::Pending(ticket)) => {
                    let from = Fetching::Store {
                        ticket,
                        asked: now,
                        until,
                    };
                    count.out.insert(me, (from, stretch, of));
                }
                // The next one waits for the next call, so that a store that
                // has everything at hand leaves the node its turn.
                Ok(Started::Ready(StoreReply::Counted(page))) => {
                    count.tally.on_page(stretch, &of, shards, me, page);
                    count.busy.insert(me, now);
                }
                Err(StoreError::Busy) => {
                    count.tally.todo.push_front(stretch);
                    count.busy.insert(me, now + BUSY_FOR);
                }
                _ => {
                    stretch.failed.insert(me);
                    count.tally.todo.push_front(stretch);
                }
            }
        }
        // Behind the others, so that the next search looks at new ones.
        count.tally.todo.extend(later);
    }

    // The count that waits for the store's answer to `ticket`.
    pub(super) fn count_for(&self, ticket: Ticket) -> Option<CountId> {
        let own =
            |from: &Fetching| matches!(from, Fetching::Store { ticket: own, .. } if *own == ticket);
        self.count_of(own).map(|(id, _)| id)
    }

    pub(super) fn on_count(&mut self, id: CountId, result: Result<StoreReply, StoreError>) {
        let result = match result {
            Ok(StoreReply::Counted(page)) => Ok(page),
            Err(StoreError::Busy) => Err(RangeError::Busy),
            _ => Err(RangeError::Io),
        };
        self.on_counted(id, self.config.node, result);
    }

    pub(super) fn on_count_from(
        &mut self,
        id: CountId,
        node: NodeId,
        result: Result<RangeDone, RangeError>,
    ) {
        let result = result.and_then(|done| match done {
            RangeDone::Counted(page) => Ok(page),
            _ => Err(RangeError::Invalid),
        });
        self.on_counted(id, node, result);
    }
}
