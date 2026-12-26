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
use autobus_core::registry::{CommitReport, RegistryClient};
use autobus_core::store::{
    CountOf, CountOp, CountPage, LocalStore, Started, StoreError, StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Count, RangeDone, RangeError, Request};
use autobus_shard::reader::check_cursor;
use autobus_shard::released::stretches;

use super::{
    ASK_COMMIT_AGAIN, Clock, Core, Fetching, Outbound, READ_CALLS, STORE_READ_BUDGET, Status,
    call_of,
};
use crate::count::{About, Counted, Stretch, Tally};
use crate::remote::holders;

/// Names one count between the host and the core.
pub type CountId = u64;

/// How long a count may take. With a full log every page of a list has
/// work for each disk, for several seconds.
const COUNT_FOR: Duration = Duration::from_secs(30);

/// How many counts run at a time, and how many of them for a list.
const MAX_COUNTS: usize = 16;
const MAX_LISTS: usize = 2;

/// How long a node that has no time for a count is left alone.
const BUSY_FOR: Duration = Duration::from_millis(50);

/// One count under way.
pub(super) struct Counting {
    tally: Tally,
    // The shards for which it is not known yet what is committed.
    open: BTreeSet<ShardId>,
    // The questions for that, and when they are asked again.
    asked: BTreeMap<u64, ShardId>,
    again: MonoTime,
    // What each node was asked for. A store counts for one at a time.
    out: BTreeMap<NodeId, (Fetching, Stretch, CountOf)>,
    busy: BTreeMap<NodeId, MonoTime>,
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
        let again = (!self.open.is_empty()).then_some(self.again);
        let late = self.out.values().map(|(from, ..)| from.until());
        let busy = self.busy.values().copied();
        let times = late.chain(busy).chain(again).chain([self.until]);
        times.min().unwrap_or(self.until)
    }
}

impl<S: LocalStore, R: RegistryClient, C: Clock> Core<S, R, C> {
    /// Starts one count. Its answer is collected with
    /// [`take_counts`](Self::take_counts).
    pub fn count(&mut self, id: CountId, about: About) {
        self.tick();
        let view = Arc::clone(&self.view);
        let shards = view.cluster.shard_count;
        let is_list = matches!(about, About::Names(..));
        let lists = self.counts.values().filter(|count| count.tally.is_list());
        let is_full = self.counts.len() >= MAX_COUNTS || (is_list && lists.count() >= MAX_LISTS);
        if self.status != Status::Running || !self.in_contact(self.now) || is_full {
            self.counted.push((id, Err(ReadError::Unavailable)));
            return;
        }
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
            until: self.now + COUNT_FOR,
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
        self.counts.remove(&id);
    }

    // Ends every count without an answer.
    pub(super) fn end_counts(&mut self) {
        for (_, result) in &mut self.counted {
            *result = Err(ReadError::Unavailable);
        }
        let ended = std::mem::take(&mut self.counts).into_keys();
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
            if let Some(count) = self.counts.get_mut(&id)
                && count.open.remove(&shard)
            {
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
            Err(_) => {
                stretch.failed.insert(node);
                count.tally.todo.push_front(stretch);
            }
        }
        self.step_count(id);
    }

    // What is released of a shard, as a read would find it.
    fn released(
        &self,
        shard: ShardId,
        reported: Option<(EpochKey, Offset)>,
    ) -> Vec<(EpochKey, OffsetRange)> {
        let committed = self.committed_for(shard, reported);
        let found = self.view.shard(shard);
        found.map_or_else(Vec::new, |shard| {
            stretches(shard, committed, &self.vouched(shard))
        })
    }

    fn step_count(&mut self, id: CountId) {
        let Some(mut count) = self.counts.remove(&id) else {
            return;
        };
        let now = self.now;
        if now >= count.until {
            self.counted.push((id, Err(ReadError::Unavailable)));
            return;
        }
        let view = Arc::clone(&self.view);
        let known = count.open.iter().copied();
        let known: Vec<ShardId> = known
            .filter(|shard| self.outside(*shard).is_none())
            .collect();
        for shard in known {
            count.open.remove(&shard);
            let found = self.released(shard, None);
            count.tally.add(&view.cluster.generations, found);
        }
        if !count.open.is_empty() && now >= count.again {
            let open = count.open.iter();
            count.asked = open
                .map(|shard| (self.ask_commit(*shard), *shard))
                .collect();
            count.again = now + ASK_COMMIT_AGAIN;
        }
        self.ask_stores(&mut count);
        if count.open.is_empty() && count.out.is_empty() && count.tally.todo.is_empty() {
            self.counted.push((id, Ok(count.tally.finish())));
            return;
        }
        self.counts.insert(id, count);
    }

    // Asks every node that has something to tell and nothing else to do.
    fn ask_stores(&mut self, count: &mut Counting) {
        let now = self.now;
        let me = self.config.node;
        let view = Arc::clone(&self.view);
        let shards = view.cluster.shard_count;
        count.busy.retain(|_, until| now < *until);
        let mut later = Vec::new();
        while count.out.len() + count.busy.len() < view.nodes.len()
            && let Some(mut stretch) = count.tally.todo.pop_front()
        {
            // An epoch that the cluster has forgotten is trimmed.
            let shard = view.shard(stretch.key.shard);
            let Some((shard, epoch)) = shard.and_then(|s| Some((s, s.epoch(stretch.key)?))) else {
                continue;
            };
            let saved = self.saved_commits.get(&stretch.key).copied();
            let found = holders(&view, epoch, stretch.range, me, saved);
            let found = self.slow.last(found, now);
            let mut left = found.filter(|holder| !stretch.failed.contains(&holder.boot.node));
            let mut left = left.by_ref().peekable();
            if left.peek().is_none() {
                count.tally.give_up(&stretch);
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
        for stretch in later.into_iter().rev() {
            count.tally.todo.push_front(stretch);
        }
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
