//! Deterministic apply: who has a copy of what is retained, for an operator
//! who takes a node away.

use std::collections::BTreeMap;
use std::iter;

use autobus_core::id::{NodeId, Offset};
use autobus_core::range::{OffsetRange, intersect, union, without};
use autobus_core::registry::{Location, Mark, Phase};

use crate::operator::count;
use crate::state::{EpochState, Shard, State};
use crate::view::epoch_view;

/// What the shards have on one node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Holdings {
    /// How many shards have a copy of a retained record there.
    pub shards: u32,
    /// How many of them have one of which no other node that is up has a
    /// copy.
    pub last: u32,
    /// How many other nodes that are up have a copy of the record there that
    /// the fewest have. Means nothing if there is none.
    pub fewest: u32,
    /// How many shards have an epoch that is not recovered and that the
    /// node has a part in.
    pub unfinished: u32,
    /// The registry time until the last of the copies is trimmed, or `None`
    /// if there is no end to that as things are.
    pub for_ms: Option<u64>,
}

impl State {
    /// What is on record of the copies that `node` has. Any of them can be
    /// gone by now, and a node that is down may still have its own. Nobody
    /// can say so of either, so the one counts and the other does not.
    pub(crate) fn holdings(&self, node: NodeId) -> Holdings {
        let mut holdings = Holdings {
            shards: 0,
            last: 0,
            fewest: u32::MAX,
            unfinished: 0,
            for_ms: Some(0),
        };
        for shard in &self.shards {
            let unresolved = shard.epochs.iter().filter(|epoch| epoch.is_unresolved());
            let mut unfinished = unresolved.filter(|epoch| epoch.may_have(node));
            holdings.unfinished += u32::from(unfinished.next().is_some());

            let mut newest = None;
            let mut fewest = u32::MAX;
            for (at, epoch) in shard.epochs.iter().enumerate() {
                if !epoch.may_have(node) {
                    continue;
                }
                let copies = epoch.known_copies().into_iter();
                let (mut own, others): (Vec<_>, Vec<_>) = copies.partition(|c| c.node == node);
                own.extend(epoch.untold_copies(node));
                let ranges = |copies: Vec<Location>| {
                    union(copies.into_iter().map(|copy| copy.range).collect())
                };
                let own = ranges(own);
                let Some(end) = own.last().map(OffsetRange::last) else {
                    continue;
                };
                let is_up = |copy: &Location| self.nodes.get(&copy.node).is_some_and(|n| n.up);
                let mut by_node = BTreeMap::<NodeId, Vec<OffsetRange>>::new();
                for copy in others.into_iter().filter(is_up) {
                    by_node.entry(copy.node).or_default().push(copy.range);
                }
                fewest = fewest.min(fewest_copies(&own, by_node.into_values()));
                newest = Some((at, end));
            }
            if let Some((at, end)) = newest {
                holdings.shards += 1;
                holdings.last += u32::from(fewest == 0);
                holdings.fewest = holdings.fewest.min(fewest);
                let trimmed_in = holdings.for_ms.zip(self.trimmed_in(shard, at, end));
                holdings.for_ms = trimmed_in.map(|(longest, this)| longest.max(this));
            }
        }
        holdings
    }

    /// How long it takes until `shard` is trimmed through `offset` of its
    /// epoch `at`, if it goes on as it does.
    fn trimmed_in(&self, shard: &Shard, at: usize, offset: Offset) -> Option<u64> {
        let (settings, window_ms) = (&self.cluster.settings, self.cluster.max_dedup_window_ms);
        let trim_after_ms = settings.trim_after_ms(window_ms);
        let left = |since_ms: Option<u64>, wait_ms: u64| {
            let waited_ms = since_ms.map_or(0, |since| self.clock.time_ms.saturating_sub(since));
            wait_ms.saturating_sub(waited_ms)
        };
        let covers = |mark: &&Mark| {
            let is_named = |epoch: &EpochState| epoch.point(mark.through.offset) == mark.through;
            let named = shard.epochs.iter().position(|epoch| is_named(epoch));
            named.is_some_and(|named| (named, mark.through.offset) >= (at, offset))
        };
        if let Some(mark) = shard.marks.iter().find(covers) {
            return Some(left(mark.since_ms, trim_after_ms));
        }
        // Only an open epoch gets another mark.
        shard.open()?;
        let every_ms = settings.mark_every_ms(window_ms);
        let next_ms = shard.marks.last().map(|last| left(last.since_ms, every_ms));
        Some(next_ms.unwrap_or(0).saturating_add(trim_after_ms))
    }
}

/// How often the offset in `own` that `others` cover least is covered, if
/// each of them counts once.
pub(crate) fn fewest_copies(
    own: &[OffsetRange],
    others: impl Iterator<Item = Vec<OffsetRange>>,
) -> u32 {
    // What at least one of them covers, then what at least two do, and so on.
    let mut covered: Vec<Vec<OffsetRange>> = Vec::new();
    for other in others {
        let mut more = union(other);
        for level in &mut covered {
            let both = without(level, &without(level, &more));
            *level = union(level.iter().chain(&more).copied().collect());
            more = both;
        }
        covered.push(more);
    }
    let whole = |level: &&Vec<OffsetRange>| without(own, level).is_empty();
    count(covered.iter().take_while(whole).count())
}

impl EpochState {
    /// Whether `node` is or was given anything of the epoch.
    fn may_have(&self, node: NodeId) -> bool {
        self.names(node) || self.locations.iter().any(|copy| copy.node == node)
    }

    /// What `node` can have of what is retained if nobody ever heard from it
    /// since the epoch was closed. The end was fixed without it then, and it
    /// may have everything.
    fn untold_copies(&self, node: NodeId) -> impl Iterator<Item = Location> {
        let silent = self.member(node).filter(|member| member.tail.is_none());
        let stretches = silent.map(|_| self.retained()).into_iter().flatten();
        stretches.map(move |range| Location { node, range })
    }

    /// The copies on record of what is retained. While the end is not fixed,
    /// a member that has not said what it holds counts as one that has
    /// everything: what it stored since its last word is on record nowhere.
    fn known_copies(&self) -> Vec<Location> {
        if self.phase >= Phase::Decided {
            // What was declared lost can still be somewhere, and nobody
            // waits for it any more.
            let stretches = self.retained();
            let copies = epoch_view(self).copies().into_iter();
            let kept = copies.flat_map(|copy| {
                let parts = stretches
                    .iter()
                    .filter_map(move |s| intersect(copy.range, *s));
                parts.map(move |range| Location { range, ..copy })
            });
            return kept.collect();
        }
        let Some(kept) = OffsetRange::after(self.floor, Offset::MAX) else {
            return Vec::new();
        };
        let held = self.members.iter().flat_map(|member| {
            let told = member.tail.as_ref();
            let held = told.map_or_else(|| vec![kept], |tail| tail.held());
            iter::repeat(member.replica.node).zip(held)
        });
        let kept = held.filter_map(|(node, range)| {
            let range = intersect(range, kept)?;
            Some(Location { node, range })
        });
        kept.collect()
    }
}
