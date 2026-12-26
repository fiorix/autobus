//! Deterministic apply: who has a copy of what is retained, for an operator
//! who takes a node away.

use std::collections::BTreeSet;

use autobus_core::id::{NodeId, Offset};
use autobus_core::range::{OffsetRange, union, without};
use autobus_core::registry::{EpochView, Mark};

use crate::operator::count;
use crate::state::{EpochState, Shard, State};
use crate::view::epoch_view;

/// What the shards have on one node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Holdings {
    /// How many shards have a copy of a retained record there.
    pub shards: u32,
    /// How many of them have one of which no other node that is up surely has
    /// a copy.
    pub last: u32,
    /// How many other nodes that are up surely have a copy of the record there
    /// that the fewest have. Means nothing if there is none.
    pub fewest: u32,
    /// How many shards have an epoch that is not recovered and that the
    /// node has a part in.
    pub unfinished: u32,
    /// The registry time until the last of the copies is trimmed, or `None`
    /// if there is no end to that as things are.
    pub for_ms: Option<u64>,
}

impl State {
    /// What is on record of the copies that `node` has, and of the others that
    /// are surely there without it. A node that is down may still have its
    /// own, and one that has not compared yet as well, but nobody can say so.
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
                let view = epoch_view(epoch);
                let own = epoch.possible_copies(&view, node);
                let Some(end) = own.last().map(OffsetRange::last) else {
                    continue;
                };
                let others = epoch.holders().into_iter().filter(|id| *id != node);
                let others = others.filter(|id| {
                    let other = self.nodes.get(id);
                    other.is_some_and(|other| other.up && other.has_compared())
                });
                let boots = others.filter_map(|id| self.incarnation(id));
                let sure = boots.map(|boot| epoch.sure_copies(&view, boot));
                fewest = fewest.min(fewest_copies(&own, sure));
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
    /// Every node that is a member or has a copy on record.
    pub(crate) fn holders(&self) -> BTreeSet<NodeId> {
        let members = self.members.iter().map(|member| member.replica.node);
        let copies = self.locations.iter().map(|copy| copy.node);
        members.chain(copies).collect()
    }

    /// Whether `node` is or was given anything of the epoch.
    fn may_have(&self, node: NodeId) -> bool {
        self.names(node) || self.locations.iter().any(|copy| copy.node == node)
    }

    /// What `node` can have of what is retained, by what is on record. One
    /// that nobody ever heard from since the epoch was closed may have
    /// everything: the end was fixed without it, or is not fixed yet. What the
    /// node says that it lacks counts as well, because it can be wrong. `view`
    /// is the view of this epoch.
    fn possible_copies(&self, view: &EpochView, node: NodeId) -> Vec<OffsetRange> {
        if self
            .member(node)
            .is_some_and(|member| member.tail.is_none())
        {
            return view.kept(Vec::from_iter(OffsetRange::after(
                Offset::ZERO,
                Offset::MAX,
            )));
        }
        let copies = view.copies().into_iter();
        let own = copies.filter(|copy| copy.node == node);
        view.kept(own.map(|copy| copy.range).collect())
    }
}
