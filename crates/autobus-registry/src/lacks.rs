//! Deterministic apply: which of the copies on record are surely there.
//!
//! What is on record for a node is what it once had. A disk loses records
//! without a word, and one that was set back to an old copy lacks whatever was
//! written since. Only the process that has the disk now can tell, so a copy
//! counts as one that is surely there once that process has compared, and
//! unless it says that it lacks it. Neither has a part in what a node may have:
//! nobody gives a record up because of it.

use std::collections::BTreeSet;
use std::sync::Arc;

use autobus_core::id::{Incarnation, NodeId, Offset, Slot};
use autobus_core::range::{OffsetRange, intersect, without};
use autobus_core::registry::{Applied, EpochView, Lacks, Outcome, Phase, Rejected};

use crate::apply::Changes;
use crate::state::{EpochState, Lacked, Node, State};
use crate::view::epoch_view;

impl State {
    /// Puts on record what `holder` lacks, and that it has compared.
    pub(crate) fn compared(
        &mut self,
        slot: Slot,
        from: Incarnation,
        holder: Incarnation,
        epochs: &[Lacks],
        whole: Option<Slot>,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_current(holder)?;
        if from != holder {
            return Err(Rejected::NotPermitted);
        }
        let mut named = BTreeSet::new();
        let mut are_sound = epochs
            .iter()
            .map(|said| said.is_sound() && named.insert(said.key));
        // Nobody has seen what this slot leaves behind.
        if !are_sound.all(|is_sound| is_sound) || whole >= Some(slot) {
            return Err(Rejected::Invalid);
        }
        let mut known = Vec::with_capacity(epochs.len());
        for said in epochs {
            match self.locate(said.key) {
                Ok(at) => known.push((at, said)),
                // Nobody asks for it any more.
                Err(Rejected::Trimmed { .. }) => {}
                Err(refused) => return Err(refused),
            }
        }
        // A word of its own that came on record since the node looked can be
        // older than this one, and say less. The node has not seen it, so it
        // does not know that there is something to correct.
        let mut is_all = whole.is_some_and(|whole| {
            let mut epochs = self.shards.iter().flat_map(|shard| &shard.epochs);
            epochs.all(|epoch| epoch.lacks_said(holder.node) <= whole)
        });
        for (at, said) in known {
            let epoch = &mut self.shards[at.shard].epochs[at.epoch];
            if epoch.lacks_said(holder.node) == said.seen {
                Arc::make_mut(epoch).set_lacks(holder.node, &said.ranges, slot);
                changes.shards.insert(said.key.shard);
            } else {
                is_all = false;
            }
        }
        let node = self.nodes.get_mut(&holder.node);
        let node = node.ok_or(Rejected::UnknownNode)?;
        if is_all && node.to_compare.is_some() && node.to_compare <= whole {
            node.to_compare = None;
            changes.nodes.insert(holder.node);
        }
        Ok(Applied::Compared)
    }

    /// Sees what `epoch`, which is about to take the place of `before`, has on
    /// record beyond that. The nodes whose current process has not said so
    /// itself have to compare again: it is of a process before, and nobody
    /// knows whether it is still there.
    pub(crate) fn ask_to_compare(
        &mut self,
        slot: Slot,
        before: &EpochState,
        epoch: &EpochState,
        changes: &mut Changes,
    ) {
        let (was, is) = (epoch_view(before), epoch_view(epoch));
        for id in epoch.holders() {
            let Some(boot) = self.incarnation(id) else {
                continue;
            };
            let added = without(&is.on_record(id), &was.on_record(id));
            let Some(node) = self.nodes.get_mut(&id) else {
                continue;
            };
            if !without(&added, &epoch.told_by(boot)).is_empty() {
                if node.has_compared() {
                    changes.nodes.insert(id);
                }
                node.to_compare = Some(slot);
            }
        }
    }

    /// Drops what the node `id` said that it lacks.
    pub(crate) fn forget_lacks(&mut self, id: NodeId, changes: &mut Changes) {
        for shard in self.shards.iter_mut() {
            for epoch in &mut shard.epochs {
                if epoch.lacking.iter().any(|said| said.node == id) {
                    Arc::make_mut(epoch).lacking.retain(|said| said.node != id);
                    changes.shards.insert(epoch.key.shard);
                }
            }
        }
    }
}

impl Node {
    /// Whether its current boot has held everything that is on record for it
    /// against its store.
    pub(crate) fn has_compared(&self) -> bool {
        self.boot.is_some() && self.to_compare.is_none()
    }
}

impl EpochState {
    fn lacks_said(&self, node: NodeId) -> Slot {
        let said = self.lacking.iter().find(|said| said.node == node);
        said.map_or(Slot(0), |said| said.at)
    }

    fn set_lacks(&mut self, node: NodeId, ranges: &[OffsetRange], at: Slot) {
        let said = Lacked {
            node,
            ranges: above(self.floor, ranges),
            at,
        };
        match self.lacking.binary_search_by_key(&node, |said| said.node) {
            Ok(known) => self.lacking[known] = said,
            Err(next) => self.lacking.insert(next, said),
        }
    }

    /// Drops what is trimmed from what nodes lack.
    pub(crate) fn trim_lacks(&mut self) {
        for said in &mut self.lacking {
            said.ranges = above(self.floor, &said.ranges);
        }
    }

    /// Whether what nodes lack is in the order and in the form in which it is
    /// put on record.
    pub(crate) fn has_sound_lacks(&self) -> bool {
        let is_sound = |said: &Lacked| {
            let as_said = Lacks {
                key: self.key,
                ranges: above(self.floor, &said.ranges),
                seen: said.at,
            };
            as_said.is_sound() && as_said.ranges == said.ranges
        };
        self.lacking.is_sorted_by(|a, b| a.node < b.node) && self.lacking.iter().all(is_sound)
    }

    /// What the process `boot` said itself that it has: what it synced as a
    /// member, what it answered when the epoch was closed, and what it copied.
    /// It says without being asked if it loses any of that.
    fn told_by(&self, boot: Incarnation) -> Vec<OffsetRange> {
        let mut told = Vec::new();
        if let Some(member) = self.member(boot.node) {
            if member.replica == boot {
                told.extend(OffsetRange::after(Offset::ZERO, member.durable));
            }
            let tail = member.tail.iter();
            let tail = tail.filter(|_| member.reported_by == Some(boot.boot_slot));
            told.extend(tail.flat_map(|tail| tail.held()));
        }
        let receipts = self.receipts.iter();
        let receipts = receipts.filter(|receipt| receipt.holder == boot);
        told.extend(receipts.flat_map(|receipt| &receipt.ranges));
        told
    }

    /// What of the retained records the running process `boot`, which has
    /// compared, surely has. `view` is the view of this epoch.
    ///
    /// As long as the end is not fixed and the process that is the member has
    /// not said what it has, that is everything that was acknowledged. What
    /// that is, is on record nowhere, so it counts as having all there is.
    pub(crate) fn sure_copies(&self, view: &EpochView, boot: Incarnation) -> Vec<OffsetRange> {
        let member = self.member(boot.node);
        let is_silent = member.is_some_and(|m| m.replica == boot && m.tail.is_none());
        let copies = if is_silent && self.phase < Phase::Decided {
            view.kept(Vec::from_iter(OffsetRange::after(
                Offset::ZERO,
                Offset::MAX,
            )))
        } else {
            view.on_record(boot.node)
        };
        without(&copies, view.lacks(boot.node))
    }
}

/// The parts of `ranges` above `floor`.
fn above(floor: Offset, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
    let kept = OffsetRange::after(floor, Offset::MAX);
    let ranges = ranges.iter();
    ranges
        .filter_map(|range| intersect(*range, kept?))
        .collect()
}
