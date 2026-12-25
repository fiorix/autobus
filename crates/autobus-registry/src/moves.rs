//! Deterministic apply: planned moves.
//!
//! Which shards have to move follows from the nodes, the settings and the
//! open epochs, so no move is on record. A tick finds them and starts as
//! many as may start. A move is a handoff like any other from then on, and
//! nothing that ends one asks why it began.

use autobus_core::id::{NodeId, Roles, ShardId, Slot};
use autobus_core::registry::{Moves, STALLED_AFTER_MS, keeps_seat};

use crate::apply::Changes;
use crate::placement::can_place;
use crate::state::{Shard, State};

impl State {
    /// Starts the planned moves that may start now. One that has nowhere to
    /// go waits, and its epoch goes on.
    pub(crate) fn start_moves(&mut self, slot: Slot, changes: &mut Changes) {
        let settings = &self.cluster.settings;
        let mut free = self.handoffs().may_start(settings);
        if free == 0 || !can_place(&self.nodes, settings.replication) {
            return;
        }
        for id in (0..self.cluster.shard_count).map(ShardId) {
            if free == 0 {
                return;
            }
            if !self.has_to_move(&self.shards[id.0 as usize]) {
                continue;
            }
            // Before the old epoch is closed, because there may be no number
            // left for the new one.
            if let Some(successor) = self.successor(slot, id, None) {
                self.supersede(slot, id);
                self.install(successor);
                changes.shards.insert(id);
                free -= 1;
            }
        }
    }

    /// The planned moves as [`RegistryView::moves`] counts them, but for the
    /// ones that wait.
    ///
    /// [`RegistryView::moves`]: autobus_core::registry::RegistryView::moves
    pub(crate) fn handoffs(&self) -> Moves {
        let mut moves = Moves::default();
        for last_ms in self.shards.iter().filter_map(Shard::last_transition_ms) {
            moves.unresolved += 1;
            let waited_ms = self.clock.time_ms.saturating_sub(last_ms);
            moves.blocked += u32::from(waited_ms >= STALLED_AFTER_MS);
        }
        moves
    }

    /// Whether the open epoch of `shard` has a seat that has to move, or
    /// another number of members than new epochs have. A shard that is
    /// handed off already has to finish that first.
    pub(crate) fn has_to_move(&self, shard: &Shard) -> bool {
        let keeps = |id: NodeId, role| {
            let node = self.nodes.get(&id);
            node.is_some_and(|node| keeps_seat(node.state, node.roles, node.weight, role))
        };
        let open = shard.open().filter(|_| shard.chain.is_none());
        open.is_some_and(|epoch| {
            let mut members = epoch.members.iter();
            epoch.members.len() != usize::from(self.cluster.settings.replication)
                || !keeps(epoch.sequencer.node, Roles::SEQUENCER)
                || !members.all(|member| keeps(member.replica.node, Roles::STORAGE))
        })
    }
}

impl Shard {
    /// The registry time of the latest step in handing the shard off, while
    /// that is not finished.
    fn last_transition_ms(&self) -> Option<u64> {
        self.chain?;
        let unresolved = self.epochs.iter().filter(|epoch| epoch.is_unresolved());
        unresolved.map(|epoch| epoch.last_transition_ms).max()
    }
}
