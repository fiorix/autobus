//! How the voters of the cluster change.
//!
//! The registry first records what an admin asked for. The leading voter
//! puts it to consensus, which says from which slot on it holds. Only then
//! are the new voters counted.

use autobus_core::codec_struct;
use autobus_core::id::{ClientKey, NodeId, ReplicaId, Slot};
use autobus_core::registry::{Applied, NodeState, Outcome, Rejected};

use crate::apply::Changes;
use crate::state::{Cluster, State};

/// A change of the voters that is recorded and not yet in effect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Change {
    pub requested: Slot,
    /// All voters afterwards, the first to lead first.
    pub voters: Vec<ReplicaId>,
    /// The first slot that they decide, once consensus has fixed it.
    pub effective: Option<Slot>,
}

codec_struct!(Change {
    requested,
    voters,
    effective
});

/// What consensus made of a change, told with the slot that decided it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Decided {
    pub voters: Vec<ReplicaId>,
    pub from: Slot,
}

impl State {
    pub(crate) fn promote(
        &mut self,
        slot: Slot,
        by: &ClientKey,
        expect: &[ReplicaId],
        nodes: &[NodeId],
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        if self.cluster.change.is_some() {
            return Err(Rejected::ChangePending);
        }
        let mut voters = self.cluster.voters.clone();
        if expect != voters {
            return Err(Rejected::VotersChanged { voters });
        }
        // Two voters stop when either of them does, so a single one gets
        // two more at once.
        let width = if voters.len() == 1 { 2 } else { 1 };
        if nodes.len() != width || !nodes.is_sorted_by(|a, b| a < b) {
            return Err(Rejected::Invalid);
        }
        for id in nodes {
            let node = self.nodes.get(id).ok_or(Rejected::UnknownNode)?;
            if voters.contains(&node.replica) {
                return Err(Rejected::Invalid);
            }
            // A change cannot be undone without the voters that it adds.
            if node.state != NodeState::Active || !node.up {
                return Err(Rejected::NotReady { node: *id });
            }
            voters.push(node.replica);
        }
        voters.sort_unstable();
        self.cluster.change = Some(Change {
            requested: slot,
            voters: voters.clone(),
            effective: None,
        });
        changes.cluster = true;
        Ok(Applied::Promote { voters })
    }
}

impl Cluster {
    /// Begins `slot`: the voters that decide it are the ones that count in
    /// it. `decided` is the change that was decided with it.
    pub(crate) fn enter(&mut self, slot: Slot, decided: Option<&Decided>, changes: &mut Changes) {
        let due = |change: &mut Change| change.effective.is_some_and(|from| from <= slot);
        if let Some(change) = self.change.take_if(due) {
            self.voters = change.voters;
            changes.cluster = true;
        }
        if let Some(Decided { voters, from }) = decided {
            let requested = self.change.as_ref().map_or(slot, |change| change.requested);
            self.change = Some(Change {
                requested,
                voters: voters.clone(),
                effective: Some(*from),
            });
            changes.cluster = true;
        }
    }
}
