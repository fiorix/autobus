//! How the voters of the cluster change.
//!
//! The registry first records what an admin asked for. The leading voter
//! puts it to consensus, which says from which slot on it holds. Only then
//! are the new voters counted.

use autobus_core::codec_struct;
use autobus_core::id::{ClientKey, NodeId, ReplicaId, Slot};
use autobus_core::registry::{Applied, Outcome, RegistryView, Rejected};

use crate::apply::Changes;
use crate::machine::ApplyError;
use crate::state::{Cluster, State};
use crate::view::is_shut_out;

/// How many voters consensus can count.
const MAX_VOTERS: usize = 1_024;

/// How many slots after the one that decides a change the new voters begin.
pub(crate) const LEAD_TIME: u64 = 64;

/// A change of the voters that is recorded and not yet in effect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Change {
    pub requested: Slot,
    /// All voters afterwards, in ascending order. If consensus has decided
    /// that nothing changes, these are the ones that vote already.
    pub voters: Vec<ReplicaId>,
    /// The first slot that they decide, once consensus has fixed it.
    pub effective: Option<Slot>,
    /// Whether it was called off. Consensus may have decided it all the
    /// same, or still do so.
    pub cancelled: bool,
}

/// Whether more than half of the voters hold every slot before the one that
/// they began with, if each has applied the slot that `applied` names.
pub(crate) fn most_hold_all(view: &RegistryView, applied: impl Fn(NodeId) -> Option<Slot>) -> bool {
    let voters = &view.cluster.voters;
    let holders = view.nodes.iter().filter(|(id, node)| {
        // The next one is the first that they decide, or a later one.
        let first = view.cluster.elected.0;
        let holds_all = applied(**id).is_some_and(|applied| applied.0 + 1 >= first);
        // Nobody can ask one that is shut out for anything.
        voters.contains(&node.replica) && !is_shut_out(node) && holds_all
    });
    2 * holders.count() > voters.len()
}

codec_struct!(Change {
    requested,
    voters,
    effective,
    cancelled
});

/// What consensus made of a change, told with the slot that decided it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Decided {
    pub voters: Vec<ReplicaId>,
    pub from: Slot,
}

impl Change {
    /// Whether a registry that has applied `applied` can hold this change of
    /// `voters`.
    pub fn is_valid(&self, voters: &[ReplicaId], applied: Slot) -> bool {
        let decided = |from: Slot| from.0.checked_sub(LEAD_TIME).map(Slot);
        let is_timely = self.effective.is_none_or(|from| {
            from > applied && decided(from).is_some_and(|at| self.requested < at && at <= applied)
        });
        let is_off = self.cancelled && self.effective.is_some() && self.voters == voters;
        self.requested <= applied
            && is_timely
            && self.voters.is_sorted_by(|a, b| a < b)
            && (is_off || self.adds_to(voters) || self.takes_from(voters))
    }

    fn adds_to(&self, voters: &[ReplicaId]) -> bool {
        self.voters.len() == voters.len() + width(voters)
            && self.voters.len() <= MAX_VOTERS
            && voters.iter().all(|voter| self.voters.contains(voter))
    }

    fn takes_from(&self, voters: &[ReplicaId]) -> bool {
        !self.voters.is_empty()
            && self.voters.len() + 1 == voters.len()
            && self.voters.iter().all(|voter| voters.contains(voter))
    }
}

/// How many voters a change adds to `voters`. Two voters stop when either of
/// them does, so a single one gets two more at once.
fn width(voters: &[ReplicaId]) -> usize {
    if voters.len() == 1 { 2 } else { 1 }
}

impl State {
    pub(crate) fn promote(
        &mut self,
        slot: Slot,
        by: &ClientKey,
        expect: Slot,
        nodes: &[NodeId],
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        let mut voters = self.cluster.require_elected(expect)?.to_vec();
        // Consensus would never accept more, and a recorded change blocks
        // all others.
        let is_possible = voters.len() + nodes.len() <= MAX_VOTERS;
        if nodes.len() != width(&voters) || !is_possible || !nodes.is_sorted_by(|a, b| a < b) {
            return Err(Rejected::Invalid);
        }
        for id in nodes {
            let node = self.nodes.get(id).ok_or(Rejected::UnknownNode)?;
            if voters.contains(&node.replica) {
                return Err(Rejected::Invalid);
            }
            // A change cannot be undone without the voters that it adds.
            if !node.is_ready() {
                return Err(Rejected::NotReady { node: *id });
            }
            voters.push(node.replica);
        }
        voters.sort_unstable();
        self.cluster.ask_for(slot, voters.clone(), changes);
        Ok(Applied::Promote { voters })
    }

    pub(crate) fn demote(
        &mut self,
        slot: Slot,
        by: &ClientKey,
        expect: Slot,
        id: NodeId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        let mut voters = self.cluster.require_elected(expect)?.to_vec();
        let leaves = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?.replica;
        if !voters.contains(&leaves) || voters.len() == 1 {
            return Err(Rejected::Invalid);
        }
        voters.retain(|voter| *voter != leaves);
        if let Some(concern) = self.no_majority(&voters, id) {
            let concerns = vec![concern];
            return Err(Rejected::Unsafe { concerns });
        }
        self.cluster.ask_for(slot, voters.clone(), changes);
        Ok(Applied::Demote { voters })
    }

    /// Calls off the change that slot `requested` recorded. What becomes of
    /// it is for consensus to say, because it can be decided by now.
    pub(crate) fn cancel_voters(
        &mut self,
        by: &ClientKey,
        requested: Slot,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        let current = self.cluster.elected;
        let change = self.cluster.change.as_mut();
        let change = change.filter(|change| change.requested == requested);
        let change = change.ok_or(Rejected::Changed { current })?;
        if !change.cancelled {
            if change.effective.is_some() {
                return Err(Rejected::ChangePending);
            }
            change.cancelled = true;
            changes.cluster = true;
        }
        Ok(Applied::CancelVoters)
    }

    /// Begins `slot`, before any of its commands. Whether a node is up
    /// depends on who votes.
    pub(crate) fn enter(
        &mut self,
        slot: Slot,
        decided: Option<&Decided>,
        changes: &mut Changes,
    ) -> Result<(), ApplyError> {
        if self.cluster.enter(slot, decided, changes)? {
            self.drop_reports_of_others(changes);
            let all: Vec<_> = self.nodes.keys().copied().collect();
            self.count_reports(slot, &all, changes);
        }
        Ok(())
    }
}

impl Cluster {
    /// The voters, if nothing is about to change them and they are the ones
    /// that decide since `expect`.
    fn require_elected(&self, expect: Slot) -> Result<&[ReplicaId], Rejected> {
        if self.change.is_some() {
            return Err(Rejected::ChangePending);
        }
        if expect != self.elected {
            let current = self.elected;
            return Err(Rejected::Changed { current });
        }
        Ok(&self.voters)
    }

    fn ask_for(&mut self, slot: Slot, voters: Vec<ReplicaId>, changes: &mut Changes) {
        self.change = Some(Change {
            requested: slot,
            voters,
            effective: None,
            cancelled: false,
        });
        changes.cluster = true;
    }

    /// Begins `slot`: the voters that decide it are the ones that count in
    /// it. `decided` is the change that was decided with it. If nobody asked
    /// for that one, consensus and the registry no longer agree on who
    /// votes, and this fails. One that was called off can be decided as it
    /// was asked for, or as one to the voters that there are. Returns
    /// whether voters begin.
    fn enter(
        &mut self,
        slot: Slot,
        decided: Option<&Decided>,
        changes: &mut Changes,
    ) -> Result<bool, ApplyError> {
        if let Some(Decided { voters, from }) = decided {
            let mut voters = voters.clone();
            voters.sort_unstable();
            let asked = |change: &&mut Change| {
                change.effective.is_none()
                    && (change.voters == voters || change.cancelled && self.voters == voters)
                    && slot.0.checked_add(LEAD_TIME) == Some(from.0)
            };
            let change = self.change.as_mut().filter(asked);
            let change = change.ok_or(ApplyError::UnknownVoters)?;
            change.voters = voters;
            change.effective = Some(*from);
            changes.cluster = true;
        }
        let due = |change: &mut Change| change.effective.is_some_and(|from| from <= slot);
        let Some(change) = self.change.take_if(due) else {
            return Ok(false);
        };
        self.voters = change.voters;
        self.elected = slot;
        changes.cluster = true;
        Ok(true)
    }
}
