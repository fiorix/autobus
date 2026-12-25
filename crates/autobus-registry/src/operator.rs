//! Deterministic apply: what an operator asks of nodes and settings.
//!
//! These commands change what is wanted, and the next tick makes the
//! assignments follow. Only a node that is shut out loses its seats at once.
//! Each command names the last change that the operator saw, so a copy that
//! arrives after a later one does nothing.

use std::collections::BTreeSet;

use autobus_core::id::{ClientKey, NodeId, ReplicaId, Roles, Slot};
use autobus_core::registry::{Applied, Concern, NodeState, Outcome, Rejected, SettingsChange};

use crate::apply::{Changes, settings_are_valid};
use crate::state::{Node, Shard, State};

/// Who asks for a change, and on what grounds.
#[derive(Clone, Copy)]
pub(crate) struct Order<'a> {
    pub by: &'a ClientKey,
    /// The last change that the operator saw of what they want to change.
    pub expect: Slot,
    pub force: bool,
}

impl Order<'_> {
    /// Requires that nothing changed since the operator looked.
    fn require_seen(&self, changed: Slot) -> Result<(), Rejected> {
        if self.expect == changed {
            Ok(())
        } else {
            Err(Rejected::Changed { current: changed })
        }
    }

    /// Passes over `concerns` if there are none or the operator insists,
    /// and names all of them otherwise.
    fn weigh(&self, concerns: Vec<Concern>) -> Result<(), Rejected> {
        let passes = |concern: &Concern| self.force && concern.yields_to_force();
        if concerns.iter().all(passes) {
            Ok(())
        } else {
            Err(Rejected::Unsafe { concerns })
        }
    }
}

impl State {
    pub(crate) fn drain(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: NodeId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if node.state != NodeState::Draining {
            order.require_seen(node.changed)?;
            node.require_state(&[NodeState::Active])?;
            order.weigh(self.concerns_without(id, node))?;
        }
        let changed = self.set_state(slot, id, NodeState::Draining, changes)?;
        Ok(Applied::Drain { changed })
    }

    pub(crate) fn undrain(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: NodeId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if node.state != NodeState::Active {
            order.require_seen(node.changed)?;
            node.require_state(&[NodeState::Draining])?;
        }
        let changed = self.set_state(slot, id, NodeState::Active, changes)?;
        Ok(Applied::Undrain { changed })
    }

    pub(crate) fn block(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: NodeId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if node.state == NodeState::Blocked {
            let changed = node.changed;
            return Ok(Applied::Block { changed });
        }
        order.require_seen(node.changed)?;
        node.require_state(&[NodeState::Active, NodeState::Draining])?;
        // Who votes next was weighed with this node in its place.
        if self.cluster.change.is_some() {
            return Err(Rejected::ChangePending);
        }
        let mut concerns = self.concerns_without(id, node);
        let holdings = self.holdings(id);
        if holdings.unfinished > 0 {
            let shards = holdings.unfinished;
            concerns.push(Concern::Unfinished { shards });
        }
        if holdings.last > 0 {
            let shards = holdings.last;
            concerns.push(Concern::HidesLastCopy { shards });
        }
        let voters = &self.cluster.voters;
        if voters.contains(&node.replica) {
            concerns.extend(self.no_majority(voters, id));
        }
        order.weigh(concerns)?;

        let changed = self.set_state(slot, id, NodeState::Blocked, changes)?;
        self.drop_reports_of_others(changes);
        // Without its reports another node can be up again.
        let all: Vec<_> = self.nodes.keys().copied().collect();
        self.count_reports(slot, &all, changes);
        Ok(Applied::Block { changed })
    }

    /// Lets a node in again, with the process that it had. All epochs that
    /// this one had a seat in were superseded, as if it had been cut off.
    pub(crate) fn unblock(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: NodeId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if node.state != NodeState::Active {
            order.require_seen(node.changed)?;
            node.require_state(&[NodeState::Blocked])?;
        }
        let changed = self.set_state(slot, id, NodeState::Active, changes)?;
        self.count_reports(slot, &[id], changes);
        Ok(Applied::Unblock { changed })
    }

    /// Takes a node out for good. Its entry stays: epochs name it until they
    /// are trimmed, and nobody else may come with its key.
    pub(crate) fn remove(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: NodeId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if node.state == NodeState::Removed {
            let changed = node.changed;
            return Ok(Applied::Remove { changed });
        }
        order.require_seen(node.changed)?;
        node.require_state(&[NodeState::Draining, NodeState::Blocked])?;
        let change = self.cluster.change.iter();
        let mut voters = change
            .flat_map(|change| &change.voters)
            .chain(&self.cluster.voters);
        if voters.any(|voter| *voter == node.replica) {
            return Err(Rejected::StillVotes);
        }
        let is_assigned = |shard: &&Shard| {
            let mut epochs = shard.epochs.iter();
            epochs.any(|epoch| epoch.recovered.is_none() && epoch.names(id))
        };
        let assigned = self.shards.iter().filter(is_assigned).count();
        if assigned > 0 {
            let shards = count(assigned);
            return Err(Rejected::StillAssigned { shards });
        }
        let holdings = self.holdings(id);
        let mut concerns = Vec::new();
        if holdings.last > 0 {
            let shards = holdings.last;
            concerns.push(Concern::TakesLastCopy { shards });
        }
        if holdings.shards > 0 {
            concerns.push(Concern::HasCopies {
                shards: holdings.shards,
                for_ms: holdings.for_ms,
            });
        }
        order.weigh(concerns)?;

        let changed = self.set_state(slot, id, NodeState::Removed, changes)?;
        for (other, node) in &mut self.nodes {
            node.reports.remove(&id);
            if *other == id {
                node.forget();
            }
        }
        self.count_reports(slot, &[id], changes);
        Ok(Applied::Remove { changed })
    }

    /// Gives a node another administrative state, unless it has that one.
    /// Returns the slot of its last change.
    fn set_state(
        &mut self,
        slot: Slot,
        id: NodeId,
        state: NodeState,
        changes: &mut Changes,
    ) -> Result<Slot, Rejected> {
        let node = self.nodes.get_mut(&id).ok_or(Rejected::UnknownNode)?;
        if node.state != state {
            node.state = state;
            node.changed = slot;
            changes.nodes.insert(id);
        }
        Ok(node.changed)
    }

    /// What speaks against taking `node`, whose id is `id`, out of
    /// placement.
    fn concerns_without(&self, id: NodeId, node: &Node) -> Vec<Concern> {
        let left = |role| {
            let others = self.nodes.iter().filter(|(other, _)| **other != id);
            others.filter(|(_, node)| node.is_eligible(role)).count()
        };
        let mut concerns = Vec::new();
        if node.roles.contains(Roles::STORAGE) {
            let need = self.cluster.settings.replication;
            concerns.extend(too_few(left(Roles::STORAGE), need));
        }
        if node.roles.contains(Roles::SEQUENCER) && left(Roles::SEQUENCER) == 0 {
            concerns.push(Concern::NoSequencer);
        }
        concerns
    }

    /// The concern that fewer than a majority of `voters` are up if `without`
    /// does not count, if that is so.
    pub(crate) fn no_majority(&self, voters: &[ReplicaId], without: NodeId) -> Option<Concern> {
        let others = self.nodes.iter().filter(|(id, _)| **id != without);
        let up = others.filter(|(_, node)| node.up && voters.contains(&node.replica));
        let (left, need) = (up.count(), voters.len() / 2 + 1);
        (left < need).then(|| Concern::NoMajority {
            left: count(left),
            need: count(need),
        })
    }

    pub(crate) fn set_config(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        change: &SettingsChange,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let now = &self.cluster.settings;
        let settings = now.with(change);
        if settings != *now {
            order.require_seen(self.cluster.configured)?;
            if !settings_are_valid(&settings, self.cluster.max_dedup_window_ms) {
                return Err(Rejected::Invalid);
            }
            let mut concerns = Vec::new();
            if settings.replication != now.replication {
                concerns.push(Concern::Replication {
                    now: now.replication,
                });
            }
            if settings.replication > now.replication {
                let nodes = self.nodes.values();
                let stores = nodes.filter(|node| node.is_eligible(Roles::STORAGE));
                concerns.extend(too_few(stores.count(), settings.replication));
            }
            if settings.retention_ms < now.retention_ms {
                concerns.push(Concern::ShorterRetention {
                    now_ms: now.retention_ms,
                });
            }
            order.weigh(concerns)?;
            self.cluster.settings = settings;
            self.cluster.configured = slot;
            changes.cluster = true;
        }
        let changed = self.cluster.configured;
        Ok(Applied::SetConfig { changed })
    }
}

impl Node {
    /// Requires the node to be in one of `states`.
    fn require_state(&self, states: &[NodeState]) -> Result<(), Rejected> {
        if states.contains(&self.state) {
            Ok(())
        } else {
            Err(Rejected::NodeIs { state: self.state })
        }
    }

    /// Drops what only matters for a node that can boot or be given a seat.
    pub(crate) fn forget(&mut self) {
        self.used_nonces = BTreeSet::new();
        self.reports.clear();
        self.full = false;
    }

    /// Whether nothing is left that [`forget`](Self::forget) drops.
    pub(crate) fn is_forgotten(&self) -> bool {
        self.reports.is_empty() && self.used_nonces.is_empty() && !self.full
    }
}

fn count(of: usize) -> u32 {
    u32::try_from(of).unwrap_or(u32::MAX)
}

/// The concern that `left` nodes cannot hold an epoch of `need` members, if
/// that is so.
fn too_few(left: usize, need: u8) -> Option<Concern> {
    (left < usize::from(need)).then(|| Concern::TooFewStores {
        left: count(left),
        need: need.into(),
    })
}
