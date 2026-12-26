//! Deterministic apply: what an operator asks of nodes and settings.
//!
//! These commands change what is wanted, and the next tick makes the
//! assignments follow. Only a node that is shut out loses its seats at once.
//! Each command names the last change that the operator saw, so a copy that
//! arrives after a later one does nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::mem;

use autobus_core::id::{ClientKey, GenerationId, NodeId, ReplicaId, Roles, Slot};
use autobus_core::registry::{
    Applied, Concern, NodeChange, NodeState, Outcome, Rejected, SettingsChange,
};

use crate::apply::{Changes, is_url, is_zone};
use crate::state::{Left, MAX_WEIGHT, Node, Rebalance, Shard, State};

/// Who asks for a change, and on what grounds.
#[derive(Clone, Copy)]
pub(crate) struct Order<'a> {
    pub by: &'a ClientKey,
    /// The last change that the operator saw of what they want to change.
    pub expect: Slot,
    pub force: bool,
}

impl<'a> Order<'a> {
    pub fn new(by: &'a ClientKey, expect: Slot, force: bool) -> Self {
        Self { by, expect, force }
    }

    /// Requires that nothing changed since the operator looked. What changed
    /// in `slot` itself nobody can have seen, so who names it has guessed.
    /// Such a command would apply again if a copy came later in the slot.
    pub fn require_seen(&self, changed: Slot, slot: Slot) -> Result<(), Rejected> {
        if self.expect == changed && changed < slot {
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
            order.require_seen(node.changed, slot)?;
            node.require_state(&[NodeState::Active])?;
            let mut concerns = self.concerns_without(id, node.kept_roles());
            concerns.extend(self.zones_without(id));
            order.weigh(concerns)?;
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
            order.require_seen(node.changed, slot)?;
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
        order.require_seen(node.changed, slot)?;
        node.require_state(&[NodeState::Active, NodeState::Draining])?;
        // Who votes next was weighed with this node in its place.
        if self.cluster.change.is_some() {
            return Err(Rejected::ChangePending);
        }
        // A voter that is only up without what this one says of it is not in
        // reach of all the others: some of them say the same. So it is not
        // counted for a majority.
        let voters = &self.cluster.voters;
        let votes = voters.contains(&node.replica);
        let no_majority = self.no_majority(voters, id).filter(|_| votes);
        // Anything else that is up then takes over from it at once.
        let others = self.nodes_without_word_of(id);
        let now = mem::replace(&mut self.nodes, others);
        let mut concerns = self.concerns_of_block(id);
        self.nodes = now;
        concerns.extend(no_majority);
        order.weigh(concerns)?;

        let changed = self.set_state(slot, id, NodeState::Blocked, changes)?;
        // Nobody hears it until it is let in again, whatever its store finds.
        if let Some(node) = self.nodes.get_mut(&id) {
            node.to_compare = node.boot.as_ref().map(|_| slot);
        }
        self.drop_reports_of_others(changes);
        // Without its reports another node can be up again.
        let all: Vec<_> = self.nodes.keys().copied().collect();
        self.count_reports(slot, &all, changes);
        Ok(Applied::Block { changed })
    }

    /// What speaks against a block of the node `id`, but for the voters.
    fn concerns_of_block(&self, id: NodeId) -> Vec<Concern> {
        let kept = self.nodes.get(&id).map_or(Roles::NONE, Node::kept_roles);
        // One that keeps no seats can have some all the same, until there is
        // somewhere for them to go. It loses them at once, and the next epoch
        // takes a whole set of nodes.
        let roles = match self.has_seat(id) {
            true => Roles::STORAGE.union(Roles::SEQUENCER),
            false => kept,
        };
        let mut concerns = self.concerns_without(id, roles);
        concerns.extend(self.zones_without(id));
        let holdings = self.holdings(id);
        if holdings.unfinished > 0 {
            let shards = holdings.unfinished;
            concerns.push(Concern::Unfinished { shards });
        }
        if holdings.last > 0 {
            let shards = holdings.last;
            concerns.push(Concern::HidesLastCopy { shards });
        }
        concerns
    }

    /// The nodes as they are once nothing that `id` reported counts.
    fn nodes_without_word_of(&self, id: NodeId) -> BTreeMap<NodeId, Node> {
        let mut nodes = self.nodes.clone();
        for node in nodes.values_mut() {
            if node.reports.remove(&id).is_some() {
                node.up = self.is_up(node);
            }
        }
        nodes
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
        // Every epoch has given up on it, so what it still holds is lost.
        // The machine can come back as another node.
        if self.cluster.destroyed().contains(&id) {
            return Err(Rejected::NodeIs { state: node.state });
        }
        if node.state != NodeState::Active {
            order.require_seen(node.changed, slot)?;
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
        order.require_seen(node.changed, slot)?;
        node.require_state(&[NodeState::Draining, NodeState::Blocked])?;
        if self.is_elected(node.replica) {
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
                left: holdings.fewest,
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
        self.forget_lacks(id, changes);
        Ok(Applied::Remove { changed })
    }

    /// Changes what the operator says of a node. The next tick moves the
    /// seats that it does not keep, and everything else counts from the next
    /// epoch on.
    pub(crate) fn update_node(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: NodeId,
        change: &NodeChange,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let node = self.nodes.get(&id).ok_or(Rejected::UnknownNode)?;
        if node.state == NodeState::Removed {
            return Err(Rejected::NodeIs { state: node.state });
        }
        if !is_valid(change) {
            return Err(Rejected::Invalid);
        }
        let mut changed = node.clone();
        changed.adopt(change);
        if changed != *node {
            order.require_seen(node.changed, slot)?;
            let loses = |role: &Roles| node.keeps_seat(*role) && !changed.keeps_seat(*role);
            let lost = [Roles::STORAGE, Roles::SEQUENCER].into_iter().filter(loses);
            let mut concerns = self.concerns_without(id, lost.fold(Roles::NONE, Roles::union));
            concerns.extend(self.fewer_zones(id, node, &changed));
            order.weigh(concerns)?;
            changed.changed = slot;
            self.nodes.insert(id, changed);
            changes.nodes.insert(id);
        }
        let changed = self.nodes[&id].changed;
        Ok(Applied::UpdateNode { changed })
    }

    /// The concern that copies lie in fewer zones if the node `id` keeps no
    /// seat, if that is so.
    fn zones_without(&self, id: NodeId) -> Option<Concern> {
        let now = self.nodes.get(&id)?;
        let mut then = now.clone();
        then.state = NodeState::Draining;
        self.fewer_zones(id, now, &then)
    }

    /// The concern that copies lie in fewer zones if the node `id` is `then`
    /// in place of `now`, if that is so. Whether that node is up plays no
    /// part, as with the other concerns about it.
    fn fewer_zones(&self, id: NodeId, now: &Node, then: &Node) -> Option<Concern> {
        let others = self.nodes.iter().filter(|(other, _)| **other != id);
        let stores = others.filter(|(_, node)| node.is_eligible(Roles::STORAGE));
        let others: BTreeSet<_> = stores.map(|(_, node)| node.zone.as_ref()).collect();
        let zones = |node: &Node| {
            let own = node.keeps_seat(Roles::STORAGE);
            others.len() + usize::from(own && !others.contains(&node.zone.as_ref()))
        };
        let (now, left) = (zones(now), zones(then));
        let need = now.min(self.cluster.settings.replication.into());
        // If no store is left, there are too few of those.
        (0 < left && left < need).then(|| Concern::FewerZones {
            left: count(left),
            need: count(need),
        })
    }

    /// Begins to look at every shard, from the first one on. The ticks do
    /// that, see [`start_moves`](Self::start_moves).
    pub(crate) fn begin_rebalance(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        let last = self.cluster.rebalance;
        let is_same = |last: &Rebalance| last.by == *order.by && last.expected == order.expect;
        if let Some(Rebalance { started, .. }) = last.filter(is_same) {
            return Ok(Applied::Rebalance { started });
        }
        order.require_seen(last.map_or(Slot(0), |last| last.started), slot)?;
        self.cluster.rebalance = Some(Rebalance {
            by: *order.by,
            expected: order.expect,
            started: slot,
            left: Some(Left::ALL),
        });
        changes.cluster = true;
        Ok(Applied::Rebalance { started: slot })
    }

    /// Lets the clients in after a recovery. `generation` is the one whose
    /// keys and nodes the admin has looked at. If it is over, the next one
    /// can have brought back others.
    pub(crate) fn admit_clients(
        &mut self,
        by: &ClientKey,
        generation: GenerationId,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        if generation != self.generation() {
            return Err(Rejected::Invalid);
        }
        changes.cluster |= mem::take(&mut self.cluster.admins_only);
        Ok(Applied::AdmitClients)
    }

    /// Has the cluster go on in the version `target`, if every node that takes
    /// part said at its last boot that it can follow. One that is away counts
    /// as well: it comes back with what it had.
    ///
    /// This binary may be one that cannot. That is for the caller to see, and
    /// no reason to refuse what every other node does.
    pub(crate) fn upgrade_finalize(
        &mut self,
        by: &ClientKey,
        target: u32,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(by)?;
        let now = self.cluster.version;
        if target < now {
            return Err(Rejected::VersionOver { now });
        }
        let is_new = target > now;
        if is_new {
            let members = self.nodes.iter().filter(|(_, node)| node.is_member());
            let latest = members.map(|(id, node)| {
                let boot = node.boot.as_ref();
                (*id, boot.map(|boot| boot.max_cluster_version))
            });
            let nodes: Vec<_> = latest.filter(|(_, can)| *can < Some(target)).collect();
            if !nodes.is_empty() {
                return Err(Rejected::NodesTooOld { nodes });
            }
            self.cluster.version = target;
            changes.cluster = true;
        }
        Ok(Applied::UpgradeFinalize { is_new })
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

    /// Whether the node `id` has a seat in some open epoch.
    fn has_seat(&self, id: NodeId) -> bool {
        let mut open = self.shards.iter().filter_map(Shard::open);
        open.any(|epoch| epoch.names(id))
    }

    /// What speaks against giving no more seats for `roles` to the node `id`.
    fn concerns_without(&self, id: NodeId, roles: Roles) -> Vec<Concern> {
        let left = |role| {
            let others = self.nodes.iter().filter(|(other, _)| **other != id);
            others.filter(|(_, node)| node.is_eligible(role)).count()
        };
        let mut concerns = Vec::new();
        if roles.contains(Roles::STORAGE) {
            let need = self.cluster.settings.replication;
            concerns.extend(too_few(left(Roles::STORAGE), need));
        }
        if roles.contains(Roles::SEQUENCER) && left(Roles::SEQUENCER) == 0 {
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
            order.require_seen(self.cluster.configured, slot)?;
            let longest_ms = self.cluster.max_dedup_window_ms;
            if settings.check(longest_ms).is_err() {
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

/// Whether `change` names anything, and only what a node can have.
fn is_valid(change: &NodeChange) -> bool {
    let NodeChange {
        url,
        zone,
        weight,
        roles,
    } = change;
    *change != NodeChange::default()
        && url.as_ref().is_none_or(|url| is_url(url))
        && zone.as_ref().is_none_or(|zone| is_zone(zone.as_ref()))
        && weight.is_none_or(|weight| weight <= MAX_WEIGHT)
        && *roles != Some(Roles::NONE)
}

impl Node {
    fn adopt(&mut self, change: &NodeChange) {
        self.url = change.url.as_ref().unwrap_or(&self.url).clone();
        self.zone = change.zone.as_ref().unwrap_or(&self.zone).clone();
        self.weight = change.weight.unwrap_or(self.weight);
        self.roles = change.roles.unwrap_or(self.roles);
    }

    /// Whether what an operator says of it is within the limits.
    pub(crate) fn is_described(&self) -> bool {
        is_url(&self.url)
            && is_zone(self.zone.as_ref())
            && self.weight <= MAX_WEIGHT
            && self.roles != Roles::NONE
    }

    /// The roles for which it keeps the seats that it has.
    pub(crate) fn kept_roles(&self) -> Roles {
        let roles = [Roles::STORAGE, Roles::SEQUENCER].into_iter();
        let kept = roles.filter(|role| self.keeps_seat(*role));
        kept.fold(Roles::NONE, Roles::union)
    }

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
        self.given_up = None;
        self.rebind = None;
    }

    /// Whether nothing is left that [`forget`](Self::forget) drops.
    pub(crate) fn is_forgotten(&self) -> bool {
        self.reports.is_empty()
            && self.used_nonces.is_empty()
            && !self.full
            && self.given_up.is_none()
            && self.rebind.is_none()
    }
}

pub(crate) fn count(of: usize) -> u32 {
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
