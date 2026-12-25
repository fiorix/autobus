//! Deterministic apply: what an operator asks of nodes and settings.
//!
//! These commands change what is wanted and nothing else. The next tick
//! makes the assignments follow. Each names the last change that the
//! operator saw, so a copy that arrives after a later command does nothing.

use autobus_core::id::{ClientKey, NodeId, Roles, Slot};
use autobus_core::registry::{Applied, Concern, NodeState, Outcome, Rejected, SettingsChange};

use crate::apply::{Changes, settings_are_valid};
use crate::state::{Node, State};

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
            if node.state != NodeState::Active {
                return Err(Rejected::Invalid);
            }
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
            if node.state != NodeState::Draining {
                return Err(Rejected::Invalid);
            }
        }
        let changed = self.set_state(slot, id, NodeState::Active, changes)?;
        Ok(Applied::Undrain { changed })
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

/// The concern that `left` nodes cannot hold an epoch of `need` members, if
/// that is so.
fn too_few(left: usize, need: u8) -> Option<Concern> {
    (left < usize::from(need)).then(|| Concern::TooFewStores {
        left: u32::try_from(left).unwrap_or(u32::MAX),
        need: need.into(),
    })
}
