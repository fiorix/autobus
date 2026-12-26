//! What voters report about nodes that they cannot reach.
//!
//! A single voter can be the one that is cut off. So a node counts as down
//! only while more than half of the voters report its current boot.

use autobus_core::codec_struct;
use autobus_core::id::{Incarnation, NodeId, Paths, Slot};
use autobus_core::registry::{Applied, Outcome, Rejected};

use crate::apply::Changes;
use crate::state::{Node, State};

/// The latest word of one voter about the current boot of a node. It stays
/// when the voter takes its report back, because an older one can still
/// come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Report {
    /// The boot of the voter that spoke. Each one counts from the start.
    pub boot: Slot,
    pub seq: u64,
    /// None at all once the voter reaches the node again.
    pub failed: Paths,
}

codec_struct!(Report { boot, seq, failed });

impl Report {
    pub fn stands(&self) -> bool {
        self.failed != Paths::NONE
    }
}

impl State {
    /// Takes what `from` says about `target`: which paths failed, or none if
    /// all of them work.
    pub(crate) fn report(
        &mut self,
        slot: Slot,
        from: Incarnation,
        target: Incarnation,
        seq: u64,
        failed: Paths,
        changes: &mut Changes,
    ) -> Result<bool, Rejected> {
        if !self.is_voter(from.node) {
            return Err(Rejected::NotPermitted);
        }
        self.require_current(target)?;
        if from.node == target.node {
            return Err(Rejected::Invalid);
        }
        let node = self
            .nodes
            .get_mut(&target.node)
            .ok_or(Rejected::UnknownNode)?;
        if let Some(last) = node.reports.get(&from.node)
            && (from.boot_slot, seq) <= (last.boot, last.seq)
        {
            return Err(Rejected::StaleReport { seq: last.seq });
        }
        let report = Report {
            boot: from.boot_slot,
            seq,
            failed,
        };
        node.reports.insert(from.node, report);
        changes.nodes.insert(target.node);
        self.count_reports(slot, &[target.node], changes);
        Ok(self.nodes.get(&target.node).is_some_and(|node| node.up))
    }

    pub(crate) fn suspect(
        &mut self,
        slot: Slot,
        from: Incarnation,
        (target, seq): (Incarnation, u64),
        failed: Paths,
        changes: &mut Changes,
    ) -> Outcome {
        if failed == Paths::NONE {
            return Err(Rejected::Invalid);
        }
        let up = self.report(slot, from, target, seq, failed, changes)?;
        Ok(Applied::Suspect { up })
    }

    pub(crate) fn unsuspect(
        &mut self,
        slot: Slot,
        from: Incarnation,
        (target, seq): (Incarnation, u64),
        changes: &mut Changes,
    ) -> Outcome {
        let up = self.report(slot, from, target, seq, Paths::NONE, changes)?;
        Ok(Applied::Unsuspect { up })
    }

    /// Takes back what nodes have reported that do not vote any more or are
    /// shut out. They cannot do so themselves, and it would count again once
    /// they are back.
    pub(crate) fn drop_reports_of_others(&mut self, changes: &mut Changes) {
        let voters = &self.cluster.voters;
        let nodes = self.nodes.iter();
        let counts = |node: &Node| node.is_member() && voters.contains(&node.replica);
        let others = nodes.filter(|(_, node)| !counts(node));
        let others: Vec<NodeId> = others.map(|(id, _)| *id).collect();
        for (id, node) in &mut self.nodes {
            for reporter in &others {
                let report = node.reports.get_mut(reporter);
                if let Some(report) = report.filter(|report| report.stands()) {
                    report.failed = Paths::NONE;
                    changes.nodes.insert(*id);
                }
            }
        }
    }

    /// Decides again which of `ids` are up and moves assignments to match.
    pub(crate) fn count_reports(&mut self, slot: Slot, ids: &[NodeId], changes: &mut Changes) {
        let (mut fell, mut rose) = (Vec::new(), false);
        let (now, ending_ms) = (self.clock.time_ms, self.ending_ms());
        for id in ids {
            let up = self.nodes.get(id).is_some_and(|node| self.is_up(node));
            let Some(node) = self.nodes.get_mut(id).filter(|node| node.up != up) else {
                continue;
            };
            node.set_up(up, now, ending_ms);
            changes.nodes.insert(*id);
            if up {
                rose = true;
            } else {
                fell.push(*id);
            }
        }
        // Only now, so that nothing moves to a node that is down as well.
        for id in fell {
            self.supersede_node(slot, id, changes);
        }
        if rose {
            self.start_cold();
            self.fill_unassigned(slot, changes);
        }
    }

    /// Whether `node` runs, by its own word and by that of the voters. A
    /// banned boot does not, whoever still hears it, and neither does one of
    /// a node that is shut out. One that cannot follow the version of the
    /// cluster stops as soon as it hears of it, which it may have missed while
    /// its node was blocked.
    pub(crate) fn is_up(&self, node: &Node) -> bool {
        let voters = &self.cluster.voters;
        let votes = |id: &NodeId| {
            let voter = self.nodes.get(id);
            voter.is_some_and(|voter| voters.contains(&voter.replica))
        };
        let standing = node.reports.iter().filter(|(_, report)| report.stands());
        let against = standing.filter(|(reporter, _)| votes(reporter)).count();
        let version = self.cluster.version;
        let boot = node.boot.as_ref();
        let can_follow = boot.is_some_and(|boot| boot.max_cluster_version >= version);
        let may_run = node.is_member() && can_follow && !node.is_banned();
        may_run && !node.stopped && 2 * against <= voters.len()
    }
}
