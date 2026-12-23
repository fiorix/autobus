//! Clusters for deterministic tests.

use std::collections::BTreeSet;

use autobus_core::id::{NodeId, NodeKey, ReplicaId, Roles, Slot};
use autobus_core::registry::{Bootstrap, Command, NodeState, Proposal, Rejected};

use crate::machine::Registry;
use crate::state::Node;

/// A further node of a test cluster.
#[derive(Clone, Debug)]
pub struct TestNode {
    /// What it may be assigned.
    pub roles: Roles,
    /// Its placement weight.
    pub weight: u32,
    /// Its zone.
    pub zone: Option<String>,
}

impl Registry {
    /// A registry that applied `bootstrap` at slot 0 and also holds `nodes`,
    /// which get the ids 2, 3 and so on. All of them are voters, and none
    /// has booted.
    ///
    /// This stands in for admission, so the state is not reachable from the
    /// log alone. Restore it from a snapshot, not by replay.
    pub fn with_nodes(bootstrap: Bootstrap, nodes: Vec<TestNode>) -> Result<Self, Rejected> {
        let mut registry = Self::new();
        let proposal = Proposal {
            version: bootstrap.cluster_version,
            from: None,
            commands: vec![Command::Bootstrap(Box::new(bootstrap))],
        };
        let entry = registry
            .apply(Slot(0), &proposal)
            .map_err(|_| Rejected::Invalid)?;
        entry.outcomes.into_iter().collect::<Result<Vec<_>, _>>()?;
        registry.edit(|state| {
            for (node, id) in nodes.into_iter().zip(2_u8..) {
                state.cluster.voters.push(ReplicaId(u32::from(id)));
                state.nodes.insert(
                    NodeId(u64::from(id)),
                    Node {
                        replica: ReplicaId(u32::from(id)),
                        key: NodeKey([id; 32]),
                        url: format!("https://node-{id}.test"),
                        zone: node.zone,
                        roles: node.roles,
                        weight: node.weight,
                        state: NodeState::Active,
                        up: false,
                        boot: None,
                        used_nonces: BTreeSet::new(),
                    },
                );
            }
        });
        Ok(registry)
    }
}
