//! Clusters for deterministic tests.

use std::collections::BTreeSet;

use autobus_core::id::{NodeId, NodeKey, ReplicaId, Roles, Slot};
use autobus_core::registry::{Bootstrap, NodeState, Rejected};

use crate::machine::{Registry, founding};
use crate::state::Node;

pub(crate) mod disk;
pub(crate) mod network;

pub use network::{Network, Weather};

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
        Self::with_voters_and_others(bootstrap, nodes, Vec::new())
    }

    /// As [`with_nodes`](Self::with_nodes), with nodes after those that have
    /// no vote.
    pub(crate) fn with_voters_and_others(
        bootstrap: Bootstrap,
        voters: Vec<TestNode>,
        others: Vec<TestNode>,
    ) -> Result<Self, Rejected> {
        let vote = voters
            .iter()
            .map(|_| true)
            .chain(others.iter().map(|_| false));
        let votes = vote.collect::<Vec<_>>();
        let nodes = voters.into_iter().chain(others).zip(votes);
        let mut registry = Self::new();
        let entry = registry
            .apply(Slot(0), &founding(bootstrap))
            .map_err(|_| Rejected::Invalid)?;
        entry.outcomes.into_iter().collect::<Result<Vec<_>, _>>()?;
        registry.edit(|state| {
            for ((node, votes), id) in nodes.zip(2_u8..) {
                if votes {
                    state.cluster.voters.push(ReplicaId(u32::from(id)));
                }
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

/// SplitMix64.
pub(crate) struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    /// A number below `bound`, which is not 0.
    pub fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}
