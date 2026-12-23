//! Which nodes hold and sequence a shard epoch.
//!
//! The choice depends only on replicated state and integer arithmetic, and
//! every comparison ends in the node id, so no two nodes can disagree.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use autobus_core::hash::rendezvous_score;
use autobus_core::id::{NodeId, Roles, ShardId};

use crate::state::{EpochState, Node};

/// What a new epoch of a shard has to take into account.
pub(crate) struct Vacancy<'a> {
    pub shard: ShardId,
    pub replication: u8,
    /// The epoch being replaced. Its healthy nodes keep their roles.
    pub previous: Option<&'a EpochState>,
    /// Nodes that recently timed out on this shard, with the registry time
    /// of the last occurrence.
    pub exclusions: &'a BTreeMap<NodeId, u64>,
    /// The sequencer to move off its node, if another one is eligible.
    pub leave: Option<NodeId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Seats {
    pub sequencer: NodeId,
    /// Ascending.
    pub replicas: Vec<NodeId>,
}

/// Whether there are enough eligible nodes to place any shard.
pub(crate) fn can_place(nodes: &BTreeMap<NodeId, Node>, replication: u8) -> bool {
    let eligible = |role| nodes.values().filter(|n| n.is_eligible(role)).count();
    eligible(Roles::STORAGE) >= usize::from(replication) && eligible(Roles::SEQUENCER) > 0
}

/// The nodes of the next epoch, or `None` when there are too few eligible
/// storage nodes or no eligible sequencer.
pub(crate) fn place(nodes: &BTreeMap<NodeId, Node>, vacancy: &Vacancy<'_>) -> Option<Seats> {
    let score = |id: NodeId, node: &Node| rendezvous_score(vacancy.shard, id, node.weight);
    let eligible = |role: Roles| {
        nodes
            .iter()
            .filter(move |(_, node)| node.is_eligible(role))
            .map(|(id, node)| (*id, node))
    };

    let mut chosen: Vec<(NodeId, &Node)> = Vec::new();
    for _ in 0..vacancy.replication {
        let best = eligible(Roles::STORAGE)
            .filter(|(id, _)| chosen.iter().all(|(taken, _)| taken != id))
            .max_by_key(|(id, node)| {
                let excluded_at = vacancy.exclusions.get(id).copied();
                let stays = excluded_at.is_none()
                    && vacancy.previous.is_some_and(|e| e.member(*id).is_some());
                // Nodes without a zone share one, so a cluster that names
                // none gets no false spread.
                let new_zone = chosen.iter().all(|(_, taken)| taken.zone != node.zone);
                (
                    Reverse(excluded_at),
                    stays,
                    new_zone,
                    score(*id, node),
                    Reverse(*id),
                )
            })?;
        chosen.push(best);
    }
    let mut replicas: Vec<NodeId> = chosen.into_iter().map(|(id, _)| id).collect();
    replicas.sort_unstable();

    let previous = vacancy.previous.map(|epoch| epoch.sequencer.node);
    let (sequencer, _) = eligible(Roles::SEQUENCER).max_by_key(|(id, node)| {
        (
            vacancy.leave != Some(*id),
            !vacancy.exclusions.contains_key(id),
            previous == Some(*id),
            replicas.contains(id),
            score(*id, node),
            Reverse(*id),
        )
    })?;
    Some(Seats {
        sequencer,
        replicas,
    })
}
