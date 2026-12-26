//! Which nodes hold and sequence a shard epoch.
//!
//! The choice depends only on replicated state and integer arithmetic, and
//! every comparison ends in the node id, so no two nodes can disagree.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use autobus_core::hash::rendezvous_score;
use autobus_core::id::{NodeId, Roles, ShardId};

use crate::state::{EpochState, Node};

/// Why a shard gets a new epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Cause {
    /// It has to have one. The healthy nodes of the last one keep their
    /// roles.
    Handoff,
    /// It lies elsewhere than a placement from nothing would put it.
    Trickle,
    /// The same, and an operator asked for it. Somebody who knows of a node
    /// that failed lately has looked after it.
    Rebalance,
}

/// What a new epoch of a shard has to take into account.
pub(crate) struct Vacancy<'a> {
    pub shard: ShardId,
    pub replication: u8,
    pub cause: Cause,
    /// The epoch being replaced.
    pub last: Option<&'a EpochState>,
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

const ROLES: [Roles; 2] = [Roles::STORAGE, Roles::SEQUENCER];

/// A node that may be given a seat.
struct Candidate<'a> {
    id: NodeId,
    node: &'a Node,
    score: Option<u64>,
}

/// Whether there are enough eligible nodes to place any shard.
pub(crate) fn can_place(nodes: &BTreeMap<NodeId, Node>, replication: u8) -> bool {
    let eligible = |role| nodes.values().filter(|n| n.is_eligible(role)).count();
    eligible(Roles::STORAGE) >= usize::from(replication) && eligible(Roles::SEQUENCER) > 0
}

/// The nodes of the next epoch, or `None` when there are too few eligible
/// storage nodes or no eligible sequencer.
///
/// A node that a reseat gave up on lately gets another seat only if there are
/// not enough others. Its disk or its link can be too slow for the next shard
/// as well, and each one takes no writes until that is noticed. Whatever it
/// has it does get on with, so it keeps that.
pub(crate) fn place(nodes: &BTreeMap<NodeId, Node>, vacancy: &Vacancy<'_>) -> Option<Seats> {
    // Scores are what this costs, so each node gets its own only once.
    let takes_any = |node: &Node| ROLES.iter().any(|role| node.is_eligible(*role));
    let nodes = nodes.iter().filter(|(_, node)| takes_any(node));
    let candidates: Vec<Candidate<'_>> = nodes
        .map(|(id, node)| Candidate {
            id: *id,
            node,
            score: rendezvous_score(vacancy.shard, *id, node.weight),
        })
        .collect();
    let eligible = |role: Roles| {
        let candidates = candidates.iter();
        candidates.filter(move |candidate| candidate.node.is_eligible(role))
    };

    let is_wary = vacancy.cause != Cause::Rebalance;
    let keeps = vacancy.cause == Cause::Handoff;
    let is_out = |new: &Candidate<'_>| is_wary && new.node.given_up_ms.is_some();

    let mut chosen: Vec<&Candidate<'_>> = Vec::new();
    for _ in 0..vacancy.replication {
        let best = eligible(Roles::STORAGE)
            .filter(|new| chosen.iter().all(|taken| taken.id != new.id))
            .max_by_key(|new| {
                let excluded_at = vacancy.exclusions.get(&new.id).copied();
                let holds = vacancy.last.is_some_and(|e| e.member(new.id).is_some());
                let stays = keeps && holds && excluded_at.is_none();
                // Nodes without a zone share one, so a cluster that names
                // none gets no false spread.
                let mut taken = chosen.iter();
                let new_zone = taken.all(|taken| taken.node.zone != new.node.zone);
                (
                    Reverse(excluded_at),
                    holds || !is_out(new),
                    stays,
                    new_zone,
                    new.score,
                    Reverse(new.id),
                )
            })?;
        chosen.push(best);
    }
    let mut replicas: Vec<NodeId> = chosen.into_iter().map(|taken| taken.id).collect();
    replicas.sort_unstable();

    let last = vacancy.last.map(|epoch| epoch.sequencer.node);
    let sequencer = eligible(Roles::SEQUENCER).max_by_key(|new| {
        let holds = last == Some(new.id);
        (
            vacancy.leave != Some(new.id),
            !vacancy.exclusions.contains_key(&new.id),
            holds || !is_out(new),
            keeps && holds,
            replicas.contains(&new.id),
            new.score,
            Reverse(new.id),
        )
    })?;
    Some(Seats {
        sequencer: sequencer.id,
        replicas,
    })
}
