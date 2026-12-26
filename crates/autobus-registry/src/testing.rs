//! Clusters for deterministic tests.

#[cfg(test)]
use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::sync::{Arc, Mutex, MutexGuard};

#[cfg(test)]
use autobus_core::hash::xxh64;
use autobus_core::id::{GenerationId, NodeId, NodeKey, ReplicaId, Roles, ShardId, Slot};
use autobus_core::registry::{Bootstrap, Rejected};

use crate::machine::{Registry, founding};
use crate::record::Record;
use crate::state::{Generation, Node, State};

pub(crate) mod disk;
pub(crate) mod network;
mod scripted;

pub use network::{Network, Weather};
pub use scripted::{Flight, Landed, OpenBarrier, ScriptedClient, ScriptedRegistry, Step};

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
                    Node::new(
                        ReplicaId(u32::from(id)),
                        NodeKey([id; 32]),
                        format!("https://node-{id}.test"),
                        node.zone,
                        node.roles,
                        node.weight,
                        Slot(0),
                    ),
                );
                state.next_node = NodeId(u64::from(id) + 1);
                state.next_replica = ReplicaId(u32::from(id) + 1);
            }
        });
        Ok(registry)
    }

    /// Goes on in the generation `id`, of which no node has booted, once all
    /// of them are stopped. This stands in for the recovery of a cluster that
    /// has lost its majority.
    pub fn begin_generation(&mut self, id: GenerationId) {
        let slot = self.applied().expect("a cluster");
        self.edit(|state| next_generation(state, slot, id));
    }
}

/// Goes on with `state`, which is that of `slot`, in the generation `id`.
pub(crate) fn next_generation(state: &mut State, slot: Slot, id: GenerationId) {
    let begins = Slot(slot.0 + 1);
    state.cluster.generations.push(Generation { id, begins });
    for shard in (0..state.cluster.shard_count).map(ShardId) {
        state.supersede(slot, shard);
    }
    let window_ms = state.cluster.max_dedup_window_ms;
    for shard in state.shards.iter_mut() {
        shard.high_water = None;
        shard.exclusions.clear();
        shard.reseats.clear();
        shard.owe_id_hold(window_ms);
        shard.settle(slot);
    }
    for node in state.nodes.values_mut() {
        node.stopped = node.boot.is_some();
        node.up = false;
        node.full = false;
        node.reports.clear();
        node.record = Record::default();
    }
    state.check(slot).expect("as it could have come to be");
}

/// What was decided in each slot and what it led to, as told by every
/// process that applied the slot or read it back. Clones share it.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct Trail(Option<Arc<Mutex<Steps>>>);

#[cfg(test)]
#[derive(Default)]
struct Steps {
    decided: BTreeMap<Slot, u64>,
    /// The hash of every payload, with each slot that decided it.
    payloads: BTreeSet<(u64, Slot)>,
    digests: BTreeMap<Slot, [u8; 32]>,
}

#[cfg(test)]
impl Trail {
    /// One that keeps what it is told. The default one does not.
    pub fn new() -> Self {
        Self(Some(Arc::default()))
    }

    fn steps(&self) -> Option<MutexGuard<'_, Steps>> {
        self.0.as_ref().map(|steps| steps.lock().expect("steps"))
    }

    pub fn decided(&self, slot: Slot, entries: &[quepaxa::Entry]) {
        if let Some(mut steps) = self.steps() {
            let content = entries.iter().fold(0, |before, entry| {
                let payload = xxh64(&entry.payload, before);
                let origin = u64::from(entry.origin.0);
                let name = [origin, entry.incarnation, entry.id.0];
                xxh64(&name.map(u64::to_le_bytes).concat(), payload)
            });
            let first = *steps.decided.entry(slot).or_insert(content);
            assert_eq!(first, content, "slot {slot} was decided twice");
            let payloads = entries.iter().map(|entry| xxh64(&entry.payload, 0));
            steps.payloads.extend(payloads.map(|hash| (hash, slot)));
        }
    }

    pub fn applied(&self, registry: &Registry) {
        if let (Some(mut steps), Some(slot)) = (self.steps(), registry.applied()) {
            let digest = registry.digest();
            let first = *steps.digests.entry(slot).or_insert(digest);
            assert_eq!(first, digest, "slot {slot} led to two states");
        }
    }

    /// How many slots decided `payload`.
    pub fn times(&self, payload: &[u8]) -> usize {
        let hash = xxh64(payload, 0);
        let all = (hash, Slot(0))..=(hash, Slot(u64::MAX));
        self.steps()
            .map_or(0, |steps| steps.payloads.range(all).count())
    }

    /// How many slots were decided.
    pub fn len(&self) -> usize {
        self.steps().map_or(0, |steps| steps.decided.len())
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
