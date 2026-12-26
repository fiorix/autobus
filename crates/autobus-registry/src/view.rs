//! The read side: plain data built from the replicated state.

use std::collections::BTreeMap;
use std::sync::Arc;

use autobus_core::id::{ClientKey, GenerationId, Incarnation, NodeId, ShardId, Slot, TokenId};
use autobus_core::registry::{
    Abandoned, BinaryVersion, Changed, ClusterView, Decision, EpochEvidence, EpochView, ForcedLoss,
    IdHold, KeyView, Lacking, Location, NodeView, Rebalance, RegistryView, RepairReceipt,
    ShardView, Suspicion, TokenView, VoterChange, WriteCap,
};

use crate::apply::Changes;
use crate::counts::Census;
use crate::reports::Report;
use crate::state::{Copies, EpochState, Key, Node, Shard, State, Token};

/// The latest view, the epochs it was built from and the counts that go with
/// it. An epoch that is still the same allocation has not changed, so its view
/// is shared.
#[derive(Clone, Debug)]
pub(crate) struct ViewCache {
    pub view: Arc<RegistryView>,
    pub census: Census,
    epochs: Vec<Vec<Arc<EpochState>>>,
}

impl ViewCache {
    /// Builds every part of the view of `state` after `applied`.
    pub fn build(applied: Slot, state: &State) -> Self {
        let shards = state.shards.iter().zip(0..);
        Self {
            view: Arc::new(RegistryView {
                applied,
                time_ms: state.clock.time_ms,
                tick_seq: state.clock.seq,
                cluster: Arc::new(cluster_view(state)),
                nodes: Arc::new(node_views(state)),
                keys: Arc::new(key_views(state)),
                tokens: Arc::new(token_views(state)),
                shards: shards
                    .map(|(shard, id)| Arc::new(shard_view(ShardId(id), shard, None)))
                    .collect(),
            }),
            census: Census::build(state),
            epochs: state.shards.iter().map(|s| s.epochs.clone()).collect(),
        }
    }

    /// Rebuilds the parts that `changes` names and shares the rest.
    pub fn update(&mut self, applied: Slot, state: &State, changes: &Changes) {
        self.census.update(state, changes);
        let old = &self.view;
        let mut shards = old.shards.clone();
        for id in &changes.shards {
            let index = id.0 as usize;
            let known = (&old.shards[index], self.epochs[index].as_slice());
            shards[index] = Arc::new(shard_view(*id, &state.shards[index], Some(known)));
            self.epochs[index].clone_from(&state.shards[index].epochs);
        }
        self.view = Arc::new(RegistryView {
            applied,
            time_ms: state.clock.time_ms,
            tick_seq: state.clock.seq,
            cluster: if changes.cluster {
                Arc::new(cluster_view(state))
            } else {
                old.cluster.clone()
            },
            nodes: if changes.nodes.is_empty() {
                old.nodes.clone()
            } else {
                Arc::new(node_views(state))
            },
            keys: if changes.keys {
                Arc::new(key_views(state))
            } else {
                old.keys.clone()
            },
            tokens: if changes.tokens {
                Arc::new(token_views(state))
            } else {
                old.tokens.clone()
            },
            shards,
        });
    }
}

impl From<Changes> for Changed {
    fn from(changes: Changes) -> Self {
        Self {
            all: false,
            cluster: changes.cluster,
            nodes: changes.nodes.into_iter().collect(),
            keys: changes.keys,
            shards: changes.shards.into_iter().collect(),
        }
    }
}

fn cluster_view(state: &State) -> ClusterView {
    let cluster = &state.cluster;
    ClusterView {
        cluster_id: cluster.id,
        cluster_version: cluster.version,
        generations: cluster.generations.iter().map(|g| g.id).collect(),
        begins: cluster.generations.iter().map(|g| g.begins).collect(),
        destroyed: cluster.destroyed(),
        admins_only: cluster.admins_only,
        shard_count: cluster.shard_count,
        max_payload: cluster.max_payload,
        max_dedup_window_ms: cluster.max_dedup_window_ms,
        settings: cluster.settings.clone(),
        configured: cluster.configured,
        voters: cluster.voters.clone(),
        elected: cluster.elected,
        change: cluster.change.as_ref().map(|change| VoterChange {
            requested: change.requested,
            voters: change.voters.clone(),
            effective: change.effective,
            cancelled: change.cancelled,
        }),
        rebalance: cluster.rebalance.map(|last| Rebalance {
            by: last.by,
            expected: last.expected,
            started: last.started,
            next: last.left.map(|left| left.next),
        }),
    }
}

fn key_views(state: &State) -> BTreeMap<ClientKey, KeyView> {
    let view = |key: &Key| KeyView {
        permissions: key.permissions,
        name: key.name.clone(),
        by: key.by,
        changed: key.changed,
    };
    let keys = state.keys.iter();
    keys.map(|(id, key)| (*id, view(key))).collect()
}

fn token_views(state: &State) -> BTreeMap<TokenId, TokenView> {
    let view = |token: &Token| TokenView {
        by: token.by,
        secret_sha256: token.secret_sha256,
        expires_ms: token.expires_ms,
        uses_left: token.uses_left,
        roles: token.roles,
    };
    let tokens = state.tokens.iter();
    tokens.map(|(id, token)| (*id, view(token))).collect()
}

fn node_views(state: &State) -> BTreeMap<NodeId, NodeView> {
    let generation = state.generation();
    let nodes = state.nodes.iter();
    nodes
        .map(|(id, node)| (*id, node_view(generation, node)))
        .collect()
}

/// Whether the boot of `node` at `slot` is banned. The slot is enough: every
/// ban is of a boot on record.
pub(crate) fn is_banned(node: &NodeView, slot: Slot) -> bool {
    node.banned.iter().any(|banned| banned.boot_slot == slot)
}

fn node_view(generation: GenerationId, node: &Node) -> NodeView {
    let standing = node.reports.iter().filter(|(_, report)| report.stands());
    let suspicion = |(reporter, report): (&NodeId, &Report)| {
        let suspicion = Suspicion {
            reporter: Incarnation {
                generation,
                node: *reporter,
                boot_slot: report.boot,
            },
            seq: report.seq,
            failed: report.failed,
        };
        (*reporter, suspicion)
    };
    NodeView {
        replica: node.replica,
        rebind: node.rebind,
        key: node.key,
        url: node.url.clone(),
        zone: node.zone.clone(),
        roles: node.roles,
        weight: node.weight,
        state: node.state,
        changed: node.changed,
        full: node.full,
        up: node.up,
        boot: node.boot_slot(),
        binary: node.boot.as_ref().map(|boot| BinaryVersion {
            name: boot.binary_version.clone(),
            max_cluster: boot.max_cluster_version,
        }),
        stopped: node.stopped,
        compared: node.has_compared(),
        suspected_by: standing.map(suspicion).collect(),
        banned: node.banned.iter().copied().collect(),
    }
}

fn shard_view(
    id: ShardId,
    shard: &Shard,
    known: Option<(&Arc<ShardView>, &[Arc<EpochState>])>,
) -> ShardView {
    let reuse = |epoch: &Arc<EpochState>| {
        let (view, states) = known?;
        let index = states.iter().position(|old| Arc::ptr_eq(old, epoch))?;
        view.epochs.get(index).cloned()
    };
    let unresolved = shard.has_unresolved();
    ShardView {
        shard: id,
        current: shard.open().map(|epoch| epoch.key),
        epochs: shard
            .epochs
            .iter()
            .map(|epoch| reuse(epoch).unwrap_or_else(|| Arc::new(epoch_view(epoch))))
            .collect(),
        high_water: shard.high_water,
        trim: shard.trim,
        earlier_trims: shard.earlier_trims.clone(),
        trim_ms: shard.trim_ms,
        marks: shard.marks.clone(),
        store_gate: shard.store_gate(),
        write_cap: shard.chain.as_ref().map(|chain| WriteCap {
            since_ms: chain.since_ms,
            used_bytes: shard.chain_bytes(chain),
        }),
        // While a predecessor is unresolved nothing with an ID is admitted
        // anyway, and what is left of the hold still depends on its fate.
        id_hold: shard.hold.filter(|_| !unresolved).map(|hold| IdHold {
            since: hold.since,
            base_ms: hold.base_ms,
            window_ms: hold.window_ms,
        }),
    }
}

pub(crate) fn epoch_view(epoch: &EpochState) -> EpochView {
    let locations = |copies: &[Copies]| {
        copies
            .iter()
            .map(|copy| Location {
                node: copy.node,
                range: copy.range,
            })
            .collect()
    };
    let lacking = epoch.lacking.iter().map(|said| Lacking {
        node: said.node,
        ranges: said.ranges.clone(),
        at: said.at,
    });
    EpochView {
        key: epoch.key,
        sequencer: epoch.sequencer,
        replicas: epoch.members.iter().map(|m| m.replica).collect(),
        dedup_window_ms: epoch.dedup_window_ms,
        created: epoch.created,
        floor: epoch.floor,
        superseded: epoch.superseded,
        phase: epoch.phase,
        last_transition_ms: epoch.last_transition_ms,
        fenced: epoch
            .members
            .iter()
            .filter(|m| m.fence.is_some())
            .map(|m| m.replica.node)
            .collect(),
        committed_prefix: epoch.committed,
        durable: epoch.members.iter().map(|m| m.durable).collect(),
        decision: epoch.decision.as_ref().map(|d| Decision {
            decided_at: d.decided_at,
            version: d.version,
            end: d.end,
            losses: d.losses.clone(),
            sources: locations(&d.sources),
            retained_bytes: epoch.used_bytes(),
        }),
        stopped: epoch.stop.is_some(),
        recovered: epoch.recovered,
        locations: locations(&epoch.locations),
        lacking: lacking.collect(),
        evidence: Arc::new(epoch_evidence(epoch)),
    }
}

fn epoch_evidence(epoch: &EpochState) -> EpochEvidence {
    // There are receipts only for a decision.
    let decided_at = epoch.decision.iter().map(|decision| decision.decided_at);
    let receipts = decided_at.flat_map(|decided_at| {
        epoch.receipts.iter().map(move |receipt| RepairReceipt {
            key: epoch.key,
            decided_at,
            holder: receipt.holder,
            ranges: receipt.ranges.clone(),
        })
    });
    let forced = epoch.forced.iter().map(|forced| ForcedLoss {
        slot: forced.slot,
        by: forced.by,
        range: forced.range,
        gone: forced.gone.clone(),
        reason: forced.reason.clone(),
    });
    EpochEvidence {
        members: epoch
            .members
            .iter()
            .map(|m| m.evidence(epoch.key))
            .collect(),
        reported_bytes: epoch.reported_bytes,
        stop: epoch.stop.clone(),
        final_commit: epoch.final_commit,
        receipts: receipts.collect(),
        forced: forced.collect(),
        abandoned: epoch.abandoned.as_ref().map(|abandoned| Abandoned {
            slot: abandoned.slot,
            by: abandoned.by,
            banned: abandoned.banned.clone(),
            reason: abandoned.reason.clone(),
        }),
    }
}
