//! The recovery of a cluster that has lost most of its voters: the registry
//! goes on in a new generation, from a snapshot of the one before.
//!
//! What the old voters decided after the snapshot is lost, and nobody knows
//! how much that was. So nothing that was open stays open, and an epoch
//! without an end on record keeps only what cannot have been given up since.
//! What is known of the history stays.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use autobus_core::id::{EpochKey, GenerationId, NodeId, Offset, ReplicaId, ShardId, Slot};
use autobus_core::registry::{Genesis, NodeState, RegistryView, StopEvidence};
use autobus_core::time::MonoTime;
use autobus_core::wire::Digest;
use bytes::Bytes;
use quepaxa::Replica;

use crate::OpenError;
use crate::consensus::{Checkpoint, config, fits_links, genesis_of, timestamp};
use crate::engine::TOO_LARGE;
use crate::inspect::receive;
use crate::machine::{Registry, SnapshotError};
use crate::record::Record;
use crate::state::{EpochState, Generation, MemberState, Node, SCHEMA_VERSION, Shard, State};
use crate::transfer::Snapshot;
use crate::voters::MAX_VOTERS;

/// What an operator decides about a new generation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Plan {
    /// Its ID, which no generation of the cluster has had.
    pub generation: GenerationId,
    /// Its voters, in the order in which they lead.
    pub voters: Vec<NodeId>,
    /// The nodes that never come back. They are blocked for good, and so are
    /// the last processes that ran there. No epoch waits for them, and what
    /// only they have on record is lost. A node that was removed gives no copy
    /// either, and counts like them for that without being named. Any other
    /// node can take part again.
    pub destroyed: BTreeSet<NodeId>,
}

/// The registry that a new generation begins with. All of its nodes have to
/// start from the same.
#[derive(Clone, Debug)]
pub struct Rewritten {
    /// The configuration of consensus from here on.
    pub genesis: Genesis,
    /// The digest of the state. It names the last slot of the old generation
    /// that is known, and the new generation.
    pub state: Digest,
    /// The state and what consensus goes on from, in the form of
    /// [`Export::bytes`](crate::Export::bytes). The second part is that of
    /// the old generation.
    pub snapshot: Bytes,
    /// The state as a start would show it.
    pub view: Arc<RegistryView>,
}

/// Why no generation can begin like this.
#[derive(Debug)]
pub enum RewriteError {
    /// The snapshot cannot be read, or nothing can go on from it.
    Snapshot(OpenError),
    /// The history has this generation already.
    KnownGeneration(GenerationId),
    /// Nobody would vote.
    NoVoters,
    /// More nodes would vote than consensus allows.
    TooManyVoters {
        /// The most that it allows.
        most: usize,
    },
    /// A voter is named twice.
    RepeatedVoter(NodeId),
    /// The snapshot does not know a node that the plan names.
    UnknownNode(NodeId),
    /// A voter is named as destroyed as well.
    DestroyedVoter(NodeId),
    /// A voter is blocked or removed.
    ShutOutVoter {
        /// The node.
        node: NodeId,
        /// What it is.
        state: NodeState,
    },
    /// No node could start from what came out, and why. Nothing in the plan
    /// can cause that.
    Broken(&'static str),
}

impl fmt::Display for RewriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Snapshot(error) => error.fmt(f),
            Self::KnownGeneration(id) => {
                write!(f, "the cluster has already been in generation {id}")
            }
            Self::NoVoters => f.write_str("no voter is named"),
            Self::TooManyVoters { most } => write!(f, "there can be at most {most} voters"),
            Self::RepeatedVoter(node) => write!(f, "node {node} is named twice as a voter"),
            Self::UnknownNode(node) => write!(f, "the snapshot does not know node {node}"),
            Self::DestroyedVoter(node) => {
                write!(f, "node {node} cannot both vote and be destroyed")
            }
            Self::ShutOutVoter { node, state } => {
                let state = match state {
                    NodeState::Removed => "removed",
                    _ => "blocked",
                };
                write!(f, "node {node} cannot vote, because it is {state}")
            }
            Self::Broken(what) => write!(f, "no node could start from the new registry: {what}"),
        }
    }
}

impl std::error::Error for RewriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Snapshot(error) => Some(error),
            _ => None,
        }
    }
}

impl From<OpenError> for RewriteError {
    fn from(error: OpenError) -> Self {
        Self::Snapshot(error)
    }
}

/// Makes the registry of a new generation out of `snapshot`, the
/// [`bytes`](crate::Export::bytes) of an export. `genesis` is that of the
/// node that it was taken from. The same input gives the same bytes.
///
/// Before that every process of the old generation has to be stopped, also
/// where nobody can reach it: this puts on record that none of them runs.
///
/// Client keys and the states of nodes stay as they are in the snapshot. What
/// admins changed after it is lost, so they have to look at all of that again,
/// and only admins are served until one of them lets the clients in. All join
/// tokens are gone.
pub fn rewrite(
    snapshot: &Bytes,
    genesis: &Genesis,
    plan: &Plan,
) -> Result<Rewritten, RewriteError> {
    let (old, Snapshot { through, core, .. }) = read(snapshot, genesis)?;
    let (registry, leader_order) = old.go_on_in(plan)?;
    let (Some(view), Some(state)) = (registry.view(), digest_of(&registry)) else {
        return Err(OpenError::Missing.into());
    };
    // The limits of consensus are those of this binary. No entry of the old
    // generation is left that could be larger.
    let genesis = genesis_of(plan.generation, view.cluster.voters.clone(), leader_order);
    let new = Snapshot {
        through,
        state: registry.snapshot().into(),
        core,
    };
    let snapshot = new.to_bytes();
    let (made, _) = read(&snapshot, &genesis).map_err(|error| match error {
        OpenError::Unfit(rule) => RewriteError::Broken(rule),
        error => error.into(),
    })?;
    if made.digest() != registry.digest() {
        return Err(RewriteError::Broken("it reads as something else"));
    }
    Ok(Rewritten {
        genesis,
        state,
        snapshot,
        view,
    })
}

/// What an export holds, without the directory that it was taken from: the
/// digest of the state, and the state as a start would show it. `genesis` is
/// that of the node that it was taken from. Reads what [`rewrite`] made as
/// well, with the genesis from there.
pub fn view_of(
    snapshot: &Bytes,
    genesis: &Genesis,
) -> Result<(Digest, Arc<RegistryView>), OpenError> {
    let (registry, _) = read(snapshot, genesis)?;
    let digest = digest_of(&registry).ok_or(OpenError::Missing)?;
    Ok((digest, registry.view().ok_or(OpenError::Missing)?))
}

/// The last start of `node` in the state of `snapshot`, which was taken from
/// a node of `genesis`: its slot, and the nonce of the process. `None` if the
/// cluster knows of none.
pub fn last_start(
    snapshot: &Bytes,
    genesis: &Genesis,
    node: NodeId,
) -> Result<Option<(Slot, [u8; 16])>, OpenError> {
    let (registry, _) = read(snapshot, genesis)?;
    let state = registry.state().ok_or(OpenError::Missing)?;
    let known = state.nodes.get(&node);
    let last = known.and_then(|known| known.boot.as_ref());
    Ok(last.map(|boot| (boot.slot, boot.nonce)))
}

/// Whether `node` can go on in a new generation that begins with `view`. One
/// that is blocked can: it waits there for an admin to let it in again.
pub(crate) fn is_left(view: &RegistryView, node: NodeId) -> bool {
    let known = view.nodes.get(&node);
    known.is_some_and(|known| known.state != NodeState::Removed)
        && !view.cluster.destroyed.contains(&node)
}

/// Reads `snapshot` the way a node of `genesis` does that starts from it.
pub(crate) fn read(snapshot: &Bytes, genesis: &Genesis) -> Result<(Registry, Snapshot), OpenError> {
    if !fits_links(genesis) {
        return Err(OpenError::Unfit(TOO_LARGE));
    }
    let read = Checkpoint::from_bytes(snapshot);
    let state = read.map_err(|_| OpenError::Unfit(GARBLED))?.state;
    let registry = Registry::from_snapshot(&state).map_err(|error| match error {
        SnapshotError::Unsupported { needed } => OpenError::Unsupported { needed },
        SnapshotError::Inconsistent(rule) => OpenError::Unfit(rule),
        _ => OpenError::Unfit(GARBLED),
    })?;
    let (Some(through), Some(view)) = (registry.applied(), registry.view()) else {
        return Err(OpenError::Unfit("it holds no cluster"));
    };
    if view.active_generation() != Some(genesis.generation) {
        return Err(OpenError::Unfit("it is of another generation"));
    }
    let first = genesis.voters.first();
    let first = *first.ok_or(OpenError::Unfit("the genesis names no voter"))?;
    let (cluster, begins) = (&view.cluster, view.cluster.begins.last());
    // The genesis names who voted first. Once that has changed, the state no
    // longer tells.
    if begins >= Some(&cluster.elected) && genesis.voters != cluster.voters {
        return Err(OpenError::Unfit("the genesis names other voters"));
    }
    let snapshot = Snapshot::from_bytes(through, snapshot);
    let snapshot = snapshot.ok_or(OpenError::Unfit(GARBLED))?;
    // Before the first slot of a generation the consensus state can still be
    // that of the one before, as a rewrite leaves it.
    let is_new = begins > Some(&through);
    if !(is_new && goes_on(&snapshot, genesis, first, &view)) {
        // It makes no difference for whom it is read.
        receive(snapshot.clone(), genesis, first, SCHEMA_VERSION)?;
    }
    Ok((registry, snapshot))
}

const GARBLED: &str = "it does not decode";

pub(crate) fn digest_of(registry: &Registry) -> Option<Digest> {
    registry.to_tell(registry.digest_now()?)
}

/// Whether consensus can go on in the group of `genesis`, which has decided
/// nothing yet, from the state that the one before left in `snapshot`.
fn goes_on(snapshot: &Snapshot, genesis: &Genesis, first: ReplicaId, view: &RegistryView) -> bool {
    let follow = view.cluster.settings.follow_interval_ms;
    let begin = |genesis: &Genesis| {
        // It says and decides nothing, so its choices need no secret.
        let config = config(genesis, first, [0; 32], follow);
        let (through, core) = (quepaxa::Slot(snapshot.through.0), snapshot.core.clone());
        Replica::recover_new_cluster(config, through, core, timestamp(MonoTime::ZERO))
    };
    // No group begins with a state of its own. Nothing else tells of which one
    // a state is.
    let is_of = |generation| {
        let same = begin(&Genesis {
            generation,
            ..genesis.clone()
        });
        let own = quepaxa::ConfigError::ClusterIdMismatch;
        same.is_err_and(|error| error == quepaxa::Error::InvalidConfig(own))
    };
    // One that ended before its first slot has left the state as it was.
    let (known, begins) = (&view.cluster.generations, &view.cluster.begins);
    let earlier = known.iter().zip(begins).rev().skip(1);
    let empty = earlier
        .clone()
        .take_while(|(_, begins)| **begins > snapshot.through);
    let mut left_by = earlier.take(empty.count() + 1);
    begin(genesis).is_ok() && left_by.any(|(generation, _)| is_of(*generation))
}

impl Registry {
    /// This registry in the generation of `plan`, and the voters of that in
    /// the order in which they lead.
    pub(crate) fn go_on_in(&self, plan: &Plan) -> Result<(Self, Vec<ReplicaId>), RewriteError> {
        let (Some(slot), Some(state)) = (self.applied(), self.state()) else {
            return Err(OpenError::Missing.into());
        };
        let mut state = state.clone();
        let leader_order = state.go_on_in(slot, plan)?;
        Ok((Self::at(slot, state), leader_order))
    }
}

impl State {
    /// Ends everything that was open at `slot`, the last one that this state
    /// holds, and begins the generation of `plan`. Returns its voters in the
    /// order in which they lead.
    pub(crate) fn go_on_in(
        &mut self,
        slot: Slot,
        plan: &Plan,
    ) -> Result<Vec<ReplicaId>, RewriteError> {
        let leader_order = self.voters_of(plan)?;
        let generation = plan.generation;
        // One that was superseded in this very slot is none of them: somebody
        // can have ended it further on.
        let opened = self.shards.iter().filter_map(Shard::open);
        let opened: BTreeSet<EpochKey> = opened.map(|epoch| epoch.key).collect();
        for shard in (0..self.cluster.shard_count).map(ShardId) {
            self.supersede(slot, shard);
        }
        // What was accepted after the snapshot is lost, with its IDs, also in
        // a shard that seems to have been idle.
        let window_ms = self.cluster.max_dedup_window_ms;
        // One that was removed never gives a copy again either, and an operator
        // does not think of naming it.
        let nodes = self.nodes.iter();
        let removed = nodes.filter(|(_, node)| node.state == NodeState::Removed);
        let mut gone: BTreeSet<NodeId> = removed.map(|(id, _)| *id).collect();
        gone.extend(self.cluster.destroyed());
        gone.extend(&plan.destroyed);
        for shard in self.shards.iter_mut() {
            shard.go_on_in(generation, &opened, &gone)?;
            shard.owe_id_hold(window_ms);
            shard.settle(slot);
        }
        for node in self.nodes.values_mut() {
            node.go_on();
        }
        for id in &plan.destroyed {
            let last = self.incarnation(*id);
            // For a node that was removed there is nothing left to do.
            let node = self.nodes.get_mut(id);
            let Some(node) = node.filter(|node| node.state != NodeState::Removed) else {
                continue;
            };
            node.banned.extend(last);
            // It is not removed: an epoch without an end can still name it.
            if node.state != NodeState::Blocked {
                (node.state, node.changed) = (NodeState::Blocked, slot);
            }
        }
        // One that was used up or expired since would admit nodes again.
        self.tokens.clear();
        // The first boot begins the wait for the others.
        self.cold_since_ms = None;

        let cluster = &mut self.cluster;
        cluster.voters.clone_from(&leader_order);
        cluster.voters.sort_unstable();
        (cluster.elected, cluster.change) = (slot, None);
        cluster.admins_only = true;
        if let Some(rebalance) = &mut cluster.rebalance {
            rebalance.left = None;
        }
        cluster.generations.push(Generation {
            id: generation,
            begins: Slot(slot.0.saturating_add(1)),
            destroyed: plan.destroyed.clone(),
        });
        Ok(leader_order)
    }

    /// The member IDs of the voters of `plan`, if it can be carried out.
    fn voters_of(&self, plan: &Plan) -> Result<Vec<ReplicaId>, RewriteError> {
        if self.cluster.place(plan.generation).is_some() {
            return Err(RewriteError::KnownGeneration(plan.generation));
        }
        let find = |id: &NodeId| self.nodes.get(id).ok_or(RewriteError::UnknownNode(*id));
        for id in &plan.destroyed {
            find(id)?;
        }
        if plan.voters.is_empty() {
            return Err(RewriteError::NoVoters);
        }
        if plan.voters.len() > MAX_VOTERS {
            return Err(RewriteError::TooManyVoters { most: MAX_VOTERS });
        }
        let mut named = BTreeSet::new();
        let voters = plan.voters.iter().map(|id| {
            let Node { state, replica, .. } = find(id)?;
            if !named.insert(id) {
                Err(RewriteError::RepeatedVoter(*id))
            } else if plan.destroyed.contains(id) {
                Err(RewriteError::DestroyedVoter(*id))
            } else if !state.is_member() {
                let (node, state) = (*id, *state);
                Err(RewriteError::ShutOutVoter { node, state })
            } else {
                Ok(*replica)
            }
        });
        voters.collect()
    }
}

impl Shard {
    /// Leaves the generation before, in which nothing is open any more, for
    /// `generation`. Those in `opened` were open until now, and the nodes in
    /// `gone` never give a copy again.
    fn go_on_in(
        &mut self,
        generation: GenerationId,
        opened: &BTreeSet<EpochKey>,
        gone: &BTreeSet<NodeId>,
    ) -> Result<(), RewriteError> {
        self.high_water = None;
        self.exclusions.clear();
        self.reseats.clear();
        // One that was handed over is no exception: if its last copy is lost
        // as well, that can only be declared once its sequencer has stopped.
        for epoch in &mut self.epochs {
            let marks = self.marks.iter().map(|mark| mark.through);
            let marked = marks.filter(|through| epoch.point(through.offset) == *through);
            let marked = marked.map(|through| through.offset).max();
            let epoch = Arc::make_mut(epoch);
            epoch.stop.get_or_insert(StopEvidence::Recovery {
                generation,
                was_open: opened.contains(&epoch.key),
            });
            epoch.count_mark(marked.unwrap_or(Offset::ZERO));
            let given_up = epoch.give_up(gone);
            given_up.map_err(|_| RewriteError::Broken("an end has no version left"))?;
        }
        Ok(())
    }
}

impl EpochState {
    /// Counts what was readable, through `marked`, as committed. A mark can be
    /// the only proof of that, and an epoch without an end can keep no more
    /// than what is proved.
    fn count_mark(&mut self, marked: Offset) {
        if self.decision.is_none() {
            // If the clean tail of a member itself is below it, one of the two
            // is false. With both on record the epoch could never end. That of
            // a later process can be of a copy, and takes nothing back.
            let clean = self.members.iter().filter_map(MemberState::own_clean_tail);
            let possible = clean.min().unwrap_or(Offset::MAX);
            self.committed = self.committed.max(marked.min(possible));
        }
    }
}

impl Node {
    /// Leaves the generation before. No process of it runs any more, and what
    /// the voters said of each other counts for nothing.
    fn go_on(&mut self) {
        self.stopped = self.boot.is_some();
        (self.up, self.full) = (false, false);
        self.reports.clear();
        // What was on a disk then can be gone, and nobody runs who could say so.
        self.to_compare = self.boot_slot();
        self.record = Record::default();
        // That a node was slow then was often the fault of those that are lost.
        self.given_up = None;
    }
}
