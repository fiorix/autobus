//! Whether one state of the registry is an earlier one of another.
//!
//! Two nodes that applied the same slots have the same digest. One that was
//! away for long shares no digest with the others, and then only the two
//! states can tell. A registry that was set back and went on from there has
//! decided other things in the same slots, and its nodes hold records that do
//! not belong to the history of the others.

use std::collections::BTreeSet;
use std::fmt;

use autobus_core::id::{ClientKey, EpochKey, GenerationId, NodeId, Slot};
use autobus_core::registry::{Genesis, NodeState};
use bytes::Bytes;

use crate::OpenError;
use crate::inspect::Inspection;
use crate::machine::Registry;
use crate::rewrite::read;
use crate::state::{Boot, Cluster, EpochState, Key, Node, Shard, State};
use crate::transfer::Snapshot;

/// Why a state is no earlier one of another.
#[derive(Debug)]
pub enum Departure {
    /// One of the two cannot be read.
    Unreadable(OpenError),
    /// It is the later one.
    Later {
        /// Its last slot.
        applied: Slot,
        /// The last one of the other.
        through: Slot,
    },
    /// They are of two clusters.
    Cluster,
    /// It was in this generation when the other was not.
    Generation(GenerationId),
    /// Only one of them knows a start of this node, or each knows another.
    Boot(NodeId),
    /// They do not agree on who this node is, or on what an operator did with
    /// it.
    Node(NodeId),
    /// Only one of them knows this epoch, or it began or ended otherwise.
    Epoch(EpochKey),
    /// They do not agree on this.
    Other(&'static str),
}

impl fmt::Display for Departure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable(error) => error.fmt(f),
            Self::Later { applied, through } => {
                write!(
                    f,
                    "it goes to slot {applied}, and the other one to {through}"
                )
            }
            Self::Cluster => f.write_str("the two are of two clusters"),
            Self::Generation(id) => {
                write!(f, "it was in generation {id} when the other one was not")
            }
            Self::Boot(node) => write!(f, "the two know of different starts of node {node}"),
            Self::Node(node) => write!(f, "the two disagree on node {node}"),
            Self::Epoch(key) => write!(
                f,
                "the two disagree on epoch {} of shard {} in generation {}",
                key.epoch, key.shard, key.generation
            ),
            Self::Other(what) => write!(f, "the two differ in {what}"),
        }
    }
}

impl std::error::Error for Departure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unreadable(error) => Some(error),
            _ => None,
        }
    }
}

/// Whether `older` is a state that the registry in `newer` was in before, as
/// far as the two can tell. `newer` is the [`bytes`](crate::Export::bytes) of
/// an export, and `genesis` that of the node that it was taken from.
///
/// An error is a proof that it is not. No error is none that it is: what both
/// decided after they parted can have been replaced or trimmed since. A fork
/// leaves the start of a voter that was set back, and on one of the branches
/// only. Once that voter has started again there, its first start no longer
/// shows. So where both have a digest of the same slot, compare that as well:
/// [`inspect_at`](crate::inspect_at) finds it.
pub fn descends(older: &Inspection, newer: &Bytes, genesis: &Genesis) -> Result<(), Departure> {
    let held = older.held.as_ref();
    let held = held.ok_or(Departure::Unreadable(OpenError::Missing))?;
    let (newer, _) = read(newer, genesis).map_err(Departure::Unreadable)?;
    newer.comes_from(&held.registry)
}

impl Snapshot {
    /// Whether this can go on from the registry in `older`, as [`descends`]
    /// tells it. `genesis` is that of the node that sent the snapshot.
    ///
    /// If the end of `older` cannot be read, what comes before it is compared.
    /// A contradiction there is a proof all the same.
    ///
    /// If `older` turns out to be the [later](Departure::Later) one, the two
    /// change places, and any other error proves that they are of two
    /// histories. If that is all, the sender may only be behind.
    ///
    /// Both have to be of one generation. A new one that has decided nothing yet
    /// ends in the slot of the state that it was made from, and that one counts
    /// as another history here, and not as an earlier one.
    pub fn goes_on_from(&self, older: &Inspection, genesis: &Genesis) -> Result<(), Departure> {
        let held = older.held.as_ref();
        let held = &held
            .ok_or(Departure::Unreadable(OpenError::Missing))?
            .registry;
        let (sent, _) = read(&self.to_bytes(), genesis).map_err(Departure::Unreadable)?;
        match sent.comes_from(held) {
            Err(later @ Departure::Later { .. }) => held.comes_from(&sent).and(Err(later)),
            told => told,
        }
    }
}

/// The slots that both histories have, if they are one.
#[derive(Clone, Copy)]
struct Shared {
    /// The last one that the older state has.
    through: Slot,
    /// A recovery went on right behind it. What that changed bears the same
    /// slot, and the older state has not seen it.
    is_rewritten: bool,
}

impl Shared {
    fn has(self, slot: Slot) -> bool {
        slot < self.through || slot == self.through && !self.is_rewritten
    }

    /// Whether `was` can be the last change of something in the older state if
    /// `is` is that in the newer one, each with its slot. If both had seen that
    /// slot, it is the same change.
    fn allows<T: PartialEq>(self, was: Option<(Slot, T)>, is: Option<(Slot, T)>) -> bool {
        is.as_ref().is_some_and(|(slot, _)| !self.has(*slot)) || is == was
    }
}

impl Registry {
    /// Whether this can be a later state of `older`.
    pub(crate) fn comes_from(&self, older: &Self) -> Result<(), Departure> {
        let missing = || Departure::Unreadable(OpenError::Missing);
        let whole = |registry: &Self| registry.applied().ok_or_else(missing);
        let (applied, through) = (whole(older)?, whole(self)?);
        let (was, is) = (older.state(), self.state());
        let (was, is) = (was.ok_or_else(missing)?, is.ok_or_else(missing)?);
        if applied > through {
            return Err(Departure::Later { applied, through });
        }
        is.comes_from(was, applied)?;
        if applied == through && was.generation() == is.generation() && was != is {
            return Err(Departure::Other("what they made of the same slots"));
        }
        Ok(())
    }
}

impl State {
    fn comes_from(&self, older: &Self, applied: Slot) -> Result<(), Departure> {
        let (was, is) = (&older.cluster, &self.cluster);
        let fixed = |state: &Self| {
            let cluster = &state.cluster;
            let limits = (cluster.max_payload, cluster.max_dedup_window_ms);
            (cluster.id, cluster.shard_count, limits)
        };
        if fixed(older) != fixed(self) {
            return Err(Departure::Cluster);
        }
        let known = was.generations.len();
        if !is.generations.starts_with(&was.generations) {
            return Err(Departure::Generation(older.generation()));
        }
        let later = &is.generations[known..];
        // What a generation decided after the state that the next one began
        // with is lost.
        if later.iter().any(|next| next.begins <= applied) {
            return Err(Departure::Generation(older.generation()));
        }
        // Nobody shuts the clients out but a recovery.
        if later.is_empty() && is.admins_only && !was.admins_only {
            return Err(Departure::Other("whether clients are let in"));
        }
        let shared = Shared {
            through: applied,
            is_rewritten: later.iter().any(|next| next.begins.0 == applied.0 + 1),
        };

        let settings = |cluster: &Cluster| Some((cluster.configured, cluster.settings.clone()));
        if !shared.allows(settings(was), settings(is)) {
            return Err(Departure::Other("the settings"));
        }
        let voters = |cluster: &Cluster| Some((cluster.elected, cluster.voters.clone()));
        if !shared.allows(voters(was), voters(is)) {
            return Err(Departure::Other("the voters"));
        }
        let is_other = |(id, is): (&ClientKey, &Key)| {
            let was = older.keys.get(id);
            !shared.allows(was.map(|was| (was.changed, was)), Some((is.changed, is)))
        };
        let is_gone = |id| !self.keys.contains_key(id);
        if self.keys.iter().any(is_other) || older.keys.keys().any(is_gone) {
            return Err(Departure::Other("the client keys"));
        }
        if let Some(id) = older.nodes.keys().find(|id| !self.nodes.contains_key(id)) {
            return Err(Departure::Node(*id));
        }
        for (id, is) in &self.nodes {
            is.comes_from(*id, older.nodes.get(id), shared)?;
        }
        for (was, is) in older.shards.iter().zip(&self.shards) {
            is.comes_from(was, shared, |key| {
                (self.cluster.place(key.generation), key.epoch)
            })?;
        }

        let counters = |state: &Self| {
            let next = [state.next_node.0, state.next_replica.0.into()];
            let clock = [state.clock.seq, state.clock.time_ms];
            (next, clock, state.cluster.version)
        };
        let ((next, clock, version), now) = (counters(older), counters(self));
        let went_back = |was: [u64; 2], is: [u64; 2]| was.iter().zip(is).any(|(was, is)| *was > is);
        if went_back(next, now.0) || went_back(clock, now.1) || version > now.2 {
            return Err(Departure::Other("a counter that never goes back"));
        }
        Ok(())
    }
}

impl Node {
    fn comes_from(
        &self,
        id: NodeId,
        older: Option<&Self>,
        shared: Shared,
    ) -> Result<(), Departure> {
        let ensure = |ok: bool, departure| if ok { Ok(()) } else { Err(departure) };
        fn last_boot(node: &Node) -> Option<(Slot, &Boot)> {
            node.boot.as_ref().map(|boot| (boot.slot, boot))
        }
        let is_known = shared.allows(older.and_then(last_boot), last_boot(self));
        ensure(is_known, Departure::Boot(id))?;
        fn ordered(node: &Node) -> (Slot, impl PartialEq) {
            let place = (node.url.clone(), node.zone.clone());
            let ordered = (node.state, node.roles, node.weight, place);
            (node.changed, ordered)
        }
        let is_known = shared.allows(older.map(ordered), Some(ordered(self)));
        ensure(is_known, Departure::Node(id))?;
        let Some(older) = older else {
            return Ok(());
        };
        ensure(older.key == self.key, Departure::Node(id))?;
        // A removed node never comes back, and nobody remembers how often it
        // had started.
        if self.state == NodeState::Removed {
            return Ok(());
        }
        ensure(older.state != NodeState::Removed, Departure::Node(id))?;
        let nonces = |node: &Self| -> BTreeSet<[u8; 16]> {
            let last = node.boot.as_ref().map(|boot| boot.nonce);
            node.used_nonces.iter().copied().chain(last).collect()
        };
        let is_known = nonces(older).is_subset(&nonces(self));
        ensure(is_known, Departure::Boot(id))
    }
}

impl Shard {
    /// `place` orders epochs by their history.
    fn comes_from<P: Ord>(
        &self,
        older: &Self,
        shared: Shared,
        place: impl Fn(EpochKey) -> P,
    ) -> Result<(), Departure> {
        let ended = |shard: &Self| shard.last_decision.map(|slot| (slot, ()));
        if !shared.allows(ended(older), ended(self)) {
            return Err(Departure::Other("the end of an epoch"));
        }
        for epoch in &self.epochs {
            let same = older.position(epoch.key).map(|at| &older.epochs[at]);
            let is_known = match same {
                Some(older) => epoch.comes_from(older, shared),
                // It would still be there, as it is in the newer state.
                None => !shared.has(epoch.created),
            };
            if !is_known {
                return Err(Departure::Epoch(epoch.key));
            }
        }
        // Epochs are only trimmed from the first one on.
        let first = self.epochs.first().map(|epoch| place(epoch.key));
        let is_lost = |epoch: &&EpochState| {
            self.position(epoch.key).is_none() && first.as_ref() <= Some(&place(epoch.key))
        };
        match older.epochs.iter().map(AsRef::as_ref).find(is_lost) {
            Some(lost) => Err(Departure::Epoch(lost.key)),
            None => Ok(()),
        }
    }
}

impl EpochState {
    fn comes_from(&self, older: &Self, shared: Shared) -> bool {
        let given = |epoch: &Self| {
            let members: Vec<_> = epoch.members.iter().map(|member| member.replica).collect();
            (epoch.created, epoch.sequencer, members)
        };
        let superseded = |epoch: &Self| epoch.superseded.map(|slot| (slot, ()));
        given(older) == given(self) && shared.allows(superseded(older), superseded(self))
    }
}
