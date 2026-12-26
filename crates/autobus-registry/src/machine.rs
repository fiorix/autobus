//! The registry as a pure state machine.

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::id::{Incarnation, NodeId, Slot};
use autobus_core::peer::PeerId;
use autobus_core::registry::{
    Bootstrap, Changed, Command, HaltReason, Outcome, Proposal, ProposalId, RegistryView,
};
use autobus_core::wire;
use sha2::{Digest, Sha256};

use crate::apply::{Changes, apply, settle};
use crate::counts::Counts;
use crate::record::{Fate, Settled};
use crate::state::{FIRST_VERSION, SCHEMA_VERSION, State};
use crate::view::ViewCache;
use crate::voters::Decided;

/// A digest is taken after every slot that completes this many.
const DIGEST_INTERVAL: u64 = 1_024;
/// Never decided, so that every applied slot has a successor.
pub(crate) const LAST_SLOT: Slot = Slot(u64::MAX);
/// How many digests are kept for comparison with peers.
const DIGESTS_KEPT: usize = 4;

/// The replicated registry: state, apply, view, snapshot and digest.
///
/// It is a pure function of the log. It reads no clock, does no IO and
/// owns no thread, so any two instances that applied the same slots hold
/// equal state, equal snapshot bytes and an equal digest.
///
/// Slots start at 0 and are applied in order without skipping any. A slot
/// carries zero or more proposals.
#[derive(Clone, Debug)]
pub struct Registry {
    /// The latest cluster version that it can follow.
    latest: u32,
    applied: Option<Slot>,
    state: Option<State>,
    view: Option<ViewCache>,
    digests: VecDeque<StateDigest>,
    /// Slots of which somebody wants the digest as well.
    asked: BTreeSet<Slot>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::up_to(SCHEMA_VERSION)
    }
}

/// What one proposal did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    /// One outcome per command, in order. None at all if the name of the
    /// proposal can no longer be used, so that it did nothing.
    pub outcomes: Vec<Outcome>,
    /// The parts of the view that changed.
    pub changed: Changed,
}

/// What one slot did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotEntries {
    /// What became of each proposal of the slot. A copy of an earlier one
    /// has the slot and the outcomes of that and did nothing. `None` stands
    /// for one that did nothing either, because its name can no longer be
    /// used.
    pub settled: Vec<Option<Settled>>,
    /// The parts of the view that changed.
    pub changed: Changed,
}

/// The SHA-256 of the canonical snapshot at one slot. Two nodes that hold
/// digests for the same slot must hold the same one, whichever binaries they
/// run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StateDigest {
    /// The slot the snapshot runs through.
    pub slot: Slot,
    /// The cluster version that the snapshot is written in.
    pub version: u32,
    /// The digest.
    pub sha256: [u8; 32],
}

/// Why a slot was not applied. The registry is unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplyError {
    /// The slot is not the next one.
    OutOfOrder {
        /// The slot that has to come next.
        expected: Slot,
    },
    /// The slot takes the cluster to a version that this binary does not
    /// know, or has a proposal in one. Skipping it would fork the state, so
    /// the caller has to stop.
    Unsupported {
        /// The cluster version the binary would need.
        needed: u32,
    },
    /// A proposal names schema version 0, which never existed.
    Malformed,
    /// The last slot is never applied, because none could follow it.
    Exhausted,
    /// Consensus changed the voters in a way that the registry has not
    /// recorded.
    UnknownVoters,
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfOrder { expected } => write!(f, "slot {expected} has to come next"),
            Self::Unsupported { needed } => {
                write!(f, "entry needs a binary that supports version {needed}")
            }
            Self::Malformed => f.write_str("entry names schema version 0"),
            Self::Exhausted => f.write_str("no slot is left"),
            Self::UnknownVoters => f.write_str("nobody asked for these voters"),
        }
    }
}

impl std::error::Error for ApplyError {}

impl ApplyError {
    /// Why a handle has to stop when it cannot apply `slot`.
    pub(crate) fn halts(self, slot: Slot) -> HaltReason {
        match self {
            Self::Unsupported { needed } => HaltReason::UnsupportedVersion { needed },
            Self::OutOfOrder { .. } | Self::Malformed | Self::Exhausted | Self::UnknownVoters => {
                HaltReason::Corrupt { slot }
            }
        }
    }
}

/// A slot with the voters and the proposals that it decided.
pub(crate) type ReplayedSlot = (Slot, Option<Decided>, Vec<Proposal>);

/// Why a snapshot was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotError {
    /// The snapshot uses a schema this binary does not know.
    Unsupported {
        /// The cluster version the binary would need.
        needed: u32,
    },
    /// The bytes are not a canonical snapshot.
    Malformed(DecodeError),
    /// The state breaks an invariant that apply maintains.
    Inconsistent(&'static str),
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported { needed } => {
                write!(f, "snapshot needs a binary that supports version {needed}")
            }
            Self::Malformed(error) => write!(f, "malformed snapshot: {error}"),
            Self::Inconsistent(what) => write!(f, "inconsistent snapshot: {what}"),
        }
    }
}

impl std::error::Error for SnapshotError {}

impl From<DecodeError> for SnapshotError {
    fn from(error: DecodeError) -> Self {
        Self::Malformed(error)
    }
}

/// The snapshot after its schema version, which is written apart so that a
/// binary can read it from a snapshot it cannot decode.
struct Body {
    applied: Option<Slot>,
    state: Option<State>,
}

codec_struct!(Body { applied, state });

impl Registry {
    /// A registry that has applied nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// One that has applied nothing and can follow a cluster up to the version
    /// `latest`.
    pub(crate) fn up_to(latest: u32) -> Self {
        Self {
            latest,
            applied: None,
            state: None,
            view: None,
            digests: VecDeque::new(),
            asked: BTreeSet::new(),
        }
    }

    /// The latest cluster version that it can follow.
    pub(crate) fn latest(&self) -> u32 {
        self.latest
    }

    /// The version that the cluster is in. All that this registry writes is in
    /// that one, so that every other node can read it.
    fn version(&self) -> u32 {
        let state = self.state.as_ref();
        state.map_or(FIRST_VERSION, |state| state.cluster.version)
    }

    /// The last slot applied.
    pub fn applied(&self) -> Option<Slot> {
        self.applied
    }

    /// The slot that has to be applied next.
    pub fn next_slot(&self) -> Slot {
        self.applied.map_or(Slot(0), |slot| Slot(slot.0 + 1))
    }

    /// The current state as plain data, or `None` until `Bootstrap` has
    /// applied.
    pub fn view(&self) -> Option<Arc<RegistryView>> {
        self.view.as_ref().map(|cache| cache.view.clone())
    }

    /// How many there are of what the view shows, without looking at it all.
    pub(crate) fn counts(&self) -> Counts {
        let cache = self.view.as_ref();
        cache.map_or(Counts::default(), |cache| cache.census.counts())
    }

    /// Applies a slot that carries one proposal.
    pub fn apply(&mut self, slot: Slot, proposal: &Proposal) -> Result<Entry, ApplyError> {
        let entries = self.apply_slot(slot, std::slice::from_ref(proposal))?;
        Ok(Entry {
            outcomes: entries
                .settled
                .into_iter()
                .flatten()
                .flat_map(|settled| settled.outcomes)
                .collect(),
            changed: entries.changed,
        })
    }

    /// Applies a slot with all its proposals, in order. A slot can be empty.
    pub fn apply_slot(
        &mut self,
        slot: Slot,
        proposals: &[Proposal],
    ) -> Result<SlotEntries, ApplyError> {
        self.apply_decided(slot, None, proposals)
    }

    /// Applies a slot that may also have decided new voters.
    pub(crate) fn apply_decided(
        &mut self,
        slot: Slot,
        voters: Option<&Decided>,
        proposals: &[Proposal],
    ) -> Result<SlotEntries, ApplyError> {
        let (settled, changes) = self.advance(slot, voters, proposals)?;
        if let Some(state) = &self.state {
            match &mut self.view {
                Some(cache) => cache.update(slot, state, &changes),
                None => self.view = Some(ViewCache::build(slot, state)),
            }
        }
        Ok(SlotEntries {
            settled,
            changed: changes.into(),
        })
    }

    /// Applies slots that nobody follows and builds the view once, after
    /// the last. A view per slot would cost a pointer per shard each time.
    /// If one cannot be applied, the view is of the slot before.
    pub(crate) fn replay(
        &mut self,
        mut slots: impl Iterator<Item = Result<ReplayedSlot, HaltReason>>,
    ) -> Result<(), HaltReason> {
        let replayed = slots.try_for_each(|entry| {
            let (slot, voters, proposals) = entry?;
            let advanced = self.advance(slot, voters.as_ref(), &proposals);
            advanced.map(drop).map_err(|error| error.halts(slot))
        });
        self.view = self
            .applied
            .zip(self.state.as_ref())
            .map(|(applied, state)| ViewCache::build(applied, state));
        replayed
    }

    /// Applies a slot to everything but the view.
    fn advance(
        &mut self,
        slot: Slot,
        voters: Option<&Decided>,
        proposals: &[Proposal],
    ) -> Result<(Vec<Option<Settled>>, Changes), ApplyError> {
        let expected = self.next_slot();
        if slot != expected {
            return Err(ApplyError::OutOfOrder { expected });
        }
        if slot == LAST_SLOT {
            return Err(ApplyError::Exhausted);
        }
        for proposal in proposals {
            check_version(proposal.version, self.latest)?;
        }
        // Whether a switch to a later version is allowed shows once it has
        // applied. Only then is it a reason to stop.
        let latest = self.latest;
        let is_beyond = |command: &Command| match command {
            Command::UpgradeFinalize { target, .. } => *target > latest,
            _ => false,
        };
        let mut commands = proposals.iter().flat_map(|proposal| &proposal.commands);
        let before = commands.any(is_beyond).then(|| self.state.clone());
        let mut changes = Changes::default();
        match &mut self.state {
            Some(state) => state.enter(slot, voters, &mut changes)?,
            None if voters.is_some() => return Err(ApplyError::UnknownVoters),
            None => {}
        }
        let settled = proposals
            .iter()
            .map(|proposal| settle(&mut self.state, slot, proposal, &mut changes))
            .collect();
        let needed = self.version();
        if let Some(before) = before.filter(|_| needed > self.latest) {
            self.state = before;
            return Err(ApplyError::Unsupported { needed });
        }
        if let Some(state) = &mut self.state {
            state.look_again(&changes);
        }
        self.applied = Some(slot);
        if (slot.0 + 1).is_multiple_of(DIGEST_INTERVAL) || self.asked.contains(&slot) {
            self.keep_digest();
        }
        Ok((settled, changes))
    }

    /// Keeps the digests after `slots` as well, from the present one on.
    pub(crate) fn ask(&mut self, slots: BTreeSet<Slot>) {
        self.asked = slots;
        if self.applied.is_some_and(|slot| self.asked.contains(&slot)) {
            self.keep_digest();
        }
    }

    fn keep_digest(&mut self) {
        if self.digests.len() == DIGESTS_KEPT + self.asked.len() {
            self.digests.pop_front();
        }
        self.digests.extend(self.digest_now());
    }

    /// The digest of the state as it is.
    pub(crate) fn digest_now(&self) -> Option<StateDigest> {
        Some(StateDigest {
            slot: self.applied?,
            version: self.version(),
            sha256: self.digest(),
        })
    }

    /// What the only command of `proposal` would do in the next slot, with
    /// the slot that the state is of. Nothing changes.
    ///
    /// New voters begin there if that is their slot. Whether consensus
    /// decides a change of the voters with it nobody can know yet, as little
    /// as what other commands come first.
    pub(crate) fn rehearse(&self, proposal: &Proposal) -> Option<(Slot, Outcome)> {
        let [command] = proposal.commands.as_slice() else {
            return None;
        };
        let (mut state, slot) = (self.state.clone(), self.next_slot());
        let changes = &mut Changes::default();
        if let Some(state) = &mut state {
            state.enter(slot, None, changes).ok()?;
        }
        let outcome = apply(&mut state, slot, proposal, command, changes);
        Some((self.applied?, outcome))
    }

    /// What the state tells of `proposal`. It keeps nothing of a process
    /// that has not booted or has been replaced.
    pub(crate) fn fate(&self, proposal: &Proposal) -> Fate {
        let sender = |state: &State| Some(state.booted(proposal.from?)?.record.fate(proposal));
        self.state.as_ref().and_then(sender).unwrap_or(Fate::Lost)
    }

    /// The canonical snapshot: the version of the cluster, the last applied
    /// slot and every replicated field in the order of that version.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = self.version().to_bytes();
        self.applied.encode(&mut out);
        self.state.encode(&mut out);
        out
    }

    /// Restores a registry from [`snapshot`](Self::snapshot) bytes. The kept
    /// digests are not part of a snapshot and start empty.
    pub fn from_snapshot(bytes: &[u8]) -> Result<Self, SnapshotError> {
        Self::read(bytes, SCHEMA_VERSION)
    }

    /// Restores one that can follow a cluster up to the version `latest`.
    pub(crate) fn read(bytes: &[u8], latest: u32) -> Result<Self, SnapshotError> {
        let mut reader = Reader::new(bytes);
        let version = u32::decode(&mut reader)?;
        check_version(version, latest)?;
        let body = Body::decode(&mut reader)?;
        reader.finish()?;
        let view = match (body.applied, &body.state) {
            (Some(LAST_SLOT), _) => return Err(SnapshotError::Inconsistent("no slot is left")),
            (Some(applied), Some(state)) => {
                state.check(applied).map_err(SnapshotError::Inconsistent)?;
                Some(ViewCache::build(applied, state))
            }
            (None, Some(_)) => return Err(SnapshotError::Inconsistent("state without a slot")),
            (_, None) => None,
        };
        let registry = Self {
            applied: body.applied,
            state: body.state,
            view,
            ..Self::up_to(latest)
        };
        if registry.version() != version {
            return Err(SnapshotError::Inconsistent(
                "a snapshot in another version than its cluster",
            ));
        }
        Ok(registry)
    }

    /// One that holds `state`, which is that after `applied`.
    pub(crate) fn at(applied: Slot, state: State) -> Self {
        Self {
            applied: Some(applied),
            view: Some(ViewCache::build(applied, &state)),
            state: Some(state),
            ..Self::new()
        }
    }

    /// The cluster version that `snapshot` is written in, and its slot if this
    /// binary knows that version.
    pub(crate) fn heading(snapshot: &[u8]) -> (Option<u32>, Option<Slot>) {
        let mut reader = Reader::new(snapshot);
        let schema = u32::decode(&mut reader).ok();
        let known = schema.is_some_and(|schema| check_version(schema, SCHEMA_VERSION).is_ok());
        let slot = known.then(|| Decode::decode(&mut reader).ok().flatten());
        (schema, slot.flatten())
    }

    /// The same registry in a binary that can follow a cluster up to the version
    /// `latest`.
    #[cfg(test)]
    pub(crate) fn in_binary(mut self, latest: u32) -> Self {
        self.latest = latest;
        self
    }

    /// Changes the state behind the back of the log, for states no command
    /// reaches yet.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn edit(&mut self, change: impl FnOnce(&mut State)) {
        if let (Some(applied), Some(state)) = (self.applied, &mut self.state) {
            change(state);
            self.view = Some(ViewCache::build(applied, state));
        }
    }

    /// Whether the word of `peer` counts for nothing: its node is blocked or
    /// removed, or it is a banned boot. A process that has yet to boot is
    /// none.
    pub(crate) fn is_shut_out(&self, peer: PeerId) -> bool {
        self.state.as_ref().is_some_and(|state| {
            let node = state.nodes.get(&peer.node);
            let boot = peer.incarnation(state.generation());
            node.is_some_and(|node| !node.is_member())
                || boot.is_some_and(|boot| state.is_banned(boot))
        })
    }

    /// The current boot of `node`, if the process that calls itself
    /// `process` is the one that runs it.
    pub(crate) fn boot_of(&self, node: NodeId, process: [u8; 16]) -> Option<Incarnation> {
        let state = self.state.as_ref()?;
        let boot = state.nodes.get(&node)?.boot.as_ref()?;
        state.incarnation(node).filter(|_| boot.nonce == process)
    }

    pub(crate) fn state(&self) -> Option<&State> {
        self.state.as_ref()
    }

    /// The SHA-256 of the current snapshot.
    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(self.snapshot()).into()
    }

    /// `digest` as nodes tell it to each other.
    pub(crate) fn to_tell(&self, digest: StateDigest) -> Option<wire::Digest> {
        Some(wire::Digest {
            generation: self.view.as_ref()?.view.active_generation()?,
            through: digest.slot,
            schema: digest.version,
            sha256: digest.sha256,
        })
    }

    /// The digests taken every 1,024 slots, oldest first, up to four.
    pub fn digests(&self) -> impl ExactSizeIterator<Item = StateDigest> {
        self.digests.iter().copied()
    }
}

/// Why this binary cannot use a schema version.
enum VersionError {
    /// Versions start at 1, so a zero is damage.
    Zero,
    Newer(u32),
}

/// The one test whether what is written in `version` can be read by a binary
/// that knows all up to `latest`, for typed and for encoded input.
fn check_version(version: u32, latest: u32) -> Result<(), VersionError> {
    match version {
        0 => Err(VersionError::Zero),
        _ if version > latest => Err(VersionError::Newer(version)),
        _ => Ok(()),
    }
}

impl From<VersionError> for ApplyError {
    fn from(error: VersionError) -> Self {
        match error {
            VersionError::Zero => Self::Malformed,
            VersionError::Newer(needed) => Self::Unsupported { needed },
        }
    }
}

impl From<VersionError> for SnapshotError {
    fn from(error: VersionError) -> Self {
        match error {
            VersionError::Zero => Self::Malformed(DecodeError::InvalidValue("schema version")),
            VersionError::Newer(needed) => Self::Unsupported { needed },
        }
    }
}

/// The proposal that creates a cluster. No process has a nonce yet, and
/// nobody has to find this proposal in the log, so its name is all zero.
pub(crate) fn founding(bootstrap: Bootstrap) -> Proposal {
    Proposal {
        version: bootstrap.cluster_version,
        id: ProposalId {
            process: [0; 16],
            seq: 0,
        },
        from: None,
        commands: vec![Command::Bootstrap(Box::new(bootstrap))],
    }
}

/// Decodes the payload that `slot` carries.
///
/// The version comes first in every payload, so an entry from a newer
/// schema is reported as that and not as damage.
pub fn decode_proposal(slot: Slot, payload: &[u8]) -> Result<Proposal, HaltReason> {
    read_proposal(slot, payload, SCHEMA_VERSION)
}

/// [`decode_proposal`] for a binary that knows all versions up to `latest`.
pub(crate) fn read_proposal(
    slot: Slot,
    payload: &[u8],
    latest: u32,
) -> Result<Proposal, HaltReason> {
    let corrupt = |_| HaltReason::Corrupt { slot };
    let version = u32::decode(&mut Reader::new(payload)).map_err(corrupt)?;
    check_version(version, latest).map_err(|error| ApplyError::from(error).halts(slot))?;
    Proposal::from_slice(payload).map_err(corrupt)
}
