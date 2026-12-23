//! The registry as a pure state machine.

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::id::Slot;
use autobus_core::registry::{Changed, HaltReason, Outcome, Proposal, RegistryView};
use sha2::{Digest, Sha256};

use crate::apply::{Changes, apply};
use crate::state::{SCHEMA_VERSION, State};
use crate::view::ViewCache;

/// A digest is taken after every slot that completes this many.
const DIGEST_INTERVAL: u64 = 1_024;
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
#[derive(Clone, Debug, Default)]
pub struct Registry {
    applied: Option<Slot>,
    state: Option<State>,
    view: Option<ViewCache>,
    digests: VecDeque<StateDigest>,
}

/// What one proposal did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    /// One outcome per command, in order.
    pub outcomes: Vec<Outcome>,
    /// The parts of the view that changed.
    pub changed: Changed,
}

/// What one slot did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotEntries {
    /// For each proposal of the slot, one outcome per command.
    pub outcomes: Vec<Vec<Outcome>>,
    /// The parts of the view that changed.
    pub changed: Changed,
}

/// The SHA-256 of the canonical snapshot at one slot. Two nodes that hold
/// digests for the same slot must hold the same one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StateDigest {
    /// The slot the snapshot runs through.
    pub slot: Slot,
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
    /// A proposal uses a schema this binary does not know. Skipping it
    /// would fork the state, so the caller has to stop.
    Unsupported {
        /// The cluster version the binary would need.
        needed: u32,
    },
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfOrder { expected } => write!(f, "slot {expected} has to come next"),
            Self::Unsupported { needed } => {
                write!(f, "entry needs a binary that supports version {needed}")
            }
        }
    }
}

impl std::error::Error for ApplyError {}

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

    /// Applies a slot that carries one proposal.
    pub fn apply(&mut self, slot: Slot, proposal: &Proposal) -> Result<Entry, ApplyError> {
        let entries = self.apply_slot(slot, std::slice::from_ref(proposal))?;
        Ok(Entry {
            outcomes: entries.outcomes.into_iter().flatten().collect(),
            changed: entries.changed,
        })
    }

    /// Applies a slot with all its proposals, in order. A slot can be empty.
    pub fn apply_slot(
        &mut self,
        slot: Slot,
        proposals: &[Proposal],
    ) -> Result<SlotEntries, ApplyError> {
        let expected = self.next_slot();
        if slot != expected {
            return Err(ApplyError::OutOfOrder { expected });
        }
        let newest = proposals.iter().map(|p| p.version).max().unwrap_or(0);
        if newest > SCHEMA_VERSION {
            return Err(ApplyError::Unsupported { needed: newest });
        }
        let mut changes = Changes::default();
        let outcomes = proposals
            .iter()
            .map(|proposal| {
                proposal
                    .commands
                    .iter()
                    .map(|command| {
                        apply(
                            &mut self.state,
                            slot,
                            proposal.version,
                            proposal.from,
                            command,
                            &mut changes,
                        )
                    })
                    .collect()
            })
            .collect();
        self.applied = Some(slot);
        if let Some(state) = &self.state {
            match &mut self.view {
                Some(cache) => cache.update(slot, state, &changes),
                None => self.view = Some(ViewCache::build(slot, state)),
            }
        }
        if (slot.0 + 1).is_multiple_of(DIGEST_INTERVAL) {
            if self.digests.len() == DIGESTS_KEPT {
                self.digests.pop_front();
            }
            self.digests.push_back(StateDigest {
                slot,
                sha256: self.digest(),
            });
        }
        Ok(SlotEntries {
            outcomes,
            changed: changes.into(),
        })
    }

    /// The canonical snapshot: the schema version, the last applied slot
    /// and every replicated field in schema order.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = SCHEMA_VERSION.to_bytes();
        self.applied.encode(&mut out);
        self.state.encode(&mut out);
        out
    }

    /// Restores a registry from [`snapshot`](Self::snapshot) bytes. The kept
    /// digests are not part of a snapshot and start empty.
    pub fn from_snapshot(bytes: &[u8]) -> Result<Self, SnapshotError> {
        let mut reader = Reader::new(bytes);
        let version = decode_version(&mut reader)?;
        if version > SCHEMA_VERSION {
            return Err(SnapshotError::Unsupported { needed: version });
        }
        let body = Body::decode(&mut reader)?;
        reader.finish()?;
        let view = match (body.applied, &body.state) {
            (Some(applied), Some(state)) => {
                state.check().map_err(SnapshotError::Inconsistent)?;
                Some(ViewCache::build(applied, state))
            }
            (None, Some(_)) => return Err(SnapshotError::Inconsistent("state without a slot")),
            (_, None) => None,
        };
        Ok(Self {
            applied: body.applied,
            state: body.state,
            view,
            digests: VecDeque::new(),
        })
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

    #[cfg(test)]
    pub(crate) fn state(&self) -> Option<&State> {
        self.state.as_ref()
    }

    /// The SHA-256 of the current snapshot.
    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(self.snapshot()).into()
    }

    /// The digests taken every 1,024 slots, oldest first, up to four.
    pub fn digests(&self) -> impl ExactSizeIterator<Item = StateDigest> {
        self.digests.iter().copied()
    }
}

/// Versions start at 1, so a zero is damage.
fn decode_version(reader: &mut Reader<'_>) -> Result<u32, DecodeError> {
    match u32::decode(reader)? {
        0 => Err(DecodeError::InvalidValue("schema version")),
        version => Ok(version),
    }
}

/// Decodes the payload that `slot` carries.
///
/// The version comes first in every payload, so an entry from a newer
/// schema is reported as that and not as damage.
pub fn decode_proposal(slot: Slot, payload: &[u8]) -> Result<Proposal, HaltReason> {
    let corrupt = |_| HaltReason::Corrupt { slot };
    let version = decode_version(&mut Reader::new(payload)).map_err(corrupt)?;
    if version > SCHEMA_VERSION {
        return Err(HaltReason::UnsupportedVersion { needed: version });
    }
    Proposal::from_slice(payload).map_err(corrupt)
}
