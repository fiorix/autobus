//! How the registry uses its consensus crate: limits, configuration and
//! what is stored for it.

use std::time::Duration;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::id::{GenerationId, ReplicaId};
use autobus_core::peer::{LinkClass, MAX_CONSENSUS_FRAME};
use autobus_core::registry::Genesis;
use autobus_core::time::MonoTime;
use bytes::Bytes;
use quepaxa::{Config, NodeId as Member, OutboundClass, Timestamp};

use crate::client::MAX_OPEN;

/// The largest entry, framing included. A voter passes on two of them in
/// one message, and the crate keeps this much for everything around them.
const MAX_ENTRY: usize = (MAX_CONSENSUS_FRAME - 1_024) / 2;
/// What the crate adds to a payload that has an entry to itself.
const ENTRY_FRAMING: u32 = 29;

/// The configuration that every replica of `generation` starts from, for a
/// cluster that begins with `first` as its only voter. It never changes, so
/// a node keeps it for as long as it takes part.
pub fn genesis(generation: GenerationId, first: ReplicaId) -> Genesis {
    genesis_of(generation, vec![first], vec![first])
}

/// The same for a cluster that begins `generation` with `voters`.
pub(crate) fn genesis_of(
    generation: GenerationId,
    voters: Vec<ReplicaId>,
    leader_order: Vec<ReplicaId>,
) -> Genesis {
    Genesis {
        generation,
        voters,
        leader_order,
        max_entry_bytes: MAX_ENTRY as u32,
        max_message_bytes: MAX_CONSENSUS_FRAME as u32,
    }
}

/// Whether the largest message of the group crosses every link whole. The
/// crate checks that its other limits fit this one.
pub(crate) fn fits_links(genesis: &Genesis) -> bool {
    genesis.max_message_bytes as usize <= MAX_CONSENSUS_FRAME
}

/// The largest proposal that an entry holds, in bytes.
pub(crate) fn max_payload(genesis: &Genesis) -> u32 {
    genesis.max_entry_bytes.saturating_sub(ENTRY_FRAMING)
}

/// `seed` has to be fresh and unpredictable at every start. A replica that
/// does not vote asks a voter for news every `follow` milliseconds.
pub(crate) fn config(genesis: &Genesis, replica: ReplicaId, seed: [u8; 32], follow: u64) -> Config {
    let members = |ids: &[ReplicaId]| ids.iter().copied().map(member).collect();
    let mut config = Config::new(
        genesis.generation.0,
        member(replica),
        members(&genesis.voters),
        seed,
    );
    config.leader_order = members(&genesis.leader_order);
    config.max_batch_bytes = genesis.max_entry_bytes;
    config.max_message_bytes = genesis.max_message_bytes;
    config.follow_interval = Some(Duration::from_millis(follow));
    // The handle bounds what is open, so the crate has to take all of it.
    config.max_outstanding_bytes = Some(genesis.max_entry_bytes.saturating_mul(MAX_OPEN as u32));
    config
}

pub(crate) fn member(replica: ReplicaId) -> Member {
    Member(replica.0)
}

pub(crate) fn timestamp(time: MonoTime) -> Timestamp {
    Timestamp(time.as_nanos())
}

pub(crate) fn mono_time(timestamp: Timestamp) -> MonoTime {
    MonoTime::from_nanos(timestamp.0)
}

pub(crate) fn link_class(class: OutboundClass) -> LinkClass {
    match class {
        OutboundClass::Bulk => LinkClass::Bulk,
        _ => LinkClass::Control,
    }
}

/// What the snapshot file of a registry holds: a state, and what a replica
/// needs to go on from there.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Checkpoint {
    /// The snapshot of the registry.
    pub state: Bytes,
    /// The crate's own state after the same slot.
    pub core: Bytes,
    /// Everything the replica stored that still counts, oldest first.
    pub records: Vec<Bytes>,
}

impl Checkpoint {
    /// The state comes last and has no length of its own. A large cluster
    /// has more of it than the length of a byte string can tell.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.state.len());
        self.core.encode(&mut out);
        self.records.encode(&mut out);
        out.extend_from_slice(&self.state);
        out
    }

    pub fn from_bytes(bytes: &Bytes) -> Result<Self, DecodeError> {
        let mut reader = Reader::shared(bytes);
        // It is small and outlives the rest, which a slice would keep.
        let core = Bytes::copy_from_slice(&Bytes::decode(&mut reader)?);
        let records = Vec::decode(&mut reader)?;
        let state = bytes.slice(bytes.len() - reader.remaining()..);
        Ok(Self {
            state,
            core,
            records,
        })
    }
}
