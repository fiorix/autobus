//! How the registry uses its consensus crate: limits, configuration and
//! what is stored for it.

use autobus_core::codec_struct;
use autobus_core::id::{GenerationId, ReplicaId};
use autobus_core::peer::{LinkClass, MAX_UNCHUNKED};
use autobus_core::registry::Genesis;
use autobus_core::time::MonoTime;
use bytes::Bytes;
use quepaxa::{Config, NodeId as Member, OutboundClass, Timestamp};

use crate::client::MAX_OPEN;

/// The largest message a group of voters exchanges. It travels whole as the
/// payload of one peer message.
const MAX_MESSAGE: usize = MAX_UNCHUNKED;
/// The largest entry, framing included. A voter passes on two of them in
/// one message, and the crate keeps this much for everything around them.
/// The few bytes that wrap a message for its link come out of that too.
const MAX_ENTRY: usize = (MAX_MESSAGE - 1_024) / 2;
/// What the crate adds to a payload that has an entry to itself.
const ENTRY_FRAMING: u32 = 29;

/// The configuration that every replica of `generation` starts from, for a
/// cluster that begins with `first` as its only voter. It never changes, so
/// a node keeps it for as long as it takes part.
pub fn genesis(generation: GenerationId, first: ReplicaId) -> Genesis {
    Genesis {
        generation,
        voters: vec![first],
        leader_order: vec![first],
        max_entry_bytes: MAX_ENTRY as u32,
        max_message_bytes: MAX_MESSAGE as u32,
    }
}

/// The largest proposal that an entry holds, in bytes.
pub(crate) fn max_payload(genesis: &Genesis) -> u32 {
    genesis.max_entry_bytes.saturating_sub(ENTRY_FRAMING)
}

/// `seed` has to be fresh and unpredictable at every start.
pub(crate) fn config(genesis: &Genesis, replica: ReplicaId, seed: [u8; 32]) -> Config {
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
#[derive(Debug)]
pub(crate) struct Checkpoint {
    /// The snapshot of the registry.
    pub state: Bytes,
    /// The crate's own state after the same slot.
    pub core: Bytes,
    /// Everything the replica stored that still counts, oldest first.
    pub records: Vec<Bytes>,
}

codec_struct!(Checkpoint {
    state,
    core,
    records
});
