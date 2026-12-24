//! What connects a registry to those of other nodes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::Sender;

use autobus_core::id::NodeId;
use autobus_core::peer::{LinkClass, Origin};
use autobus_core::wire::RegistryMessage;

use crate::client::Input;

/// Takes messages for other nodes.
///
/// A registry calls it from its own thread between two syncs, so it must
/// not block.
///
/// `true` means that the message was put on one connection, once. It is
/// delivered at most once, and only to the process at the other end of that
/// connection as it was when the message was queued. A process that started
/// later never receives it. `false` means that nothing was queued: a message
/// that cannot be sent at once is dropped. Whatever matters is sent again
/// later.
///
/// The registry relies on this. A node that sent its boot to a single voter,
/// once, takes the refusal of that voter for final, because no copy is left
/// that somebody could still propose.
pub trait Outbox: Send {
    /// Sends a message that this node starts, on a link to `to`.
    fn send(&self, to: NodeId, class: LinkClass, message: RegistryMessage) -> bool;

    /// Sends the answer to a request that arrived from `origin`, on the
    /// same link and no other.
    fn reply(&self, origin: Origin, message: RegistryMessage) -> bool;
}

/// Reaches nobody. Enough for the only node of a cluster.
impl Outbox for () {
    fn send(&self, _: NodeId, _: LinkClass, _: RegistryMessage) -> bool {
        false
    }

    fn reply(&self, _: Origin, _: RegistryMessage) -> bool {
        false
    }
}

/// Bytes that may wait for the registry. A disk that hangs must not let
/// messages pile up, and this holds more than a group has in flight.
const MAX_WAITING: usize = 32 << 20;
/// Counted for each message besides its content.
const OVERHEAD: usize = 256;

/// Hands messages of other nodes to a registry. Clones lead to the same
/// one and may outlive it.
#[derive(Clone, Debug)]
pub struct Inbox {
    inputs: Sender<Input>,
    waiting: Waiting,
}

/// How many bytes wait at the moment.
#[derive(Clone, Debug, Default)]
pub(crate) struct Waiting(Arc<AtomicUsize>);

impl Inbox {
    pub(crate) fn new(inputs: Sender<Input>, waiting: Waiting) -> Self {
        Self { inputs, waiting }
    }

    /// Delivers a message that arrived on the authenticated link `origin`.
    /// Never blocks. The message is dropped if too many wait already or if
    /// the registry is gone.
    pub fn deliver(&self, origin: Origin, message: RegistryMessage) {
        let size = size(&message);
        let with_it = |waiting: usize| Some(waiting + size).filter(|sum| *sum <= MAX_WAITING);
        // The count orders nothing else, so no ordering is needed.
        let (set, fetch) = (Ordering::Relaxed, Ordering::Relaxed);
        if self.waiting.0.fetch_update(set, fetch, with_it).is_ok()
            && self.inputs.send(Input::Peer(origin, message)).is_err()
        {
            self.waiting.0.fetch_sub(size, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
impl Inbox {
    pub(crate) fn waiting_bytes(&self) -> usize {
        self.waiting.0.load(Ordering::Relaxed)
    }
}

impl Waiting {
    /// `message` is no longer waiting.
    pub fn took(&self, message: &RegistryMessage) {
        self.0.fetch_sub(size(message), Ordering::Relaxed);
    }
}

fn size(message: &RegistryMessage) -> usize {
    OVERHEAD
        + match message {
            RegistryMessage::Consensus(bytes)
            | RegistryMessage::Relay {
                proposal: bytes, ..
            }
            | RegistryMessage::SnapshotPart { bytes, .. } => bytes.len(),
            _ => 0,
        }
}
