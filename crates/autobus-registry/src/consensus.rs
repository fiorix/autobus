//! What the registry needs from an ordered log, and the log of one voter.

use std::collections::VecDeque;

use autobus_core::codec::{Decode, Encode};
use autobus_core::codec_struct;
use autobus_core::id::Slot;
use autobus_core::registry::{RequestId, SubmitError};

use crate::machine::LAST_SLOT;

/// Largest payload of one slot, in bytes. It leaves room for two of them
/// and their framing in a 1 MiB peer message, which a consensus group needs
/// to pass a slot on, so a cluster can grow without its limit shrinking.
pub(crate) const MAX_PAYLOAD: usize = 523_776;
pub(crate) const TOO_LARGE: SubmitError = SubmitError::TooLarge {
    limit: MAX_PAYLOAD as u32,
};

/// Orders payloads into slots. It does no IO: it asks for what it needs
/// with [`Action`]s, and the caller performs them in the order given.
pub(crate) trait Consensus {
    /// Queues `payload` for a slot. `id` comes back with its fate.
    fn propose(&mut self, id: RequestId, payload: Vec<u8>) -> Result<(), SubmitError>;
    /// Asks for the slot that covers everything decided so far.
    fn read_barrier(&mut self, id: RequestId);
    /// The record of the last [`Action::Persist`] is durable.
    fn persisted(&mut self);
    /// The record of the last [`Action::Persist`] may not be durable, and
    /// no other can be written. What is outstanding is dropped.
    fn storage_failed(&mut self);
    fn poll(&mut self) -> Option<Action>;
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Action {
    /// Append the record and sync it, then report back.
    Persist(Vec<u8>),
    /// The slot is decided.
    Commit { slot: Slot, entries: Vec<Entry> },
    /// The state through `slot` covers the barrier.
    ReadReady { id: RequestId, slot: Slot },
    /// The proposal is given up. It can still be decided if `may_commit`.
    Dropped { id: RequestId, may_commit: bool },
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Entry {
    /// The proposal, or `None` when the slot was read back from the log.
    pub id: Option<RequestId>,
    pub payload: Vec<u8>,
}

/// One slot as the log stores it.
struct Record {
    slot: Slot,
    payloads: Vec<Vec<u8>>,
}

codec_struct!(Record { slot, payloads });

/// A group of one. Its majority is its own disk, so a slot is decided when
/// its record is durable. Whatever arrives during a sync shares the next
/// slot.
#[derive(Debug)]
pub(crate) struct SingleVoter {
    next: Slot,
    queued: VecDeque<(RequestId, Vec<u8>)>,
    writing: Option<Vec<Entry>>,
    actions: VecDeque<Action>,
}

impl SingleVoter {
    /// A voter that decides `next` first.
    pub fn new(next: Slot) -> Self {
        Self {
            next,
            queued: VecDeque::new(),
            writing: None,
            actions: VecDeque::new(),
        }
    }

    /// The first record of a new log, holding `payload` in slot 0.
    pub fn first_record(payload: Vec<u8>) -> Vec<u8> {
        Record {
            slot: Slot(0),
            payloads: vec![payload],
        }
        .to_bytes()
    }

    /// Continues from the `records` of a log that starts after slot `after`.
    /// The state already covers every slot before `next`, and the rest are
    /// committed again. Returns `None` if a record is malformed or not the
    /// one that has to come next.
    pub fn restore(after: Option<Slot>, next: Slot, records: &[Vec<u8>]) -> Option<Self> {
        let mut voter = Self::new(next);
        let first = after.map_or(Some(0), |slot| slot.0.checked_add(1))?;
        if next.0 < first {
            return None;
        }
        for (expected, record) in (first..).zip(records) {
            let Record { slot, payloads } = Record::from_slice(record).ok()?;
            if slot != Slot(expected) || slot == LAST_SLOT {
                return None;
            }
            if slot == voter.next {
                let entries = payloads.into_iter();
                voter.commit(entries.map(|payload| Entry { id: None, payload }).collect());
            }
        }
        Some(voter)
    }

    fn commit(&mut self, entries: Vec<Entry>) {
        let slot = self.next;
        self.next = Slot(slot.0 + 1);
        self.actions.push_back(Action::Commit { slot, entries });
    }

    fn drop_queued(&mut self) {
        for (id, _) in self.queued.drain(..) {
            self.actions.push_back(Action::Dropped {
                id,
                may_commit: false,
            });
        }
    }

    fn next_batch(&mut self) -> Vec<Entry> {
        let mut entries = Vec::new();
        let mut size = 0;
        while let Some((id, payload)) = self.queued.pop_front() {
            size += payload.len();
            if size > MAX_PAYLOAD {
                self.queued.push_front((id, payload));
                break;
            }
            entries.push(Entry {
                id: Some(id),
                payload,
            });
        }
        entries
    }
}

impl Consensus for SingleVoter {
    fn propose(&mut self, id: RequestId, payload: Vec<u8>) -> Result<(), SubmitError> {
        if payload.len() > MAX_PAYLOAD {
            return Err(TOO_LARGE);
        }
        self.queued.push_back((id, payload));
        Ok(())
    }

    fn read_barrier(&mut self, id: RequestId) {
        // Commits queued earlier are handed out first, so the caller has
        // applied this slot by the time it sees the answer.
        let slot = Slot(self.next.0.saturating_sub(1));
        self.actions.push_back(Action::ReadReady { id, slot });
    }

    fn persisted(&mut self) {
        if let Some(entries) = self.writing.take() {
            self.commit(entries);
        }
    }

    fn storage_failed(&mut self) {
        let written = self.writing.take().into_iter().flatten();
        for id in written.filter_map(|entry| entry.id) {
            self.actions.push_back(Action::Dropped {
                id,
                may_commit: true,
            });
        }
        self.drop_queued();
    }

    fn poll(&mut self) -> Option<Action> {
        if self.next == LAST_SLOT {
            self.drop_queued();
        }
        if self.actions.is_empty() && self.writing.is_none() {
            let entries = self.next_batch();
            if !entries.is_empty() {
                let record = Record {
                    slot: self.next,
                    payloads: entries.iter().map(|e| e.payload.clone()).collect(),
                };
                self.writing = Some(entries);
                return Some(Action::Persist(record.to_bytes()));
            }
        }
        self.actions.pop_front()
    }
}
