//! The local store seam: what the shard replica and the read path ask of
//! the storage engine of their own node.
//!
//! The store owns the bytes and the durable markers. It refuses a store
//! after a fence and reports a tail as clean only when its own journal
//! proves it, whatever its caller believes. The caller owns everything the
//! registry decides: which member an operation belongs to, which slot must be
//! applied first, and which ranges a reader may see.

use bytes::Bytes;

use crate::disk::StoreWork;
use crate::id::{EpochKey, Incarnation, Member, Offset, Slot};
use crate::metrics::Page;
use crate::queue::QueueName;
use crate::range::OffsetRange;
use crate::record::Record;
use crate::registry::{FenceReceipt, RepairReceipt, TailReport, Trimmed};
use crate::time::MonoTime;
use crate::{codec_enum, codec_struct};

/// Identifies an operation that completes later.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Ticket(pub u64);

/// How an accepted operation proceeds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Started {
    /// Finished in memory. No event follows.
    Ready(StoreReply),
    /// Needs IO. Exactly one [`StoreEvent::Complete`] with this ticket
    /// follows.
    Pending(Ticket),
}

/// The storage engine of one node, driven by a single owner.
///
/// No call blocks on IO. An operation either finishes at once or returns a
/// ticket, and its result arrives through [`poll`](Self::poll). An engine
/// that completes work on other threads takes a waker when it is built and
/// wakes it whenever `poll` would return an event after returning `None`.
pub trait LocalStore {
    /// What survived the last run, as verified when the store was opened.
    fn startup(&self) -> &Startup;

    /// Starts `op`. An `Err` is final: the operation did nothing and no
    /// event follows.
    fn submit(&mut self, op: StoreOp, now: MonoTime) -> Result<Started, StoreError>;

    /// The next event, or `None` when there is none yet.
    fn poll(&mut self) -> Option<StoreEvent>;

    /// Runs the store's timers: buffer swaps, quiescence and block time
    /// stamps. `registry_ms` is the latest applied registry time; the store
    /// uses it for diagnostics only and never to expire data.
    fn advance(&mut self, now: MonoTime, registry_ms: u64);

    /// What the store lacks of the epoch `key`, ascending, as far as it has
    /// looked: of `ranges`, and of whatever else it took. It answers from
    /// memory, for an epoch that is open as for one that has ended.
    ///
    /// Of an epoch that it does not know it lacks all of `ranges`. It names
    /// nothing below its floor, where nobody asks any more.
    fn lacks(&self, key: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange>;

    /// What the disks were asked and have answered. An engine that does not
    /// count shows disks that owe nothing.
    fn disks(&self) -> StoreWork {
        StoreWork::default()
    }

    /// Writes the numbers that the store keeps of itself onto `page`. It is
    /// asked often and between other calls, so it only reads what is counted
    /// already.
    fn metrics(&self, page: &mut Page) {
        let _ = page;
    }
}

/// One request to the store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoreOp {
    /// Starts a journal generation for this process. It must complete
    /// before any other operation of the boot. Replies [`StoreReply::Done`].
    /// The slot of the boot is higher than that of every boot before, also
    /// of one in an earlier generation of the cluster.
    /// A cluster generation that the store has left is refused with
    /// [`StoreError::GenerationOver`].
    BeginBoot(Incarnation),
    /// Appends records to an open epoch. Replies [`StoreReply::Stored`]
    /// once every record is in memory and, for the first store of an epoch
    /// or the first after it quiesced, once its open marker is synced.
    Append(Append),
    /// Raises the committed offset the store keeps for a member. In memory.
    Commit {
        /// The member.
        member: Member,
        /// The committed offset. Lower values are ignored.
        committed: Offset,
    },
    /// Closes admission for a member and syncs the refusal. Replies
    /// [`StoreReply::Fenced`]. The store fences an epoch it never stored
    /// into, and a later boot fences on behalf of the member's original
    /// incarnation. Repeats return the persisted receipt in the name of
    /// the boot that is asked.
    Fence {
        /// The member.
        member: Member,
        /// The registry slot the node has applied, which covers the slot
        /// that superseded the epoch.
        applied: Slot,
    },
    /// Flushes the accepted tail of a fenced member and reports it. Replies
    /// [`StoreReply::Sealed`]. A member that is not fenced is refused.
    Seal {
        /// The member.
        member: Member,
    },
    /// Flushes every buffered record now. Replies [`StoreReply::Done`]
    /// after the sync.
    Flush,
    /// Verifies the stored bytes of a range of a decided epoch and syncs a
    /// completion record bound to the decision. Replies
    /// [`StoreReply::Verified`].
    Verify {
        /// The decided epoch.
        key: EpochKey,
        /// The slot that fixed its end.
        decided_at: Slot,
        /// The range to verify.
        range: OffsetRange,
    },
    /// Reads one stretch of an epoch. Replies [`StoreReply::Page`].
    Read(ReadOp),
    /// Counts the records of one queue, or of each, in one stretch of an
    /// epoch. Replies [`StoreReply::Counted`]. A store runs one count at a
    /// time and refuses a second one as [`StoreError::Busy`].
    Count(CountOp),
    /// Writes one page of a copy of a decided epoch, reads it back, checks
    /// it and syncs a completion record bound to the decision. Replies
    /// [`StoreReply::Verified`] for exactly the page. An exact repeat
    /// writes nothing and replies the same.
    Install(Install),
    /// Tells the store which epochs the registry still needs kept and
    /// which may only grow within an allowance. It replaces what was told
    /// before and replies [`StoreReply::Done`] at once. An older slot, or
    /// other sets for the same slot, is refused as [`StoreError::Stale`].
    ///
    /// The store keeps the files of the pinned epochs whatever retention
    /// says, and before it accepts a record of a capped epoch it reserves
    /// the growth that record can cause against the node's allowance for
    /// pinned files. Without room it refuses the record as
    /// [`StoreError::RecoveryStalled`]. The node tells it after the boot
    /// has begun and before it serves, and again whenever the sets
    /// change, also when an epoch is released and nothing new is stored.
    SetPins {
        /// The registry slot the sets are taken from.
        applied: Slot,
        /// Every unresolved epoch, also one this store holds only a copy
        /// of.
        unresolved: Vec<EpochKey>,
        /// Every successor that is still behind an unresolved epoch,
        /// also one that is superseded itself and can still be sent a
        /// delayed store.
        capped: Vec<EpochKey>,
    },
    /// Tells the store what is trimmed, by the registry state its node has
    /// applied. Replies [`StoreReply::Done`] at once.
    ///
    /// The store refuses with [`StoreError::Trimmed`] what reaches below a
    /// floor and deletes a file once nothing in it is still needed. The
    /// node tells it every floor after the boot has begun, and then what
    /// has changed. A floor never falls: one below what the store knows is
    /// passed over.
    SetFloors {
        /// The registry slot they are taken from.
        applied: Slot,
        /// At most one for each shard and generation.
        floors: Vec<Floor>,
    },
    /// Stops accepting appends while fences and seals still run.
    Drain,
    /// Flushes, syncs the clean marker of this boot and releases the store.
    /// Replies [`StoreReply::Done`]. Nothing may follow it.
    Shutdown,
}

/// How far one shard is trimmed, as its stores are told. Where all of an
/// epoch is trimmed, or it ended with no record, [`StoreError::Trimmed`]
/// names [`Offset::MAX`] as its floor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Floor {
    /// The oldest epoch of which something may be left. Every lower epoch of
    /// the same shard and generation is trimmed whole. Of another
    /// generation nothing is said.
    pub key: EpochKey,
    /// What of it is trimmed.
    pub trimmed: Trimmed,
}

/// One page of a copy of a decided epoch, for a store that lacks it.
///
/// A copy is never an original: it reports no tail, no progress and no
/// durability of a member, and a store that holds only a copy of a
/// stretch proves nothing about the offsets before it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Install {
    /// The decided epoch.
    pub key: EpochKey,
    /// The slot that fixed its end.
    pub decided_at: Slot,
    /// The registry slot the node has applied, which covers the
    /// decision. The store keeps it with its other markers.
    pub required_slot: Slot,
    /// The member whose own stretch the page completes, which must be
    /// fenced here, or `None` for a store that was no member.
    pub original: Option<Member>,
    /// The offsets of the page, without a hole.
    pub range: OffsetRange,
    /// The records, one per offset of the range, as the source holds
    /// them: positions, timestamps, message IDs, headers and checksums
    /// unchanged.
    pub records: Vec<Record>,
}

/// Records to append for one member.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Append {
    /// The member.
    pub member: Member,
    /// The registry slot the replica validated the store against. The
    /// store records it with the open marker of the epoch, so a restart
    /// knows how far the registry must be applied before serving.
    pub required_slot: Slot,
    /// The records, in offset order. The first continues the stored tail,
    /// or repeats records already stored, in which case the store compares
    /// them and appends only what is new.
    pub records: Vec<Record>,
    /// The sequencer's committed offset.
    pub committed: Offset,
}

/// What an operation produced.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoreReply {
    /// The operation finished and has nothing to report.
    Done,
    /// The member holds a contiguous tail through `tail` in memory.
    Stored {
        /// The contiguous tail.
        tail: Offset,
    },
    /// The refusal is durable.
    Fenced(FenceReceipt),
    /// The tail is flushed and reported.
    Sealed(TailReport),
    /// The range is verified and its completion record is durable.
    Verified(RepairReceipt),
    /// One page of a read.
    Page(ReadPage),
    /// What a count came to.
    Counted(CountPage),
}

/// Something the store reports on its own schedule.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoreEvent {
    /// A pending operation finished.
    Complete {
        /// The operation.
        ticket: Ticket,
        /// Its result.
        result: Result<StoreReply, StoreError>,
    },
    /// A completed sync covers the contiguous prefix of a member.
    Durable {
        /// The member.
        member: Member,
        /// The durable offset.
        through: Offset,
    },
    /// The store crossed its space reserve. While `full` it accepts no
    /// appends.
    Capacity {
        /// Whether the store is full.
        full: bool,
    },
    /// A flush failed. The epoch is dirty from here on and cannot become
    /// clean again.
    Fault {
        /// The epoch.
        key: EpochKey,
        /// Its last verified durable offset.
        last_durable: Offset,
        /// What failed.
        error: StoreError,
    },
    /// The store found that records of an epoch that it had are damaged or
    /// gone. All that it lacks is asked with [`LocalStore::lacks`]. An epoch
    /// that is open goes on: this says nothing of what is written next.
    Damage {
        /// The epoch.
        key: EpochKey,
    },
    /// The store can take no further work: its journal or its writer
    /// failed for good. It is reported once. Every later submission is
    /// refused, and nothing that was pending completes any more, so the
    /// process stops serving and exits. A halt is not a [`Fault`]: epochs
    /// that were sealed or clean before it stay so across the restart.
    ///
    /// [`Fault`]: StoreEvent::Fault
    Halted,
}

/// Why the store refused or failed an operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreError {
    /// Both write buffers are occupied, or the read pool is saturated.
    /// Retry.
    Busy,
    /// A reservation for writes capped during recovery was refused. The
    /// shard pauses; this is not a timeout.
    RecoveryStalled,
    /// The space reserve is reached. No append is accepted until space
    /// returns.
    Full,
    /// The member is fenced.
    Fenced,
    /// The operation names a member or boot that is not the current one.
    Stale,
    /// The boot is in a generation that the store has left for another one.
    /// It takes none there again.
    GenerationOver,
    /// The epoch may have lost records that it accepted, and accepts nothing
    /// further.
    Dirty,
    /// The operation reaches below the trim floor.
    Trimmed {
        /// The floor.
        floor: Offset,
    },
    /// The append leaves a hole after the stored tail.
    Hole {
        /// The next offset the store accepts.
        expected: Offset,
    },
    /// A repeated record differs from the stored one.
    Conflict,
    /// The operation is malformed or out of order.
    Invalid,
    /// The device failed.
    Io,
    /// Stored bytes failed verification.
    Corrupt(OffsetRange),
    /// The range is not held here, or not readable now.
    Unavailable(OffsetRange),
    /// The next record alone exceeds the byte limit of the read.
    TooLarge {
        /// The limit that would fit it.
        required: u64,
    },
}

/// One bounded read of a stretch of an epoch.
///
/// The caller resolves generations, gaps and the release limit and passes
/// the exact stretch it may see. The store never invents a gap.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadOp {
    /// The epoch.
    pub key: EpochKey,
    /// Scan the offsets after this one.
    pub after: Offset,
    /// Scan no further than this offset, inclusive.
    pub through: Offset,
    /// What to return.
    pub select: Select,
    /// Skip records stamped before this time, in milliseconds since the
    /// Unix epoch.
    pub start_ms: Option<u64>,
    /// Return at most this many items.
    pub max_items: u32,
    /// Return at most this many bytes, counting each record by
    /// [`Record::encoded_len`] and each message ID by
    /// [`IdHit::encoded_len`], with no page framing. A model and an engine
    /// given the same budget return the same page.
    pub max_bytes: u64,
    /// Give up when the local clock passes this reading.
    pub deadline: MonoTime,
}

/// What a read returns.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Select {
    /// The records of one queue.
    Queue(QueueName),
    /// The message IDs of every queue, for rebuilding the deduplication
    /// table.
    Ids,
    /// Every record of the stretch, read back from the device and
    /// checked: what a copy of it consists of. No time filter applies.
    /// The page ends where the next offset is not held, and can end
    /// earlier if it takes many reads.
    Copy,
}

codec_enum!(Select {
    0 => Queue(queue),
    1 => Ids,
    2 => Copy,
});

/// A message ID found in an epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IdHit {
    /// The offset of its record.
    pub offset: Offset,
    /// The queue of its record.
    pub queue: QueueName,
    /// The message ID.
    pub msg_id: Bytes,
}

codec_struct!(IdHit {
    offset,
    queue,
    msg_id
});

impl IdHit {
    /// Size of the canonical encoding, the unit a read charges per hit.
    pub fn encoded_len(&self) -> usize {
        8 + 4 + self.queue.as_str().len() + 4 + self.msg_id.len()
    }
}

/// The items of one page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadItems {
    /// Records in offset order. They own their bytes; a slow reader pins no
    /// write buffer.
    Records(Vec<Record>),
    /// Message IDs in offset order.
    Ids(Vec<IdHit>),
}

codec_enum!(ReadItems {
    0 => Records(records),
    1 => Ids(ids),
});

/// One page of a read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadPage {
    /// The items found.
    pub items: ReadItems,
    /// Every offset through this one was either returned or proven not to
    /// match. The scan stopped here because it reached `through`, a limit,
    /// or an offset that the store cannot give. A match that was withheld
    /// lies after it.
    pub scanned_through: Offset,
}

codec_struct!(ReadPage {
    items,
    scanned_through
});

/// One bounded count of the records in a stretch of an epoch, by queue.
///
/// The caller passes the exact stretch, as for a read. The store counts all
/// of it that it holds and names the rest, so an answer never leaves
/// anything out without saying so.
///
/// Answers for stretches that have no offset in common add up, also those
/// of different epochs and stores. Where [`CountPage::more`] is set, that
/// holds for the names up to the last one of that answer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CountOp {
    /// The epoch.
    pub key: EpochKey,
    /// Count the offsets after this one.
    pub after: Offset,
    /// Count no further than this offset, inclusive.
    pub through: Offset,
    /// Which queues to count.
    pub of: CountOf,
    /// Give up when the local clock passes this reading.
    pub deadline: MonoTime,
}

/// Which queues a count is for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CountOf {
    /// This one.
    Queue(QueueName),
    /// Every queue with a record in the stretch, in the order of the names.
    Names {
        /// Only names behind this one. `None` begins with the first.
        after: Option<QueueName>,
        /// Return at most this many queues.
        max_items: u32,
        /// Return at most this many bytes, counting each queue by
        /// [`QueueCount::encoded_len`], with no page framing. Less than
        /// [`QueueCount::MAX_BYTES`] is refused as
        /// [`StoreError::TooLarge`].
        max_bytes: u64,
    },
}

codec_enum!(CountOf {
    0 => Queue(queue),
    1 => Names { after, max_items, max_bytes },
});

/// What a stretch has of one queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueueCount {
    /// The queue.
    pub queue: QueueName,
    /// From its first record that was counted through its last one. Most
    /// offsets in between can belong to other queues.
    pub span: OffsetRange,
    /// How many records were counted.
    pub records: u64,
}

codec_struct!(QueueCount {
    queue,
    span,
    records
});

impl QueueCount {
    /// The size of the largest canonical encoding.
    pub const MAX_BYTES: usize = 4 + QueueName::MAX_BYTES + 16 + 8;

    /// Size of the canonical encoding, the unit a count charges per queue.
    pub fn encoded_len(&self) -> usize {
        4 + self.queue.as_str().len() + 16 + 8
    }
}

/// What a count came to, for the offsets after [`CountOp::after`] through
/// `scanned_through`. A store does a bounded amount of work for one answer,
/// so that can be less than was asked for. The caller goes on after it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CountPage {
    /// The queues that have records there, in the order of their names. If
    /// one queue was asked for and has none, there is no entry.
    pub queues: Vec<QueueCount>,
    /// Whether queues behind the last of these were left out because of a
    /// limit.
    pub more: bool,
    /// What of it is trimmed. Nobody has these records any more.
    pub trimmed: Option<OffsetRange>,
    /// What else was not counted, because it is damaged or not held here:
    /// at most [`CountPage::MAX_MISSING`] ranges, ascending and with
    /// something between them. Another store may have it.
    pub missing: Vec<OffsetRange>,
    /// The last offset that the answer speaks of.
    pub scanned_through: Offset,
}

codec_struct!(CountPage {
    queues,
    more,
    trimmed,
    missing,
    scanned_through
});

impl CountPage {
    /// The most ranges that one answer names as missing. An answer that
    /// would need more stops in front of the next one.
    pub const MAX_MISSING: usize = 1024;
}

/// What a store found when it was opened.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Startup {
    /// The incarnation of the previous run, or `None` for a new store.
    pub last_boot: Option<Incarnation>,
    /// Whether the previous run ended with a synced clean marker.
    pub clean_shutdown: bool,
    /// The highest registry slot any durable marker acted on: the slot of
    /// each open marker and of each fence. The node applies the registry
    /// through it before serving.
    pub highest_slot: Slot,
    /// Whether the store is at its space reserve. A store that opens full
    /// emits no crossing event, so the host reads it here.
    pub full: bool,
    /// Every epoch with retained data or markers.
    pub epochs: Vec<Survivor>,
    /// The copies the store holds: stretches installed and verified under
    /// a decision. They are no evidence of an original member.
    pub copies: Vec<CopyRange>,
}

/// A stretch of a decided epoch that a store holds as a verified copy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CopyRange {
    /// The decided epoch.
    pub key: EpochKey,
    /// The slot that fixed its end.
    pub decided_at: Slot,
    /// The stretch.
    pub range: OffsetRange,
}

/// The last durable marker of an epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Marker {
    /// The epoch never opened: no store was ever acknowledged.
    Empty,
    /// The epoch was open. After an unclean stop its tail is uncertain.
    Open,
    /// The epoch was idle with everything flushed through `tail`.
    Quiesced {
        /// The flushed tail.
        tail: Offset,
    },
    /// The epoch was sealed after a fence.
    Sealed,
    /// The epoch was flushed through `tail` by a clean shutdown.
    Clean {
        /// The flushed tail.
        tail: Offset,
    },
}

/// One epoch as it survived on disk.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Survivor {
    /// The epoch.
    pub key: EpochKey,
    /// The member this store was in it, or `None` if it holds only copies.
    pub member: Option<Member>,
    /// Its last durable marker.
    pub marker: Marker,
    /// Whether the journal proves the tail holds every accepted record. An
    /// epoch that was not clean at one start is not at any later one, also
    /// when what was damaged is trimmed by then: nobody believes a member
    /// that takes back such a report.
    pub clean: bool,
    /// Whether a fence is recorded.
    pub fenced: bool,
    /// The floor the store has on record: everything through it is trimmed,
    /// and nothing below counts as damaged.
    pub floor: Offset,
    /// The verified contiguous durable tail. Never below the floor.
    pub durable: Offset,
    /// Verified durable ranges above `durable`.
    pub beyond: Vec<OffsetRange>,
    /// Ranges above `durable` that a synced marker proves were durable and
    /// that no longer verify.
    pub unavailable: Vec<OffsetRange>,
    /// The highest commit saved for the member, capped at `durable`.
    pub saved_commit: Offset,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{Decode, Encode};

    #[test]
    fn an_id_hit_is_charged_by_its_encoding() {
        let hit = IdHit {
            offset: Offset::new(42).expect("offset"),
            queue: QueueName::new("orders").expect("valid"),
            msg_id: Bytes::from_static(b"m1"),
        };
        let encoded = hit.to_bytes();
        assert_eq!(encoded.len(), hit.encoded_len());
        assert_eq!(IdHit::from_slice(&encoded), Ok(hit));
    }

    #[test]
    fn a_queue_count_is_charged_by_its_encoding() {
        let longest = "q".repeat(QueueName::MAX_BYTES);
        for name in ["orders", longest.as_str()] {
            let count = QueueCount {
                queue: QueueName::new(name).expect("valid"),
                span: OffsetRange::new(Offset::new(1).expect("offset"), Offset::MAX)
                    .expect("range"),
                records: 7,
            };
            let encoded = count.to_bytes();
            assert_eq!(encoded.len(), count.encoded_len());
            assert!(encoded.len() <= QueueCount::MAX_BYTES);
            assert_eq!(encoded.len() == QueueCount::MAX_BYTES, name != "orders");
            assert_eq!(QueueCount::from_slice(&encoded), Ok(count));
        }
    }
}
