//! Peer messages of the shard protocol.
//!
//! These are the messages a sequencer, a storage replica and a recovery
//! coordinator exchange, whether they share a process or a link. Each
//! request names the registry slot its receiver must have applied; a
//! receiver that is behind catches up and says so instead of guessing.
//! Framing, the peer handshake and link classes are layered on top.

use crate::id::{EpochKey, Incarnation, Member, Offset, Slot};
use crate::record::Record;
use crate::registry::{FenceReceipt, SealAnswer};
use crate::{codec_enum, codec_struct};

/// A sequencer asks a replica to store records.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Store {
    /// The member the records are for.
    pub member: Member,
    /// The slot the replica must have applied: every registry state the
    /// sequencer relied on to admit these records. It is never below the
    /// store gate of the shard, and it is later when the sequencer relied
    /// on a later transition, such as the recovery that lifted a write cap
    /// or a hold on message IDs.
    pub required_slot: Slot,
    /// The sequencer's committed offset.
    pub committed: Offset,
    /// The records, in offset order.
    pub records: Vec<Record>,
}

codec_struct!(Store {
    member,
    required_slot,
    committed,
    records
});

/// A sequencer tells an idle replica its committed offset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Commit {
    /// The member.
    pub member: Member,
    /// The committed offset.
    pub committed: Offset,
}

codec_struct!(Commit { member, committed });

/// A coordinator asks an original member to refuse further stores for a
/// superseded epoch and to report its tail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Seal {
    /// The member, naming the replica incarnation of the assignment.
    pub member: Member,
    /// The slot the member must have applied: the one that superseded the
    /// epoch.
    pub required_slot: Slot,
}

codec_struct!(Seal {
    member,
    required_slot
});

/// A coordinator asks a superseded sequencer to stop for good.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stop {
    /// The superseded epoch.
    pub key: EpochKey,
    /// Its sequencer.
    pub sequencer: Incarnation,
    /// The slot the sequencer must have applied: the one that superseded
    /// the epoch.
    pub required_slot: Slot,
}

codec_struct!(Stop {
    key,
    sequencer,
    required_slot
});

/// Why a replica did not store, in a way that retrying can cure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lag {
    /// The replica has applied only through this slot and is catching up.
    Behind {
        /// The slot it has applied.
        applied: Slot,
    },
    /// Both write buffers are occupied.
    Busy,
    /// A reservation for capped writes was refused. The shard pauses
    /// without spending the lag budget or asking for a reseat.
    RecoveryStalled,
}

codec_enum!(Lag {
    0 => Behind { applied },
    1 => Busy,
    2 => RecoveryStalled,
});

/// Why a replica will not store for this member, however often it is asked.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    /// The member is fenced.
    Fenced,
    /// The request names an assignment or incarnation that is not current
    /// at the replica.
    Stale,
    /// The epoch is dirty at the replica.
    Dirty,
    /// The space reserve is reached.
    Full,
    /// The records leave a hole after the stored tail.
    Hole {
        /// The next offset the replica accepts.
        expected: Offset,
    },
    /// A repeated record differs from the stored one.
    Conflict,
    /// The records reach below the trim floor.
    Trimmed {
        /// The floor.
        floor: Offset,
    },
    /// The request is malformed.
    Invalid,
}

codec_enum!(Refusal {
    0 => Fenced,
    1 => Stale,
    2 => Dirty,
    3 => Full,
    4 => Hole { expected },
    5 => Conflict,
    6 => Trimmed { floor },
    7 => Invalid,
});

/// A replica's answer to a [`Store`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreAnswer {
    /// The replica holds a contiguous tail through `tail` in memory.
    Stored {
        /// The contiguous tail.
        tail: Offset,
    },
    /// Retry later.
    Lag(Lag),
    /// Do not retry.
    Refused(Refusal),
}

codec_enum!(StoreAnswer {
    0 => Stored { tail },
    1 => Lag(lag),
    2 => Refused(refusal),
});

/// A request between peers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Request {
    /// Sequencer to replica.
    Store(Store),
    /// Sequencer to replica.
    Commit(Commit),
    /// Coordinator to original member.
    Seal(Seal),
    /// Coordinator to superseded sequencer.
    Stop(Stop),
}

codec_enum!(Request {
    0 => Store(store),
    1 => Commit(commit),
    2 => Seal(seal),
    3 => Stop(stop),
});

/// A reply or report between peers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Reply {
    /// Replica to sequencer, answering a [`Store`]. It counts only for the
    /// member it names and only when `responder` is that member's replica.
    Store {
        /// The member the request named.
        member: Member,
        /// The incarnation that answers.
        responder: Incarnation,
        /// The answer.
        answer: StoreAnswer,
    },
    /// Replica to sequencer, on its own schedule: a completed sync covers
    /// the member's contiguous prefix through `through`.
    Durable {
        /// The member.
        member: Member,
        /// The durable offset.
        through: Offset,
    },
    /// Member to coordinator: the member is behind the slot a [`Seal`]
    /// requires and is catching up.
    SealBehind {
        /// The member the request named.
        member: Member,
        /// The slot the member has applied.
        applied: Slot,
    },
    /// Member to coordinator: the refusal is durable. Sent as soon as the
    /// fence is synced, before the tail is flushed.
    Fenced(FenceReceipt),
    /// Member to coordinator: the tail is flushed and reported.
    Sealed(SealAnswer),
    /// Sequencer to coordinator: the sequencer is behind the slot a
    /// [`Stop`] requires and is catching up.
    StopBehind {
        /// The epoch the request named.
        key: EpochKey,
        /// The sequencer the request named.
        sequencer: Incarnation,
        /// The slot the sequencer has applied.
        applied: Slot,
    },
    /// Sequencer to coordinator: admission is closed, commit is frozen at
    /// `committed` and later storage replies are ignored.
    Stopped {
        /// The epoch.
        key: EpochKey,
        /// Its sequencer.
        sequencer: Incarnation,
        /// The final committed offset.
        committed: Offset,
    },
    /// A later boot of the sequencer's node to coordinator: the process
    /// that ran the sequencer exited. The boot attests it while holding
    /// the lock on the node's original, continuous store. It has no frozen
    /// commit to report.
    Exited {
        /// The epoch.
        key: EpochKey,
        /// Its sequencer.
        sequencer: Incarnation,
        /// The attesting boot.
        attested_by: Incarnation,
    },
}

codec_enum!(Reply {
    0 => Store { member, responder, answer },
    1 => Durable { member, through },
    2 => SealBehind { member, applied },
    3 => Fenced(receipt),
    4 => Sealed(answer),
    5 => StopBehind { key, sequencer, applied },
    6 => Stopped { key, sequencer, committed },
    7 => Exited { key, sequencer, attested_by },
});

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::codec::{Decode, Encode};
    use crate::id::{Epoch, GenerationId, NodeId, ShardId};
    use crate::position::Position;
    use crate::queue::QueueName;
    use crate::record::RecordFields;
    use crate::registry::TailReport;

    fn generation() -> GenerationId {
        GenerationId([0x11; 16])
    }

    fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    fn incarnation(node: u64, slot: u64) -> Incarnation {
        Incarnation {
            generation: generation(),
            node: NodeId(node),
            boot_slot: Slot(slot),
        }
    }

    fn member() -> Member {
        Member {
            key: EpochKey {
                generation: generation(),
                shard: ShardId(17),
                epoch: Epoch::new(7).expect("epoch"),
            },
            sequencer: incarnation(1, 5),
            replica: incarnation(2, 6),
        }
    }

    fn record(at: u64) -> Record {
        Record::new(RecordFields {
            position: Position::new(generation(), Epoch::new(7).expect("epoch"), offset(at))
                .expect("record position"),
            queue: QueueName::new("orders").expect("valid"),
            timestamp_ms: 1_800_000_000_000 + at,
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from(vec![at as u8; 3]),
        })
    }

    fn receipt() -> FenceReceipt {
        FenceReceipt {
            key: member().key,
            member: incarnation(2, 6),
            answered_by: incarnation(2, 40),
            applied: Slot(41),
        }
    }

    #[test]
    fn requests_round_trip_under_their_tags() {
        let requests = [
            Request::Store(Store {
                member: member(),
                required_slot: Slot(9),
                committed: offset(41),
                records: vec![record(42), record(43)],
            }),
            Request::Commit(Commit {
                member: member(),
                committed: offset(43),
            }),
            Request::Seal(Seal {
                member: member(),
                required_slot: Slot(41),
            }),
            Request::Stop(Stop {
                key: member().key,
                sequencer: incarnation(1, 5),
                required_slot: Slot(41),
            }),
        ];
        for (tag, request) in requests.into_iter().enumerate() {
            let encoded = request.to_bytes();
            assert_eq!(usize::from(encoded[0]), tag);
            assert_eq!(Request::from_slice(&encoded), Ok(request));
        }
    }

    #[test]
    fn replies_round_trip_under_their_tags() {
        let answers = [
            StoreAnswer::Stored { tail: offset(43) },
            StoreAnswer::Lag(Lag::Behind { applied: Slot(8) }),
            StoreAnswer::Lag(Lag::Busy),
            StoreAnswer::Lag(Lag::RecoveryStalled),
            StoreAnswer::Refused(Refusal::Fenced),
            StoreAnswer::Refused(Refusal::Stale),
            StoreAnswer::Refused(Refusal::Dirty),
            StoreAnswer::Refused(Refusal::Full),
            StoreAnswer::Refused(Refusal::Hole {
                expected: offset(40),
            }),
            StoreAnswer::Refused(Refusal::Conflict),
            StoreAnswer::Refused(Refusal::Trimmed { floor: offset(10) }),
            StoreAnswer::Refused(Refusal::Invalid),
        ];
        let mut replies: Vec<Reply> = answers
            .into_iter()
            .map(|answer| Reply::Store {
                member: member(),
                responder: incarnation(2, 6),
                answer,
            })
            .collect();
        replies.extend([
            Reply::Durable {
                member: member(),
                through: offset(40),
            },
            Reply::SealBehind {
                member: member(),
                applied: Slot(30),
            },
            Reply::Fenced(receipt()),
            Reply::Sealed(SealAnswer {
                fence: receipt(),
                tail: Some(TailReport {
                    clean: false,
                    floor: Offset::ZERO,
                    tail: offset(40),
                    beyond: Vec::new(),
                    unavailable: Vec::new(),
                    committed: offset(38),
                    retained_bytes: 2_048,
                }),
            }),
            Reply::StopBehind {
                key: member().key,
                sequencer: incarnation(1, 5),
                applied: Slot(30),
            },
            Reply::Stopped {
                key: member().key,
                sequencer: incarnation(1, 5),
                committed: offset(43),
            },
            Reply::Exited {
                key: member().key,
                sequencer: incarnation(1, 5),
                attested_by: incarnation(1, 40),
            },
        ]);
        for reply in replies {
            assert_eq!(Reply::from_slice(&reply.to_bytes()), Ok(reply));
        }
    }

    #[test]
    fn a_store_request_has_a_fixed_layout() {
        let store = Store {
            member: member(),
            required_slot: Slot(9),
            committed: offset(41),
            records: vec![record(42)],
        };
        let mut expected = Vec::new();
        // Member: epoch key, sequencer, replica.
        expected.extend_from_slice(&[0x11; 16]);
        expected.extend_from_slice(&17_u32.to_le_bytes());
        expected.extend_from_slice(&7_u32.to_le_bytes());
        for (node, slot) in [(1_u64, 5_u64), (2, 6)] {
            expected.extend_from_slice(&[0x11; 16]);
            expected.extend_from_slice(&node.to_le_bytes());
            expected.extend_from_slice(&slot.to_le_bytes());
        }
        expected.extend_from_slice(&9_u64.to_le_bytes());
        expected.extend_from_slice(&41_u64.to_le_bytes());
        expected.extend_from_slice(&1_u32.to_le_bytes());
        expected.extend_from_slice(&record(42).to_bytes());
        assert_eq!(store.to_bytes(), expected);
    }

    #[test]
    fn a_damaged_record_fails_the_whole_request() {
        let mut encoded = Request::Store(Store {
            member: member(),
            required_slot: Slot(9),
            committed: offset(41),
            records: vec![record(42)],
        })
        .to_bytes();
        let payload_byte = encoded.len() - 5;
        encoded[payload_byte] ^= 1;
        assert!(Request::from_slice(&encoded).is_err());
    }
}
