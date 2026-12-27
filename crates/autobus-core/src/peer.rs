//! What crosses a link between two nodes.
//!
//! A link is one authenticated WebSocket connection of one class, from the
//! node that dialed it to the node that accepted it. A node sends its
//! requests and its own reports on links it dialed, and an answer returns
//! on the link its request arrived on. Nothing is replayed after a link
//! drops: whoever waits for an answer asks again.
//!
//! This module names the two ends and the messages. How a link is made,
//! framed, bounded and kept alive belongs to the transport.

use crate::id::{EpochKey, GenerationId, Incarnation, NodeId, Slot};
use crate::ingress::{Publish, PublishAck, PublishError};
use crate::registry::CommitReport;
use crate::wire::{RegistryMessage, Reply, Request};
use crate::{codec_enum, codec_struct};

/// The largest WebSocket message a link carries, in bytes.
pub const FRAME_BYTES: usize = 1 << 20;

/// Room kept in every frame for the transport's own header.
pub const ENVELOPE_RESERVE: usize = 1024;

/// The largest encoded [`PeerMessage`] that travels in one frame. A control
/// link carries nothing larger, so that no message of consensus, liveness
/// or recovery coordination ever waits for the rest of itself.
pub const MAX_UNCHUNKED: usize = FRAME_BYTES - ENVELOPE_RESERVE;

/// The largest frame of the consensus protocol: what is left of
/// [`MAX_UNCHUNKED`] once the frame is wrapped as a [`PeerMessage`], which
/// costs two tags and a length. Consensus is configured with this limit,
/// so every frame it produces crosses a control link whole.
pub const MAX_CONSENSUS_FRAME: usize = MAX_UNCHUNKED - 6;

/// The largest encoded [`PeerMessage`] on a data or bulk link. The
/// transport splits it into frames and bounds what it reassembles. It
/// holds one record of the largest client message with its framing.
pub const MAX_CHUNKED: usize = 4 << 20;

/// What a [`Store`](crate::wire::Store) request costs on a link beside its
/// records: the two tags that wrap it, the member, the slot, the commit
/// and the record count. A sequencer adds the encoded size of each record
/// to this and keeps the sum within [`MAX_CHUNKED`].
pub const STORE_ENVELOPE: usize = 110;

/// What a page of records costs on a link beside its records: the tags
/// that wrap it as the answer to a call, the call with its decision, the
/// scan mark and the record count.
pub const PAGE_ENVELOPE: usize = 126;

/// The largest encoded record a cluster can hold. One such record still
/// crosses a link in one message, alone in a store or alone in a page,
/// so a holder can always hand on what it was given.
pub const MAX_RECORD_BYTES: usize = MAX_CHUNKED - PAGE_ENVELOPE;

/// The class of a link. Each class has its own connection and its own
/// send queue, so that one kind of traffic cannot hold up another.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum LinkClass {
    /// Consensus, relayed proposals, heartbeats and probes, fences, seals,
    /// stops and verification.
    Control,
    /// Forwarded publishes, stores and their answers, commit and
    /// durability reports.
    Data,
    /// Pages of stored records and message IDs, and registry snapshots.
    Bulk,
}

codec_enum!(LinkClass {
    0 => Control,
    1 => Data,
    2 => Bulk,
});

impl LinkClass {
    /// The largest encoded message a link of this class carries.
    pub const fn max_message(self) -> usize {
        match self {
            Self::Control => MAX_UNCHUNKED,
            Self::Data | Self::Bulk => MAX_CHUNKED,
        }
    }
}

/// The authenticated other end of a link: a node, and the boot it showed
/// in the handshake. Both stay fixed for the life of the link.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PeerId {
    /// The node.
    pub node: NodeId,
    /// The slot of its boot, or `None` for a process whose boot the
    /// registry has not applied yet. Such a process takes part in
    /// consensus and catches up; it is no incarnation and speaks for no
    /// assignment.
    pub boot: Option<Slot>,
}

codec_struct!(PeerId { node, boot });

impl PeerId {
    /// The incarnation at the other end, within `generation`.
    pub fn incarnation(self, generation: GenerationId) -> Option<Incarnation> {
        self.boot.map(|boot_slot| Incarnation {
            generation,
            node: self.node,
            boot_slot,
        })
    }
}

/// Names the link a message arrived on, so that its answer returns the
/// same way and nowhere else. An answer for a link that is gone is
/// dropped.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Origin {
    /// The other end.
    pub peer: PeerId,
    /// The class of the link.
    pub class: LinkClass,
    /// Whether the local node dialed the link.
    pub dialed: bool,
    /// The transport's name for the connection, unique within the
    /// process.
    pub link: u64,
}

/// A publish handed from the node that admitted the client to the node
/// that sequences the shard.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Forward {
    /// Names the publish among those of one link.
    pub id: u64,
    /// The publish, as the edge validated it. The sequencer checks it
    /// again.
    pub publish: Publish,
    /// How long the publish may still wait for admission, in
    /// milliseconds on the receiver's clock.
    pub budget_ms: u64,
}

codec_struct!(Forward {
    id,
    publish,
    budget_ms
});

/// The outcome of a [`Forward`]. A sender that loses the link before it
/// arrives reports [`PublishError::UnknownOutcome`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Forwarded {
    /// The publish.
    pub id: u64,
    /// Its outcome.
    pub result: Result<PublishAck, PublishError>,
}

codec_struct!(Forwarded { id, result });

/// A node that serves a read of an epoch it has no part in asks its
/// sequencer how far it is committed. The members hear that with every
/// store; nobody else does. It travels on the data link.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AskCommit {
    /// Names the question among those of one node.
    pub id: u64,
    /// The epoch.
    pub key: EpochKey,
}

codec_struct!(AskCommit { id, key });

/// The answer to an [`AskCommit`], on the link the question came on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Commits {
    /// The question.
    pub id: u64,
    /// The commit, where nothing committed yet is a commit too. `None`
    /// from a node that does not sequence the epoch, or not any more. It
    /// counts only from the sequencer it names.
    pub report: Option<CommitReport>,
}

codec_struct!(Commits { id, report });

/// One message between two nodes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerMessage {
    /// A request of the shard protocol.
    Request(Request),
    /// An answer or a report of the shard protocol.
    Reply(Reply),
    /// A message between registry handles.
    Registry(RegistryMessage),
    /// A publish on its way to its sequencer.
    Forward(Forward),
    /// The outcome of a forwarded publish.
    Forwarded(Forwarded),
    /// Asks the sequencer of an open epoch how far it has committed.
    AskCommit(AskCommit),
    /// What the node that was asked knows of it.
    Commits(Commits),
}

codec_enum!(PeerMessage {
    0 => Request(request),
    1 => Reply(reply),
    2 => Registry(message),
    3 => Forward(forward),
    4 => Forwarded(forwarded),
    5 => AskCommit(ask),
    6 => Commits(commits),
});

impl PeerMessage {
    /// Whether a process without a boot may send this. Until its boot is
    /// applied a process follows the registry, takes part in consensus,
    /// reads snapshots and hands a voter its own boot, and nothing else.
    /// It is no incarnation, so it reports no health; and what a proposal
    /// it relays may hold is for the voter that takes it to check.
    pub fn allowed_before_boot(&self) -> bool {
        matches!(
            self,
            Self::Registry(
                RegistryMessage::Consensus(_)
                    | RegistryMessage::Relay { .. }
                    | RegistryMessage::Relayed { .. }
                    | RegistryMessage::SnapshotRead { .. }
                    | RegistryMessage::SnapshotPart { .. }
                    | RegistryMessage::SnapshotGone { .. }
                    | RegistryMessage::Rebound { .. }
            )
        )
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::codec::Encode;
    use crate::codec::fixed::{assert_bytes, assert_complete};
    use crate::id::{Epoch, Member, Offset, ReplicaId, ShardId};
    use crate::ingress::InvalidPublish;
    use crate::position::Position;
    use crate::queue::QueueName;
    use crate::wire::Commit;

    fn generation() -> GenerationId {
        GenerationId([0x11; 16])
    }

    fn incarnation(node: u64, slot: u64) -> Incarnation {
        Incarnation {
            generation: generation(),
            node: NodeId(node),
            boot_slot: Slot(slot),
        }
    }

    fn forward() -> Forward {
        Forward {
            id: 7,
            publish: Publish {
                queue: QueueName::new("orders").expect("a queue name"),
                msg_id: Some(Bytes::from_static(b"m-1")),
                headers: Bytes::from_static(b"K: v\r\n"),
                payload: Bytes::from_static(b"payload"),
                expected_generation: Some(generation()),
                min_dedup_ms: None,
            },
            budget_ms: 250,
        }
    }

    #[test]
    fn messages_have_fixed_bytes() {
        let key = EpochKey {
            generation: generation(),
            shard: ShardId(3),
            epoch: Epoch::new(2).expect("an epoch"),
        };
        let position = Position::new(generation(), key.epoch, Offset::new(9).expect("an offset"))
            .expect("a record position");
        let messages = [
            PeerMessage::Request(Request::Commit(Commit {
                member: Member {
                    key,
                    sequencer: incarnation(1, 5),
                    replica: incarnation(2, 6),
                },
                committed: Offset::new(9).expect("an offset"),
            })),
            PeerMessage::Reply(Reply::Durable {
                member: Member {
                    key,
                    sequencer: incarnation(1, 5),
                    replica: incarnation(2, 6),
                },
                through: Offset::new(9).expect("an offset"),
            }),
            PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 4 }),
            PeerMessage::Forward(forward()),
            PeerMessage::Forwarded(Forwarded {
                id: 7,
                result: Ok(PublishAck {
                    shard: ShardId(3),
                    position,
                    duplicate: true,
                }),
            }),
            PeerMessage::AskCommit(AskCommit { id: 8, key }),
            PeerMessage::Commits(Commits {
                id: 8,
                report: Some(CommitReport {
                    key,
                    sequencer: incarnation(1, 5),
                    committed: Offset::ZERO,
                }),
            }),
        ];
        assert_complete(&messages);
        assert_bytes(&messages, 0xdac6_c495_7b11_191e);
    }

    #[test]
    fn every_publish_outcome_has_fixed_bytes() {
        let reasons = [
            InvalidPublish::Subject,
            InvalidPublish::TooLarge,
            InvalidPublish::Headers,
            InvalidPublish::MsgId,
            InvalidPublish::UnsupportedCondition,
        ];
        assert_complete(&reasons);
        let mut errors = Vec::from(reasons.map(PublishError::Invalid));
        errors.extend([
            PublishError::GenerationChanged {
                active: generation(),
            },
            PublishError::DedupWindowTooShort { effective_ms: 5 },
            PublishError::ShardUnavailable,
            PublishError::RecoveryInProgress,
            PublishError::IdNotReady,
            PublishError::WriteCapReached,
            PublishError::CapacityExhausted,
            PublishError::UnknownOutcome,
        ]);
        assert_complete(&errors);
        let outcomes = errors.into_iter().map(|error| Forwarded {
            id: 1,
            result: Err(error),
        });
        assert_bytes(&Vec::from_iter(outcomes), 0x8dec_a221_7d95_609f);
    }

    #[test]
    fn what_names_a_link_has_fixed_bytes() {
        let classes = [LinkClass::Control, LinkClass::Data, LinkClass::Bulk];
        assert_complete(&classes);
        assert_bytes(&classes, 0xe5c7_bb45_33bc_65dd);
        let peers = [None, Some(Slot(5))].map(|boot| PeerId {
            node: NodeId(1),
            boot,
        });
        assert_bytes(&peers, 0xc293_652b_ac04_a088);
    }

    #[test]
    fn only_registry_traffic_precedes_a_boot() {
        let gone = RegistryMessage::SnapshotGone { read: 4 };
        assert!(PeerMessage::Registry(gone).allowed_before_boot());
        let rebound = RegistryMessage::Rebound {
            replica: ReplicaId(7),
        };
        assert!(PeerMessage::Registry(rebound).allowed_before_boot());
        let frame = RegistryMessage::Consensus(Bytes::from_static(b"opaque"));
        assert!(PeerMessage::Registry(frame).allowed_before_boot());
        // Health is the word of an incarnation, which such a process is
        // not.
        let health = crate::wire::Health {
            from: incarnation(2, 6),
            round: 1,
            applied: Slot(9),
            digests: Vec::new(),
        };
        assert!(!PeerMessage::Registry(RegistryMessage::Heartbeat(health)).allowed_before_boot());
        assert!(!PeerMessage::Forward(forward()).allowed_before_boot());
        let peer = PeerId {
            node: NodeId(2),
            boot: None,
        };
        assert_eq!(peer.incarnation(generation()), None);
        let booted = PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        };
        assert_eq!(booted.incarnation(generation()), Some(incarnation(2, 6)));
    }

    #[test]
    fn the_largest_consensus_frame_fills_a_control_message_exactly() {
        let wrapped = |len: usize| {
            PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from(vec![0; len])))
                .to_bytes()
                .len()
        };
        assert_eq!(wrapped(MAX_CONSENSUS_FRAME), MAX_UNCHUNKED);
        assert!(wrapped(MAX_CONSENSUS_FRAME + 1) > LinkClass::Control.max_message());
    }

    #[test]
    fn a_store_costs_its_envelope_and_its_records() {
        let key = EpochKey {
            generation: generation(),
            shard: ShardId(3),
            epoch: Epoch::new(2).expect("an epoch"),
        };
        let store = |records| {
            PeerMessage::Request(Request::Store(crate::wire::Store {
                member: Member {
                    key,
                    sequencer: incarnation(1, 5),
                    replica: incarnation(2, 6),
                },
                required_slot: Slot(8),
                committed: Offset::ZERO,
                records,
            }))
        };
        assert_eq!(store(Vec::new()).to_bytes().len(), STORE_ENVELOPE);
        let record = crate::record::Record::new(crate::record::RecordFields {
            position: Position::new(generation(), key.epoch, Offset::new(1).expect("an offset"))
                .expect("a record position"),
            queue: QueueName::new("orders").expect("a queue name"),
            timestamp_ms: 1,
            msg_id: Some(Bytes::from_static(b"m-1")),
            headers: Bytes::from_static(b"K: v\r\n"),
            payload: Bytes::from_static(b"payload"),
        });
        let len = record.encoded_len();
        assert_eq!(
            store(vec![record.clone(), record]).to_bytes().len(),
            STORE_ENVELOPE + 2 * len
        );
    }

    #[test]
    fn a_page_costs_its_envelope_and_the_largest_record_fits_either_way() {
        use crate::range::OffsetRange;
        use crate::store::{ReadItems, ReadPage};
        use crate::wire::{DecisionRef, RangeCall, RangeDone, RangeReply, Reply};

        let key = EpochKey {
            generation: generation(),
            shard: ShardId(3),
            epoch: Epoch::new(2).expect("an epoch"),
        };
        let offset = |at| Offset::new(at).expect("an offset");
        let page = PeerMessage::Reply(Reply::Range(Box::new(RangeReply {
            call: RangeCall {
                id: 1 << 63,
                to: incarnation(2, 6),
                key,
                required_slot: Slot(44),
                decision: Some(DecisionRef {
                    decided_at: Slot(44),
                    version: 1,
                }),
                range: OffsetRange::new(offset(1), offset(9)).expect("a range"),
                timeout_ms: 1_000,
            },
            result: Ok(RangeDone::Page(ReadPage {
                items: ReadItems::Records(Vec::new()),
                scanned_through: offset(9),
            })),
        })));
        assert_eq!(page.to_bytes().len(), PAGE_ENVELOPE);
        // A store's envelope is the smaller of the two, so what fits a
        // page fits a store.
        const { assert!(STORE_ENVELOPE <= PAGE_ENVELOPE) };
        assert_eq!(MAX_RECORD_BYTES + PAGE_ENVELOPE, MAX_CHUNKED);
        // The largest client message a cluster can be created with makes
        // a record of exactly that size, with the longest queue name and
        // message ID.
        let largest = crate::registry::MAX_PAYLOAD as usize;
        assert_eq!(
            crate::record::Record::max_encoded_len(largest),
            MAX_RECORD_BYTES
        );
    }

    #[test]
    fn a_control_message_fits_one_frame() {
        assert_eq!(MAX_UNCHUNKED, 1_047_552);
        assert_eq!(LinkClass::Control.max_message(), MAX_UNCHUNKED);
        assert!(LinkClass::Data.max_message() > FRAME_BYTES);
        assert_eq!(LinkClass::Bulk.max_message(), LinkClass::Data.max_message());
    }
}
