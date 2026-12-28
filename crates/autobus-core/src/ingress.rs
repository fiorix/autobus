//! What the client edge asks of its node: publishes, read batches and the
//! taxonomy of their failures.
//!
//! The edge owns the client protocol: framing, authentication, reply
//! subjects and the wire form of each result. The node owns the outcome.
//! These types are the whole of what passes between them.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;

use crate::id::{
    ClientKey, ClusterId, Epoch, EpochKey, GenerationId, NodeId, Permissions, ShardId,
};
use crate::metrics::Page;
use crate::position::{Cursor, Position, stream_name};
use crate::queue::QueueName;
use crate::range::OffsetRange;
use crate::record::Record;
use crate::registry::{Command, Outcome, RegistryView};
use crate::{codec_enum, codec_struct};

/// The longest message ID a publish may carry, in bytes.
pub const MAX_MSG_ID_BYTES: usize = 255;

/// One publish, validated by the edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Publish {
    /// The queue.
    pub queue: QueueName,
    /// The message ID, the deduplication key within the queue.
    pub msg_id: Option<Bytes>,
    /// The header lines to store, each `Name: value\r\n`. Request-only
    /// headers are consumed by the edge and not stored.
    pub headers: Bytes,
    /// The payload.
    pub payload: Bytes,
    /// The generation the publisher requires to be active.
    pub expected_generation: Option<GenerationId>,
    /// The shortest deduplication window the publisher accepts.
    pub min_dedup_ms: Option<u64>,
}

codec_struct!(Publish {
    queue,
    msg_id,
    headers,
    payload,
    expected_generation,
    min_dedup_ms
});

/// A successful publish: where the record sits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishAck {
    /// The shard of the queue.
    pub shard: ShardId,
    /// The position of the record.
    pub position: Position,
    /// Whether the message ID matched an earlier append, in which case the
    /// position is that of the original.
    pub duplicate: bool,
}

codec_struct!(PublishAck {
    shard,
    position,
    duplicate
});

impl PublishAck {
    /// The stream name that scopes [`seq`](Self::seq).
    pub fn stream(&self) -> String {
        stream_name(self.shard, self.position.generation())
    }

    /// The numeric sequence within the stream.
    pub fn seq(&self) -> u64 {
        self.position.seq()
    }

    /// The exact cursor of the record.
    pub fn cursor(&self) -> Cursor {
        self.position.cursor()
    }
}

/// Why a publish is refused as sent. Retrying it unchanged cannot succeed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvalidPublish {
    /// The subject is not a queue name.
    Subject,
    /// Headers and payload together exceed the cluster limit.
    TooLarge,
    /// The header block is malformed or holds a reserved header.
    Headers,
    /// The message ID is empty or too long.
    MsgId,
    /// The publish carries a condition this cluster does not support.
    UnsupportedCondition,
}

codec_enum!(InvalidPublish {
    0 => Subject,
    1 => TooLarge,
    2 => Headers,
    3 => MsgId,
    4 => UnsupportedCondition,
});

/// Why a publish did not produce an acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishError {
    /// The request is invalid. Nothing was appended.
    Invalid(InvalidPublish),
    /// The active generation is not the one the publisher required.
    /// Nothing was appended.
    GenerationChanged {
        /// The active generation.
        active: GenerationId,
    },
    /// The effective deduplication window is shorter than the publisher
    /// required. Nothing was appended.
    DedupWindowTooShort {
        /// The effective window.
        effective_ms: u64,
    },
    /// The shard has no writable assignment, or its sequencer cannot be
    /// reached. Nothing was appended.
    ShardUnavailable,
    /// The shard is recovering: an earlier epoch has no fixed end yet.
    /// Nothing was appended.
    RecoveryInProgress,
    /// The shard accepts publishes, but not yet those that carry a message
    /// ID: earlier epochs are still being recovered, or the wait after a
    /// loss has not run out. Nothing was appended.
    IdNotReady,
    /// The shard used up the writes it may accept while an earlier epoch
    /// is unrecovered. Nothing was appended.
    WriteCapReached,
    /// A window, table or budget of the node is exhausted. Nothing was
    /// appended.
    CapacityExhausted,
    /// The publish was dispatched and its result never arrived. It may
    /// have been appended. Only a retry with the same message ID and
    /// conditions, inside the deduplication window, is safe.
    UnknownOutcome,
}

codec_enum!(PublishError {
    0 => Invalid(reason),
    1 => GenerationChanged { active },
    2 => DedupWindowTooShort { effective_ms },
    3 => ShardUnavailable,
    4 => RecoveryInProgress,
    5 => IdNotReady,
    6 => WriteCapReached,
    7 => CapacityExhausted,
    8 => UnknownOutcome,
});

impl PublishError {
    /// Whether nothing was appended and the same publish may succeed if
    /// sent again. An unknown outcome is not retryable in this sense.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::ShardUnavailable
                | Self::RecoveryInProgress
                | Self::IdNotReady
                | Self::WriteCapReached
                | Self::CapacityExhausted
        )
    }

    /// Whether the publish may have been appended.
    pub fn is_ambiguous(&self) -> bool {
        matches!(self, Self::UnknownOutcome)
    }

    /// A stable token naming the failure, for the reason field of an
    /// error reply.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Invalid(InvalidPublish::Subject) => "invalid_subject",
            Self::Invalid(InvalidPublish::TooLarge) => "too_large",
            Self::Invalid(InvalidPublish::Headers) => "invalid_headers",
            Self::Invalid(InvalidPublish::MsgId) => "invalid_msg_id",
            Self::Invalid(InvalidPublish::UnsupportedCondition) => "unsupported_condition",
            Self::GenerationChanged { .. } => "generation_changed",
            Self::DedupWindowTooShort { .. } => "dedup_window_too_short",
            Self::ShardUnavailable => "shard_unavailable",
            Self::RecoveryInProgress => "recovery_in_progress",
            Self::IdNotReady => "id_not_ready",
            Self::WriteCapReached => "write_cap_reached",
            Self::CapacityExhausted => "capacity_exhausted",
            Self::UnknownOutcome => "unknown_outcome",
        }
    }
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(InvalidPublish::Subject) => f.write_str("subject is not a queue name"),
            Self::Invalid(InvalidPublish::TooLarge) => f.write_str("message too large"),
            Self::Invalid(InvalidPublish::Headers) => f.write_str("invalid headers"),
            Self::Invalid(InvalidPublish::MsgId) => f.write_str("invalid message ID"),
            Self::Invalid(InvalidPublish::UnsupportedCondition) => {
                f.write_str("unsupported publish condition")
            }
            Self::GenerationChanged { active } => {
                write!(f, "generation changed, active is {active}")
            }
            Self::DedupWindowTooShort { effective_ms } => {
                write!(f, "deduplication window is {effective_ms} ms")
            }
            Self::ShardUnavailable => f.write_str("shard unavailable"),
            Self::RecoveryInProgress => f.write_str("recovery in progress"),
            Self::IdNotReady => f.write_str("message IDs not ready"),
            Self::WriteCapReached => f.write_str("unrecovered write cap reached"),
            Self::CapacityExhausted => f.write_str("capacity exhausted"),
            Self::UnknownOutcome => f.write_str("publish outcome unknown"),
        }
    }
}

impl std::error::Error for PublishError {}

/// What a publisher may learn before it publishes with conditions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishInfo {
    /// The active generation.
    pub generation: GenerationId,
    /// The shard of the queue.
    pub shard: ShardId,
    /// The current epoch of that shard, or `None` when it has no writable
    /// assignment.
    pub epoch: Option<Epoch>,
    /// The deduplication window of that epoch.
    pub dedup_window_ms: u64,
    /// Whether the shard accepts publishes now.
    pub ready: bool,
    /// Whether it accepts publishes that carry a message ID now.
    pub id_ready: bool,
    /// Largest client message, headers and payload together.
    pub max_payload: u32,
    /// How long a publish may wait for admission before it is refused.
    pub admission_budget_ms: u64,
}

/// Where a read starts. At most one selector applies to a request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadStart {
    /// The oldest retained record.
    Oldest,
    /// Strictly after a cursor.
    After(Cursor),
    /// The first released record stamped at or after this time, in
    /// milliseconds since the Unix epoch.
    Time(u64),
    /// The released tip: nothing already there is returned.
    Tail,
}

/// One read request, validated by the edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadRequest {
    /// The queue.
    pub queue: QueueName,
    /// Where to start.
    pub start: ReadStart,
    /// Return at most this many records and gaps.
    pub max_items: u32,
    /// Return at most this many bytes of records, each counted by its
    /// canonical encoding ([`Record::encoded_len`]). Gaps count nothing.
    ///
    /// This is not the bound a client asked for. That one covers what goes
    /// on the wire, delivery headers and gaps included, and only the edge
    /// can measure it. The edge passes its client's limit here, which the
    /// wire size never falls below, and cuts the tail of a batch that
    /// would still exceed it, moving the watermark back to the last item
    /// it keeps.
    pub max_bytes: u64,
    /// Wait this long for a record or gap before returning an empty batch.
    /// Zero returns at once.
    pub wait_ms: u64,
}

/// Why a stretch of a queue is not delivered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GapKind {
    /// Acknowledged data may be missing.
    Loss,
    /// The data aged out of retention.
    Trimmed,
}

/// What caused a gap, where the cause is known.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GapReason {
    /// The boundary an offline cluster recovery leaves between two
    /// generations. It is reported even when no record is known lost.
    ClusterRecovery,
}

/// A stretch of a queue reported instead of delivered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Gap {
    /// Why.
    pub kind: GapKind,
    /// The cursor that resumes after the gap.
    pub next_after: Cursor,
    /// The cause, where known.
    pub reason: Option<GapReason>,
}

/// One message of a read batch, in position order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadItem {
    /// A record.
    Record(Record),
    /// A gap.
    Gap(Gap),
}

/// One verified read batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadBatch {
    /// Records and gaps in position order. Their number is the count the
    /// end of batch declares.
    pub items: Vec<ReadItem>,
    /// The watermark: the cursor to continue from. It never passes an
    /// undelivered matching record, an unreported gap or an unresolved
    /// boundary, and equals the input cursor when no progress was
    /// possible. A read of an empty queue without a cursor reports the
    /// entry of the active generation.
    pub next_after: Cursor,
}

/// What a queue has, as far as it is released.
///
/// It is counted by the index and no record is read for it, so damage that
/// a read would find does not show. Records that are lost or trimmed do not
/// count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueueInfo {
    /// Its first record, or `None` if it has none.
    pub first: Option<Position>,
    /// Its last record.
    pub last: Option<Position>,
    /// How many records there are: after the cursor if there was one, and
    /// all of them otherwise.
    pub records: u64,
    /// How many offsets of its shard are not counted, because nobody who has
    /// them answers now, or because an epoch has ended and is not recovered
    /// yet. They can belong to any queue, and where nobody knows how many
    /// there are it counts one. Unless this is zero, there can be more
    /// records than it says, before the first one and after the last one
    /// too. If it is zero, everything counts that was acknowledged by then
    /// and is neither trimmed nor declared lost.
    pub uncounted: u64,
}

/// One queue of a [`QueuePage`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueueEntry {
    /// The queue.
    pub queue: QueueName,
    /// Its first record.
    pub first: Position,
    /// Its last record.
    pub last: Position,
    /// How many records it has.
    pub records: u64,
}

/// The queues that have records, in the order of their names, and as many
/// as one page takes. What it says of each is what [`QueueInfo`] says.
///
/// The pages of one list are taken one after the other and not all at one
/// time. A queue that comes or goes meanwhile can be on none of them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueuePage {
    /// The queues.
    pub queues: Vec<QueueEntry>,
    /// The name after which the next page begins, or `None` if this is the
    /// last one. A page can have fewer queues than were asked for, or none,
    /// and still not be the last.
    pub next_after: Option<QueueName>,
    /// How many offsets are not counted, over all shards, for the reasons
    /// that [`QueueInfo::uncounted`] gives. Unless this is zero, queues can
    /// be missing and others can have more records than it says.
    pub uncounted: u64,
}

/// Why a read produced no batch. None of these advances the cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadError {
    /// The request holds more than one selector or a limit out of range.
    InvalidRequest,
    /// The cursor is malformed, names an epoch above the high-water mark of
    /// its generation, or an offset above a known non-lossy end.
    InvalidCursor,
    /// The cursor names a generation this cluster has no record of, even
    /// after a fresh registry read. The history is discontinuous; the
    /// cursor is not reinterpreted.
    HistoryUnavailable,
    /// The node cannot serve the read now: registry freshness could not be
    /// established, every copy of a range is unreachable, or read capacity
    /// is exhausted. Retry.
    Unavailable,
    /// The same, where it is known which record is missed: no node gave it.
    /// Those that have it are down or slow, or theirs is damaged. Whoever
    /// looks for the reason needs the shard, which no queue shows. Retry.
    OutOfReach {
        /// The shard of the queue.
        shard: ShardId,
        /// The first record that nobody gave, of whatever queue.
        from: Position,
    },
    /// The next record alone exceeds the byte limit of the request.
    TooLarge {
        /// The limit that would fit it. A backend counts the record's
        /// canonical encoding. The edge adds what delivery puts around
        /// the record before a client sees the number, so that asking
        /// again with it succeeds.
        required: u64,
    },
}

impl ReadError {
    /// Whether the same read can be sent again and may succeed.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable | Self::OutOfReach { .. })
    }

    /// A stable token naming the failure, for the reason field of an
    /// error reply.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::InvalidCursor => "invalid_cursor",
            Self::HistoryUnavailable => "history_unavailable",
            Self::Unavailable | Self::OutOfReach { .. } => "unavailable",
            Self::TooLarge { .. } => "too_large",
        }
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest => f.write_str("invalid read request"),
            Self::InvalidCursor => f.write_str("invalid cursor"),
            Self::HistoryUnavailable => f.write_str("history unavailable"),
            Self::Unavailable => f.write_str("read unavailable"),
            Self::OutOfReach { shard, from } => {
                write!(f, "read unavailable: no node gave {from} of shard {shard}")
            }
            Self::TooLarge { required } => {
                write!(f, "next record needs a limit of {required} bytes")
            }
        }
    }
}

impl std::error::Error for ReadError {}

/// What a node tells every client when it connects.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerInfo {
    /// A stable identifier of this node.
    pub server_id: String,
    /// A human-readable name of this node.
    pub server_name: String,
    /// The version of the binary.
    pub version: String,
    /// The logical cluster.
    pub cluster_id: ClusterId,
    /// Largest client message, headers and payload together.
    pub max_payload: u32,
    /// Client addresses of the cluster as `host:port`.
    pub connect_urls: Vec<String>,
}

/// The node cannot answer now: it has no fresh view of the registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NotReady;

impl fmt::Display for NotReady {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("node is not ready")
    }
}

impl std::error::Error for NotReady {}

/// The node as the client edge sees it.
///
/// The edge authenticates a connection, validates each request and frames
/// each result. Everything that needs the registry, a sequencer or stored
/// data goes through this trait, which a stub can implement for tests.
/// Dropping a returned future abandons the wait, never an accepted append.
pub trait Backend: Send + Sync + 'static {
    /// The fields of the greeting sent to a new connection.
    fn server_info(&self) -> ServerInfo;

    /// Whether the node admits clients now. When false the edge refuses
    /// new connections and commands.
    fn is_ready(&self) -> bool;

    /// What `key` may do. A key that is unknown or revoked may do nothing.
    /// The node may first catch up with the registry, so that a key added
    /// a moment ago is not turned away by a lagging node.
    fn authorize(
        &self,
        key: ClientKey,
    ) -> impl Future<Output = Result<Permissions, NotReady>> + Send;

    /// Appends one record and waits for its outcome.
    fn publish(
        &self,
        publish: Publish,
    ) -> impl Future<Output = Result<PublishAck, PublishError>> + Send;

    /// What a publisher to `queue` may learn before publishing with
    /// conditions.
    fn publish_info(
        &self,
        queue: QueueName,
    ) -> impl Future<Output = Result<PublishInfo, PublishError>> + Send;

    /// Reads one batch. With a wait it returns when a matching record or a
    /// gap is available or the wait runs out; traffic on other queues of
    /// the shard never ends it early.
    fn read(
        &self,
        request: ReadRequest,
    ) -> impl Future<Output = Result<ReadBatch, ReadError>> + Send;

    /// What `queue` has. With a cursor the count is of the records after
    /// it, and the cursor is checked as for a read.
    ///
    /// The answer has what a read at this node would find at that moment.
    fn queue_info(
        &self,
        queue: QueueName,
        after: Option<Cursor>,
    ) -> impl Future<Output = Result<QueueInfo, ReadError>> + Send {
        let _ = (queue, after);
        async { Err(ReadError::Unavailable) }
    }

    /// One page of all queues that have records, with the names after
    /// `after` and at most `max_items` of them.
    ///
    /// Every page needs every shard, so a node counts for few callers at a
    /// time. Beyond that it is [`ReadError::Unavailable`].
    fn queues(
        &self,
        after: Option<QueueName>,
        max_items: u32,
    ) -> impl Future<Output = Result<QueuePage, ReadError>> + Send {
        let _ = (after, max_items);
        async { Err(ReadError::Unavailable) }
    }

    /// The applied registry state, for the questions an operator asks.
    /// The node first proves that it has applied everything decided
    /// before the call, so an answer never predates a command the same
    /// client saw succeed. A backend without a registry is not ready.
    fn registry(&self) -> impl Future<Output = Result<Arc<RegistryView>, NotReady>> + Send {
        async { Err(NotReady) }
    }

    /// Proposes one command an admin issues and waits for what the
    /// registry made of it. `caller` is the key the client authenticated
    /// with. The node refuses a command that names no author or another
    /// one ([`Command::admin_key`]); the registry checks the key's
    /// permission again when it applies the command.
    fn admin(
        &self,
        caller: ClientKey,
        command: Command,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send {
        let _ = (caller, command);
        async { Err(AdminError::NotReady) }
    }

    /// Says what the registry would make of a command now, and proposes
    /// nothing. It is checked as [`admin`](Self::admin) checks it, against a
    /// state with everything in it that was decided before the call. What
    /// others change afterwards can make the command end in another way.
    fn rehearse(
        &self,
        caller: ClientKey,
        command: Command,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send {
        let _ = (caller, command);
        async { Err(AdminError::NotReady) }
    }

    /// Has every node that may hold records of `range` read them now, in an
    /// epoch whose end is fixed, and says what each of them has. In any other
    /// epoch, and where nobody may hold any, it names no node.
    ///
    /// An operator who gives records up asks first: what a node said that it
    /// lacks can be more than that. It takes some seconds, longer if one of
    /// the nodes is slow, and an answer that does not come is given up on.
    fn who_has(
        &self,
        key: EpochKey,
        range: OffsetRange,
    ) -> impl Future<Output = Result<Vec<Holding>, NotReady>> + Send {
        let _ = (key, range);
        async { Err(NotReady) }
    }

    /// The numbers that the node keeps of itself, without those of the edge.
    /// A node answers this also when it admits no clients. One that does not
    /// answer at all hangs, and whoever asks has to give up at some point.
    fn metrics(&self) -> impl Future<Output = Result<Page, NotReady>> + Send {
        async { Err(NotReady) }
    }
}

/// What one node has of a stretch, for [`Backend::who_has`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Holding {
    /// The node.
    pub node: NodeId,
    /// The parts that its store has just read and found intact, ascending.
    /// `None` if it did not say of all of the stretch whether it has it:
    /// it is down, or was not done in time.
    pub has: Option<Vec<OffsetRange>>,
}

/// Why an admin command has no outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdminError {
    /// The node cannot reach the registry now, or cannot say yet whether
    /// the command would do harm. Nothing was proposed.
    NotReady,
    /// The command is not one a client may issue, or it names another
    /// author than the caller. Nothing was proposed.
    NotAdmin,
    /// The command is larger than one registry entry. Nothing was
    /// proposed.
    TooLarge,
    /// The command counts on this node, and it does not answer: not where it
    /// is known to be, or not at the URL that the command gives it. Nothing
    /// was proposed.
    NotReached {
        /// The node.
        node: NodeId,
    },
    /// The command was proposed and its outcome never arrived. It may
    /// have applied. Every admin command is safe to repeat: the registry
    /// rejects what no longer holds.
    UnknownOutcome,
}

impl fmt::Display for AdminError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotReady => "node is not ready",
            Self::NotAdmin => "not an admin command of this client",
            Self::TooLarge => "command exceeds one registry entry",
            Self::NotReached { node } => return write!(f, "node {node} does not answer"),
            Self::UnknownOutcome => "outcome unknown",
        })
    }
}

impl std::error::Error for AdminError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::Offset;

    #[test]
    fn an_acknowledgement_derives_stream_sequence_and_cursor() {
        let generation: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
        let ack = PublishAck {
            shard: ShardId(17),
            position: Position::new(
                generation,
                Epoch::new(7).expect("epoch"),
                Offset::new(42).expect("offset"),
            )
            .expect("record position"),
            duplicate: false,
        };
        assert_eq!(ack.stream(), "shard-17-7d91aa3f8e6d4920b65a741ac5500cef");
        assert_eq!(ack.seq(), 7_696_581_394_474);
        assert_eq!(
            ack.cursor().to_string(),
            "7d91aa3f8e6d4920b65a741ac5500cef:7:42"
        );
    }

    #[test]
    fn only_transient_and_ambiguous_publish_failures_are_retryable() {
        let generation = GenerationId([0; 16]);
        let terminal = [
            PublishError::Invalid(InvalidPublish::Subject),
            PublishError::Invalid(InvalidPublish::TooLarge),
            PublishError::Invalid(InvalidPublish::Headers),
            PublishError::Invalid(InvalidPublish::MsgId),
            PublishError::Invalid(InvalidPublish::UnsupportedCondition),
            PublishError::GenerationChanged { active: generation },
            PublishError::DedupWindowTooShort { effective_ms: 4 },
        ];
        let transient = [
            PublishError::ShardUnavailable,
            PublishError::RecoveryInProgress,
            PublishError::IdNotReady,
            PublishError::WriteCapReached,
            PublishError::CapacityExhausted,
        ];
        for error in terminal {
            assert!(!error.is_retryable() && !error.is_ambiguous(), "{error}");
        }
        for error in transient {
            assert!(error.is_retryable() && !error.is_ambiguous(), "{error}");
        }
        assert!(!PublishError::UnknownOutcome.is_retryable());
        assert!(PublishError::UnknownOutcome.is_ambiguous());

        let mut reasons: Vec<&str> = terminal
            .iter()
            .chain(&transient)
            .chain(&[PublishError::UnknownOutcome])
            .map(PublishError::reason)
            .collect();
        let total = reasons.len();
        reasons.sort_unstable();
        reasons.dedup();
        assert_eq!(reasons.len(), total, "every failure has its own reason");
    }

    #[test]
    fn only_an_unavailable_read_is_retryable() {
        let errors = [
            ReadError::InvalidRequest,
            ReadError::InvalidCursor,
            ReadError::HistoryUnavailable,
            ReadError::Unavailable,
            out_of_reach(),
            ReadError::TooLarge { required: 2_048 },
        ];
        let retryable: Vec<&str> = errors
            .iter()
            .filter(|error| error.is_retryable())
            .map(ReadError::reason)
            .collect();
        assert_eq!(retryable, ["unavailable"; 2]);
    }

    fn out_of_reach() -> ReadError {
        let generation = GenerationId([0x7d; 16]);
        let (epoch, offset) = (Epoch::new(7), Offset::new(42));
        let from = Position::new(generation, epoch.expect("epoch"), offset.expect("offset"));
        ReadError::OutOfReach {
            shard: ShardId(17),
            from: from.expect("record position"),
        }
    }

    // It is the only place where whoever reads a queue learns of its shard.
    #[test]
    fn a_record_that_no_node_gave_is_named_with_its_shard() {
        assert_eq!(
            out_of_reach().to_string(),
            "read unavailable: no node gave 7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d:7:42 of shard 17"
        );
    }
}
