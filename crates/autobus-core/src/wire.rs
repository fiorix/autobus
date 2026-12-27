//! Peer messages of the shard protocol.
//!
//! These are the messages a sequencer, a storage replica and a recovery
//! coordinator exchange, whether they share a process or a link. Each
//! request names the registry slot its receiver must have applied; a
//! receiver that is behind catches up and says so instead of guessing.
//! Framing, the peer handshake and link classes are layered on top.

use bytes::Bytes;

use crate::id::{
    ClusterId, EpochKey, GenerationId, Incarnation, Member, NodeId, Offset, ReplicaId, Roles, Slot,
    TokenId,
};
use crate::range::OffsetRange;
use crate::record::Record;
use crate::registry::{FenceReceipt, Genesis, ProposalId, RepairReceipt, SealAnswer};
use crate::store::{CountOf, CountPage, ReadPage, Select};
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

/// Names one operation on a stretch of an epoch that one node asks of
/// another. The answer repeats it, so that the asker can tell which of
/// its questions is answered and by which boot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RangeCall {
    /// Names the call among those of the asking boot.
    pub id: u64,
    /// The boot that is asked. Another boot of the same node refuses.
    pub to: Incarnation,
    /// The epoch.
    pub key: EpochKey,
    /// The registry slot everything the asker relied on is applied
    /// through. A node that is behind it says so and catches up.
    pub required_slot: Slot,
    /// The decision the call is bound to. `None` only for a read of an
    /// epoch that has no fixed end yet.
    pub decision: Option<DecisionRef>,
    /// The stretch.
    pub range: OffsetRange,
    /// How long the asked node may work on it, in milliseconds on its
    /// own clock. The asker keeps its own deadline.
    pub timeout_ms: u64,
}

codec_struct!(RangeCall {
    id,
    to,
    key,
    required_slot,
    decision,
    range,
    timeout_ms
});

/// Which decision of an epoch a call relies on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecisionRef {
    /// The slot that fixed the end. It identifies the decision.
    pub decided_at: Slot,
    /// The decision's version: it counts the losses declared since. A
    /// node that holds another version refuses the call as stale.
    pub version: u32,
}

codec_struct!(DecisionRef {
    decided_at,
    version
});

/// One page of a stretch of an epoch, read from a node that holds it.
///
/// A page says what a holder has, never what may be released: neither an
/// empty page nor a durable tail shows that a record was committed. The
/// asker releases only what it knows committed from the registry or from
/// the epoch's sequencer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Fetch {
    /// The stretch and what it is bound to. The page covers the offsets
    /// of its range in order, from the first.
    pub call: RangeCall,
    /// What to return.
    pub select: Select,
    /// Skip records stamped before this time, in milliseconds since the
    /// Unix epoch. Only a read of one queue may set it.
    pub start_ms: Option<u64>,
    /// Return at most this many items.
    pub max_items: u32,
    /// Return at most this many bytes, counted as a local read counts
    /// them. The asker has this much room for the answer: the page is its
    /// credit.
    pub max_bytes: u64,
}

codec_struct!(Fetch {
    call,
    select,
    start_ms,
    max_items,
    max_bytes
});

/// Asks a node that holds a stretch of an epoch what it has there of one
/// queue, or of each.
///
/// The answer is bound to what a [`Fetch`] is bound to, and like a page it
/// goes no further than the node knows as released.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Count {
    /// The stretch and what it is bound to.
    pub call: RangeCall,
    /// Which queues to count.
    pub of: CountOf,
}

codec_struct!(Count { call, of });

/// Asks a node to make itself a holder of a stretch of a decided epoch:
/// to read it page by page from `source`, write and check each page, and
/// answer with a statement that it holds the stretch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Repair {
    /// The stretch, the decision and the boot that is asked.
    pub call: RangeCall,
    /// A holder the coordinator has verified for the stretch.
    pub source: Incarnation,
}

codec_struct!(Repair { call, source });

/// Why a node did not carry out a [`RangeCall`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RangeError {
    /// The node has not applied the slot the call requires. It is
    /// catching up; ask again.
    Behind {
        /// The slot it has applied.
        applied: Slot,
    },
    /// The node is short of a buffer or a reader. Ask again.
    Busy,
    /// The call names another boot, another decision or a superseded
    /// version.
    Stale,
    /// The call is malformed.
    Invalid,
    /// The node has no room for the work.
    Full,
    /// Bytes the node holds differ from bytes it was given for the same
    /// offsets.
    Conflict,
    /// The stretch reaches below the trim floor.
    Trimmed {
        /// The floor.
        floor: Offset,
    },
    /// The node does not hold this part of the stretch. Another holder
    /// may.
    Unavailable(OffsetRange),
    /// This part of the stretch failed verification. Another holder may
    /// have it intact.
    Corrupt(OffsetRange),
    /// The next record alone exceeds the byte limit of the call.
    TooLarge {
        /// The limit that would fit it.
        required: u64,
    },
    /// The device failed.
    Io,
    /// The node is already making a copy for this epoch, so this copy
    /// was not started. Ask again for the same source after a pause: a
    /// source that was never tried is no reason to try another. The node
    /// may keep a few other sources it was asked for and turn to them
    /// when the running copy fails, and it promises none of that to the
    /// asker. A copy that was started and ran out of time is
    /// [`Busy`](Self::Busy), and so is a node short of room for any
    /// copy.
    RepairBusy,
    /// The node worked on the call for as long as the call allowed, and
    /// the time ran out before the work was done. Nothing was found
    /// wrong as far as it got. A call that allows longer gets further;
    /// one that allows the same may end the same way, for ever.
    OutOfTime,
    /// The node began the work and could not end it, for a reason that
    /// says nothing of the stretch: the holder it copies from was busy
    /// or behind, or its own store could take no more. What it read
    /// before that is not in this answer. [`Busy`](Self::Busy) is for a
    /// call nothing was done for.
    Unfinished,
}

codec_enum!(RangeError {
    0 => Behind { applied },
    1 => Busy,
    2 => Stale,
    3 => Invalid,
    4 => Full,
    5 => Conflict,
    6 => Trimmed { floor },
    7 => Unavailable(range),
    8 => Corrupt(range),
    9 => TooLarge { required },
    10 => Io,
    11 => RepairBusy,
    12 => OutOfTime,
    13 => Unfinished,
});

/// What a holder did for a [`RangeCall`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RangeDone {
    /// The whole stretch is held, verified and synced on the boot the
    /// call named. The statement is in the form the registry takes.
    Verified(RepairReceipt),
    /// One page of the stretch.
    Page(ReadPage),
    /// What the stretch has of the queues that were asked for.
    Counted(CountPage),
}

codec_enum!(RangeDone {
    0 => Verified(receipt),
    1 => Page(page),
    2 => Counted(page),
});

/// The answer to a [`RangeCall`]. It repeats the call, the boot asked
/// included, so the asker needs nothing else to place it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeReply {
    /// The call.
    pub call: RangeCall,
    /// What the holder did, or why it did nothing.
    pub result: Result<RangeDone, RangeError>,
}

codec_struct!(RangeReply { call, result });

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
    /// Coordinator to a holder of a decided epoch: read the stretch back
    /// from the device, check it and sync a statement that it is held.
    Verify(RangeCall),
    /// Reader, coordinator or sequencer to a holder: one page of a
    /// stretch.
    Fetch(Fetch),
    /// Coordinator to a node that lacks a stretch: copy it from a holder.
    /// The answer is a [`RangeDone::Verified`] for what the node then
    /// holds, as for a [`Request::Verify`].
    Repair(Repair),
    /// Reader to a holder: what a stretch has of the queues.
    Count(Count),
}

codec_enum!(Request {
    0 => Store(store),
    1 => Commit(commit),
    2 => Seal(seal),
    3 => Stop(stop),
    4 => Verify(call),
    5 => Fetch(fetch),
    6 => Repair(repair),
    7 => Count(count),
});

impl Request {
    /// The class of link a request travels on.
    pub fn class(&self) -> crate::peer::LinkClass {
        use crate::peer::LinkClass;
        match self {
            Self::Store(_) | Self::Commit(_) => LinkClass::Data,
            Self::Seal(_) | Self::Stop(_) | Self::Verify(_) | Self::Repair(_) => LinkClass::Control,
            Self::Fetch(_) | Self::Count(_) => LinkClass::Bulk,
        }
    }
}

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
    /// Holder to asker, answering a [`Request::Verify`] or a
    /// [`Request::Fetch`].
    Range(Box<RangeReply>),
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
    8 => Range(reply),
});

/// What a node says of itself on a liveness path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Health {
    /// The boot that speaks.
    pub from: Incarnation,
    /// Numbers the heartbeats or probes of one sender on one link. The
    /// answer repeats it, so that an answer to an earlier round is not
    /// taken for an answer to this one.
    pub round: u64,
    /// The registry slot it has applied.
    pub applied: Slot,
    /// Its latest state digests.
    pub digests: Vec<Digest>,
}

codec_struct!(Health {
    from,
    round,
    applied,
    digests
});

/// A digest of the applied registry state at one slot. Two digests are
/// compared only when generation, slot and schema are all equal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Digest {
    /// The generation.
    pub generation: GenerationId,
    /// The slot the state is applied through.
    pub through: Slot,
    /// The schema the state was encoded with.
    pub schema: u32,
    /// SHA-256 of the canonical state.
    pub sha256: [u8; 32],
}

codec_struct!(Digest {
    generation,
    through,
    schema,
    sha256
});

/// Why a voter did not propose what another node handed it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelayRefusal {
    /// The node asked is no voter. Ask another.
    NotVoter,
    /// The voter has too much in flight. Ask again.
    Busy,
    /// The proposal names another sender than the link it arrived on.
    WrongSender,
    /// A boot is asked for a node whose current boot still answers at
    /// its registered address.
    Running {
        /// The slot of the boot that answered.
        boot: Slot,
    },
    /// The booting binary is older than the cluster allows.
    VersionTooOld {
        /// The cluster version it would need.
        need: u32,
    },
    /// The voter does not know what became of it. It may still apply.
    Unknown,
}

codec_enum!(RelayRefusal {
    0 => NotVoter,
    1 => Busy,
    2 => WrongSender,
    3 => Running { boot },
    4 => VersionTooOld { need },
    5 => Unknown,
});

/// A message between the registry handles of two nodes. Every one may be
/// lost, repeated or late: none is retransmitted by the link.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RegistryMessage {
    /// A frame of the consensus protocol, opaque here.
    Consensus(Bytes),
    /// A proposal for the voter at the other end to put to consensus.
    Relay {
        /// The submission.
        id: ProposalId,
        /// The encoded proposal.
        proposal: Bytes,
    },
    /// What the voter did with a relayed proposal. The outcome itself is
    /// read from the log.
    Relayed {
        /// The submission.
        id: ProposalId,
        /// The slot that decided it, or why it was not proposed.
        result: Result<Slot, RelayRefusal>,
    },
    /// A node to a voter, on the link the node dialed.
    Heartbeat(Health),
    /// The voter's answer, on the same link.
    HeartbeatSeen(Health),
    /// A voter to a node, on the link the voter dialed.
    Probe(Health),
    /// The node's answer, on the same link.
    ProbeSeen(Health),
    /// Asks for part of a snapshot of the registry. One part is asked for
    /// at a time.
    SnapshotRead {
        /// Names the transfer. Its answers repeat it.
        read: u64,
        /// The snapshot a read already in progress is of, or `None` for
        /// the latest.
        through: Option<Slot>,
        /// The snapshot must cover this slot.
        at_least: Slot,
        /// Where the part starts.
        offset: u64,
        /// The most bytes of the snapshot the answer may carry: the room
        /// the asker has for it.
        max_bytes: u32,
    },
    /// Part of a snapshot.
    SnapshotPart {
        /// The transfer.
        read: u64,
        /// The slot the snapshot covers.
        through: Slot,
        /// The size of the whole snapshot.
        total: u64,
        /// SHA-256 of the whole snapshot.
        sha256: [u8; 32],
        /// Where this part starts.
        offset: u64,
        /// The part.
        bytes: Bytes,
    },
    /// The node has no such snapshot any more, or none that recent. Ask
    /// another node, or start over.
    SnapshotGone {
        /// The transfer.
        read: u64,
    },
    /// The answer to a frame of consensus from a member ID that the node had
    /// before it got another one. Nobody takes in what comes from the old ID,
    /// and it never comes back.
    Rebound {
        /// The ID that the node has now.
        replica: ReplicaId,
    },
}

codec_enum!(RegistryMessage {
    0 => Consensus(frame),
    1 => Relay { id, proposal },
    2 => Relayed { id, result },
    3 => Heartbeat(health),
    4 => HeartbeatSeen(health),
    5 => Probe(health),
    6 => ProbeSeen(health),
    7 => SnapshotRead { read, through, at_least, offset, max_bytes },
    8 => SnapshotPart { read, through, total, sha256, offset, bytes },
    9 => SnapshotGone { read },
    10 => Rebound { replica },
});

/// What a new node sends the seed it joins through, on a link that proved
/// only its key. The key is the link's.
#[derive(Clone, Eq, PartialEq)]
pub struct JoinRequest {
    /// The cluster the token is for.
    pub cluster: ClusterId,
    /// The token's name.
    pub token: TokenId,
    /// The token's secret.
    pub secret: [u8; 32],
    /// The URL the node advertises. The seed dials it and expects the
    /// same key to answer.
    pub url: String,
    /// Its zone.
    pub zone: Option<String>,
    /// The roles it asks for.
    pub roles: Roles,
}

codec_struct!(JoinRequest {
    cluster,
    token,
    secret,
    url,
    zone,
    roles
});

// The secret stays out of logs and panic messages.
impl std::fmt::Debug for JoinRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinRequest")
            .field("cluster", &self.cluster)
            .field("token", &self.token)
            .field("url", &self.url)
            .field("zone", &self.zone)
            .field("roles", &self.roles)
            .finish_non_exhaustive()
    }
}

/// What a node of the cluster sends a seed when its registry is lost or
/// cannot be read: it asks for a new member ID in consensus, and for the
/// registry to start from. The link proves its key, and the registry has that
/// key, so it needs no token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RebindRequest {
    /// The cluster it belongs to.
    pub cluster: ClusterId,
    /// The recovery generation that it ran in last.
    pub generation: GenerationId,
    /// The node.
    pub node: NodeId,
    /// The member ID that it had.
    pub previous: ReplicaId,
    /// Drawn once and kept until the node has its answer. Whoever asks again
    /// with the same gets the same new ID.
    pub operation: [u8; 16],
    /// The last boot that its store began. The registry has to know the same
    /// one: a store that was set back must not go on as the node.
    pub last_boot: Option<Incarnation>,
}

codec_struct!(RebindRequest {
    cluster,
    generation,
    node,
    previous,
    operation,
    last_boot
});

/// What a node asks of its seed on a link that proved only its key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SeedRequest {
    /// To become a node of the cluster.
    Join(JoinRequest),
    /// To go on as the node that it is, with a new registry.
    Rebind(RebindRequest),
}

codec_enum!(SeedRequest {
    0 => Join(request),
    1 => Rebind(request),
});

impl SeedRequest {
    /// The cluster that the node means.
    pub fn cluster(&self) -> ClusterId {
        match self {
            Self::Join(request) => request.cluster,
            Self::Rebind(request) => request.cluster,
        }
    }
}

/// The seed's answer to a [`SeedRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinAnswer {
    /// The node is admitted, now or by an earlier attempt whose answer
    /// was lost: a key that is pinned to a node which never booted gets
    /// that node's identity again, with no token and no further use,
    /// because the link has proved the key. Or it is a node of the cluster
    /// and has a new member ID. From here on the link is the link of that
    /// node before a boot, and the node reads a registry snapshot over it
    /// that covers `through`.
    Admitted {
        /// Its permanent identity.
        node: NodeId,
        /// Its consensus member id.
        replica: ReplicaId,
        /// The consensus configuration of the active generation.
        genesis: Genesis,
        /// A slot the seed has applied, at or after the one that admitted
        /// the node.
        through: Slot,
    },
    /// The node is not admitted.
    Refused(JoinRefusal),
}

codec_enum!(JoinAnswer {
    0 => Admitted { node, replica, genesis, through },
    1 => Refused(refusal),
});

/// Why a seed did not admit a node, or gave it no new member ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinRefusal {
    /// The token is unknown, expired or used up, its secret is wrong, or
    /// it does not allow the roles asked for.
    Token,
    /// The token is for another cluster.
    WrongCluster,
    /// The seed did not reach the same key at the advertised URL.
    NotReachable {
        /// The URL it dialed.
        url: String,
    },
    /// The key is banned.
    Blocked,
    /// The seed cannot reach the registry now. Ask again, here or at
    /// another node.
    Retry,
    /// The key belongs to a node that has booted before. Such a node has
    /// its registry already and does not join again.
    Joined,
    /// The key is pinned to a node that was admitted under another
    /// address, zone or set of roles than this request names. The
    /// registry keeps what it admitted, and the other nodes dial that
    /// address. The node joins again as it was admitted, or an admin
    /// changes the node first.
    Pinned {
        /// The URL the node was admitted under.
        url: String,
        /// Its zone.
        zone: Option<String>,
        /// Its roles.
        roles: Roles,
    },
    /// The cluster has no such node under the key of the link, or no longer.
    Unknown,
    /// The cluster runs in another generation than the node did. It has to be
    /// brought into that one first.
    OtherGeneration,
    /// The node votes, or is about to. An admin has to take that from it
    /// first: a voter that forgets what it promised can undo a decision.
    StillVotes,
    /// The node counts as up. Either it runs, here or as a copy elsewhere, or
    /// it has just stopped and the voters have yet to notice.
    StillRuns,
    /// The registry has another boot of the node as the last. The store was
    /// set back, or is a copy of an earlier state. Or a process of the node
    /// asked for that boot and was cut off before its store knew of it: the
    /// node can tell by the nonce.
    OtherBoot {
        /// The one it has, with its nonce, if the seed knows it.
        last: Option<(Incarnation, [u8; 16])>,
    },
    /// The node has got another member ID since.
    Rebound {
        /// The one it has.
        replica: ReplicaId,
        /// The operation that gave it, if one did.
        operation: Option<[u8; 16]>,
    },
}

codec_enum!(JoinRefusal {
    0 => Token,
    1 => WrongCluster,
    2 => NotReachable { url },
    3 => Blocked,
    4 => Retry,
    5 => Joined,
    6 => Pinned { url, zone, roles },
    7 => Unknown,
    8 => OtherGeneration,
    9 => StillVotes,
    10 => StillRuns,
    11 => OtherBoot { last },
    12 => Rebound { replica, operation },
});

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::codec::fixed::{assert_bytes, assert_complete};
    use crate::codec::{Decode, Encode};
    use crate::id::{Epoch, GenerationId, NodeId, ShardId};
    use crate::peer::LinkClass;
    use crate::position::Position;
    use crate::queue::QueueName;
    use crate::record::RecordFields;
    use crate::registry::TailReport;
    use crate::store::{IdHit, QueueCount, ReadItems};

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

    fn call(id: u64) -> RangeCall {
        RangeCall {
            id,
            to: incarnation(2, 6),
            key: member().key,
            required_slot: Slot(44),
            decision: Some(DecisionRef {
                decided_at: Slot(44),
                version: 1,
            }),
            range: OffsetRange::new(offset(40), offset(43)).expect("range"),
            timeout_ms: 3_000,
        }
    }

    fn fetch(select: Select) -> Fetch {
        Fetch {
            call: call(8),
            select,
            start_ms: None,
            max_items: 64,
            max_bytes: 65_536,
        }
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
    fn requests_have_fixed_bytes() {
        let queue = QueueName::new("orders").expect("valid");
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
            Request::Verify(call(7)),
            Request::Fetch(fetch(Select::Queue(queue.clone()))),
            Request::Repair(Repair {
                call: call(9),
                source: incarnation(3, 7),
            }),
            Request::Count(Count {
                call: call(11),
                of: CountOf::Names {
                    after: Some(queue.clone()),
                    max_items: 100,
                    max_bytes: 1 << 20,
                },
            }),
        ];
        let classes: Vec<LinkClass> = requests.iter().map(Request::class).collect();
        assert_eq!(
            classes,
            [
                LinkClass::Data,
                LinkClass::Data,
                LinkClass::Control,
                LinkClass::Control,
                LinkClass::Control,
                LinkClass::Bulk,
                LinkClass::Control,
                LinkClass::Bulk
            ]
        );
        assert_complete(&requests);
        assert_bytes(&requests, 0x03cf_d681_ed21_26a6);

        let selects = [Select::Queue(queue.clone()), Select::Ids, Select::Copy];
        assert_complete(&selects);
        assert_bytes(&selects, 0x1e54_b050_0954_8217);
        let counts = [
            CountOf::Queue(queue.clone()),
            CountOf::Names {
                after: None,
                max_items: 100,
                max_bytes: 1 << 20,
            },
        ];
        assert_complete(&counts);
        assert_bytes(&counts, 0x0f0f_6053_e3cc_b71b);
    }

    #[test]
    fn range_answers_have_fixed_bytes_and_repeat_their_call() {
        let range = OffsetRange::new(offset(41), offset(42)).expect("range");
        let items = [
            ReadItems::Records(vec![record(40), record(41)]),
            ReadItems::Ids(vec![IdHit {
                offset: offset(40),
                queue: QueueName::new("orders").expect("valid"),
                msg_id: Bytes::from_static(b"m-1"),
            }]),
        ];
        assert_complete(&items);
        let [first, second] = items.map(|items| {
            RangeDone::Page(ReadPage {
                items,
                scanned_through: offset(43),
            })
        });
        let done = [
            RangeDone::Verified(RepairReceipt {
                key: member().key,
                decided_at: Slot(44),
                holder: incarnation(2, 6),
                ranges: vec![call(7).range],
            }),
            first,
            second,
            RangeDone::Counted(CountPage {
                queues: vec![QueueCount {
                    queue: QueueName::new("orders").expect("valid"),
                    span: range,
                    records: 2,
                }],
                more: true,
                trimmed: None,
                missing: vec![range],
                scanned_through: offset(43),
            }),
        ];
        assert_complete(&done);
        let reasons = [
            RangeError::Behind { applied: Slot(40) },
            RangeError::Busy,
            RangeError::Stale,
            RangeError::Invalid,
            RangeError::Full,
            RangeError::Conflict,
            RangeError::Trimmed { floor: offset(10) },
            RangeError::Unavailable(range),
            RangeError::Corrupt(range),
            RangeError::TooLarge { required: 1 << 20 },
            RangeError::Io,
            RangeError::RepairBusy,
            RangeError::OutOfTime,
            RangeError::Unfinished,
        ];
        assert_complete(&reasons);
        let results = done.map(Ok).into_iter().chain(reasons.map(Err));
        let replies = results.map(|result| {
            Reply::Range(Box::new(RangeReply {
                call: call(7),
                result,
            }))
        });
        assert_bytes(&Vec::from_iter(replies), 0xa227_018e_1186_3d5a);
    }

    #[test]
    fn registry_messages_have_fixed_bytes() {
        let id = ProposalId {
            process: [0x55; 16],
            seq: 3,
        };
        let health = Health {
            from: incarnation(2, 6),
            round: 12,
            applied: Slot(2_048),
            digests: vec![Digest {
                generation: generation(),
                through: Slot(2_048),
                schema: 1,
                sha256: [0xaa; 32],
            }],
        };
        let messages = [
            RegistryMessage::Consensus(Bytes::from_static(b"opaque")),
            RegistryMessage::Relay {
                id,
                proposal: Bytes::from_static(b"encoded"),
            },
            RegistryMessage::Relayed {
                id,
                result: Ok(Slot(77)),
            },
            RegistryMessage::Heartbeat(health.clone()),
            RegistryMessage::HeartbeatSeen(health.clone()),
            RegistryMessage::Probe(health.clone()),
            RegistryMessage::ProbeSeen(health),
            RegistryMessage::SnapshotRead {
                read: 4,
                through: None,
                at_least: Slot(70),
                offset: 0,
                max_bytes: 524_288,
            },
            RegistryMessage::SnapshotPart {
                read: 4,
                through: Slot(77),
                total: 9,
                sha256: [0xbb; 32],
                offset: 4,
                bytes: Bytes::from_static(b"part"),
            },
            RegistryMessage::SnapshotGone { read: 4 },
            RegistryMessage::Rebound {
                replica: ReplicaId(7),
            },
        ];
        assert_complete(&messages);
        assert_bytes(&messages, 0xd910_4fb5_600e_6287);
        let refusals = [
            RelayRefusal::NotVoter,
            RelayRefusal::Busy,
            RelayRefusal::WrongSender,
            RelayRefusal::Running { boot: Slot(6) },
            RelayRefusal::VersionTooOld { need: 2 },
            RelayRefusal::Unknown,
        ];
        assert_complete(&refusals);
        let relayed = refusals.map(|refusal| RegistryMessage::Relayed {
            id,
            result: Err(refusal),
        });
        assert_bytes(&relayed, 0xb580_7fcf_d8fb_7121);
    }

    #[test]
    fn what_a_seed_is_asked_crosses_a_link_and_a_secret_stays_out_of_debug_output() {
        let request = JoinRequest {
            cluster: ClusterId([0x22; 16]),
            token: TokenId([0x77; 16]),
            secret: [0xcd; 32],
            url: "wss://n2.example.com".to_owned(),
            zone: Some("b".to_owned()),
            roles: Roles::ALL,
        };
        let rebind = RebindRequest {
            cluster: request.cluster,
            generation: generation(),
            node: NodeId(2),
            previous: ReplicaId(3),
            operation: [0x11; 16],
            last_boot: Some(incarnation(2, 40)),
        };
        let requests = [SeedRequest::Join(request), SeedRequest::Rebind(rebind)];
        assert_complete(&requests);
        assert_bytes(&requests, 0xe4cc_5050_f1ae_0b9a);
        for request in &requests {
            assert_eq!(request.cluster(), ClusterId([0x22; 16]));
        }
        let shown = format!("{:?}", requests[0]);
        assert!(shown.contains("n2.example.com"));
        assert!(!shown.contains("cd") && !shown.contains("205"), "{shown}");

        let answers = [
            JoinAnswer::Admitted {
                node: NodeId(2),
                replica: ReplicaId(2),
                genesis: Genesis {
                    generation: generation(),
                    voters: vec![ReplicaId(1)],
                    leader_order: vec![ReplicaId(1)],
                    max_entry_bytes: 523_264,
                    max_message_bytes: 1_047_552,
                },
                through: Slot(70),
            },
            JoinAnswer::Refused(JoinRefusal::Token),
            JoinAnswer::Refused(JoinRefusal::WrongCluster),
            JoinAnswer::Refused(JoinRefusal::NotReachable {
                url: "wss://n2.example.com".to_owned(),
            }),
            JoinAnswer::Refused(JoinRefusal::Blocked),
            JoinAnswer::Refused(JoinRefusal::Retry),
            JoinAnswer::Refused(JoinRefusal::Joined),
            JoinAnswer::Refused(JoinRefusal::Pinned {
                url: "wss://n2.example.com".to_owned(),
                zone: Some("b".to_owned()),
                roles: Roles::STORAGE,
            }),
            JoinAnswer::Refused(JoinRefusal::Unknown),
            JoinAnswer::Refused(JoinRefusal::OtherGeneration),
            JoinAnswer::Refused(JoinRefusal::StillVotes),
            JoinAnswer::Refused(JoinRefusal::StillRuns),
            JoinAnswer::Refused(JoinRefusal::OtherBoot { last: None }),
            JoinAnswer::Refused(JoinRefusal::OtherBoot {
                last: Some((incarnation(2, 41), [0x13; 16])),
            }),
            JoinAnswer::Refused(JoinRefusal::Rebound {
                replica: ReplicaId(9),
                operation: Some([0x12; 16]),
            }),
        ];
        assert_complete(&answers);
        assert_bytes(&answers, 0xd717_c35e_d47e_d45b);
        let refusals = answers.into_iter().filter_map(|answer| match answer {
            JoinAnswer::Refused(refusal) => Some(refusal),
            JoinAnswer::Admitted { .. } => None,
        });
        assert_complete(&Vec::from_iter(refusals));
    }

    #[test]
    fn replies_have_fixed_bytes() {
        let lags = [
            Lag::Behind { applied: Slot(8) },
            Lag::Busy,
            Lag::RecoveryStalled,
        ];
        assert_complete(&lags);
        let refusals = [
            Refusal::Fenced,
            Refusal::Stale,
            Refusal::Dirty,
            Refusal::Full,
            Refusal::Hole {
                expected: offset(40),
            },
            Refusal::Conflict,
            Refusal::Trimmed { floor: offset(10) },
            Refusal::Invalid,
        ];
        assert_complete(&refusals);
        let mut answers = vec![StoreAnswer::Stored { tail: offset(43) }];
        answers.extend(lags.map(StoreAnswer::Lag));
        answers.extend(refusals.map(StoreAnswer::Refused));
        assert_complete(&answers);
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
                    newest_ms: 0,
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
            Reply::Range(Box::new(RangeReply {
                call: call(7),
                result: Err(RangeError::Busy),
            })),
        ]);
        assert_complete(&replies);
        assert_bytes(&replies, 0x6264_810c_bea6_cccb);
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
