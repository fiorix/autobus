//! The machines of one process and the plumbing between them.
//!
//! The core is given its clocks and reads them itself, again before every
//! event it handles. A commit dated by a reading from before the store
//! could have answered would end a message ID's window early, and one call
//! can spend long enough on other work for that to matter.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::disk::{Disk, DiskWork};
use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClientKey, EpochKey, Incarnation, Member, NodeId, NodeKey, Offset, Permissions, ShardId, Slot,
};
use autobus_core::ingress::{
    AdminError, Holding, NotReady, Publish, PublishAck, PublishError, PublishInfo, ReadBatch,
    ReadError, ReadRequest,
};
use autobus_core::peer::{
    AskCommit, Commits, Forward, Forwarded, LinkClass, Origin, PeerId, PeerMessage,
};
#[cfg(test)]
use autobus_core::position::Cursor;
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, retained};
use autobus_core::registry::{
    Applied, Command, CommitReport, HaltReason, NodeState, Outcome, Phase, Reached, RegistryClient,
    RegistryEvent, RegistryView, Rejected, Release, RequestId, ShardView, SubmitError,
};
use autobus_core::store::{
    IdHit, LocalStore, ReadItems, ReadOp, ReadPage, Select, Started, StoreError, StoreEvent,
    StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{
    Commit, Count, DecisionRef, Digest, Fetch, RangeCall, RangeDone, RangeError, RangeReply,
    Repair, Reply, Request, Stop,
};
use autobus_registry::TickTimer;
use autobus_shard::coordinator::{self, Coordinator};
use autobus_shard::reader::{Reader, Step};
use autobus_shard::replica::{self, Replica};
use autobus_shard::sequencer::{self, IdReadiness, Limits, Sequencer, Token};

use crate::asks::{Asks, call_in};
use crate::bundle::Proposals;
use crate::compare::Compare;
use crate::count::{About, Counted};
use crate::disk::Watch;
use crate::holdings::{self, Holdings};
use crate::look::{Calls, Look};
use crate::lookout::{Lacks, Lookout, Scope};
use crate::mend::{self, Mend};
use crate::remote::{Holder, answers, holders, needs};
use crate::trim::{self, Floors, Reports};

mod counts;
mod metrics;

pub use counts::CountId;
use counts::Counting;
use metrics::Numbers;

/// The clocks of the machine a node runs on.
pub trait Clock {
    /// The monotonic reading.
    fn now(&self) -> MonoTime;
    /// The wall clock in milliseconds since the Unix epoch.
    fn wall_ms(&self) -> u64;
}

/// One start of a node, as it goes on record beside the store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Start {
    /// The last boot that the store knew of. A store that knows of another
    /// one as the last is not the one that was started.
    pub after: Option<Slot>,
    /// What the start named itself in its request for a boot.
    pub nonce: [u8; 16],
}

/// What a node needs to know about itself.
#[derive(Clone, Debug)]
pub struct Config {
    /// The identity the registry gave this node at admission.
    pub node: NodeId,
    /// A value fresh for this process start. A retry of the same start
    /// repeats it.
    pub nonce: [u8; 16],
    /// The earlier process starts whose boot can be on record without the
    /// store knowing of it, because they were cut off in between.
    pub unsettled: Vec<Start>,
    /// The version of this binary.
    pub binary_version: String,
    /// The highest cluster version this binary supports.
    pub max_cluster_version: u32,
    /// Bounds of each sequencer.
    pub limits: Limits,
    /// How long a publish may wait for admission.
    pub admission_budget_ms: u64,
    /// How long a stopping node keeps its store open at most, once its stop
    /// is applied, for the epochs that end with it.
    pub shutdown_seal_grace_ms: u64,
}

/// How long the store may take to fetch one stretch of a read from disk.
const STORE_READ_BUDGET: Duration = Duration::from_secs(5);

/// How long a boot that the registry refused or lost waits before it is
/// asked again.
const BOOT_RETRY: Duration = Duration::from_secs(1);

/// How much of the history one page of a message ID scan returns.
const ID_PAGE_ITEMS: u32 = 4_096;
const ID_PAGE_BYTES: u64 = 1 << 20;

/// How long a scan waits before it asks a busy store again.
const ID_SCAN_RETRY: Duration = Duration::from_millis(50);

/// How long it waits once no holder could answer. After a failure that is
/// so for many shards at once, and each asks all of its holders again.
const ID_HOLDERS_RETRY: Duration = Duration::from_millis(250);

/// The most offsets one read of a scan covers, so that a stretch without
/// a single message ID still comes back in bounded pieces.
const ID_SCAN_SPAN: u64 = 65_536;

/// The most pages the scans take between two calls of the host when the
/// store has them at hand. Then everything else the node has to do gets
/// its turn.
const ID_SCAN_PAGES: u32 = 16;

// A wait in whole milliseconds, rounded up. Time for admission is spent
// by the millisecond: what two nodes each round down could pass a
// publish whose time is gone.
fn charged_ms(waited: Duration) -> u64 {
    u64::try_from(waited.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}

// The message IDs of earlier epochs, being read for a sequencer that started
// without them: from this node's own store, or from another holder where a
// shard moved to a node that has no copy of it. With them it knows every ID
// still inside its window and takes publishes with IDs at once. Without them
// it waits out a whole window, which is always safe, so a scan that nobody
// can serve simply ends.
struct IdScan {
    // The history the scan was planned from: each earlier epoch with the
    // slot that recovered it and the version of its decision. A scan of a
    // history that has changed since is thrown away.
    plan: Vec<(EpochKey, Slot, u32)>,
    // What is left to read, in history order: the epoch, its window, and
    // the offsets after one and through another.
    todo: VecDeque<(EpochKey, u64, Offset, Offset)>,
    reading: Option<(Fetching, ReadOp, u64)>,
    // The holders that cannot serve the stretch that comes next.
    failed: BTreeSet<NodeId>,
    // Those that did not answer or could not serve anything then. They are
    // asked again once nobody else is left.
    silent: BTreeSet<NodeId>,
    // The latest place of each ID found, with its epoch and that epoch's
    // window. An ID that history holds twice counts once.
    found: BTreeMap<(QueueName, IdKey), (IdHit, EpochKey, u64)>,
    retry_at: Option<MonoTime>,
}

// A message ID as the store hands it out, compared by its bytes.
type IdKey = Vec<u8>;

/// Names the node's link to itself, which no connection ever has.
const LOCAL_LINK: u64 = 0;

/// Marks the range calls a replica makes itself, when it copies a stretch
/// from a holder. Every other caller numbers its calls below it.
const REPLICA_CALLS: u64 = 1 << 63;

/// Marks the range calls of this node's reads. A replica marks its own
/// with the bit above, and the coordinator numbers its calls below both.
const READ_CALLS: u64 = 1 << 62;

/// Names a question of who has some records.
pub type LookId = u64;

/// How many of those a node has open at once. They are for operators.
const MAX_LOOKS: usize = 8;

/// How long a holder has to answer with a page. Another one is asked then.
/// One that is known to be slow has [`STORE_READ_BUDGET`]: it is asked only
/// when nobody else is left.
const FETCH_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a holder that did not answer in time is asked after all others.
/// Then one read finds out whether that has changed.
const SLOW_FOR: Duration = Duration::from_secs(30);

/// How long after a question about a commit the next one is due: when no
/// answer came, and while a read waits for more to be committed.
const ASK_COMMIT_AGAIN: Duration = Duration::from_millis(100);

/// How often in one turn the node goes on from what the store finished in the
/// meantime. With disks that finish something all the time there would be no end
/// to that, and nothing would be sent or answered until then.
const FOLLOW_UPS: usize = 4;

/// How long a turn may take over new views of the registry before it takes in no
/// more. What others sent and what is due waits meanwhile.
const LONG_TURN: Duration = Duration::from_millis(100);

/// Marks the token of a publish that another node handed over. The host
/// counts its own tokens up from one and never reaches it.
const TAKEN: Token = 1 << 63;

/// Something the node sends another node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outbound {
    /// A request or a report, on a link this node dialed.
    To {
        /// The node it is for.
        to: NodeId,
        /// The class of link it travels on.
        class: LinkClass,
        /// The message.
        message: PeerMessage,
    },
    /// An answer, on the link its request arrived on and on no other.
    Reply {
        /// That link.
        origin: Origin,
        /// The message.
        message: PeerMessage,
    },
}

/// The most publishes that wait for another node at once, in either
/// direction.
const MAX_FORWARDS: usize = 4_096;

/// How long the node waits before it asks the registry again for a slot a
/// peer named and a first attempt did not reach.
const CATCH_UP_PACE: Duration = Duration::from_millis(100);

/// How long a node goes on to admit clients after another one turned it away
/// as blocked. That is time enough for a proof of contact if the other one is
/// only behind.
const DOUBT: Duration = Duration::from_millis(500);

/// How long the node waits for the registry to show whether its disk is full
/// before it says so again. The reports of commits wake it as often as that.
const TELL_AGAIN: Duration = Duration::from_secs(5);

// A publish handed to the node that sequences its shard.
struct Forwarding {
    token: Token,
    // The connection it left on, once the transport has taken it. Only
    // that connection can bring its outcome, and only its end can leave
    // the outcome unknown.
    link: Option<u64>,
    // When it was handed over to be sent. What it then waits before it
    // leaves comes off the time it has for admission.
    made: MonoTime,
}

/// How long a node whose store reported a failed flush waits for the store
/// to save what it still holds before the node ends anyway.
const STORE_FAIL_GRACE: Duration = Duration::from_secs(5);

/// Identifies one read to its caller.
pub type ReadId = u64;

/// Identifies one question to the registry to its caller.
pub type AskId = u64;

/// The most questions to the registry that wait at once. One more is
/// turned away: an operator's command is never worth a node's memory.
const MAX_ASKS: usize = 1_024;

/// Something for the record that a node keeps beside its store and its
/// registry, of the starts whose boot the store may not know of. The host
/// carries it out, as the core does no IO, and says so with
/// [`Core::recorded`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Errand {
    /// Add this start. Its boot is asked for after that.
    Note(Start),
    /// Take this start out again: its boot was refused, and will never be on
    /// record.
    TakeBack(Start),
    /// Forget them all, as the store has begun a boot or is a copy. A node
    /// takes part only after that.
    Forget,
}

/// Something whoever runs the node has to be told, and that the node
/// goes on in spite of.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Alert {
    /// The registry state of `node` differs from this node's at the
    /// same slot, and this node was not stopped for it.
    DigestDiffers {
        /// The other node.
        node: NodeId,
        /// What this node computed.
        own: Digest,
        /// What the other one reported.
        theirs: Digest,
    },
    /// The registry of `node` does not go on from the one of this node. This
    /// node gets no further, and serves nobody.
    OtherHistory {
        /// The other node.
        node: NodeId,
        /// The last slot that this node applied.
        own: Slot,
        /// The last slot that the other one sent.
        theirs: Slot,
    },
    /// New connections of this node reach too few of the others, or, with
    /// `None`, enough again.
    DialsFew(Option<Reached>),
    /// Whether the disk is full, down to what the store leaves free. The
    /// node stores no new records then.
    DiskFull(bool),
    /// What the store lacks of the records that it had, if some of it is new,
    /// or `None` once it lacks nothing any more.
    Lacking(Option<Lacks>),
}

/// A question the registry has, before it lets a boot through or to see
/// that a node can be reached: who answers at a node's address under that
/// node's key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Probe {
    /// Names the question.
    pub probe: u64,
    /// The node that is asked for.
    pub node: NodeId,
    /// Its registered URL.
    pub url: String,
    /// Its pinned key.
    pub key: NodeKey,
    /// How long the registry waits for the answer. One that comes later
    /// counts as none.
    pub patience: Duration,
}

/// What came of a question to the registry.
#[derive(Clone, Debug)]
pub enum Answer {
    /// The applied state, with everything in it that was decided before
    /// the question was put.
    View(Result<Arc<RegistryView>, NotReady>),
    /// What the registry made of a command.
    Outcome(Result<Outcome, AdminError>),
}

/// Where the node stands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    /// The boot is requested and not yet applied, or the store is opening
    /// its journal for it.
    Booting,
    /// The node serves.
    Running,
    /// The node reported its stop and is closing what it can.
    Stopping,
    /// The store is closed. Nothing further happens.
    Stopped,
    /// A stop was asked for while nobody could say what had become of
    /// the node's boot, and the wait for an answer ran out. The node
    /// never served. Its boot may be on record with no stop after it,
    /// which the next start of the node replaces. Nothing further
    /// happens.
    BootUnresolved,
    /// The node stopped for good and says why. Nothing further happens:
    /// publishes that were in flight get no outcome from the core, and
    /// their callers must count them as unknown.
    Halted(HaltReason),
}

impl Status {
    /// Whether nothing further happens.
    pub fn is_over(self) -> bool {
        matches!(self, Self::Stopped | Self::BootUnresolved | Self::Halted(_))
    }
}

// The machines of one boot.
struct Process {
    boot: Incarnation,
    replica: Replica,
    // By epoch: after a reseat the same process sequences the successor
    // while the sequencer of the epoch before still owes replies, stop
    // evidence and the outcomes of its pending publishes.
    sequencers: BTreeMap<EpochKey, Sequencer>,
    coordinator: Coordinator,
    holdings: Holdings,
    compare: Compare,
    mend: Mend,
    lookout: Lookout,
    reports: Reports,
    // Before when the registry is not told again whether the disk is full.
    full_told: Option<MonoTime>,
}

// Messages and proposals waiting to be carried out.
enum Work {
    Propose(Vec<Command>),
    Request(Request),
    ToSequencer(Reply),
    ToCoordinator(Reply),
}

impl Work {
    fn copy(copy: Repair) -> Self {
        Self::Request(Request::Repair(copy))
    }
}

struct Read {
    reader: Reader,
    shard: ShardId,
    // The stretch that is being fetched, if any, and from where.
    waiting: Option<(Fetching, ReadOp)>,
    deadline: MonoTime,
    // What the sequencer of an epoch this node has no part in said it has
    // committed.
    reported: Option<(EpochKey, Offset)>,
    // While the read is parked on such an epoch: the last question to its
    // sequencer, and when the next one is due.
    ask: Option<(u64, MonoTime)>,
    // The holders that did not serve what comes after this place.
    failed: (Option<(EpochKey, Offset)>, BTreeSet<NodeId>),
    // Nobody served a stretch, and the read ends with what it has.
    #[cfg(test)]
    short: bool,
}

// Where a stretch for a read is on its way from.
enum Fetching {
    Store {
        ticket: Ticket,
        asked: MonoTime,
        until: MonoTime,
    },
    Peer {
        // The call, and the holder it went to.
        id: u64,
        holder: NodeId,
        // The connection it left on, which its answer comes back on.
        link: Option<u64>,
        asked: MonoTime,
        until: MonoTime,
    },
}

// A page that the replica asked another node for, to make a copy.
struct Pull {
    call: RangeCall,
    // The connection the request left on.
    link: Option<u64>,
    // When the replica gives up on it by itself.
    until: MonoTime,
}

// What waits for a state with everything in it that was decided before.
#[derive(Debug)]
enum Question {
    // Somebody who asked for that state.
    View(AskId),
    // Somebody who asked what a command would do to it.
    Rehearsal(AskId, Box<Command>),
    // Somebody who wants a node removed.
    Removal(AskId, Box<Command>),
    // A read from a cursor that this node knows nothing of.
    Cursor(ReadId),
    // A count. It says that nothing is missing, so it has to know of every
    // epoch in which something can have been acknowledged.
    Count(CountId),
}

// A read on its way to its start.
struct Opening {
    request: ReadRequest,
    deadline: MonoTime,
    // Whether the state is known to be new enough to turn a cursor away.
    fresh: bool,
}

// A read that has yet to learn what is committed. Where it starts can
// depend on it.
struct Asking {
    opening: Opening,
    shard: ShardId,
    // The question that is out, and when it is asked again.
    id: u64,
    again: MonoTime,
    // When the read is given up as unavailable.
    until: MonoTime,
}

// The report of a graceful stop on its way through the registry.
struct Down {
    // The submission, until the registry answers it.
    request: Option<RequestId>,
    // Once it is answered: how long to wait for the handoff.
    until: Option<MonoTime>,
}

/// One node: its registry handle, its store and the shard machines of the
/// current process.
pub struct Core<S, R, C> {
    config: Config,
    store: S,
    registry: R,
    clock: C,
    view: Arc<RegistryView>,
    status: Status,
    // The barrier asked for before the boot is requested. A node that is
    // blocked or that finds no generation is told so by a view that is
    // proved current, and leaves no start on record.
    boot_barrier: Option<RequestId>,
    // What the host has not taken yet.
    errand: Option<Errand>,
    // Whether this start is on record.
    is_noted: bool,
    // What the node ends with once its last errand is carried out.
    ending: Option<HaltReason>,
    // The boot that the one of this process succeeds. It is the last one that
    // the store knows of, or that of a start that was cut off after it.
    last_boot: Option<Slot>,
    // The last boot that the store knew of when this process opened it.
    stored_boot: Option<Slot>,
    // The boot as it was first requested. A retry repeats it exactly, so
    // the registry answers one that already applied with the same result.
    boot_command: Option<Command>,
    boot_request: Option<RequestId>,
    boot_retry_at: Option<MonoTime>,
    // A boot request ended without an answer: it may have applied.
    boot_ambiguous: bool,
    // A stop is waiting for the boot to resolve, until this time.
    boot_stop_at: Option<MonoTime>,
    // The boot that the store begins, or that it has begun, without a
    // ticket, while the starts before it are not forgotten yet.
    opening: Option<(Option<Ticket>, Incarnation)>,
    process: Option<Process>,
    work: VecDeque<Work>,
    // What the registry is asked for once all of that is done.
    proposals: Proposals,
    // What the other nodes are asked about epochs that end.
    asks: Asks,
    // What other nodes are to be sent, in order.
    outbound: Vec<Outbound>,
    // Publishes handed to another node, by the name they were sent under.
    forwards: BTreeMap<u64, Forwarding>,
    forward_seq: u64,
    // Publishes another node handed to this one, by the token they run
    // under here: where the outcome goes back to.
    taken: BTreeMap<Token, (Origin, u64)>,
    taken_seq: u64,
    // The nodes that took too long with a page, this one among them.
    slow: Slow,
    // Counts that wait for a proved view, and until when each may take.
    count_next: BTreeMap<CountId, (About, MonoTime)>,
    counts: BTreeMap<CountId, Counting>,
    counted: Vec<(CountId, Result<Counted, ReadError>)>,
    looks: BTreeMap<LookId, Look>,
    looked: Vec<(LookId, Option<Vec<Holding>>)>,
    look_calls: Calls,
    // The scans of earlier message IDs, by the epoch whose sequencer they
    // are for.
    id_scans: BTreeMap<EpochKey, IdScan>,
    // The history each scan that came to nothing was planned from. The
    // same history is not read again: it would end the same way.
    id_scans_failed: BTreeMap<EpochKey, Vec<(EpochKey, Slot, u32)>>,
    // How many pages the scans may still take at once before the host
    // calls again.
    id_pages_left: u32,
    // The highest registry slot a peer named that this node has not
    // applied, the barrier asked for it, and when to ask again.
    catch_up_to: Slot,
    catching_up: Option<RequestId>,
    catch_up_at: Option<MonoTime>,
    // When this node is known to have been in contact with a majority of the
    // registry's voters: the start of the last barrier that was proved. A
    // node timeout later the node admits no client any more: it may be cut
    // off, and what it would tell them old.
    fresh_from: Option<MonoTime>,
    // When this node was first turned away as blocked since that proof.
    turned_away: Option<MonoTime>,
    // The barrier that is out for the next proof, and when the one after
    // is asked for.
    freshness: Option<RequestId>,
    freshness_at: MonoTime,
    // Questions that wait for proof that the view is current: those the
    // barrier in flight covers, and those put after it was asked for. A
    // barrier proves nothing about what was decided after it began, so
    // the later ones wait for the next.
    fresh: Option<(RequestId, Vec<Question>)>,
    fresh_next: Vec<Question>,
    // Whether the coordinator has been told anything that it has yet to act
    // on, and whether more may be committed than the reads that wait know of.
    recovery_due: bool,
    reads_due: bool,
    // How long this turn took over new views of the registry.
    viewing: Duration,
    #[cfg(test)]
    pub(crate) recovered: u64,
    // Commands proposed for a caller, by their submission.
    proposed: BTreeMap<RequestId, AskId>,
    // Commands that are tried for a caller, and never proposed.
    rehearsed: BTreeMap<RequestId, AskId>,
    answers: Vec<(AskId, Answer)>,
    // What the registry wants to know of other nodes' addresses.
    probes: Vec<Probe>,
    alerts: Vec<Alert>,
    numbers: Numbers,
    reads: BTreeMap<ReadId, Read>,
    // Reads that wait to hear what is committed.
    asking: BTreeMap<ReadId, Asking>,
    // The replica's requests for pages that are out, by their number.
    pulls: BTreeMap<u64, Pull>,
    // What the store of this process was last told to keep.
    pinned: Option<(Vec<EpochKey>, Vec<EpochKey>)>,
    // How far it was told that each shard is trimmed.
    floors: Floors,
    // Reads whose cursor may only be too new for this node.
    doubted: BTreeMap<ReadId, Opening>,
    // Numbers this process's questions and page requests for its reads.
    read_seq: u64,
    acks: Vec<(Token, Result<PublishAck, PublishError>)>,
    finished: Vec<(ReadId, Result<ReadBatch, ReadError>)>,
    // Paces registry time by the local clock, while this node leads.
    ticks: TickTimer,
    // A stop asked for before the boot was through.
    stop_requested: bool,
    down: Option<Down>,
    shutdown: Option<Ticket>,
    // The store failed a flush. The node is closing its store to save what
    // it still holds, until this time at the latest, and then halts.
    failing: Option<MonoTime>,
    // Writes of records, reads of them, removals of their files, the store's
    // journal, the registry's log, and the errands.
    disks: [Watch; 6],
    // The errands that the host was given, as calls to the disk they are for.
    errands: DiskWork,
    // Whether this node's voter is the one that proposes for all. A
    // registry with one voter never says: that voter leads.
    leads: bool,
    // Whether the voters in force hold everything from before them, as far
    // as this node was told.
    voters_hold_all: bool,
    full: bool,
    // Whether this start is the first the store has seen.
    first_boot: bool,
    // For each epoch the store found dirty when it opened, the commit it
    // had saved: the most this node serves of it before it is recovered.
    saved_commits: BTreeMap<EpochKey, Offset>,
    now: MonoTime,
    wall_ms: u64,
    // The newest timestamp that a sequencer of this process gave a record.
    // The clock can have been set back since.
    stamped_ms: u64,
    // Where a harness is shown what this node's sequencers do, and the
    // commit of each that it was last shown.
    #[cfg(test)]
    trace: Option<Trace>,
    #[cfg(test)]
    noted: BTreeMap<EpochKey, Offset>,
    #[cfg(test)]
    asked: BTreeMap<ReadId, (ReadRequest, (Option<Cursor>, u64))>,
    #[cfg(test)]
    shorts: BTreeSet<ReadId>,
}

/// One thing a harness is shown of a run. Nodes and the harness write
/// them into one log as they happen, so that whoever judges the run reads
/// them in the order they happened in, whichever node they happened on.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) enum Traced {
    /// The registry applied a state. The harness writes these.
    Applied {
        /// The state.
        view: Arc<RegistryView>,
        /// The harness's time.
        now: MonoTime,
    },
    /// A sequencer sent a record to be stored, to its own store or to
    /// another member's, under the state its node had applied.
    Assigned {
        /// The epoch.
        key: EpochKey,
        /// The record.
        record: autobus_core::record::Record,
        /// The state the node had applied.
        view: Arc<RegistryView>,
        /// The node's time.
        now: MonoTime,
    },
    /// A sequencer's commit advanced.
    Committed {
        /// The epoch.
        key: EpochKey,
        /// The commit.
        through: Offset,
        /// The node's time.
        now: MonoTime,
    },
    /// A member's word that it holds the epoch through an offset came to
    /// the sequencer, which goes by it from here on.
    Stored {
        /// The member.
        member: Member,
        /// The offset.
        through: Offset,
    },
    /// A sequencer told a publisher that its message is a duplicate. It is
    /// right or wrong by what the sequencer's node had applied then,
    /// whenever the publisher hears of it.
    Duplicate {
        /// The epoch of that sequencer. It answers for the publishes it
        /// took before its epoch was closed, too.
        by: EpochKey,
        /// The answer.
        ack: PublishAck,
        /// The state the node had applied.
        view: Arc<RegistryView>,
        /// The node's time.
        now: MonoTime,
    },
    /// A node finished a read. It is right or wrong by what the node had
    /// applied then, whenever somebody collects it.
    Read {
        /// What was asked for.
        request: ReadRequest,
        /// Where what was trimmed of the shard ended when it began, and the
        /// newest timestamp of it.
        trim: (Option<Cursor>, u64),
        /// What it gives.
        batch: ReadBatch,
        /// The state the node had applied.
        view: Arc<RegistryView>,
        /// Whether the node runs the sequencer of the shard's current
        /// epoch, and so knows all that is committed.
        sequences: bool,
        /// Whether it ended because nobody it could reach had the next
        /// stretch. What it gives is right as far as it goes.
        short: bool,
    },
}

/// The log of a run that nodes and their harness share.
#[cfg(test)]
pub(crate) type Trace = Arc<std::sync::Mutex<Vec<Traced>>>;

impl<S: LocalStore, R: RegistryClient, C: Clock> Core<S, R, C> {
    /// Makes a node on an opened store and registry handle. Nothing is
    /// asked of the registry here: the first [`poll`](Self::poll) asks
    /// for a barrier, and the boot is requested from the view that
    /// barrier proves. Whoever starts a node can so bind its listener
    /// first and give up without a boot on record. Nothing is served
    /// until the registry applies the boot.
    pub fn new(config: Config, store: S, registry: R, clock: C) -> Self {
        let now = clock.now();
        let view = registry.view();
        let startup = store.startup();
        let first_boot = startup.last_boot.is_none();
        let last_boot = startup.last_boot.map(|boot| boot.boot_slot);
        let full = startup.full;
        let saved_commits = startup
            .epochs
            .iter()
            .filter(|survivor| !survivor.clean)
            .map(|survivor| (survivor.key, survivor.saved_commit.min(survivor.durable)))
            .collect();
        let ticks = TickTimer::new(now, &view);
        Self {
            config,
            store,
            registry,
            clock,
            view,
            status: Status::Booting,
            boot_barrier: None,
            last_boot,
            stored_boot: last_boot,
            boot_command: None,
            boot_request: None,
            // Due at once: the first call asks for the barrier.
            boot_retry_at: Some(now),
            boot_ambiguous: false,
            boot_stop_at: None,
            opening: None,
            errand: None,
            is_noted: false,
            ending: None,
            process: None,
            work: VecDeque::new(),
            proposals: Proposals::default(),
            asks: Asks::default(),
            outbound: Vec::new(),
            forwards: BTreeMap::new(),
            forward_seq: 0,
            taken: BTreeMap::new(),
            taken_seq: 0,
            slow: Slow::default(),
            count_next: BTreeMap::new(),
            counts: BTreeMap::new(),
            counted: Vec::new(),
            looks: BTreeMap::new(),
            looked: Vec::new(),
            look_calls: Calls::default(),
            id_scans: BTreeMap::new(),
            id_scans_failed: BTreeMap::new(),
            id_pages_left: ID_SCAN_PAGES,
            catch_up_to: Slot(0),
            catching_up: None,
            catch_up_at: None,
            fresh_from: None,
            turned_away: None,
            freshness: None,
            freshness_at: now,
            fresh: None,
            fresh_next: Vec::new(),
            recovery_due: false,
            reads_due: false,
            viewing: Duration::ZERO,
            #[cfg(test)]
            recovered: 0,
            proposed: BTreeMap::new(),
            rehearsed: BTreeMap::new(),
            answers: Vec::new(),
            probes: Vec::new(),
            alerts: full.then_some(Alert::DiskFull(true)).into_iter().collect(),
            numbers: Numbers::default(),
            reads: BTreeMap::new(),
            asking: BTreeMap::new(),
            doubted: BTreeMap::new(),
            pulls: BTreeMap::new(),
            pinned: None,
            floors: Floors::default(),
            read_seq: 0,
            acks: Vec::new(),
            finished: Vec::new(),
            ticks,
            stop_requested: false,
            down: None,
            shutdown: None,
            failing: None,
            disks: Default::default(),
            errands: DiskWork::default(),
            leads: true,
            voters_hold_all: false,
            full,
            first_boot,
            saved_commits,
            now,
            wall_ms: 0,
            stamped_ms: 0,
            #[cfg(test)]
            trace: None,
            #[cfg(test)]
            noted: BTreeMap::new(),
            #[cfg(test)]
            asked: BTreeMap::new(),
            #[cfg(test)]
            shorts: BTreeSet::new(),
        }
    }

    // The question about a commit that a read or a count waits on, if one
    // does.
    #[cfg(test)]
    pub(crate) fn asked_commit(&self) -> Option<u64> {
        let reads = self.asking.values().map(|asking| asking.id);
        let counts = self.counts.values().flat_map(Counting::asked);
        let parked = self.reads.values().filter_map(|read| read.ask);
        let parked = parked.map(|(id, _)| id);
        reads.chain(counts).chain(parked).next()
    }

    // How many of those a count waits on.
    #[cfg(test)]
    pub(crate) fn asked_commits(&self) -> usize {
        self.counts.values().flat_map(Counting::asked).count()
    }

    // Has this node see another registry than there is, until it hears of the
    // next change.
    #[cfg(test)]
    pub(crate) fn edit_view(&mut self, edit: impl FnOnce(&mut RegistryView)) {
        edit(Arc::make_mut(&mut self.view));
    }

    // Has this node vouch for its own copy of `key` only that far, as after
    // a start that found the end of its log torn.
    #[cfg(test)]
    pub(crate) fn vouch_through(&mut self, key: EpochKey, through: Offset) {
        self.saved_commits.insert(key, through);
    }

    // The page request that a read waits on, if one does, and whom it went
    // to.
    #[cfg(test)]
    pub(crate) fn asked_page(&self) -> Option<(u64, NodeId)> {
        self.reads.values().find_map(|read| match read.waiting {
            Some((Fetching::Peer { id, holder, .. }, _)) => Some((id, holder)),
            _ => None,
        })
    }

    // Has this node write what its sequencers do into `trace`.
    #[cfg(test)]
    pub(crate) fn trace_into(&mut self, trace: Trace) {
        self.trace = Some(trace);
    }

    // Has this node ask every other one for one thing at a time, and propose
    // one bundle at a time, so that much waits where little is going on.
    #[cfg(test)]
    pub(crate) fn narrow(&mut self) {
        self.asks = Asks::with_most(1);
        self.proposals = Proposals::with_at_once(1);
    }

    // Checks that the coordinator takes exactly those calls for ones that wait
    // here that do. It holds after everything that can leave has left.
    #[cfg(test)]
    pub(crate) fn check_held(&self) {
        let Some(process) = &self.process else {
            return;
        };
        let known: BTreeSet<u64> = process.coordinator.held().map(|call| call.id).collect();
        let wanted = |request: &&Request| process.coordinator.waits_for(request);
        let here = self.asks.in_turn().filter(wanted).filter_map(call_in);
        assert_eq!(known, here.map(|call| call.id).collect());
    }

    // How many requests wait here for their turn, and not for a node that
    // answers nothing.
    #[cfg(test)]
    pub(crate) fn in_turn(&self) -> usize {
        self.asks.in_turn().count()
    }

    // How many requests about epochs that end wait here, and the most that
    // are out at one node.
    #[cfg(test)]
    pub(crate) fn asked(&self) -> (usize, usize) {
        self.asks.count()
    }

    // Writes what a sequencer just did into the trace, at the one place
    // all of it passes and before any of it is acted on: an advance of a
    // commit first, since an answer among the outputs may rest on it,
    // then every record sent to be stored. A node that fails later in the
    // same turn has said it by then.
    #[cfg(test)]
    fn note(&mut self, by: EpochKey, out: &[sequencer::Output]) {
        let Some(trace) = &self.trace else {
            return;
        };
        let mut trace = trace
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(process) = &self.process {
            for (key, sequencer) in &process.sequencers {
                let through = sequencer.committed();
                let noted = self.noted.entry(*key).or_insert(Offset::ZERO);
                assert!(through >= *noted, "the commit of {key:?} went back");
                if through > *noted {
                    *noted = through;
                    trace.push(Traced::Committed {
                        key: *key,
                        through,
                        now: self.now,
                    });
                }
            }
        }
        for output in out {
            match output {
                sequencer::Output::Send {
                    request: Request::Store(store),
                    ..
                } => {
                    for record in &store.records {
                        trace.push(Traced::Assigned {
                            key: store.member.key,
                            record: record.clone(),
                            view: Arc::clone(&self.view),
                            now: self.now,
                        });
                    }
                }
                sequencer::Output::Ack {
                    result: Ok(ack), ..
                } if ack.duplicate => trace.push(Traced::Duplicate {
                    by,
                    ack: *ack,
                    view: Arc::clone(&self.view),
                    now: self.now,
                }),
                _ => {}
            }
        }
    }

    /// Where the node stands.
    pub fn status(&self) -> Status {
        self.status
    }

    /// The identity the registry gave this node.
    pub fn node(&self) -> NodeId {
        self.config.node
    }

    /// Whether the node admits clients: it is running and in contact with
    /// the cluster. A full disk is no reason against it. Reads still work
    /// then, publishes to shards that have room elsewhere do too, and an
    /// operator has to get in to make room.
    pub fn is_ready(&self) -> bool {
        // By the last reading of the clock, which every call of the host
        // refreshes: a look at readiness does not read it again.
        self.ready_until().is_some_and(|until| self.now < until)
    }

    /// Until when the node admits clients, as far as it knows now: the
    /// end of its last proof of contact, or `None` when it admits none
    /// whatever the time. Whoever admits on the node's behalf compares
    /// this with the clock at each admission, so that a loop that stands
    /// still does not keep the door open.
    pub fn ready_until(&self) -> Option<MonoTime> {
        // Nobody takes a word from a node that is blocked, so it can serve
        // nobody. It hears of it at times before its contact has run out.
        let is_member = self.own_state().is_some_and(NodeState::is_member);
        (self.status == Status::Running && is_member)
            .then(|| self.fresh_until())
            .flatten()
    }

    fn own_state(&self) -> Option<NodeState> {
        let own = self.view.nodes.get(&self.config.node)?;
        Some(own.state)
    }

    // Notes a proof of contact that was asked for at `started`.
    fn in_contact_since(&mut self, started: MonoTime) {
        self.fresh_from = self.fresh_from.max(Some(started));
    }

    // When the last proof of contact runs out, by the timeout in force: a
    // shorter one counts for the proofs from before it as well.
    fn fresh_until(&self) -> Option<MonoTime> {
        let timeout = Duration::from_millis(self.view.cluster.settings.node_timeout_ms);
        let from = self.fresh_from?;
        let doubt = self.turned_away.filter(|at| *at > from);
        Some(doubt.map_or(from + timeout, |at| (from + timeout).min(at + DOUBT)))
    }

    // Past this wait the outcome of a publish that was handed over is
    // unknown. It covers a store timeout at the sequencer and the way there
    // and back.
    fn forward_wait(&self) -> Duration {
        Duration::from_millis(self.view.cluster.settings.node_timeout_ms)
    }

    // Whether the last proof of contact with a majority of the voters
    // still holds at `now`.
    fn in_contact(&self, now: MonoTime) -> bool {
        self.fresh_until().is_some_and(|until| now < until)
    }

    /// The latest applied registry state.
    pub fn view(&self) -> &Arc<RegistryView> {
        &self.view
    }

    /// What `key` may do.
    pub fn permissions(&self, key: &ClientKey) -> Permissions {
        self.view.permissions(key)
    }

    /// The incarnation of this process, once its boot is applied.
    pub fn boot(&self) -> Option<Incarnation> {
        self.process.as_ref().map(|process| process.boot)
    }

    /// How long a publish may wait between its arrival and its admission.
    pub fn admission_budget(&self) -> Duration {
        Duration::from_millis(self.config.admission_budget_ms)
    }

    /// The store, for a host that owns its lifetime.
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Gives the store back, for a host that closes or reopens it.
    pub fn into_store(self) -> S {
        self.store
    }

    /// Moves everything the registry and the store have reported and runs
    /// what is due.
    pub fn poll(&mut self) {
        self.viewing = Duration::ZERO;
        self.tick();
        self.watch_disks();
        self.id_pages_left = ID_SCAN_PAGES;
        self.follow_up();
        self.timers();
        // The store dates what it finished with the time that it is told next.
        // On a quiet node that would be the time of the next turn.
        if self.follow_up() {
            self.tick();
            self.store.advance(self.now, self.view.time_ms);
            self.follow_up();
        }
    }

    /// Moves everything the registry and the store have reported, as
    /// [`poll`](Self::poll) does, and leaves what is due by the time to that.
    /// It goes through the shards or the reads only if something arrived that
    /// may matter to any of them, and then once, however much that was.
    pub fn turn(&mut self) {
        self.viewing = Duration::ZERO;
        self.tick();
        self.follow_up();
    }

    // Settles everything, with what it leads to for the recoveries and for the
    // reads that wait. Returns whether the store had anything to report.
    fn follow_up(&mut self) -> bool {
        let mut stored = self.settle();
        for _ in 0..FOLLOW_UPS {
            if !self.has_more() {
                break;
            }
            if std::mem::take(&mut self.recovery_due) {
                self.recover();
            } else if self.reads_due {
                self.reads_due = false;
                self.wake_reads();
            }
            stored |= self.settle();
        }
        stored
    }

    /// Whether something that this node was told waits for the next
    /// [`turn`](Self::turn) or [`poll`](Self::poll), so that the host does not
    /// sleep on it.
    pub fn is_behind(&self) -> bool {
        self.has_more() || (self.is_late() && !self.is_over())
    }

    // Whether what the registry has to say waits for the next turn.
    fn is_late(&self) -> bool {
        self.viewing >= LONG_TURN
    }

    fn has_more(&self) -> bool {
        let is_due = self.recovery_due || self.reads_due;
        !self.is_over() && (is_due || !self.work.is_empty())
    }

    // Has the coordinator do what follows from all that it was told. It goes
    // through every shard for that, so this is not for each thing it is told:
    // a node that stops hears of all its shards at once.
    fn recover(&mut self) {
        #[cfg(test)]
        {
            self.recovered += 1;
        }
        let mut out = Vec::new();
        if let Some(process) = &mut self.process {
            process.coordinator.set_open(self.proposals.ending_since());
            process.coordinator.on_timeout(self.now, &mut out);
        }
        self.route_coordinator(out);
    }

    // A disk that hangs gives no error to act on. The node would count as a
    // member that is up, be asked again and again and be chosen as the
    // next sequencer. It ends instead, so that the others go on without it.
    fn watch_disks(&mut self) {
        let store = self.store.disks();
        let work = [
            (Disk::Records, store.writes),
            (Disk::Records, store.reads),
            (Disk::Records, store.removals),
            (Disk::Journal, store.journal),
            (Disk::Registry, self.registry.disk()),
            // The same disk, but the log can go on while one of these waits.
            (Disk::Registry, self.errands),
        ];
        let mut stuck = None;
        for (watch, (disk, work)) in self.disks.iter_mut().zip(work) {
            if watch.stuck(self.now, work) {
                stuck = stuck.or(Some(disk));
            }
        }
        if let Some(disk) = stuck {
            self.halt(HaltReason::DiskStuck { disk });
        }
    }

    /// When [`poll`](Self::poll) next has something to do without news from
    /// the registry or the store.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        if self.is_over() {
            return None;
        }
        if self.is_behind() {
            return Some(self.now);
        }
        let tick = (self.status == Status::Running).then(|| self.ticks.deadline(self.leads));
        let machines = self.process.iter().flat_map(|process| {
            process
                .sequencers
                .values()
                .map(Sequencer::next_deadline)
                .chain([
                    process.coordinator.next_deadline(),
                    process.replica.next_deadline(),
                    process
                        .holdings
                        .next_deadline()
                        .filter(|_| self.status == Status::Running),
                    process
                        .compare
                        .next_deadline()
                        .filter(|_| self.status == Status::Running),
                    process
                        .mend
                        .next_deadline()
                        .filter(|_| self.status == Status::Running),
                    process
                        .lookout
                        .next_deadline()
                        .filter(|_| self.status == Status::Running),
                    process
                        .reports
                        .next_deadline()
                        .filter(|_| self.status == Status::Running),
                    process.full_told.filter(|_| self.status == Status::Running),
                ])
        });
        // A read whose page is out goes on when that arrives or is late. Its
        // own wait may be long over, and counting it would have the host
        // call straight back until then.
        let reads = self.reads.values().map(|read| match &read.waiting {
            None => read.ask.map_or(Some(read.deadline), |(_, again)| {
                Some(again.min(read.deadline))
            }),
            Some((from, _)) => Some(from.until()),
        });
        let asking = self
            .asking
            .values()
            .map(|asking| Some(asking.again.min(asking.until)));
        let grace = self.down.as_ref().and_then(|down| down.until);
        let wait = self.forward_wait();
        let forwards = self
            .forwards
            .values()
            .map(|forward| Some(forward.made + wait));
        let scans = self.id_scans.values().map(|scan| match &scan.reading {
            Some((from, ..)) => Some(from.until()),
            None => scan.retry_at,
        });
        let counts = self.counts.values().map(|count| Some(count.due()));
        let looks = self.looks.values().map(|look| Some(look.next_deadline()));
        let disks = self.disks.iter().map(Watch::next_look);
        machines
            .chain(disks)
            .chain(reads)
            .chain(asking)
            .chain(forwards)
            .chain(scans)
            .chain(counts)
            .chain(looks)
            .chain([
                tick,
                self.boot_retry_at,
                self.boot_stop_at,
                grace,
                self.failing,
                self.catch_up_at,
                self.asks.next_deadline(),
                // The next proof of contact, and the end of the last: a
                // host that reads readiness has to look again then. Once
                // the last has run out there is nothing left to look at,
                // and a time that is past would have the host spin for
                // as long as the node is cut off.
                (self.status == Status::Running && self.freshness.is_none())
                    .then_some(self.freshness_at),
                self.fresh_until()
                    .filter(|until| self.status == Status::Running && self.now < *until),
            ])
            .flatten()
            .min()
    }

    /// Admits one publish. Its outcome is collected with
    /// [`take_acks`](Self::take_acks). What it leads to for anything else
    /// waits for the next [`turn`](Self::turn) or [`poll`](Self::poll).
    pub fn publish(&mut self, token: Token, publish: Publish) {
        let budget = self.config.admission_budget_ms;
        self.publish_within(token, publish, budget);
    }

    /// Admits one publish that has `budget_ms` left of the time it may
    /// wait for admission: what the host's queue did not use up.
    pub fn publish_within(&mut self, token: Token, publish: Publish, budget_ms: u64) {
        self.tick();
        self.admit(token, publish, Some(budget_ms));
        self.settle();
    }

    // Hands a publish to the sequencer of its shard: the one in this
    // process, or the one another node runs. `forward` is the admission
    // time left for a publish that may still be handed on. One that was
    // handed over already is not passed on again: two nodes that each
    // think the other sequences would send it round for ever.
    fn admit(&mut self, token: Token, publish: Publish, forward: Option<u64>) {
        if self.status != Status::Running {
            self.refuse(token, "not_running", PublishError::ShardUnavailable);
            return;
        }
        // A publish a client brought to this node is turned away while
        // the node cannot prove it is in contact with the cluster. One
        // that another node took and handed over was admitted there.
        if forward.is_some() && !self.in_contact(self.now) {
            self.refuse(token, "no_contact", PublishError::ShardUnavailable);
            return;
        }
        let shard = shard_of(&publish.queue, self.view.cluster.shard_count);
        let current = self.view.shard(shard).and_then(|shard| shard.current());
        let (now, wall_ms) = (self.now, self.wall_ms);
        let me = self.config.node;
        let local = self
            .process
            .as_mut()
            .zip(current)
            .and_then(|(process, epoch)| process.sequencers.get_mut(&epoch.key));
        if let Some(sequencer) = local {
            let mut out = Vec::new();
            let key = sequencer.key();
            sequencer.set_full(self.full);
            self.numbers.takes(token, now);
            sequencer.publish(now, wall_ms, token, publish, &mut out);
            self.stamped_ms = self.stamped_ms.max(sequencer.newest_ms());
            self.route_sequencer(key, out);
            return;
        }
        // No sequencer for the current epoch runs here.
        let elsewhere = current
            .map(|epoch| epoch.sequencer.node)
            .filter(|node| *node != me);
        let (Some(to), Some(budget_ms)) = (elsewhere, forward) else {
            self.refuse(token, "no_sequencer", PublishError::ShardUnavailable);
            return;
        };
        if self.forwards.len() >= MAX_FORWARDS {
            self.refuse(token, "full", PublishError::CapacityExhausted);
            return;
        }
        self.forward_seq += 1;
        let id = self.forward_seq;
        self.forwards.insert(
            id,
            Forwarding {
                token,
                link: None,
                made: now,
            },
        );
        self.outbound.push(Outbound::To {
            to,
            class: LinkClass::Data,
            message: PeerMessage::Forward(Forward {
                id,
                publish,
                budget_ms,
            }),
        });
    }

    // Turns away a publish that no sequencer had.
    fn refuse(&mut self, token: Token, why: &str, error: PublishError) {
        self.numbers.refuse(why);
        self.ack(token, Err(error));
    }

    // Settles a publish that was meant for the sequencer of another node, if
    // it is not settled yet. `how` is what the numbers have for it.
    fn end_forward(&mut self, id: u64, how: &str, result: Result<PublishAck, PublishError>) {
        if let Some(forward) = self.forwards.remove(&id) {
            self.numbers.forward(how);
            self.ack(forward.token, result);
        }
    }

    // Records the outcome of a publish for whoever asked: the host, or
    // the node that handed the publish over.
    fn ack(&mut self, token: Token, result: Result<PublishAck, PublishError>) {
        match self.taken.remove(&token) {
            Some((origin, id)) => self.outbound.push(Outbound::Reply {
                origin,
                message: PeerMessage::Forwarded(Forwarded { id, result }),
            }),
            None if token & TAKEN == 0 => self.acks.push((token, result)),
            // Its link went away, and with it whoever waited.
            None => {}
        }
    }

    // Whether the node still deals with other nodes. It does through a
    // graceful stop, until its store is asked to close: the seals of its
    // epochs come in that time. A node that failed or halted says nothing
    // more, because nothing it could say is known to be true.
    fn takes_peers(&self) -> bool {
        !self.is_over()
            && self.failing.is_none()
            && self.shutdown.is_none()
            && self.process.is_some()
    }

    /// Takes one message from another node. `origin` is the link it
    /// arrived on, which the transport has authenticated. Messages
    /// between registry handles are not for the core and are ignored
    /// here. What it leads to for the recoveries and for the reads that wait
    /// is left to the next [`turn`](Self::turn) or [`poll`](Self::poll), so
    /// that many messages share it.
    pub fn peer(&mut self, origin: Origin, message: PeerMessage) {
        self.peer_after(origin, message, Duration::ZERO);
    }

    /// Takes one message from another node that waited `waited` between
    /// its arrival at this node and now. A publish handed over is charged
    /// that wait: its time for admission ran while it sat in a queue
    /// here, as it did in the queue of the node that took it.
    pub fn peer_after(&mut self, origin: Origin, message: PeerMessage, waited: Duration) {
        self.tick();
        if !self.takes_peers() || origin.link == LOCAL_LINK {
            return;
        }
        let now = self.now;
        let generation = self.view.active_generation();
        // A peer whose boot is not applied is no incarnation. It speaks
        // for no assignment and is asked for none.
        let Some(sender) = generation.and_then(|generation| origin.peer.incarnation(generation))
        else {
            return;
        };
        // A boot that was banned with an epoch it held may still run, and
        // so may a node that was blocked or removed. Nothing it says is
        // evidence of anything and it is owed no answer. The transport
        // closes its links when it learns of that, and what was on its way
        // before arrives here.
        if self.view.is_shut_out(sender) {
            return;
        }
        match message {
            // A request arrives on a link its sender dialed, of the class
            // the seam gives it. The replica checks that for what it
            // takes; a stop is for a sequencer.
            PeerMessage::Request(Request::Stop(stop)) => {
                if origin.dialed || origin.class != LinkClass::Control {
                    return;
                }
                let Some(process) = &mut self.process else {
                    return;
                };
                let mut out = Vec::new();
                match process.sequencers.get_mut(&stop.key) {
                    Some(sequencer) => sequencer.on_stop(origin.peer.node, stop, &mut out),
                    None => {
                        if let Some(reply) = self.absent(&stop) {
                            self.outbound.push(Outbound::Reply {
                                origin,
                                message: PeerMessage::Reply(reply),
                            });
                        }
                    }
                }
                // A sequencer answers a stop at once or not at all, so
                // the link the stop came on is at hand for the answer.
                let (answers, rest): (Vec<_>, Vec<_>) = out
                    .into_iter()
                    .partition(|output| matches!(output, sequencer::Output::Reply { .. }));
                for answer in answers {
                    if let sequencer::Output::Reply { reply, .. } = answer {
                        self.outbound.push(Outbound::Reply {
                            origin,
                            message: PeerMessage::Reply(reply),
                        });
                    }
                }
                self.route_sequencer(stop.key, rest);
            }
            PeerMessage::Request(request) => {
                if let Request::Fetch(Fetch { call, .. }) | Request::Count(Count { call, .. }) =
                    &request
                {
                    self.share_commit(call.key);
                }
                let Some(process) = &mut self.process else {
                    return;
                };
                let may_commit = matches!(request, Request::Store(_) | Request::Commit(_));
                let mut out = Vec::new();
                process
                    .replica
                    .on_request(&mut self.store, now, origin, request, &mut out);
                self.route_replica(out);
                // A store or a commit may have moved what this member
                // knows as committed, which a waiting read goes by.
                self.reads_due |= may_commit;
            }
            PeerMessage::Reply(reply) => {
                // A durability report travels on a link its sender
                // dialed. Everything else answers a request of this
                // node, on the link this node dialed for it.
                // Each on the class of link its request went out on.
                let placed = match &reply {
                    Reply::Durable { .. } => !origin.dialed && origin.class == LinkClass::Data,
                    Reply::Store { .. } => origin.dialed && origin.class == LinkClass::Data,
                    Reply::Range(answer) if answer.call.id & (REPLICA_CALLS | READ_CALLS) != 0 => {
                        origin.dialed && origin.class == LinkClass::Bulk
                    }
                    _ => origin.dialed && origin.class == LinkClass::Control,
                };
                if !placed || !speaks_for(sender, &reply) {
                    return;
                }
                self.has_answered(sender.node, &reply);
                // The replica numbers its own calls apart from everybody
                // else's, and takes their answers itself.
                if let Reply::Range(answer) = &reply
                    && answer.call.id & REPLICA_CALLS != 0
                {
                    self.pulls.remove(&answer.call.id);
                    let mut out = Vec::new();
                    if let Some(process) = &mut self.process {
                        process
                            .replica
                            .on_reply(&mut self.store, now, origin, reply, &mut out);
                    }
                    self.route_replica(out);
                    self.settle();
                    return;
                }
                if let Reply::Range(answer) = &reply
                    && answer.call.id & READ_CALLS != 0
                {
                    let answer = (**answer).clone();
                    self.on_fetched(answer.call.id, answer.result);
                    self.settle();
                    return;
                }
                self.work.push_back(match reply {
                    Reply::Store { .. } | Reply::Durable { .. } => Work::ToSequencer(reply),
                    other => Work::ToCoordinator(other),
                });
            }
            PeerMessage::Forward(forward) => {
                if origin.dialed || origin.class != LinkClass::Data {
                    return;
                }
                self.taken_seq += 1;
                let token = TAKEN | self.taken_seq;
                self.taken.insert(token, (origin, forward.id));
                let waited_ms = charged_ms(waited);
                // Its time for admission is used up, or too many wait here
                // already. No position is assigned.
                if forward.budget_ms <= waited_ms {
                    self.refuse(token, "late", PublishError::CapacityExhausted);
                } else if self.taken.len() > MAX_FORWARDS {
                    self.refuse(token, "full", PublishError::CapacityExhausted);
                } else {
                    self.admit(token, forward.publish, None);
                }
            }
            PeerMessage::Forwarded(Forwarded { id, result }) => {
                // Only the connection the publish left on can settle it.
                if origin.dialed
                    && origin.class == LinkClass::Data
                    && self
                        .forwards
                        .get(&id)
                        .is_some_and(|forward| forward.link == Some(origin.link))
                {
                    let how = match &result {
                        Ok(ack) if ack.duplicate => "duplicate",
                        Ok(_) => "stored",
                        Err(PublishError::UnknownOutcome) => "unknown_outcome",
                        Err(_) => "refused",
                    };
                    self.end_forward(id, how, result);
                }
            }
            PeerMessage::AskCommit(AskCommit { id, key }) => {
                if origin.dialed || origin.class != LinkClass::Data {
                    return;
                }
                let current = self.view.shard(key.shard).and_then(|shard| shard.current);
                let sequencer = self
                    .process
                    .as_ref()
                    .filter(|_| current == Some(key))
                    .and_then(|process| Some((process.boot, process.sequencers.get(&key)?)));
                let report = sequencer.map(|(boot, sequencer)| CommitReport {
                    key,
                    sequencer: boot,
                    committed: sequencer.committed(),
                });
                self.outbound.push(Outbound::Reply {
                    origin,
                    message: PeerMessage::Commits(Commits { id, report }),
                });
            }
            PeerMessage::Commits(Commits { id, report }) => {
                // Only the sequencer itself can say what it committed.
                if origin.dialed
                    && origin.class == LinkClass::Data
                    && let Some(report) = report.filter(|report| report.sequencer == sender)
                {
                    self.on_commits(id, report);
                }
            }
            PeerMessage::Registry(_) => {}
        }
        self.settle();
    }

    /// The transport took `message` and queued it on the connection
    /// `origin`. A publish on its way to its sequencer is bound to that
    /// connection from here on.
    pub fn sent(&mut self, message: &Outbound, origin: Origin) {
        if let Outbound::To {
            message: PeerMessage::Forward(Forward { id, .. }),
            ..
        } = message
            && let Some(forward) = self.forwards.get_mut(id)
        {
            forward.link = Some(origin.link);
        }
        // An answer to what this node asks to close an epoch comes back
        // on the connection the call left on. It is noted which, so that it
        // is known when none can come any more.
        if let Outbound::To {
            to,
            message: PeerMessage::Request(request),
            ..
        } = message
        {
            self.asks.sent(*to, request, origin.link);
        }
        if let Outbound::To {
            message: PeerMessage::Request(request @ (Request::Verify(_) | Request::Repair(_))),
            ..
        } = message
            && let Some(process) = &mut self.process
        {
            process.coordinator.on_sent(request, origin.link);
        }
        if let Outbound::To {
            message:
                PeerMessage::Request(
                    Request::Fetch(Fetch { call, .. }) | Request::Count(Count { call, .. }),
                ),
            ..
        } = message
        {
            if let Some(pull) = self.pulls.get_mut(&call.id) {
                pull.link = Some(origin.link);
            }
            for (id, link, _) in self.calls() {
                if id == call.id {
                    *link = Some(origin.link);
                }
            }
        }
    }

    /// A link is up. What its predecessor may have lost and nothing else
    /// would repeat is sent again.
    pub fn peer_up(&mut self, origin: Origin) {
        self.tick();
        if !self.takes_peers() || !origin.dialed || origin.class != LinkClass::Data {
            return;
        }
        let Some(peer) = self
            .view
            .active_generation()
            .and_then(|generation| origin.peer.incarnation(generation))
        else {
            return;
        };
        self.each_sequencer(|sequencer, out| sequencer.on_link_up(peer, out));
        self.settle();
    }

    /// A link is gone. What was sent on it and not answered will not be
    /// answered there.
    pub fn peer_down(&mut self, origin: Origin) {
        self.tick();
        // A publish that left on that connection was dispatched and may
        // have been appended. Nobody can say now.
        let lost: Vec<u64> = self
            .forwards
            .iter()
            .filter(|(_, forward)| forward.link == Some(origin.link))
            .map(|(id, _)| *id)
            .collect();
        for id in lost {
            self.end_forward(id, "link_lost", Err(PublishError::UnknownOutcome));
        }
        // A publish taken over that link has nobody waiting any more. It
        // runs to its end here all the same.
        self.taken.retain(|_, (from, _)| from.link != origin.link);
        self.asks.link_down(origin.peer.node, origin.link);
        // What this node asked over that connection to close an epoch
        // is answered there or not at all, so not any more. The
        // coordinator asks again soon instead of waiting out the time it
        // had given.
        if let Some(process) = &mut self.process {
            process.coordinator.on_link_down(self.now, origin.link);
        }
        // A page asked for over it does not come any more either.
        let on_it = self
            .calls()
            .filter(|(_, link, _)| **link == Some(origin.link));
        let cut: Vec<u64> = on_it.map(|(id, ..)| id).collect();
        for id in cut {
            self.on_fetched(id, Err(RangeError::Unfinished));
        }
        let cut: Vec<u64> = self
            .pulls
            .iter()
            .filter(|(_, pull)| pull.link == Some(origin.link))
            .map(|(id, _)| *id)
            .collect();
        for id in cut {
            self.pull_lost(id);
        }
    }

    // The calls to other nodes that a read, a scan or a count waits for: the
    // number, the connection it left on, and until when an answer counts.
    fn calls(&mut self) -> impl Iterator<Item = (u64, &mut Option<u64>, MonoTime)> {
        let reads = self.reads.values_mut();
        let reads = reads.filter_map(|read| read.waiting.as_mut().map(|(from, _)| from));
        let scans = self.id_scans.values_mut();
        let scans = scans.filter_map(|scan| scan.reading.as_mut().map(|(from, ..)| from));
        let counts = self.counts.values_mut().flat_map(Counting::waiting);
        reads
            .chain(scans)
            .chain(counts)
            .filter_map(|from| match from {
                Fetching::Store { .. } => None,
                Fetching::Peer {
                    id, link, until, ..
                } => Some((*id, link, *until)),
            })
    }

    // A page that the replica asked for does not come. It hears so as if
    // the other node had turned it away, and goes on to its next source.
    // Left to itself it waits as long as a whole copy may take, and makes
    // no other in that time.
    fn pull_lost(&mut self, id: u64) {
        let (Some(pull), now) = (self.pulls.remove(&id), self.now) else {
            return;
        };
        let origin = Origin {
            peer: PeerId {
                node: pull.call.to.node,
                boot: Some(pull.call.to.boot_slot),
            },
            class: LinkClass::Bulk,
            dialed: true,
            link: pull.link.unwrap_or(LOCAL_LINK),
        };
        let reply = Reply::Range(Box::new(RangeReply {
            call: pull.call,
            result: Err(RangeError::Busy),
        }));
        let mut out = Vec::new();
        if let Some(process) = &mut self.process {
            process
                .replica
                .on_reply(&mut self.store, now, origin, reply, &mut out);
        }
        self.route_replica(out);
    }

    /// The transport could not take `message`: its queue was full, or the
    /// link was down. The machines repeat what matters on their own
    /// timers. A publish that never left is refused, which its client may
    /// simply retry.
    pub fn send_failed(&mut self, message: Outbound) {
        self.tick();
        let now = self.now;
        if let Outbound::To {
            to,
            message: PeerMessage::Request(request),
            ..
        } = &message
        {
            self.asks.unsent(now, *to, request);
        }
        match message {
            Outbound::To {
                message: PeerMessage::Forward(Forward { id, .. }),
                ..
            } => {
                self.end_forward(id, "not_sent", Err(PublishError::ShardUnavailable));
            }
            // A store or a commit that did not leave told its member
            // nothing. The sequencer owes it again, on a timer of its
            // own: nothing else would repeat a commit, and a store would
            // otherwise wait until the member counts as silent.
            Outbound::To {
                message: PeerMessage::Request(request @ (Request::Store(_) | Request::Commit(_))),
                ..
            } => {
                let key = match &request {
                    Request::Store(store) => store.member.key,
                    Request::Commit(commit) => commit.member.key,
                    _ => return,
                };
                if let Some(sequencer) = self
                    .process
                    .as_mut()
                    .and_then(|process| process.sequencers.get_mut(&key))
                {
                    sequencer.on_unsent(now, &request);
                }
            }
            // A verification or a copy that did not leave told its
            // holder nothing either, and the holder may need minutes for
            // one that does: the coordinator is told, so that it does
            // not wait that long for an answer that cannot come.
            Outbound::To {
                message:
                    PeerMessage::Request(
                        request @ (Request::Verify(_)
                        | Request::Repair(_)
                        | Request::Seal(_)
                        | Request::Stop(_)),
                    ),
                ..
            } => {
                if let Some(process) = &mut self.process {
                    process.coordinator.on_unsent(now, &request);
                }
            }
            // Whoever asked for a page goes to the next holder at once.
            Outbound::To {
                message: PeerMessage::Request(Request::Fetch(fetch)),
                ..
            } if fetch.call.id & REPLICA_CALLS != 0 => self.pull_lost(fetch.call.id),
            Outbound::To {
                message:
                    PeerMessage::Request(
                        Request::Fetch(Fetch { call, .. }) | Request::Count(Count { call, .. }),
                    ),
                ..
            } => self.on_fetched(call.id, Err(RangeError::Unfinished)),
            _ => {}
        }
    }

    /// What is to be sent to other nodes since the last call, in order.
    /// A publish on its way to another node is charged the time it
    /// waited here since it was handed over, up to this call, and one
    /// that has none left does not leave: nothing was assigned, and its
    /// publisher is told. The caller hands the batch on without waiting.
    pub fn take_outbound(&mut self) -> Vec<Outbound> {
        self.tick();
        let now = self.now;
        for call in self.asks.unheard(now) {
            if let Some(process) = &mut self.process {
                process.coordinator.on_left(now, &call);
            }
        }
        loop {
            let process = self.process.as_mut();
            let coordinator = process.map(|process| &mut process.coordinator);
            let wanted = |request: &Request| {
                let coordinator = coordinator.as_ref();
                coordinator.is_some_and(|coordinator| coordinator.waits_for(request))
            };
            let Some((to, request)) = self.asks.next(now, wanted) else {
                break;
            };
            if let (Some(coordinator), Some(call)) = (coordinator, call_in(&request)) {
                coordinator.on_left(now, call);
            }
            self.ask(to, request);
        }
        let mut batch = std::mem::take(&mut self.outbound);
        let mut late = Vec::new();
        batch.retain_mut(|outbound| {
            let Outbound::To {
                message: PeerMessage::Forward(forward),
                ..
            } = outbound
            else {
                return true;
            };
            let Some(made) = self.forwards.get(&forward.id).map(|known| known.made) else {
                // Its wait already ended. Nobody waits for it.
                return false;
            };
            let waited = charged_ms(now.saturating_since(made));
            if waited >= forward.budget_ms {
                late.push(forward.id);
                return false;
            }
            forward.budget_ms -= waited;
            true
        });
        for id in late {
            self.end_forward(id, "late", Err(PublishError::CapacityExhausted));
        }
        batch
    }

    /// Outcomes of publishes since the last call.
    pub fn take_acks(&mut self) -> Vec<(Token, Result<PublishAck, PublishError>)> {
        std::mem::take(&mut self.acks)
    }

    /// Asks for the applied registry state with everything in it that
    /// was decided before this call. The answer comes with
    /// [`take_answers`](Self::take_answers).
    pub fn fresh_view(&mut self, ask: AskId) {
        self.tick();
        if self.is_over() || self.asks() >= MAX_ASKS {
            self.answers.push((ask, Answer::View(Err(NotReady))));
            return;
        }
        self.fresh_next.push(Question::View(ask));
        self.prove_fresh();
    }

    /// Stops for good, because this node was removed. The registry does not
    /// tell it: one that is removed has no vote, and the voters close its
    /// links the moment they know.
    pub fn removed(&mut self) {
        self.tick();
        self.halt(HaltReason::Removed);
    }

    /// Another node turned this one away as blocked. The voters close the
    /// links of a blocked node before it hears of it from the registry, and its
    /// clients would wait for as long as it still counts on them. The other one
    /// may just as well be behind, so all that this does is to ask for a new
    /// proof of contact.
    pub fn turned_away(&mut self) {
        self.tick();
        if self.turned_away <= self.fresh_from {
            self.turned_away = Some(self.now);
        }
        self.freshness_at = self.now;
        self.tick();
    }

    /// Proposes one command an admin issued as `caller` and reports what
    /// the registry made of it. A command that names no author, or
    /// another one, is not proposed.
    ///
    /// Nor is a removal while a voter from before the ones in force can
    /// still be needed: the node may be such a voter, and it would be gone
    /// for good. The registry cannot tell when it applies the command, and
    /// every node is told. What this one was told counts only once it knows
    /// which voters are in force.
    pub fn admin(&mut self, ask: AskId, caller: ClientKey, command: Command) {
        if !matches!(command, Command::Remove { .. }) && command.admin_key() == Some(caller) {
            return self.propose(ask, command);
        }
        self.ask_first(ask, caller, command, Question::Removal);
    }

    /// Reports what the registry would make of one command of `caller`,
    /// checked like [`admin`](Self::admin), and proposes nothing.
    pub fn rehearse(&mut self, ask: AskId, caller: ClientKey, command: Command) {
        self.ask_first(ask, caller, command, Question::Rehearsal);
    }

    // Has `command` wait for a state that is fresh.
    fn ask_first(
        &mut self,
        ask: AskId,
        caller: ClientKey,
        command: Command,
        question: fn(AskId, Box<Command>) -> Question,
    ) {
        self.tick();
        let refused = if command.admin_key() != Some(caller) {
            AdminError::NotAdmin
        } else if self.is_over() || self.asks() >= MAX_ASKS {
            AdminError::NotReady
        } else {
            self.fresh_next.push(question(ask, Box::new(command)));
            self.prove_fresh();
            return;
        };
        self.answers.push((ask, Answer::Outcome(Err(refused))));
    }

    /// Proposes one command of this node's own and reports what the
    /// registry made of it.
    pub fn propose(&mut self, ask: AskId, command: Command) {
        self.tick();
        if self.is_over() || self.asks() >= MAX_ASKS {
            let refused = Answer::Outcome(Err(AdminError::NotReady));
            self.answers.push((ask, refused));
            return;
        }
        let request = self.registry.submit(vec![command]);
        self.proposed.insert(request, ask);
    }

    /// Answers to questions to the registry since the last call. A node
    /// that is over answers everything that still waits: a view is not to
    /// be had, and a command that was proposed may have applied.
    pub fn take_answers(&mut self) -> Vec<(AskId, Answer)> {
        if self.is_over() {
            let waiting = self
                .fresh
                .take()
                .into_iter()
                .flat_map(|(_, asks)| asks)
                .chain(std::mem::take(&mut self.fresh_next));
            for ask in waiting {
                match ask {
                    Question::View(ask) => {
                        self.answers.push((ask, Answer::View(Err(NotReady))));
                    }
                    Question::Rehearsal(ask, _) | Question::Removal(ask, _) => {
                        self.not_proposed(ask);
                    }
                    // These have ended with the others of their kind.
                    Question::Cursor(_) | Question::Count(_) => {}
                }
            }
            for (_, ask) in std::mem::take(&mut self.rehearsed) {
                self.not_proposed(ask);
            }
            for (_, ask) in std::mem::take(&mut self.proposed) {
                let unknown = Answer::Outcome(Err(AdminError::UnknownOutcome));
                self.answers.push((ask, unknown));
            }
        }
        std::mem::take(&mut self.answers)
    }

    /// What whoever runs the node has to be told, since the last call.
    pub fn take_alerts(&mut self) -> Vec<Alert> {
        // A node that is over takes nothing further from the registry.
        // What the registry had still to say of a state that differs is
        // told all the same: it says it once.
        if self.is_over() {
            self.keep_differences();
        }
        for alert in &self.alerts {
            self.numbers.alert(alert);
        }
        std::mem::take(&mut self.alerts)
    }

    /// The same, for a host that is about to let go of the node. The
    /// registry is ended first: it may find a difference while the node
    /// stops, after the last look anybody took, and nobody would hear of
    /// that one again.
    pub fn last_alerts(&mut self) -> Vec<Alert> {
        self.registry.close();
        self.keep_differences();
        for alert in &self.alerts {
            self.numbers.alert(alert);
        }
        std::mem::take(&mut self.alerts)
    }

    // Takes everything the registry has to say and keeps what it says of
    // states that differ. Only for a node that acts on nothing else any
    // more.
    fn keep_differences(&mut self) {
        while let Some(event) = self.registry.poll() {
            if let RegistryEvent::DigestDiffers { node, own, theirs } = event {
                self.alerts.push(Alert::DigestDiffers { node, own, theirs });
            }
        }
    }

    /// What the registry wants asked of other nodes' addresses since the
    /// last call. Each is answered with [`probed`](Self::probed), also
    /// when nobody could be asked.
    pub fn take_probes(&mut self) -> Vec<Probe> {
        std::mem::take(&mut self.probes)
    }

    /// Answers a probe: who answered under the node's key, or `None`
    /// when nobody did or another key answered.
    pub fn probed(&mut self, probe: u64, answer: Option<PeerId>) {
        self.tick();
        if !self.is_over() {
            self.registry.probed(probe, answer);
        }
    }

    fn asks(&self) -> usize {
        let covered = self.fresh.as_ref().map_or(0, |(_, asks)| asks.len());
        covered + self.fresh_next.len() + self.proposed.len() + self.rehearsed.len()
    }

    // Asks for the next barrier, if questions wait and none is in flight.
    fn prove_fresh(&mut self) {
        if self.fresh.is_none() && !self.fresh_next.is_empty() {
            let request = self.registry.read_barrier(self.now);
            self.fresh = Some((request, std::mem::take(&mut self.fresh_next)));
        }
    }

    // The barrier for fresh views ended: with proof, or without.
    fn fresh_ended(&mut self, proved: bool) {
        let Some((_, asks)) = self.fresh.take() else {
            return;
        };
        for ask in asks {
            match ask {
                Question::View(ask) => {
                    let view = proved.then(|| Arc::clone(&self.view)).ok_or(NotReady);
                    self.answers.push((ask, Answer::View(view)));
                }
                Question::Rehearsal(ask, command) if proved => {
                    let request = self.registry.rehearse(*command);
                    self.rehearsed.insert(request, ask);
                }
                // What it would have to wait for is nothing to tell somebody
                // who may not ask. Nor is it proposed for the registry to
                // refuse: the key can be an admin's by the time it lands, and
                // nobody has looked at the voters then.
                Question::Removal(ask, command) if proved && !self.is_by_admin(&command) => {
                    let refused = Answer::Outcome(Ok(Err(Rejected::NotPermitted)));
                    self.answers.push((ask, refused));
                }
                // The command can land in the very slot from which on it is
                // no voter any more, and the registry then has nothing
                // against it. But who holds all is known of the voters before
                // that slot, and those after it can still need this one.
                Question::Removal(ask, command) if proved && self.still_votes(&command) => {
                    let refused = Answer::Outcome(Ok(Err(Rejected::StillVotes)));
                    self.answers.push((ask, refused));
                }
                Question::Removal(ask, command) if proved && self.voters_hold_all => {
                    self.propose(ask, *command);
                }
                Question::Rehearsal(ask, _) | Question::Removal(ask, _) => {
                    self.not_proposed(ask);
                }
                Question::Cursor(id) => {
                    if let Some(opening) = self.doubted.remove(&id) {
                        match proved {
                            true => self.open_read(id, opening),
                            // Nobody can say that the cursor is wrong.
                            false => self.end_read(id, Err(ReadError::Unavailable)),
                        }
                    }
                }
                Question::Count(id) => self.begin_count(id, proved),
            }
        }
        self.prove_fresh();
    }

    fn is_by_admin(&self, command: &Command) -> bool {
        let Command::Remove { by, .. } = command else {
            return false;
        };
        self.view.permissions(by).contains(Permissions::ADMIN)
    }

    // Whether `command` removes a node that is a voter, or is to be one.
    fn still_votes(&self, command: &Command) -> bool {
        let Command::Remove { node, .. } = command else {
            return false;
        };
        let cluster = &self.view.cluster;
        let next = cluster.change.iter().flat_map(|change| &change.voters);
        let mut voters = cluster.voters.iter().chain(next);
        let known = self.view.nodes.get(node);
        known.is_some_and(|known| voters.any(|voter| *voter == known.replica))
    }

    /// What a publisher to `queue` may learn before it publishes.
    pub fn publish_info(&self, queue: &QueueName) -> Result<PublishInfo, PublishError> {
        let now = self.now.max(self.clock.now());
        let generation = self
            .view
            .active_generation()
            .ok_or(PublishError::ShardUnavailable)?;
        let shard_id = shard_of(queue, self.view.cluster.shard_count);
        let shard = self
            .view
            .shard(shard_id)
            .ok_or(PublishError::ShardUnavailable)?;
        let current = shard.current();
        let sequencer = self
            .process
            .as_ref()
            .zip(shard.current)
            .and_then(|(process, key)| process.sequencers.get(&key));
        // Another node sequences the shard: this one hands publishes to it
        // and goes by what the registry shows of it.
        let elsewhere = sequencer.is_none()
            && current.is_some_and(|epoch| {
                epoch.sequencer.node != self.config.node
                    && self
                        .view
                        .nodes
                        .get(&epoch.sequencer.node)
                        .is_some_and(|node| node.up)
            });
        // A full disk stops a shard only if it cannot go elsewhere. If it can,
        // the next publish is what makes it go, so nobody may wait for that.
        // This node knows of its own disk before the record does.
        let me = self.config.node;
        let is_full = |node: NodeId| {
            let known = self.view.nodes.get(&node);
            known.is_some_and(|node| node.full) || (self.full && node == me)
        };
        let has_place = match self.full {
            true => self.view.has_place_besides(me),
            false => self.view.has_place(),
        };
        let mut members = current.iter().flat_map(|epoch| &epoch.replicas);
        let is_stuck = !has_place && members.any(|member| is_full(member.node));
        // A sequencer that has asked for its own replacement issues no more
        // positions, though its epoch is still the current one.
        let ready = self.is_ready()
            && !is_stuck
            && (sequencer.is_some_and(Sequencer::is_active) || elsewhere)
            && shard.store_gate.is_some();
        // The sequencer knows more than the registry shows: it may still be
        // waiting out a window for history it could not load.
        let id_ready = ready
            && match sequencer {
                Some(sequencer) => sequencer.ids_ready(now),
                // What the other sequencer knows of its own table is not
                // known here. That every earlier epoch is recovered and no
                // hold runs is the least it needs.
                None => shard.id_hold.is_none() && shard.unresolved().next().is_none(),
            };
        Ok(PublishInfo {
            generation,
            shard: shard_id,
            epoch: current.map(|epoch| epoch.key.epoch),
            dedup_window_ms: current.map_or(self.view.cluster.settings.dedup_window_ms, |epoch| {
                epoch.dedup_window_ms
            }),
            ready,
            id_ready,
            max_payload: self.view.cluster.max_payload,
            admission_budget_ms: self.config.admission_budget_ms,
        })
    }

    /// Starts one read. Its batch is collected with
    /// [`take_reads`](Self::take_reads).
    pub fn read(&mut self, id: ReadId, request: ReadRequest) {
        self.tick();
        if self.status != Status::Running || !self.in_contact(self.now) {
            self.finished.push((id, Err(ReadError::Unavailable)));
            return;
        }
        let deadline = self.now + Duration::from_millis(request.wait_ms);
        #[cfg(test)]
        self.asked.insert(id, (request.clone(), (None, 0)));
        let opening = Opening {
            request,
            deadline,
            fresh: false,
        };
        self.open_read(id, opening);
    }

    // What is committed in an epoch this node has no part in, its
    // sequencer says. Without that nothing of the epoch is released here,
    // and a read from its end would start too early.
    fn open_read(&mut self, id: ReadId, opening: Opening) {
        let queue = &opening.request.queue;
        let shard = shard_of(queue, self.view.cluster.shard_count);
        if self.outside(shard).is_some() {
            let asked = self.ask_commit(shard, None);
            let asking = Asking {
                shard,
                id: asked,
                again: self.now + ASK_COMMIT_AGAIN,
                until: opening.deadline.max(self.now + STORE_READ_BUDGET),
                opening,
            };
            self.asking.insert(id, asking);
            return;
        }
        self.start_read(id, opening, None);
    }

    // Starts a read for which it is known what is committed: by this node
    // itself, or as `reported`.
    fn start_read(&mut self, id: ReadId, opening: Opening, reported: Option<(EpochKey, Offset)>) {
        let Opening {
            request,
            deadline,
            fresh,
        } = opening;
        let shard_id = shard_of(&request.queue, self.view.cluster.shard_count);
        let Some(shard) = self.view.shard(shard_id) else {
            self.finished.push((id, Err(ReadError::Unavailable)));
            return;
        };
        let committed = self.committed_for(shard_id, reported);
        #[cfg(test)]
        if let Some((_, trim)) = self.asked.get_mut(&id) {
            *trim = (shard.trim, shard.trim_ms);
        }
        match Reader::new(request.clone(), &self.view, shard, committed) {
            Ok(reader) => {
                let reader = reader.limit_local(self.vouched(shard));
                self.reads.insert(
                    id,
                    Read {
                        reader,
                        shard: shard_id,
                        waiting: None,
                        deadline,
                        reported,
                        ask: None,
                        failed: (None, BTreeSet::new()),
                        #[cfg(test)]
                        short: false,
                    },
                );
                self.step_read(id);
            }
            // A node that is up to date may have given the cursor out, and
            // this one can be behind it. Before it turns the cursor away
            // it makes sure that it is not.
            Err(ReadError::InvalidCursor | ReadError::HistoryUnavailable)
                if !fresh && self.asks() < MAX_ASKS =>
            {
                let opening = Opening {
                    request,
                    deadline,
                    fresh: true,
                };
                self.doubted.insert(id, opening);
                self.fresh_next.push(Question::Cursor(id));
                self.prove_fresh();
            }
            Err(ReadError::InvalidCursor | ReadError::HistoryUnavailable) if !fresh => {
                self.end_read(id, Err(ReadError::Unavailable));
            }
            Err(error) => self.end_read(id, Err(error)),
        }
    }

    // How far this node can vouch for each epoch of `shard` that has its
    // only copy here. It ends there for a reader. Of any other epoch the
    // rest is somewhere else.
    fn vouched(&self, shard: &ShardView) -> BTreeMap<EpochKey, Offset> {
        let alone = shard.epochs.iter().filter(|e| e.replicas.len() == 1);
        let saved = alone.filter_map(|e| Some((e.key, *self.saved_commits.get(&e.key)?)));
        saved.collect()
    }

    // Whether a read stops at `at` because this node has the only copy of an
    // epoch and cannot vouch for more of it, whatever the registry knows.
    #[cfg(test)]
    fn vouches_no_further(&self, shard: ShardId, at: Cursor) -> bool {
        let Some(shard) = self.view.shard(shard) else {
            return false;
        };
        self.vouched(shard).into_iter().any(|(key, offset)| {
            let end = Cursor::At {
                generation: key.generation,
                epoch: key.epoch,
                offset,
            };
            at == end
                && shard.current != Some(key)
                && shard.epoch(key).is_some_and(|epoch| {
                    epoch.phase != Phase::Recovered && offset < epoch.committed_prefix
                })
        })
    }

    /// Batches of reads that finished since the last call.
    pub fn take_reads(&mut self) -> Vec<(ReadId, Result<ReadBatch, ReadError>)> {
        for (_, result) in &self.finished {
            self.numbers.read(result);
        }
        std::mem::take(&mut self.finished)
    }

    /// Begins a graceful stop: the node reports it, answers the seals that
    /// follow, then flushes and closes its store. A stop asked for while
    /// the node is still booting is kept and carried out as soon as the
    /// boot is through, without the node ever serving. Keep calling
    /// [`poll`](Self::poll) until the status is [`Status::Stopped`] or
    /// [`Status::Halted`].
    pub fn stop(&mut self) {
        self.tick();
        match self.status {
            Status::Running => self.begin_stop(),
            Status::Booting => {
                self.stop_requested = true;
                // Nothing is in flight to wait for, and no boot of this
                // process can be on record: none was asked that was not
                // refused outright.
                if self.boot_request.is_none()
                    && self.opening.is_none()
                    && self.ending.is_none()
                    && !self.boot_ambiguous
                {
                    self.status = Status::Stopped;
                } else {
                    // A boot that applies is taken back in order. If
                    // nobody says what became of it, the stop does not
                    // wait for ever.
                    let grace = Duration::from_millis(self.config.shutdown_seal_grace_ms);
                    self.boot_stop_at.get_or_insert(self.now + grace);
                }
            }
            Status::Stopping | Status::Stopped | Status::BootUnresolved | Status::Halted(_) => {}
        }
    }

    fn begin_stop(&mut self) {
        self.status = Status::Stopping;
        // A batch in the making was not checked against the latest state,
        // and a page of it may still be out. Its reader asks again.
        let asking = std::mem::take(&mut self.asking).into_keys();
        let doubted = std::mem::take(&mut self.doubted).into_keys();
        let reads = std::mem::take(&mut self.reads).into_keys();
        for id in reads.chain(asking).chain(doubted) {
            self.finished.push((id, Err(ReadError::Unavailable)));
        }
        self.end_counts();
        self.end_looks();
        // No new stores from here on. Fences and seals still run, which is
        // what the handoff that follows needs.
        let _ = self.store.submit(StoreOp::Drain, self.now);
        if let Some(process) = &self.process {
            let request = self.registry.submit(vec![Command::Down {
                incarnation: process.boot,
            }]);
            self.down = Some(Down {
                request: Some(request),
                until: None,
            });
        }
        self.settle();
    }

    // Reads the clocks. Time never goes back.
    fn tick(&mut self) {
        self.now = self.now.max(self.clock.now());
        self.wall_ms = self.clock.wall_ms();
    }

    // Whether nothing further happens.
    fn is_over(&self) -> bool {
        self.status.is_over()
    }

    // Stops for good. What was queued is dropped, so nothing is committed
    // or acknowledged on the strength of state that can no longer be
    // trusted. A halt is final: no later event turns it into a clean stop.
    fn halt(&mut self, reason: HaltReason) {
        if self.is_over() {
            return;
        }
        self.status = Status::Halted(reason);
        self.boot_request = None;
        self.boot_retry_at = None;
        self.boot_stop_at = None;
        self.failing = None;
        self.abandon();
    }

    // Lets go of everything in flight and of every answer nobody has
    // taken yet. A success that was true when it was made may no longer
    // be by the time it is handed over: the store that held the record
    // may have dropped it since. Its caller hears nothing and counts the
    // outcome as unknown, which a retry with the same message ID settles.
    // A refusal stays true and is delivered.
    fn abandon(&mut self) {
        self.work.clear();
        self.proposals.clear();
        self.id_scans.clear();
        self.id_scans_failed.clear();
        self.down = None;
        // A publish that left for another node may have been appended
        // there. One that never left was not. One that came from another
        // node ends with this process.
        for (_, forward) in std::mem::take(&mut self.forwards) {
            let outcome = match forward.link {
                Some(_) => PublishError::UnknownOutcome,
                None => PublishError::ShardUnavailable,
            };
            self.numbers.forward("given_up");
            self.acks.push((forward.token, Err(outcome)));
        }
        self.numbers.lose();
        self.taken.clear();
        // Nothing more is said to other nodes, except a refusal, which
        // stays true. Whatever else waits to be sent was true of a node
        // that held its store.
        self.outbound.retain(|outbound| {
            matches!(
                outbound,
                Outbound::Reply {
                    message: PeerMessage::Forwarded(Forwarded { result: Err(_), .. }),
                    ..
                }
            )
        });
        self.acks.retain(|(_, result)| result.is_err());
        for (_, result) in &mut self.finished {
            if result.is_ok() {
                *result = Err(ReadError::Unavailable);
            }
        }
        let asking = std::mem::take(&mut self.asking).into_keys();
        let doubted = std::mem::take(&mut self.doubted).into_keys();
        let reads = std::mem::take(&mut self.reads).into_keys();
        for id in reads.chain(asking).chain(doubted) {
            self.finished.push((id, Err(ReadError::Unavailable)));
        }
        self.end_counts();
        self.end_looks();
    }

    // The store failed a flush: the records of that flush are gone from
    // its buffers, and their epochs are dirty for good. The node stops
    // serving at once. What the store still holds in its other buffer
    // belongs to publishes that were acknowledged too, so the store is
    // closed in order to save them before the node ends. It never ends as
    // a clean stop.
    fn fail(&mut self) {
        if self.is_over() || self.failing.is_some() {
            return;
        }
        self.failing = Some(self.now + STORE_FAIL_GRACE);
        self.status = Status::Stopping;
        self.process = None;
        self.boot_request = None;
        self.boot_retry_at = None;
        self.abandon();
        // Nothing may follow a shutdown that is already on its way.
        if self.shutdown.is_none() {
            let _ = self.store.submit(StoreOp::Drain, self.now);
        }
        self.finish_fail();
    }

    fn finish_fail(&mut self) {
        let Some(until) = self.failing else {
            return;
        };
        if self.is_over() {
            return;
        }
        // The grace covers the whole attempt. Once it has run out the
        // store is asked nothing more, not even a close it would now
        // accept: a failed node ends on time.
        if self.now >= until {
            self.halt(HaltReason::Storage);
            return;
        }
        if self.shutdown.is_some() {
            return;
        }
        match self.store.submit(StoreOp::Shutdown, self.now) {
            Ok(Started::Pending(ticket)) => self.shutdown = Some(ticket),
            // Reads still hold the store. Asked again on the next call.
            Err(StoreError::Busy) => {}
            // Closed at once, or not at all: either way the node is done.
            _ => self.halt(HaltReason::Storage),
        }
    }

    // The commit this node knows for the current epoch of `shard`.
    // The commit of the shard's current epoch as this node knows it: from
    // the sequencer when it runs here, and otherwise from what the
    // sequencer told this node's replica.

    fn committed(&self, shard: ShardId) -> Offset {
        let current = self.view.shard(shard).and_then(|s| s.current);
        let Some((process, key)) = self.process.as_ref().zip(current) else {
            return Offset::ZERO;
        };
        match process.sequencers.get(&key) {
            Some(sequencer) => sequencer.committed(),
            None => process.replica.open_committed(key),
        }
    }

    // Runs until neither the registry, the store nor the machines have
    // anything further to say, or the node is over. The registry has to wait for
    // the next turn if its views take long, as they do with many shards. The
    // next one is there by then, and there would be no end to it. Those that
    // wait become one.
    // Whether the store had something to report is returned.
    fn settle(&mut self) -> bool {
        let mut stored = false;
        while !self.is_over() {
            // The clocks are read after an event is in hand and before it
            // is acted on: whatever it commits or starts is dated no
            // earlier than it happened.
            let news = if self.is_late() {
                None
            } else {
                self.registry.poll()
            };
            if let Some(event) = news {
                let is_view = matches!(event, RegistryEvent::Applied { .. });
                self.tick();
                let began = self.now;
                self.on_registry(event);
                if is_view {
                    self.viewing += self.clock.now().saturating_since(began);
                }
            } else if let Some(event) = self.store.poll() {
                self.tick();
                stored = true;
                self.on_store(event);
            } else if let Some(work) = self.work.pop_front() {
                self.tick();
                self.carry_out(work);
            } else if self.proposals.submit(|it| self.registry.submit(it)) {
                continue;
            } else {
                break;
            }
        }
        self.finish_stop();
        stored
    }

    fn on_registry(&mut self, event: RegistryEvent) {
        if let RegistryEvent::Completed { request, .. }
        | RegistryEvent::Refused { request, .. }
        | RegistryEvent::Unknown { request, .. } = &event
        {
            self.proposals.ended(*request);
        }
        match event {
            RegistryEvent::Applied { view, .. } => {
                self.ticks.observe(self.now, &view);
                self.view = view;
                // It cannot come back under this identity.
                if self.own_state() == Some(NodeState::Removed) {
                    self.halt(HaltReason::Removed);
                    return;
                }
                // A shorter interval can come with a shorter node timeout.
                // The next proof is due by that then, and at once if the last
                // one does not hold for so long any more.
                let every = self.view.cluster.settings.liveness_interval_ms;
                let latest = self.now + Duration::from_millis(every);
                let ends = self.fresh_until().is_some_and(|until| until <= latest);
                let due = if ends { self.now } else { latest };
                self.freshness_at = self.freshness_at.min(due);
                // A boot of this node that this process did not make has
                // taken its place: another process owns the identity now.
                let mine = self
                    .process
                    .as_ref()
                    .map(|process| process.boot)
                    .or(self.opening.map(|(_, boot)| boot));
                let current = self
                    .view
                    .nodes
                    .get(&self.config.node)
                    .and_then(|node| node.boot);
                if let (Some(mine), Some(current)) = (mine, current)
                    && mine.boot_slot != current
                {
                    self.halt(HaltReason::Superseded { by: current });
                    return;
                }
                self.show_view();
            }
            // The view is proved current. The boot is requested from it,
            // and repeated as it is from here on.
            RegistryEvent::Barrier {
                request, started, ..
            } if Some(request) == self.boot_barrier => {
                self.boot_barrier = None;
                // The barrier is also the node's first proof of contact.
                self.in_contact_since(started);
                self.request_boot();
            }
            // No proof: the barrier is asked for again after a pause. A
            // stop that comes while only a barrier is out ends the node
            // at once, so none is waiting here.
            RegistryEvent::Unknown { request, .. } | RegistryEvent::Refused { request, .. }
                if Some(request) == self.boot_barrier =>
            {
                self.boot_barrier = None;
                self.boot_retry_at = Some(self.now + BOOT_RETRY);
            }
            RegistryEvent::Completed {
                request, outcomes, ..
            } if Some(request) == self.boot_request => {
                self.boot_request = None;
                // Nobody knows what became of an earlier one without an answer.
                let is_certain = !std::mem::take(&mut self.boot_ambiguous);
                let current = self
                    .view
                    .nodes
                    .get(&self.config.node)
                    .and_then(|node| node.boot);
                match outcomes.first() {
                    // The state that came with the answer may already show
                    // a later boot of this node, by another process.
                    Some(Ok(Applied::Boot { incarnation }))
                        if current.is_some_and(|slot| slot != incarnation.boot_slot) =>
                    {
                        self.halt(HaltReason::Superseded {
                            by: current.unwrap_or(incarnation.boot_slot),
                        });
                    }
                    Some(Ok(Applied::Boot { incarnation })) => self.open(*incarnation),
                    // The node was blocked before the boot was decided.
                    _ if self.own_state() == Some(NodeState::Blocked) => {
                        self.boot_retry_at = Some(self.now + BOOT_RETRY);
                    }
                    // An earlier process of this node was cut off before
                    // its store knew of its boot. This one goes on from it,
                    // if it has that store and not one that was put in its
                    // place.
                    Some(Err(Rejected::StaleBoot {
                        current: Some(current),
                        nonce: Some(nonce),
                    })) if self.last_boot < Some(*current)
                        && self.config.unsettled.contains(&self.start_with(*nonce)) =>
                    {
                        self.last_boot = Some(*current);
                        if self.stop_requested {
                            self.status = Status::Stopped;
                        } else {
                            self.request_boot();
                        }
                    }
                    // Somebody else has run as this node since its store was
                    // last used, so the store lacks what that one
                    // acknowledged. It is a copy, or there is one.
                    Some(Err(Rejected::StaleBoot {
                        current: Some(current),
                        ..
                    })) => {
                        let reason = HaltReason::Superseded { by: *current };
                        self.boot_refused(reason, is_certain);
                    }
                    Some(Err(Rejected::VersionTooOld { need })) => {
                        let reason = HaltReason::UnsupportedVersion { needed: *need };
                        self.boot_refused(reason, is_certain);
                    }
                    // The registry has lost the boot of the store, or takes
                    // none from this process: there is nothing to run as.
                    _ => self.halt(HaltReason::BootRefused),
                }
            }
            // This process has a copy of what another one runs with. It must
            // not wait for that one to go: it would then go on as this node
            // without all that the other one has acknowledged since.
            RegistryEvent::Refused {
                request,
                reason: SubmitError::Running { boot },
            } if Some(request) == self.boot_request => {
                self.boot_request = None;
                // The boot can be applied all the same, by a voter that did
                // not find the original. No later start of this copy may take
                // that for its own.
                self.end_after(Errand::Forget, HaltReason::RunsElsewhere { boot });
            }
            // The boot was not started. With a stop already asked for there
            // is nothing to boot for. Otherwise it is asked again.
            RegistryEvent::Refused { request, .. } if Some(request) == self.boot_request => {
                self.boot_request = None;
                if self.stop_requested && !self.boot_ambiguous {
                    self.status = Status::Stopped;
                } else {
                    self.boot_retry_at = Some(self.now + BOOT_RETRY);
                }
            }
            // Nobody knows what became of the boot: it may be on record.
            // Asked again as it was, it either applies or returns what the
            // first one did, and a stop that is waiting then takes it back
            // in order. Ending here instead would hide whatever made the
            // outcome unknown.
            RegistryEvent::Unknown { request, .. } if Some(request) == self.boot_request => {
                self.boot_request = None;
                self.boot_ambiguous = true;
                self.boot_retry_at = Some(self.now + BOOT_RETRY);
            }
            // The stop is on record, or never will be. Either way the
            // handoff is given its time and the store then closes.
            RegistryEvent::Completed { request, .. }
            | RegistryEvent::Refused { request, .. }
            | RegistryEvent::Unknown { request, .. }
                if self
                    .down
                    .as_ref()
                    .is_some_and(|down| down.request == Some(request)) =>
            {
                // Then the store closes anyway, and the next start completes
                // the handoff.
                let grace = Duration::from_millis(self.config.shutdown_seal_grace_ms);
                self.down = Some(Down {
                    request: None,
                    until: Some(self.now + grace),
                });
            }
            RegistryEvent::Halted(reason) => {
                self.halt(reason);
                self.process = None;
            }
            // The registry goes on, and so does the node. Which of the
            // two states is the wrong one nothing here can tell.
            RegistryEvent::DigestDiffers { node, own, theirs } => {
                self.alerts.push(Alert::DigestDiffers { node, own, theirs });
            }
            RegistryEvent::OtherHistory { node, own, theirs } => {
                self.alerts.push(Alert::OtherHistory { node, own, theirs });
            }
            RegistryEvent::DialsFew(reached) => {
                self.alerts.push(Alert::DialsFew(reached));
            }
            RegistryEvent::Leads(leads) => {
                self.leads = leads;
                if let Some(process) = &mut self.process {
                    process.coordinator.set_leads(leads);
                }
            }
            // Whoever holds the links asks, and answers with `probed`.
            RegistryEvent::ProbeNode {
                probe,
                node,
                url,
                key,
            } => self.probes.push(Probe {
                probe,
                node,
                url,
                key,
                patience: Duration::from_millis(self.view.cluster.settings.node_timeout_ms),
            }),
            // A proposal is conditional at the registry. Its outcome shows
            // in the next view, and the machines make it again if not.
            // The node has applied everything decided before it asked. A
            // slot beyond that was not decided then. Whoever named it asks
            // again if it matters, and the node does not go back to the
            // registry for such a slot more than once in a while.
            RegistryEvent::Barrier { request, .. } if Some(request) == self.catching_up => {
                self.catching_up = None;
                self.catch_up_at =
                    (self.view.applied < self.catch_up_to).then(|| self.now + CATCH_UP_PACE);
                self.catch_up_to = Slot(0);
            }
            // The attempt proved nothing. Another follows after a pause.
            RegistryEvent::Unknown { request, .. } | RegistryEvent::Refused { request, .. }
                if Some(request) == self.catching_up =>
            {
                self.catching_up = None;
                self.catch_up_at = Some(self.now + CATCH_UP_PACE);
            }
            // Contact with a majority is proved as of the moment the
            // barrier was asked for, not of its answer: an answer that
            // took long proves little about now.
            RegistryEvent::Barrier {
                request, started, ..
            } if Some(request) == self.freshness => {
                self.freshness = None;
                self.in_contact_since(started);
            }
            // No proof this time. The next is asked for in its turn.
            RegistryEvent::Unknown { request, .. } | RegistryEvent::Refused { request, .. }
                if Some(request) == self.freshness =>
            {
                self.freshness = None;
            }
            RegistryEvent::Barrier { request, .. } if self.covers(request) => {
                self.fresh_ended(true);
            }
            // No proof: whoever asked is told so, and may ask again.
            RegistryEvent::Unknown { request, .. } | RegistryEvent::Refused { request, .. }
                if self.covers(request) =>
            {
                self.fresh_ended(false);
            }
            RegistryEvent::Completed {
                request, outcomes, ..
            } if self.proposed.contains_key(&request) => {
                // One command went in, so one outcome comes back. Without
                // one nothing is known of it.
                let outcome = outcomes
                    .into_iter()
                    .next()
                    .ok_or(AdminError::UnknownOutcome);
                self.answer_proposed(request, outcome);
            }
            RegistryEvent::Refused { request, reason } if self.proposed.contains_key(&request) => {
                let why = match reason {
                    SubmitError::TooLarge { .. } => AdminError::TooLarge,
                    _ => AdminError::NotReady,
                };
                self.answer_proposed(request, Err(why));
            }
            RegistryEvent::Unknown { request, .. } if self.proposed.contains_key(&request) => {
                self.answer_proposed(request, Err(AdminError::UnknownOutcome));
            }
            RegistryEvent::Rehearsed {
                request, outcome, ..
            } => {
                if let Some(ask) = self.rehearsed.remove(&request) {
                    self.answers.push((ask, Answer::Outcome(Ok(outcome))));
                }
            }
            RegistryEvent::Refused { request, .. } | RegistryEvent::Unknown { request, .. }
                if self.rehearsed.contains_key(&request) =>
            {
                if let Some(ask) = self.rehearsed.remove(&request) {
                    self.not_proposed(ask);
                }
            }
            RegistryEvent::VotersHoldAll(hold_all) => self.voters_hold_all = hold_all,
            RegistryEvent::Completed { .. }
            | RegistryEvent::Barrier { .. }
            | RegistryEvent::Unknown { .. }
            | RegistryEvent::Refused { .. } => {}
        }
    }

    fn covers(&self, request: RequestId) -> bool {
        self.fresh
            .as_ref()
            .is_some_and(|(barrier, _)| *barrier == request)
    }

    // Nothing was proposed, so nothing is unknown.
    fn not_proposed(&mut self, ask: AskId) {
        let outcome = Err(AdminError::NotReady);
        self.answers.push((ask, Answer::Outcome(outcome)));
    }

    fn answer_proposed(&mut self, request: RequestId, outcome: Result<Outcome, AdminError>) {
        if let Some(ask) = self.proposed.remove(&request) {
            self.answers.push((ask, Answer::Outcome(outcome)));
        }
    }

    // Requests the boot of this process, as the successor of the last boot
    // that the store knows of. If the registry shows another one, that is no
    // boot to succeed: the answer says whose it was.
    fn request_boot(&mut self) {
        let Some(generation) = self.view.active_generation() else {
            // No generation is active: there is nothing to boot into.
            // The view is looked at again after a pause.
            self.boot_retry_at = Some(self.now + BOOT_RETRY);
            return;
        };
        if self.own_state() == Some(NodeState::Blocked) {
            // Nobody takes a word from this node. It waits until an operator
            // lets it in again.
            self.boot_retry_at = Some(self.now + BOOT_RETRY);
            return;
        }
        // An upgrade is never taken back, so this binary can never boot. It ends
        // before it leaves anything: whatever watches the node starts it again
        // and again.
        let needed = self.view.cluster.cluster_version;
        if !self.is_noted && self.config.max_cluster_version < needed {
            self.halt(HaltReason::UnsupportedVersion { needed });
            return;
        }
        if !self.is_noted {
            // If this process ends after its boot was applied and before its
            // store has begun it, the next one can tell only by this that
            // nobody else has run as this node.
            self.errand = Some(Errand::Note(self.start_with(self.config.nonce)));
            return;
        }
        let command = Command::Boot {
            generation,
            node: self.config.node,
            expected_prev: self.last_boot,
            nonce: self.config.nonce,
            binary_version: self.config.binary_version.clone(),
            max_cluster_version: self.config.max_cluster_version,
        };
        self.boot_request = Some(self.registry.submit(vec![command.clone()]));
        self.boot_command = Some(command);
    }

    // The registry refused the boot, for a reason that does not go away again.
    // If such starts stayed on record, a node that is started over and over
    // would push out the one that its store needs. This one stays only if an
    // earlier request of it may have been granted.
    fn boot_refused(&mut self, reason: HaltReason, is_certain: bool) {
        if is_certain {
            let start = self.start_with(self.config.nonce);
            self.end_after(Errand::TakeBack(start), reason);
        } else {
            self.halt(reason);
        }
    }

    fn end_after(&mut self, errand: Errand, reason: HaltReason) {
        self.errand = Some(errand);
        self.ending = Some(reason);
    }

    // The start of this very store with `nonce`.
    fn start_with(&self, nonce: [u8; 16]) -> Start {
        Start {
            after: self.stored_boot,
            nonce,
        }
    }

    // A peer named a registry slot this node has not applied. It asks the
    // registry for everything decided so far instead of waiting for its
    // next look: once at a time, for the highest slot named, however many
    // peers name one.
    fn catch_up(&mut self, through: Slot) {
        self.catch_up_to = self.catch_up_to.max(through);
        if self.catch_up_at.is_none() {
            self.ask_barrier();
        }
    }

    fn ask_barrier(&mut self) {
        if self.view.applied >= self.catch_up_to {
            self.catch_up_to = Slot(0);
            self.catch_up_at = None;
        } else if self.catching_up.is_none() {
            self.catch_up_at = None;
            self.catching_up = Some(self.registry.read_barrier(self.now));
        }
    }

    /// What the host has to put on record, since the last call. It answers
    /// with [`recorded`](Self::recorded), and the boot waits for that.
    pub fn take_errand(&mut self) -> Option<Errand> {
        let errand = self.errand.take()?;
        self.errands.started += 1;
        self.tick();
        // The first look at it is now, so that there is a time for the next:
        // while the node boots, nothing else may ever wake it.
        let [.., errands] = &mut self.disks;
        errands.stuck(self.now, self.errands);
        Some(errand)
    }

    /// The last errand is carried out, or, with `false`, cannot be. A node
    /// that cannot keep its starts apart from those of others does not run.
    pub fn recorded(&mut self, is_done: bool) {
        self.errands.finished += 1;
        self.tick();
        if self.status != Status::Booting {
            return;
        }
        if let Some(reason) = self.ending.take() {
            self.halt(reason);
            return;
        }
        match self.opening {
            _ if !is_done => self.halt(HaltReason::Storage),
            None => {
                self.is_noted = true;
                self.request_boot();
            }
            Some((None, boot)) => {
                self.opening = None;
                self.start(boot);
            }
            Some((Some(_), _)) => {}
        }
    }

    // Starts the journal generation of this boot. The machines come to
    // life once it is synced.
    fn open(&mut self, boot: Incarnation) {
        match self.store.submit(StoreOp::BeginBoot(boot), self.now) {
            Ok(Started::Ready(_)) => self.begun(boot),
            Ok(Started::Pending(ticket)) => self.opening = Some((Some(ticket), boot)),
            Err(_) => self.halt(HaltReason::Storage),
        }
    }

    // The store knows of the boot. From here on a store that does not is one
    // that was set back, so no start may be left that would excuse it, before
    // anybody is told anything.
    fn begun(&mut self, boot: Incarnation) {
        self.opening = Some((None, boot));
        self.errand = Some(Errand::Forget);
    }

    fn start(&mut self, boot: Incarnation) {
        // The boot is through, so a stop that waited for it waits no
        // longer on that account.
        self.boot_stop_at = None;
        let mut coordinator = Coordinator::new(boot, Arc::clone(&self.view));
        // Every voter may act for a shard with no current epoch. With one
        // voter that is this node.
        coordinator.set_leads(self.leads);
        let copied = self.store.startup().copies.iter().map(|copy| copy.key);
        self.process = Some(Process {
            boot,
            holdings: Holdings::new(boot, copied),
            compare: Compare::new(boot),
            mend: Mend::new(boot),
            lookout: Lookout::new(self.now),
            reports: Reports::default(),
            full_told: None,
            replica: Replica::new(boot, Arc::clone(&self.view)),
            sequencers: BTreeMap::new(),
            coordinator,
        });
        self.status = Status::Running;
        if self.stop_requested {
            // The stop came first. The boot is on record, so it is taken
            // back in order, and the node never serves.
            self.begin_stop();
            return;
        }
        self.show_view();
    }

    fn on_store(&mut self, event: StoreEvent) {
        match event {
            StoreEvent::Complete { ticket, result } => {
                if let Some((_, boot)) =
                    self.opening.filter(|(opening, _)| *opening == Some(ticket))
                {
                    match result {
                        Ok(_) => self.begun(boot),
                        Err(_) => self.halt(HaltReason::Storage),
                    }
                } else if self.shutdown == Some(ticket) {
                    self.shutdown = None;
                    // Only a store that says it closed cleanly did. A flush
                    // that failed on the way leaves acknowledged records
                    // behind, and that is not a clean stop.
                    match result {
                        Ok(StoreReply::Done) if self.failing.is_none() => {
                            self.status = Status::Stopped;
                        }
                        _ => self.halt(HaltReason::Storage),
                    }
                } else if let Some(key) = self
                    .id_scans
                    .iter()
                    .find(|(_, scan)| {
                        let from = scan.reading.as_ref().map(|(from, ..)| from);
                        matches!(from, Some(Fetching::Store { ticket: own, .. }) if *own == ticket)
                    })
                    .map(|(key, _)| *key)
                {
                    self.on_id_page(key, result);
                } else if let Some(id) = self
                    .reads
                    .iter()
                    .find(|(_, read)| {
                        let from = read.waiting.as_ref().map(|(from, _)| from);
                        matches!(from, Some(Fetching::Store { ticket: own, .. }) if *own == ticket)
                    })
                    .map(|(id, _)| *id)
                {
                    self.on_read(id, result);
                } else if let Some(id) = self.count_for(ticket) {
                    self.on_count(id, result);
                } else {
                    self.replica_event(StoreEvent::Complete { ticket, result });
                }
            }
            StoreEvent::Capacity { full } => {
                if self.full != full {
                    self.alerts.push(Alert::DiskFull(full));
                }
                self.full = full;
                self.replica_event(StoreEvent::Capacity { full });
            }
            // The store takes no further work, so neither does the node.
            StoreEvent::Halted => self.halt(HaltReason::Storage),
            StoreEvent::Fault { .. } => self.fail(),
            StoreEvent::Damage { key } => {
                if let Some(process) = &mut self.process {
                    let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
                    if mend::is_lacking(&self.view, self.config.node, &lacks, key) {
                        process.lookout.on_lacking(key);
                    }
                }
                self.compare(key);
            }
            other @ StoreEvent::Durable { .. } => self.replica_event(other),
        }
    }

    // The store lacks something else of the epoch than before.
    fn compare(&mut self, key: EpochKey) {
        if self.status == Status::Running
            && let Some(process) = &mut self.process
        {
            let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
            let told = process.compare.on_store(self.now, &self.view, key, &lacks);
            if let Some(told) = &told {
                let node = self.config.node;
                let is_lacking = |key| mend::is_lacking(&self.view, node, &lacks, key);
                process.lookout.on_compared(told, is_lacking);
            }
            self.work.extend(told.map(|told| Work::Propose(vec![told])));
            let copy = process.mend.on_store(self.now, &self.view, key, &lacks);
            self.work.extend(copy.map(Work::copy));
        }
    }

    fn replica_event(&mut self, event: StoreEvent) {
        let now = self.now;
        let mut out = Vec::new();
        if let Some(process) = &mut self.process {
            process
                .replica
                .on_store_event(&mut self.store, now, event, &mut out);
        }
        self.route_replica(out);
        // A store that completed may have carried a commit.
        self.reads_due = true;
    }

    fn carry_out(&mut self, work: Work) {
        let now = self.now;
        match work {
            Work::Propose(commands) => {
                self.proposals.add(self.now, commands);
            }
            Work::Request(request) => self.request(request),
            Work::ToSequencer(reply) => {
                // The answer waited here while the registry's events were
                // taken, and its member may have been shut out since it
                // came in. The word of such a boot commits nothing,
                // whenever it was given: a publish is acknowledged on the
                // answers of members that may still take part.
                let from = match &reply {
                    Reply::Store { responder, .. } => Some(*responder),
                    Reply::Durable { member, .. } => Some(member.replica),
                    _ => None,
                };
                if from.is_some_and(|boot| self.view.is_shut_out(boot)) {
                    return;
                }
                #[cfg(test)]
                if let Some(trace) = &self.trace
                    && let Reply::Store {
                        member,
                        answer: autobus_core::wire::StoreAnswer::Stored { tail },
                        ..
                    } = &reply
                {
                    trace
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(Traced::Stored {
                            member: *member,
                            through: *tail,
                        });
                }
                let (Reply::Store { member, .. } | Reply::Durable { member, .. }) = &reply else {
                    return;
                };
                let key = member.key;
                let mut out = Vec::new();
                let process = self.process.as_mut();
                if let Some(sequencer) = process.and_then(|p| p.sequencers.get_mut(&key)) {
                    sequencer.on_reply(now, reply, &mut out);
                }
                self.route_sequencer(key, out);
                self.reads_due = true;
            }
            Work::ToCoordinator(Reply::Range(reply)) if Holdings::asked(&reply) => {
                // One that stops asks its store nothing more: the store
                // does not close while it reads.
                let mut out = Vec::new();
                if self.status == Status::Running
                    && let Some(process) = &mut self.process
                {
                    let holdings = &mut process.holdings;
                    holdings.on_reply(now, &self.view, *reply, &mut out);
                }
                self.route_holdings(out);
            }
            Work::ToCoordinator(Reply::Range(reply)) if Look::asked(&reply) => {
                for look in self.looks.values_mut() {
                    look.on_reply(now, &reply);
                }
                self.step_looks();
            }
            Work::ToCoordinator(Reply::Range(reply)) if Mend::asked(&reply) => {
                if self.status == Status::Running
                    && let Some(process) = &mut self.process
                {
                    let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
                    let copy = process.mend.on_reply(now, &self.view, &reply, &lacks);
                    self.work.extend(copy.map(Work::copy));
                }
            }
            Work::ToCoordinator(reply) => {
                if let Some(process) = &mut self.process {
                    self.recovery_due |= process.coordinator.take(now, reply);
                }
            }
        }
    }

    // The answer to a stop of a sequencer that this process does not have.
    // Those that began are kept until their epoch is recovered, and the ones
    // of earlier boots are gone: this process holds the store that they held.
    fn absent(&mut self, stop: &Stop) -> Option<Reply> {
        let boot = self.process.as_ref()?.boot;
        let reply = coordinator::absent(boot, &self.view, stop)?;
        if matches!(reply, Reply::StopBehind { .. }) {
            self.catch_up(stop.required_slot);
        }
        Some(reply)
    }

    // Delivers a request addressed to this node.
    fn request(&mut self, request: Request) {
        let now = self.now;
        let node = self.config.node;
        let Some(process) = &mut self.process else {
            return;
        };
        if let Request::Stop(stop) = &request {
            let mut out = Vec::new();
            match process.sequencers.get_mut(&stop.key) {
                Some(sequencer) => sequencer.on_stop(node, *stop, &mut out),
                None => {
                    if let Some(reply) = self.absent(stop) {
                        self.answer_itself(reply);
                    }
                }
            }
            self.route_sequencer(stop.key, out);
            return;
        }
        // The node asks itself, as a link to itself would carry it.
        let origin = Origin {
            peer: PeerId {
                node,
                boot: Some(process.boot.boot_slot),
            },
            class: request.class(),
            dialed: false,
            link: LOCAL_LINK,
        };
        let mut out = Vec::new();
        process
            .replica
            .on_request(&mut self.store, now, origin, request, &mut out);
        self.route_replica(out);
    }

    // Tells the store which epochs have to be kept until they are
    // recovered, and which can only grow within the room set aside for
    // that. It comes before anything acts on the state that says so: the
    // first record of a new epoch behind an unrecovered one is already
    // charged.
    fn tell_pins(&mut self, view: &RegistryView) {
        let sets = pin_sets(view);
        if self.pinned.as_ref() == Some(&sets) {
            return;
        }
        let (unresolved, capped) = sets.clone();
        let told = self.store.submit(
            StoreOp::SetPins {
                applied: view.applied,
                unresolved,
                capped,
            },
            self.now,
        );
        // A store that refused is told again with the next state.
        self.pinned = told.is_ok().then_some(sets);
    }

    // Tells the store what is trimmed. It refuses to read any of that from
    // then on, and deletes it in its own time.
    fn tell_floors(&mut self, view: &RegistryView) {
        let floors = self.floors.news(view);
        if floors.is_empty() {
            return;
        }
        let op = StoreOp::SetFloors {
            applied: view.applied,
            floors: floors.clone(),
        };
        // What a store refused it is told again with the next state.
        if self.store.submit(op, self.now).is_ok() {
            self.floors.told(floors);
        }
    }

    // Shows the latest view to every machine, starts a sequencer for each
    // current epoch this boot sequences, and lets go of those that have
    // nothing left to do.
    fn show_view(&mut self) {
        let now = self.now;
        let view = Arc::clone(&self.view);
        let first_boot = self.first_boot;
        let limits = self.config.limits;
        let stopping = self.status != Status::Running;
        if self.process.is_some() {
            self.tell_pins(&view);
            self.tell_floors(&view);
        }
        let Some(process) = &mut self.process else {
            return;
        };
        process.replica.on_view(Arc::clone(&view));
        for shard in &view.shards {
            let Some(current) = shard.current() else {
                continue;
            };
            if stopping
                || current.sequencer != process.boot
                || process.sequencers.contains_key(&current.key)
            {
                continue;
            }
            // A store that has seen an earlier boot may hold message IDs
            // still inside their window. Until they are loaded, wait one
            // out.
            let ids = if first_boot {
                IdReadiness::Ready
            } else {
                IdReadiness::Incomplete
            };
            let sequencer =
                Sequencer::new(current, process.boot, Arc::clone(&view), limits, ids, now);
            process.sequencers.insert(current.key, sequencer);
        }
        let mut said = Vec::new();
        for (key, sequencer) in &mut process.sequencers {
            let mut out = Vec::new();
            sequencer.on_view(now, Arc::clone(&view), &mut out);
            said.push((*key, out));
        }
        // Once its epoch is recovered, or gone from the view, a sequencer
        // has answered every publish it held and is asked nothing more.
        process.sequencers.retain(|key, _| {
            view.epoch(*key)
                .is_some_and(|epoch| epoch.recovered.is_none())
        });
        let mut recovery = Vec::new();
        process.coordinator.set_open(self.proposals.ending_since());
        process
            .coordinator
            .on_view(now, Arc::clone(&view), &mut recovery);
        let mut held = Vec::new();
        if !stopping {
            process.holdings.on_view(now, &view, &mut held);
            let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
            let told = process.compare.on_view(now, &view, &lacks);
            if let Some(told) = &told {
                let node = self.config.node;
                let is_lacking = |key| mend::is_lacking(&view, node, &lacks, key);
                process.lookout.on_compared(told, is_lacking);
            }
            self.work.extend(told.map(|told| Work::Propose(vec![told])));
            let copy = process.mend.on_view(now, &view, &lacks);
            self.work.extend(copy.map(Work::copy));
        }
        // A sequencer that lacks the message IDs of earlier epochs gets
        // them from where they are stored, once every one of those epochs is
        // recovered. A history that changed under a scan starts it anew.
        // A sequencer that has waited out its window in the meantime takes
        // no history any more, and its scan ends with that.
        let mut wanted = BTreeMap::new();
        for (key, sequencer) in &process.sequencers {
            if !sequencer.wants_ids(now) {
                continue;
            }
            if let Some(plan) = view
                .shard(key.shard)
                .and_then(|shard| id_history(&view, shard, *key))
            {
                wanted.insert(*key, plan);
            }
        }
        self.id_scans
            .retain(|key, scan| wanted.get(key).is_some_and(|(plan, _)| *plan == scan.plan));
        self.id_scans_failed
            .retain(|key, plan| wanted.get(key).is_some_and(|(wanted, _)| wanted == plan));
        for (key, (plan, todo)) in wanted {
            if self.id_scans_failed.contains_key(&key) {
                continue;
            }
            self.id_scans.entry(key).or_insert(IdScan {
                plan,
                todo,
                reading: None,
                failed: BTreeSet::new(),
                silent: BTreeSet::new(),
                found: BTreeMap::new(),
                retry_at: None,
            });
        }
        for (key, out) in said {
            self.route_sequencer(key, out);
        }
        self.route_coordinator(recovery);
        self.route_holdings(held);
        self.scan_ids();
        self.reads_due = true;
    }

    // Moves every scan that is not waiting for the store.
    fn scan_ids(&mut self) {
        let now = self.now;
        let idle: Vec<EpochKey> = self
            .id_scans
            .iter()
            .filter(|(_, scan)| scan.reading.is_none() && scan.retry_at.is_none_or(|at| now >= at))
            .map(|(key, _)| *key)
            .collect();
        for key in idle {
            self.scan_on(key);
        }
    }

    // Ends a scan that came to nothing. Its history is remembered, so that
    // the same one is not read again.
    fn give_up_scan(&mut self, key: EpochKey) {
        if let Some(scan) = self.id_scans.remove(&key) {
            self.id_scans_failed.insert(key, scan.plan);
        }
    }

    // Reads on for one scan until a store keeps it waiting, the scan is
    // through, or something ends it.
    fn scan_on(&mut self, key: EpochKey) {
        loop {
            // The time is read again for every step: pages that come at
            // once must not leave the hand-over with a reading from
            // before them.
            self.tick();
            let now = self.now;
            if self.id_pages_left == 0 {
                // It goes on at the host's next call, which is due at
                // once.
                if let Some(scan) = self.id_scans.get_mut(&key) {
                    scan.retry_at = Some(now);
                }
                return;
            }
            let wanted = self
                .process
                .as_ref()
                .and_then(|process| process.sequencers.get(&key))
                .is_some_and(|sequencer| sequencer.wants_ids(now));
            if !wanted {
                self.id_scans.remove(&key);
                return;
            }
            let Some(scan) = self.id_scans.get_mut(&key) else {
                return;
            };
            scan.retry_at = None;
            let Some((epoch, window_ms, after, through)) = scan.todo.pop_front() else {
                // Everything is read. The sequencer takes it, unless it
                // has stopped wanting it.
                let Some(scan) = self.id_scans.remove(&key) else {
                    return;
                };
                let ids = scan
                    .found
                    .into_values()
                    .filter_map(|(hit, epoch, window_ms)| {
                        let position = Position::new(epoch.generation, epoch.epoch, hit.offset)?;
                        Some((hit.queue, hit.msg_id, position, window_ms))
                    });
                let loaded = self
                    .process
                    .as_mut()
                    .and_then(|process| process.sequencers.get_mut(&key))
                    .is_some_and(|sequencer| sequencer.load_ids(ids, now));
                if !loaded {
                    self.id_scans_failed.insert(key, scan.plan);
                }
                return;
            };
            // One read covers a bounded stretch, whatever it holds.
            let reach = Offset::new(after.get().saturating_add(ID_SCAN_SPAN)).unwrap_or(through);
            let mut op = ReadOp {
                key: epoch,
                after,
                through: reach.min(through),
                select: Select::Ids,
                start_ms: None,
                max_items: ID_PAGE_ITEMS,
                max_bytes: ID_PAGE_BYTES,
                deadline: now + STORE_READ_BUDGET,
            };
            let me = self.config.node;
            let view = Arc::clone(&self.view);
            let shard = view.shard(epoch.shard);
            let from = shard.and_then(|shard| {
                let wanted = OffsetRange::after(op.after, op.through)?;
                let found = holders(&view, shard.epoch(epoch)?, wanted, me, None);
                let is_out =
                    |node: &NodeId| scan.failed.contains(node) || scan.silent.contains(node);
                Some((shard, self.slow.next(found, is_out, now)?))
            });
            let Some((shard, (holder, patience))) = from else {
                scan.todo.push_front((epoch, window_ms, after, through));
                if scan.silent.is_empty() {
                    // Nobody has it. The sequencer waits out its window.
                    self.give_up_scan(key);
                } else {
                    scan.silent.clear();
                    scan.retry_at = Some(now + ID_HOLDERS_RETRY);
                }
                return;
            };
            op.through = holder.through;
            if op.through < through {
                scan.todo
                    .push_front((epoch, window_ms, op.through, through));
            }
            op.deadline = now + patience;
            if holder.boot.node != me {
                self.read_seq += 1;
                let call = READ_CALLS | self.read_seq;
                let from = Fetching::Peer {
                    id: call,
                    holder: holder.boot.node,
                    link: None,
                    asked: now,
                    until: now + patience,
                };
                let fetch = fetch_of(call, shard, &op, holder.boot, patience);
                scan.reading = Some((from, op, window_ms));
                self.outbound.extend(fetch.map(|fetch| Outbound::To {
                    to: holder.boot.node,
                    class: LinkClass::Bulk,
                    message: PeerMessage::Request(Request::Fetch(fetch)),
                }));
                return;
            }
            match self.store.submit(StoreOp::Read(op.clone()), now) {
                Ok(Started::Ready(StoreReply::Page(page))) => {
                    // Only a page that came at once counts: one that the
                    // store reads from disk gives everything else its
                    // turn by itself.
                    self.id_pages_left -= 1;
                    if !self.take_ids(key, me, &op, window_ms, page) {
                        return;
                    }
                }
                Ok(Started::Pending(ticket)) => {
                    if let Some(scan) = self.id_scans.get_mut(&key) {
                        let from = Fetching::Store {
                            ticket,
                            asked: now,
                            until: now + patience,
                        };
                        scan.reading = Some((from, op, window_ms));
                    }
                    return;
                }
                // The store has no reader free. The same stretch is asked
                // for again after a pause.
                Err(StoreError::Busy) => {
                    if let Some(scan) = self.id_scans.get_mut(&key) {
                        scan.todo.push_front((epoch, window_ms, after, op.through));
                        scan.retry_at = Some(now + ID_SCAN_RETRY);
                    }
                    return;
                }
                Err(StoreError::Trimmed { floor }) => {
                    if !self.skip_trimmed(key, &op, window_ms, floor) {
                        return;
                    }
                }
                _ => self.scan_elsewhere(key, me, &op, window_ms, true),
            }
        }
    }

    // `holder` did not serve a stretch of a scan, which is still to be read.
    // `for_good` is whether asking it again would end the same way.
    fn scan_elsewhere(
        &mut self,
        key: EpochKey,
        holder: NodeId,
        op: &ReadOp,
        window_ms: u64,
        for_good: bool,
    ) {
        let Some(scan) = self.id_scans.get_mut(&key) else {
            return;
        };
        scan.todo
            .push_front((op.key, window_ms, op.after, op.through));
        match for_good {
            true => scan.failed.insert(holder),
            false => scan.silent.insert(holder),
        };
    }

    // Has a scan go on behind the floor that rose above its stretch. Of
    // what is trimmed every window is over. Returns whether it goes on.
    fn skip_trimmed(&mut self, key: EpochKey, op: &ReadOp, window_ms: u64, floor: Offset) -> bool {
        if floor <= op.after {
            self.give_up_scan(key);
            return false;
        }
        let Some(scan) = self.id_scans.get_mut(&key) else {
            return false;
        };
        if floor < op.through {
            scan.todo.push_front((op.key, window_ms, floor, op.through));
        }
        true
    }

    // Takes one page of a scan from `holder`. Returns whether the scan goes
    // on.
    fn take_ids(
        &mut self,
        key: EpochKey,
        holder: NodeId,
        op: &ReadOp,
        window_ms: u64,
        page: ReadPage,
    ) -> bool {
        let limit = self.config.limits.max_ids;
        if !self.id_scans.contains_key(&key) {
            return false;
        }
        // The page has to be what was asked: IDs of the shard, in order,
        // inside the stretch, with a scan mark that moved and did not pass
        // its end.
        let mark = page.scanned_through;
        let shards = self.view.cluster.shard_count;
        let mut last = op.after;
        let hits = match page.items {
            ReadItems::Ids(hits) if mark > op.after && mark <= op.through => Some(hits),
            _ => None,
        };
        let hits = hits.filter(|hits| {
            hits.iter().all(|hit| {
                let ok = hit.offset > last
                    && hit.offset <= mark
                    && shard_of(&hit.queue, shards) == op.key.shard;
                last = hit.offset;
                ok
            })
        });
        let Some(hits) = hits else {
            self.scan_elsewhere(key, holder, op, window_ms, true);
            return true;
        };
        for hit in hits {
            let id = (hit.queue.clone(), hit.msg_id.to_vec());
            let Some(scan) = self.id_scans.get_mut(&key) else {
                return false;
            };
            // More distinct IDs than the table holds cannot be loaded.
            // The window is waited out instead.
            if !scan.found.contains_key(&id) && scan.found.len() >= limit {
                self.give_up_scan(key);
                return false;
            }
            scan.found.insert(id, (hit, op.key, window_ms));
        }
        if let Some(scan) = self.id_scans.get_mut(&key) {
            scan.failed.clear();
            if mark < op.through {
                scan.todo.push_front((op.key, window_ms, mark, op.through));
            }
        }
        true
    }

    fn on_id_page(&mut self, key: EpochKey, result: Result<StoreReply, StoreError>) {
        let Some((from, op, window_ms)) = self
            .id_scans
            .get_mut(&key)
            .and_then(|scan| scan.reading.take())
        else {
            return;
        };
        self.heard(&from);
        match result {
            Ok(StoreReply::Page(page)) => {
                if self.take_ids(key, self.config.node, &op, window_ms, page) {
                    self.scan_on(key);
                }
            }
            Err(StoreError::Busy) => {
                if let Some(scan) = self.id_scans.get_mut(&key) {
                    scan.todo
                        .push_front((op.key, window_ms, op.after, op.through));
                    scan.retry_at = Some(self.now + ID_SCAN_RETRY);
                }
            }
            Err(StoreError::Trimmed { floor }) => {
                if self.skip_trimmed(key, &op, window_ms, floor) {
                    self.scan_on(key);
                }
            }
            _ => {
                self.scan_elsewhere(key, self.config.node, &op, window_ms, true);
                self.scan_on(key);
            }
        }
    }

    // A holder answered call `call` of a scan, or will not any more.
    fn on_ids_fetched(&mut self, call: u64, result: Result<RangeDone, RangeError>) {
        let asked = |scan: &IdScan| matches!(scan.reading, Some((Fetching::Peer { id, .. }, ..)) if id == call);
        let found = self.id_scans.iter_mut().find(|(_, scan)| asked(scan));
        let Some((&key, scan)) = found else {
            return;
        };
        let Some((from @ Fetching::Peer { holder, .. }, op, window_ms)) = scan.reading.take()
        else {
            return;
        };
        if result != Err(RangeError::Unfinished) {
            self.heard(&from);
        }
        let goes_on = match result {
            Ok(RangeDone::Page(page)) => self.take_ids(key, holder, &op, window_ms, page),
            Err(RangeError::Trimmed { floor }) => self.skip_trimmed(key, &op, window_ms, floor),
            failed => {
                // It may only be behind this node, or ahead of it, or out of
                // reach for a moment.
                let passes = matches!(
                    failed,
                    Err(RangeError::Behind { .. }
                        | RangeError::Stale
                        | RangeError::Busy
                        | RangeError::Unfinished
                        | RangeError::OutOfTime)
                );
                self.scan_elsewhere(key, holder, &op, window_ms, !passes);
                true
            }
        };
        if goes_on {
            self.scan_on(key);
        }
    }

    // Has each sequencer of this node act, and sees to what it says before
    // the next one does.
    fn each_sequencer(&mut self, mut act: impl FnMut(&mut Sequencer, &mut Vec<sequencer::Output>)) {
        let process = self.process.iter();
        let keys: Vec<EpochKey> = process
            .flat_map(|process| process.sequencers.keys().copied())
            .collect();
        for key in keys {
            let mut out = Vec::new();
            let process = self.process.as_mut();
            if let Some(sequencer) = process.and_then(|p| p.sequencers.get_mut(&key)) {
                act(sequencer, &mut out);
            }
            self.route_sequencer(key, out);
        }
    }

    // Sees to what the sequencer of `by` has to say.
    #[cfg_attr(not(test), allow(unused_variables))]
    fn route_sequencer(&mut self, by: EpochKey, out: Vec<sequencer::Output>) {
        #[cfg(test)]
        self.note(by, &out);
        for output in out {
            match output {
                sequencer::Output::Send { to, request } if to == self.config.node => {
                    self.work.push_back(Work::Request(request));
                }
                sequencer::Output::Send { to, request } => self.outbound.push(Outbound::To {
                    to,
                    class: request.class(),
                    message: PeerMessage::Request(request),
                }),
                sequencer::Output::Ack { token, result } => {
                    self.numbers.settles(token, &result, self.now);
                    self.ack(token, result);
                }
                sequencer::Output::Propose(command) => {
                    self.numbers.propose(&command);
                    self.work.push_back(Work::Propose(vec![command]));
                }
                sequencer::Output::Reply { to, reply } if to == self.config.node => {
                    self.answer_itself(reply);
                }
                // An answer for another node is sent where its request is
                // handled, with the link at hand. None reaches here.
                sequencer::Output::Reply { .. } => {}
                sequencer::Output::CatchUp { through } => self.catch_up(through),
            }
        }
    }

    fn route_coordinator(&mut self, out: Vec<coordinator::Output>) {
        for output in out {
            match output {
                coordinator::Output::Send { to, request } => {
                    let call = call_in(&request).copied();
                    if let Some(request) = self.asks.ask(self.now, to, request) {
                        self.ask(to, request);
                    } else if let (Some(call), Some(process)) = (call, &mut self.process)
                        && !self.asks.is_deaf(self.now, to)
                    {
                        process.coordinator.on_held(self.now, &call);
                    }
                }
                // Dated now, as the coordinator has it.
                coordinator::Output::Propose(commands) => {
                    self.proposals.add_ending(self.now, commands);
                }
            }
        }
    }

    // What a node asks itself takes the same turns as what it asks others. Its
    // store does all of it one by one, and theirs would wait behind.
    fn ask(&mut self, to: NodeId, request: Request) {
        if to == self.config.node {
            self.work.push_back(Work::Request(request));
        } else {
            self.outbound.push(Outbound::To {
                to,
                class: request.class(),
                message: PeerMessage::Request(request),
            });
        }
    }

    // Hands the coordinator what this node says to a request of its own.
    fn answer_itself(&mut self, reply: Reply) {
        self.has_answered(self.config.node, &reply);
        self.work.push_back(Work::ToCoordinator(reply));
    }

    // `node` said something. What still waits for it here does so from now on
    // because of what others ask, and not because it answers nothing.
    fn has_answered(&mut self, node: NodeId, reply: &Reply) {
        let calls = self.asks.answered(self.now, node, reply);
        if let Some(process) = &mut self.process {
            for call in calls {
                process.coordinator.on_held(self.now, &call);
            }
        }
    }

    fn route_holdings(&mut self, out: Vec<holdings::Output>) {
        for output in out {
            self.work.push_back(match output {
                holdings::Output::Verify(call) => Work::Request(Request::Verify(call)),
                holdings::Output::Tell(commands) => Work::Propose(commands),
            });
        }
    }

    fn route_replica(&mut self, out: Vec<replica::Output>) {
        for output in out {
            // Whoever asked for a copy can be gone by the time it is made.
            if let replica::Output::Reply { reply, .. } = &output
                && let Reply::Range(reply) = reply
                && let Ok(RangeDone::Verified(receipt)) = &reply.result
                && !Holdings::asked(reply)
                && self.status == Status::Running
                && let Some(process) = &mut self.process
            {
                let mut held = Vec::new();
                let holdings = &mut process.holdings;
                let key = receipt.key;
                holdings.copied(self.now, &self.view, key, &mut held);
                self.route_holdings(held);
                self.compare(key);
            }
            match output {
                replica::Output::Reply { origin, reply } if origin.link == LOCAL_LINK => {
                    match reply {
                        Reply::Store { .. } => self.work.push_back(Work::ToSequencer(reply)),
                        other => self.answer_itself(other),
                    }
                }
                replica::Output::Reply { origin, reply } => self.outbound.push(Outbound::Reply {
                    origin,
                    message: PeerMessage::Reply(reply),
                }),
                replica::Output::Report { to, reply } if to == self.config.node => {
                    self.work.push_back(Work::ToSequencer(reply));
                }
                // A report is no answer: it travels on a link of this
                // node's own, with the stores and commits it follows.
                replica::Output::Report { to, reply } => self.outbound.push(Outbound::To {
                    to,
                    class: LinkClass::Data,
                    message: PeerMessage::Reply(reply),
                }),
                // The replica asks a holder for a page of what it copies.
                replica::Output::Ask { to, request } if to == self.config.node => {
                    self.work.push_back(Work::Request(request));
                }
                replica::Output::Ask { to, request } => {
                    if let Request::Fetch(fetch) = &request {
                        let until = self.now + Duration::from_millis(fetch.call.timeout_ms);
                        let pull = Pull {
                            call: fetch.call,
                            link: None,
                            until,
                        };
                        self.pulls.insert(fetch.call.id, pull);
                    }
                    self.outbound.push(Outbound::To {
                        to,
                        class: request.class(),
                        message: PeerMessage::Request(request),
                    });
                }
                replica::Output::CatchUp { through } => self.catch_up(through),
            }
        }
    }

    fn timers(&mut self) {
        if self.is_over() {
            return;
        }
        let now = self.now;
        self.store.advance(now, self.view.time_ms);
        if let Some(process) = &mut self.process {
            let mut recovery = Vec::new();
            process.coordinator.set_open(self.proposals.ending_since());
            process.coordinator.on_timeout(now, &mut recovery);
            let mut copies = Vec::new();
            process.replica.on_timeout(now, &mut copies);
            let mut held = Vec::new();
            if self.status == Status::Running {
                process.holdings.on_timeout(now, &self.view, &mut held);
                let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
                let told = process.compare.on_timeout(now, &self.view, &lacks);
                let node = self.config.node;
                let is_lacking = |key| mend::is_lacking(&self.view, node, &lacks, key);
                if let Some(told) = &told {
                    process.lookout.on_compared(told, is_lacking);
                }
                self.work.extend(told.map(|told| Work::Propose(vec![told])));
                let copy = process.mend.on_timeout(now, &self.view, &lacks);
                self.work.extend(copy.map(Work::copy));
                let looks = process.lookout.next_deadline();
                if looks.is_some_and(|from| from <= now) {
                    let found = match process.lookout.scope() {
                        Scope::All => mend::epochs_lacking(&self.view, node, &lacks).collect(),
                        Scope::Known(mut known) => {
                            known.retain(|key| is_lacking(*key));
                            known
                        }
                    };
                    let news = process.lookout.on_look(now, found);
                    self.alerts.extend(news.map(Alert::Lacking));
                }
                let boot = process.boot;
                let commits = process.sequencers.values().map(|run| Release {
                    commit: CommitReport {
                        key: run.key(),
                        sequencer: boot,
                        committed: run.committed(),
                    },
                    newest_ms: run.newest_ms(),
                });
                let latest_ms = self.wall_ms.max(self.stamped_ms);
                let released = process.reports.due(now, latest_ms, &self.view, commits);
                if let Some(released) = released {
                    self.work.push_back(Work::Propose(vec![released]));
                }
                // The view shows whether the last report arrived.
                let node = self.view.nodes.get(&self.config.node);
                let is_news = node.is_some_and(|node| node.full != self.full);
                if !is_news {
                    process.full_told = None;
                } else if process.full_told.is_none_or(|again| again <= now) {
                    process.full_told = Some(now + TELL_AGAIN);
                    self.work.push_back(Work::Propose(vec![Command::Capacity {
                        incarnation: boot,
                        full: self.full,
                    }]));
                }
            }
            self.each_sequencer(|sequencer, out| sequencer.on_timeout(now, out));
            self.route_coordinator(recovery);
            self.route_replica(copies);
            self.route_holdings(held);
        }
        // A publish that went to another node and was never answered.
        let wait = self.forward_wait();
        let overdue: Vec<u64> = self
            .forwards
            .iter()
            .filter(|(_, forward)| now >= forward.made + wait)
            .map(|(id, _)| *id)
            .collect();
        for id in overdue {
            let Some(forward) = self.forwards.get(&id) else {
                continue;
            };
            let (how, outcome) = match forward.link {
                // It left, and may have been appended.
                Some(_) => ("no_answer", PublishError::UnknownOutcome),
                // It never left, and now it never will: its message is
                // taken back before anybody sends it.
                None => {
                    self.outbound.retain(|outbound| {
                        !matches!(
                            outbound,
                            Outbound::To {
                                message: PeerMessage::Forward(Forward { id: queued, .. }),
                                ..
                            } if *queued == id
                        )
                    });
                    ("not_sent", PublishError::ShardUnavailable)
                }
            };
            self.end_forward(id, how, Err(outcome));
        }
        self.scan_ids();
        if self.catch_up_at.is_some_and(|at| now >= at) {
            self.catch_up_at = None;
            self.ask_barrier();
        }
        // A stop has waited long enough for the boot. While nobody can
        // account for the boot the node never ran, and there is nothing
        // to close in order. Once the registry has applied it and only
        // the store's journal for it is still out, the store is what
        // keeps the node, and the node ends as it does for any store
        // that does not answer.
        if self.status == Status::Booting && self.boot_stop_at.is_some_and(|at| now >= at) {
            self.boot_stop_at = None;
            if let Some(reason) = self.ending.take() {
                self.halt(reason);
            } else if self.opening.is_some() {
                self.halt(HaltReason::Storage);
            } else {
                self.boot_request = None;
                self.boot_retry_at = None;
                self.status = Status::BootUnresolved;
            }
        }
        // The first step of a boot, and every step that the registry
        // refused or lost, asked again: the barrier while no boot was
        // requested yet, and then the boot as it was.
        if self.status == Status::Booting
            && self.boot_request.is_none()
            && self.boot_barrier.is_none()
            && self.opening.is_none()
            && self.boot_retry_at.is_some_and(|at| now >= at)
        {
            self.boot_retry_at = None;
            match self.boot_command.clone() {
                Some(command) => {
                    self.boot_request = Some(self.registry.submit(vec![command]));
                }
                None => self.boot_barrier = Some(self.registry.read_barrier(now)),
            }
        }
        // A running node keeps proving that it is in contact with a
        // majority of the voters, one barrier at a time.
        if self.status == Status::Running && self.freshness.is_none() && now >= self.freshness_at {
            self.freshness = Some(self.registry.read_barrier(now));
            // At the interval the cluster sets for it. Each proof holds
            // for the node timeout, which is several intervals, so one
            // that comes late leaves no time without any.
            let every = self.view.cluster.settings.liveness_interval_ms;
            self.freshness_at = now + Duration::from_millis(every);
        }
        // Registry time advances by what passed here since the last tick
        // applied. A tick that was lost is proposed again after a pause,
        // so the clock cannot stop on one refused submission.
        if self.status == Status::Running
            && let Some(tick) = self.ticks.poll(now, self.leads)
        {
            self.work.push_back(Work::Propose(vec![tick]));
        }
        // Reads that wait to hear what is committed.
        let due: Vec<ReadId> = self
            .asking
            .iter()
            .filter(|(_, asking)| now >= asking.again || now >= asking.until)
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            let Some(asking) = self.asking.remove(&id) else {
                continue;
            };
            if self.outside(asking.shard).is_none() {
                // The epoch is over, or this node has a part in the next.
                self.open_read(id, asking.opening);
            } else if now >= asking.until {
                self.end_read(id, Err(ReadError::Unavailable));
            } else {
                let asked = self.ask_commit(asking.shard, Some(asking.id));
                let again = now + ASK_COMMIT_AGAIN;
                self.asking.insert(
                    id,
                    Asking {
                        id: asked,
                        again,
                        ..asking
                    },
                );
            }
        }
        self.pulls.retain(|_, pull| now < pull.until);
        // Pages of the own store that are late. One that comes after all has
        // nobody left who waits for it.
        let is_late =
            |from: &Fetching| matches!(from, Fetching::Store { .. }) && now >= from.until();
        let reads = self.reads.iter();
        let late: Vec<ReadId> = reads
            .filter(|(_, read)| read.waiting.as_ref().is_some_and(|(from, _)| is_late(from)))
            .map(|(id, _)| *id)
            .collect();
        for id in late {
            self.on_read(id, Err(StoreError::Io));
        }
        let scans = self.id_scans.iter_mut();
        let late: Vec<_> = scans
            .filter(|(_, scan)| {
                scan.reading
                    .as_ref()
                    .is_some_and(|(from, ..)| is_late(from))
            })
            .filter_map(|(key, scan)| Some((*key, scan.reading.take()?)))
            .collect();
        for (key, (from, op, window_ms)) in late {
            self.heard(&from);
            self.scan_elsewhere(key, self.config.node, &op, window_ms, false);
            self.scan_on(key);
        }
        // Holders that did not answer in time.
        let late = self.calls().filter(|(.., until)| now >= *until);
        let late: Vec<u64> = late.map(|(id, ..)| id).collect();
        for call in late {
            self.on_fetched(call, Err(RangeError::OutOfTime));
        }
        let due: Vec<ReadId> = self
            .reads
            .iter()
            .filter(|(_, read)| {
                let ask = read.ask.is_some_and(|(_, again)| now >= again);
                read.waiting.is_none() && (ask || now >= read.deadline)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            // One more look at the latest state before the batch goes out.
            self.step_read(id);
        }
        self.poll_counts();
        self.step_looks();
    }

    /// Has every node that may hold records of `range` read them. What they
    /// said is collected with [`take_looks`](Self::take_looks).
    pub fn who_has(&mut self, id: LookId, key: EpochKey, range: OffsetRange) {
        self.tick();
        if self.status != Status::Running || self.looks.len() >= MAX_LOOKS {
            self.looked.push((id, None));
            return;
        }
        match Look::new(self.now, &self.view, key, range) {
            Some(look) => {
                self.looks.insert(id, look);
                self.step_looks();
            }
            None => self.looked.push((id, Some(Vec::new()))),
        }
    }

    /// The looks that ended since the last call, with what each node has.
    /// There is nothing where this node could not look.
    pub fn take_looks(&mut self) -> Vec<(LookId, Option<Vec<Holding>>)> {
        std::mem::take(&mut self.looked)
    }

    fn step_looks(&mut self) {
        for look in self.looks.values_mut() {
            for call in look.step(self.now, &mut self.look_calls) {
                let request = Request::Verify(call);
                if call.to.node == self.config.node {
                    self.work.push_back(Work::Request(request));
                } else {
                    self.outbound.push(Outbound::To {
                        to: call.to.node,
                        class: request.class(),
                        message: PeerMessage::Request(request),
                    });
                }
            }
        }
        let ended = |(id, look): (&LookId, &Look)| Some((*id, look.finish()?));
        let ended: Vec<_> = self.looks.iter().filter_map(ended).collect();
        for (id, said) in ended {
            self.looks.remove(&id);
            self.looked.push((id, Some(said)));
        }
    }

    fn end_looks(&mut self) {
        let ended = std::mem::take(&mut self.looks).into_keys();
        self.looked.extend(ended.map(|id| (id, None)));
    }

    /// Nobody waits for this read any more.
    pub fn drop_read(&mut self, id: ReadId) {
        let asked = self.asking.remove(&id).is_some();
        let doubted = self.doubted.remove(&id).is_some();
        if self.reads.remove(&id).is_some() || asked || doubted {
            self.numbers.leave();
        }
        #[cfg(test)]
        self.asked.remove(&id);
    }

    // Lets every parked read look again: the commit or the view moved.
    fn wake_reads(&mut self) {
        let parked: Vec<ReadId> = self
            .reads
            .iter()
            .filter(|(_, read)| read.waiting.is_none())
            .map(|(id, _)| *id)
            .collect();
        for id in parked {
            self.step_read(id);
        }
    }

    fn step_read(&mut self, id: ReadId) {
        loop {
            let Some(read) = self.reads.get(&id) else {
                return;
            };
            let shard_id = read.shard;
            let committed = self.committed_for(shard_id, read.reported);
            let outside = self.outside(shard_id).is_some();
            let view = Arc::clone(&self.view);
            let Some(shard) = view.shard(shard_id) else {
                return;
            };
            let now = self.now;
            let Some(read) = self.reads.get_mut(&id) else {
                return;
            };
            // The store gets its own time to fetch a stretch from disk.
            // How long the batch may wait for new records is another matter.
            match read.reader.step(shard, committed, now + STORE_READ_BUDGET) {
                Step::Read(mut op) => {
                    let place = Some((op.key, op.after));
                    if read.failed.0 != place {
                        read.failed = (place, BTreeSet::new());
                    }
                    let me = self.config.node;
                    let saved = self.saved_commits.get(&op.key).copied();
                    let holder = shard.epoch(op.key).and_then(|epoch| {
                        let wanted = OffsetRange::after(op.after, op.through)?;
                        let found = holders(&view, epoch, wanted, me, saved);
                        let failed = |node: &NodeId| read.failed.1.contains(node);
                        self.slow.next(found, failed, now)
                    });
                    let Some((holder, patience)) = holder else {
                        // Nobody serves it now. That is no end of the
                        // queue: what is owed is owed, and the client
                        // asks again.
                        read.reader.on_nobody(&op);
                        #[cfg(test)]
                        {
                            read.short = true;
                        }
                        continue;
                    };
                    op.through = holder.through;
                    // Nobody takes the page after that, and the store has
                    // others to serve.
                    op.deadline = now + patience;
                    if holder.boot.node != me {
                        self.read_seq += 1;
                        let call = READ_CALLS | self.read_seq;
                        read.waiting = Some((
                            Fetching::Peer {
                                id: call,
                                holder: holder.boot.node,
                                link: None,
                                asked: now,
                                until: now + patience,
                            },
                            op.clone(),
                        ));
                        let fetch = fetch_of(call, shard, &op, holder.boot, patience);
                        self.outbound.extend(fetch.map(|fetch| Outbound::To {
                            to: holder.boot.node,
                            class: LinkClass::Bulk,
                            message: PeerMessage::Request(Request::Fetch(fetch)),
                        }));
                        return;
                    }
                    match self.store.submit(StoreOp::Read(op.clone()), now) {
                        Ok(Started::Ready(StoreReply::Page(page))) => {
                            read.reader.on_page(shard, committed, &op, page);
                        }
                        Ok(Started::Pending(ticket)) => {
                            let from = Fetching::Store {
                                ticket,
                                asked: now,
                                until: now + patience,
                            };
                            read.waiting = Some((from, op));
                            return;
                        }
                        Ok(Started::Ready(_)) => read.reader.on_error(StoreError::Invalid),
                        Err(error) => self.local_failed(id, error),
                    }
                }
                // A read that may wait stays until it has something to
                // deliver or its time is up.
                Step::Idle if !read.reader.has_items() && now < read.deadline => {
                    // Who could not serve a stretch may have it by the time
                    // the read goes on.
                    read.failed = (None, BTreeSet::new());
                    // Nobody tells this node of a commit in an epoch it
                    // has no part in, so it asks for as long as it waits.
                    match read.ask {
                        _ if !outside => read.ask = None,
                        Some((_, again)) if now < again => {}
                        before => {
                            let asked = self.ask_commit(shard_id, before.map(|(id, _)| id));
                            if let Some(read) = self.reads.get_mut(&id) {
                                read.ask = Some((asked, now + ASK_COMMIT_AGAIN));
                            }
                        }
                    }
                    return;
                }
                Step::Idle => {
                    #[cfg(test)]
                    self.note_short(id);
                    if let Some(read) = self.reads.remove(&id) {
                        self.end_read(id, read.reader.finish());
                    }
                    return;
                }
                // The scan reached its page bound with nothing to deliver.
                // A read that waits is not answered for that: others
                // appending on the shard do not end its wait. It goes on
                // from where it stands.
                Step::Done(Ok(batch)) if batch.items.is_empty() && now < read.deadline => {
                    read.reader.more_pages();
                }
                Step::Done(result) => {
                    #[cfg(test)]
                    self.note_short(id);
                    self.reads.remove(&id);
                    self.end_read(id, result);
                    return;
                }
            }
        }
    }

    #[cfg(test)]
    fn note_short(&mut self, id: ReadId) {
        if self.reads.get(&id).is_some_and(|read| read.short) {
            self.shorts.insert(id);
        }
    }

    // A read has come to its end under the state applied now. That is what
    // releases it: it says what held then, whenever it is collected.
    fn end_read(&mut self, id: ReadId, result: Result<ReadBatch, ReadError>) {
        #[cfg(test)]
        if let Some(trace) = &self.trace
            && let (Some((request, trim)), Ok(batch)) = (self.asked.remove(&id), &result)
        {
            let shard = shard_of(&request.queue, self.view.cluster.shard_count);
            let current = self.view.shard(shard).and_then(|shard| shard.current);
            let running = self.process.as_ref().zip(current);
            let sequences =
                running.is_some_and(|(process, key)| process.sequencers.contains_key(&key));
            let short = self.shorts.remove(&id) || self.vouches_no_further(shard, batch.next_after);
            trace
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(Traced::Read {
                    request,
                    trim,
                    batch: batch.clone(),
                    view: Arc::clone(&self.view),
                    sequences,
                    short,
                });
        }
        self.finished.push((id, result));
    }

    fn on_read(&mut self, id: ReadId, result: Result<StoreReply, StoreError>) {
        let Some(shard_id) = self.reads.get(&id).map(|read| read.shard) else {
            return;
        };
        // The page is judged against the state as it is now: the registry
        // may have moved while the store worked.
        let reported = self.reads.get(&id).and_then(|read| read.reported);
        let committed = self.committed_for(shard_id, reported);
        let view = Arc::clone(&self.view);
        let waiting = self.reads.get_mut(&id).and_then(|read| read.waiting.take());
        if let Some((from, op)) = waiting {
            self.heard(&from);
            let Some(read) = self.reads.get_mut(&id) else {
                return;
            };
            match (result, view.shard(shard_id)) {
                (Ok(StoreReply::Page(page)), Some(shard)) => {
                    read.reader.on_page(shard, committed, &op, page);
                }
                (Ok(_), _) => read.reader.on_error(StoreError::Invalid),
                (Err(error), _) => self.local_failed(id, error),
            }
        }
        self.step_read(id);
    }

    // The own store did not serve a stretch. Another holder may, unless
    // the client's room is what was short.
    fn local_failed(&mut self, id: ReadId, error: StoreError) {
        if let Some(read) = self.reads.get_mut(&id) {
            if matches!(error, StoreError::TooLarge { .. }) {
                return read.reader.on_error(error);
            }
            read.failed.1.insert(self.config.node);
        }
    }

    // A holder answered call `call` of a read, or will not any more.
    fn on_fetched(&mut self, call: u64, result: Result<RangeDone, RangeError>) {
        let found = self.reads.iter().find(
            |(_, read)| matches!(read.waiting, Some((Fetching::Peer { id, .. }, _)) if id == call),
        );
        let Some((&id, read)) = found else {
            let asked = |from: &Fetching| matches!(from, Fetching::Peer { id, .. } if *id == call);
            return match self.count_of(asked) {
                Some((count, node)) => self.on_count_from(count, node, result),
                None => self.on_ids_fetched(call, result),
            };
        };
        let (shard_id, reported) = (read.shard, read.reported);
        // Judged against the state as it is now, like a page of the own
        // store: the registry may have moved while it was on its way.
        let committed = self.committed_for(shard_id, reported);
        let view = Arc::clone(&self.view);
        let waiting = self.reads.get_mut(&id).and_then(|read| read.waiting.take());
        if let Some((from @ Fetching::Peer { holder, .. }, op)) = waiting {
            // A link that went down says nothing about the disk behind it.
            if result != Err(RangeError::Unfinished) {
                self.heard(&from);
            }
            let Some(read) = self.reads.get_mut(&id) else {
                return;
            };
            match (result, view.shard(shard_id)) {
                (Ok(RangeDone::Page(page)), Some(shard)) if answers(&op, &page) => {
                    read.reader.on_page(shard, committed, &op, page);
                }
                (Err(RangeError::TooLarge { required }), _) => {
                    read.reader.on_error(StoreError::TooLarge { required });
                }
                _ => {
                    read.failed.1.insert(holder);
                }
            }
        }
        self.step_read(id);
    }

    // Whom a page was asked of has answered, or did not in time.
    fn heard(&mut self, from: &Fetching) {
        let (node, asked) = match from {
            Fetching::Store { asked, .. } => (self.config.node, *asked),
            Fetching::Peer { holder, asked, .. } => (*holder, *asked),
        };
        self.slow
            .note(node, self.now.saturating_since(asked), self.now);
    }

    // The open epoch of `shard` and its sequencer, unless that is this node.
    fn sequenced_elsewhere(&self, shard: ShardId) -> Option<(EpochKey, NodeId)> {
        let epoch = self.view.shard(shard)?.current()?;
        let mut processes = self.process.iter();
        let ours = processes.any(|process| process.sequencers.contains_key(&epoch.key));
        (!ours).then_some((epoch.key, epoch.sequencer.node))
    }

    // The same, unless this node has a copy of the epoch: then it hears what
    // is committed without asking.
    fn outside(&self, shard: ShardId) -> Option<(EpochKey, NodeId)> {
        let (key, sequencer) = self.sequenced_elsewhere(shard)?;
        let holds = self.view.epoch(key)?.replica(self.config.node).is_some();
        (!holds).then_some((key, sequencer))
    }

    // Asks what is committed in the open epoch of `shard`, and returns the
    // number of the question. Asked again under the number it had, an answer
    // to an earlier try counts too, however long it was on its way.
    fn ask_commit(&mut self, shard: ShardId, before: Option<u64>) -> u64 {
        let id = before.unwrap_or_else(|| {
            self.read_seq += 1;
            self.read_seq
        });
        if let Some((key, to)) = self.outside(shard) {
            self.send_ask(id, key, to);
        }
        id
    }

    fn send_ask(&mut self, id: u64, key: EpochKey, to: NodeId) {
        self.outbound.push(Outbound::To {
            to,
            class: LinkClass::Data,
            message: PeerMessage::AskCommit(AskCommit { id, key }),
        });
    }

    // The sequencer of an epoch answered question `asked`.
    fn on_commits(&mut self, asked: u64, report: CommitReport) {
        let reported = Some((report.key, report.committed));
        let current = self.view.shard(report.key.shard).and_then(|s| s.current);
        let starts = self
            .asking
            .iter()
            .find(|(_, asking)| asking.id == asked)
            .map(|(id, _)| *id);
        if let Some(id) = starts {
            // An answer about an epoch that is over does not say where the
            // queue ends today. The read asks again.
            if current == Some(report.key)
                && let Some(asking) = self.asking.remove(&id)
            {
                self.start_read(id, asking.opening, reported);
            }
            return;
        }
        let waits = self
            .reads
            .iter_mut()
            .find(|(_, read)| read.ask.is_some_and(|(id, _)| id == asked));
        if let Some((&id, read)) = waits {
            // It can have been on its way for so long that the epoch is over,
            // or that a later answer came before it.
            let known = read.reported.filter(|(key, _)| *key == report.key);
            let is_news = known.is_none_or(|(_, committed)| committed < report.committed);
            if current == Some(report.key) && is_news {
                read.reported = reported;
                if read.waiting.is_none() {
                    self.step_read(id);
                }
            }
            return;
        }
        self.count_from(asked, &report);
    }

    // What is committed in the open epoch of `shard`, as far as a read
    // knows: this node's own knowledge, or what the sequencer reported.
    fn committed_for(&self, shard: ShardId, reported: Option<(EpochKey, Offset)>) -> Offset {
        let current = self.view.shard(shard).and_then(|shard| shard.current);
        let told = reported.filter(|(key, _)| Some(*key) == current);
        let told = told.map_or(Offset::ZERO, |(_, committed)| committed);
        self.committed(shard).max(told)
    }

    // A replica serves the open epoch as far as it knows it committed. Of
    // this node's own epochs its sequencer knows first, and tells it before
    // another node's request for a page is looked at.
    fn share_commit(&mut self, key: EpochKey) {
        let Some(process) = &self.process else {
            return;
        };
        let Some(sequencer) = process.sequencers.get(&key) else {
            return;
        };
        let committed = sequencer.committed();
        let member = self.view.epoch(key).and_then(|epoch| {
            Some(Member {
                key,
                sequencer: epoch.sequencer,
                replica: epoch.replica(self.config.node)?,
            })
        });
        if let Some(member) = member
            && committed > process.replica.open_committed(key)
        {
            self.request(Request::Commit(Commit { member, committed }));
        }
    }

    // Once a stopping node has nothing left in flight, it closes its store.
    fn finish_stop(&mut self) {
        if self.failing.is_some() {
            self.finish_fail();
            return;
        }
        if self.status != Status::Stopping || self.shutdown.is_some() || !self.work.is_empty() {
            return;
        }
        // The stop sets off a handoff: the registry supersedes this node's
        // epochs, and the node seals them while its store is still open.
        // Closing the store before the stop has even applied would refuse
        // those seals and leave the handoff to the next start.
        if let Some(down) = &self.down {
            if down.request.is_some() {
                return;
            }
            let shards = self.view.shards.iter();
            let mut ending = shards.flat_map(|shard| shard.unresolved());
            let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
            if ending.any(|epoch| needs(&self.view, epoch, self.config.node, &lacks))
                && down.until.is_some_and(|until| self.now < until)
            {
                return;
            }
        }
        self.down = None;
        match self.store.submit(StoreOp::Shutdown, self.now) {
            Ok(Started::Pending(ticket)) => self.shutdown = Some(ticket),
            Ok(Started::Ready(StoreReply::Done)) => self.status = Status::Stopped,
            // Reads still hold the store. Try again on the next call.
            Err(StoreError::Busy) => {}
            Ok(Started::Ready(_)) | Err(_) => self.halt(HaltReason::Storage),
        }
    }
}

// Whether `reply` is what `sender` may say. A link proves who is at its
// other end; this ties what arrives on it to that, so that a machine never
// takes evidence about one node from another.
//
// A member's node may have booted again since the member was assigned: a
// later boot holds the same store and answers for the earlier ones, in its
// own name. Which of two reports counts goes by the boots that gave them. The
// earlier one can be of an earlier generation. Slots go on from there, so
// they still say which was first.
pub(crate) fn speaks_for(sender: Incarnation, reply: &Reply) -> bool {
    let same_node = |other: Incarnation| other.node == sender.node;
    let in_order = |earlier: Incarnation, later: Incarnation| {
        same_node(earlier) && same_node(later) && earlier.boot_slot <= later.boot_slot
    };
    let fence = |receipt: &autobus_core::registry::FenceReceipt| {
        receipt.answered_by == sender && in_order(receipt.member, sender)
    };
    match reply {
        Reply::Store { responder, .. } => *responder == sender,
        Reply::Durable { member, .. } => member.replica == sender,
        Reply::SealBehind { member, .. } => in_order(member.replica, sender),
        Reply::Fenced(receipt) => fence(receipt),
        Reply::Sealed(answer) => fence(&answer.fence),
        Reply::StopBehind { sequencer, .. } | Reply::Stopped { sequencer, .. } => {
            *sequencer == sender
        }
        // A later boot of the sequencer's own node attests that the
        // process is gone. Nobody else can.
        Reply::Exited {
            sequencer,
            attested_by,
            ..
        } => {
            *attested_by == sender
                && same_node(*sequencer)
                && sequencer.boot_slot < attested_by.boot_slot
        }
        // Only the boot that was asked can say what it did. Another boot
        // of its node may say that it did nothing.
        Reply::Range(reply) => match reply.result {
            Ok(_) => reply.call.to == sender,
            Err(_) => same_node(reply.call.to),
        },
    }
}

// The epochs that are closed and not recovered, and all that come after one
// of them in their shard. Epochs can recover out of order, and the files of
// one that did are kept for as long as one before it is not.
pub(crate) fn pin_sets(view: &RegistryView) -> (Vec<EpochKey>, Vec<EpochKey>) {
    let mut unresolved = Vec::new();
    let mut capped = Vec::new();
    for shard in &view.shards {
        let mut behind = false;
        for epoch in &shard.epochs {
            if behind {
                capped.push(epoch.key);
            }
            if !matches!(epoch.phase, Phase::Open | Phase::Recovered) {
                unresolved.push(epoch.key);
                behind = true;
            }
        }
    }
    (unresolved, capped)
}

// The request for the page of `op` from `holder`, bound to all that the
// read relies on: the decision of the epoch, and the slots that created it
// and recovered it and those before it. `None` for an epoch or a stretch
// that is not there.
fn fetch_of(
    id: u64,
    shard: &ShardView,
    op: &ReadOp,
    holder: Incarnation,
    patience: Duration,
) -> Option<Fetch> {
    let wanted = OffsetRange::after(op.after, op.through)?;
    Some(Fetch {
        call: call_of(id, shard, op.key, wanted, holder, patience)?,
        select: op.select.clone(),
        start_ms: op.start_ms,
        max_items: op.max_items,
        max_bytes: op.max_bytes,
    })
}

// The same for whatever is asked about a stretch: what it is bound to.
fn call_of(
    id: u64,
    shard: &ShardView,
    key: EpochKey,
    range: OffsetRange,
    holder: Incarnation,
    patience: Duration,
) -> Option<RangeCall> {
    let through = shard.epochs.iter().position(|epoch| epoch.key == key)?;
    let epoch = &shard.epochs[through];
    let decision = epoch.decision.as_ref();
    let required_slot = shard.epochs[..=through]
        .iter()
        .filter_map(|epoch| epoch.recovered)
        .chain([epoch.created])
        .chain(decision.map(|decision| decision.decided_at))
        .max()?;
    Some(RangeCall {
        id,
        to: holder,
        key,
        required_slot,
        decision: decision.map(|decision| DecisionRef {
            decided_at: decision.decided_at,
            version: decision.version,
        }),
        range,
        timeout_ms: patience.as_millis() as u64,
    })
}

impl Fetching {
    // When it is late.
    fn until(&self) -> MonoTime {
        match self {
            Self::Store { until, .. } | Self::Peer { until, .. } => *until,
        }
    }
}

// Until when each node that took too long with a page is asked after all
// others.
#[derive(Debug, Default)]
struct Slow(BTreeMap<NodeId, MonoTime>);

impl Slow {
    // `node` took `took` for an answer, or did not give one in that time.
    fn note(&mut self, node: NodeId, took: Duration, now: MonoTime) {
        if took >= FETCH_TIMEOUT {
            self.0.insert(node, now + SLOW_FOR);
        }
    }

    fn has(&self, node: NodeId, now: MonoTime) -> bool {
        self.0.get(&node).is_some_and(|until| now < *until)
    }

    // Whom of `holders` to ask next, if those that `failed` are out, and how
    // long to wait. As long as there is another one this is not long. The
    // last one gets all the time that a store can take, and so does the
    // first if all are slow: then the next one is hardly better.
    fn next(
        &self,
        holders: Vec<Holder>,
        failed: impl Fn(&NodeId) -> bool,
        now: MonoTime,
    ) -> Option<(Holder, Duration)> {
        let all = holders.len();
        let left = self.last(holders, now);
        let left: Vec<Holder> = left.filter(|holder| !failed(&holder.boot.node)).collect();
        let holder = *left.first()?;
        let are_slow = left.len() == all && self.has(holder.boot.node, now);
        let patience = match left.len() == 1 || are_slow {
            true => STORE_READ_BUDGET,
            false => FETCH_TIMEOUT,
        };
        Some((holder, patience))
    }

    // `holders` in their order, but the slow ones last.
    fn last(&self, mut holders: Vec<Holder>, now: MonoTime) -> impl Iterator<Item = Holder> {
        holders.sort_by_key(|holder| self.has(holder.boot.node, now));
        holders.into_iter()
    }
}

// What a scan for the message IDs of earlier epochs has to read, for the
// sequencer of `current`: every stretch an earlier epoch of the shard
// retains, in history order, but for what is known to be older than its
// window. `None` while one of them is not recovered: its end, and what it
// lost, can still change.
#[allow(clippy::type_complexity)]
fn id_history(
    view: &RegistryView,
    shard: &ShardView,
    current: EpochKey,
) -> Option<(
    Vec<(EpochKey, Slot, u32)>,
    VecDeque<(EpochKey, u64, Offset, Offset)>,
)> {
    let mut plan = Vec::new();
    let mut todo = VecDeque::new();
    for epoch in shard.epochs.iter().filter(|epoch| epoch.key != current) {
        let (Some(recovered), Some(decision)) = (epoch.recovered, &epoch.decision) else {
            return None;
        };
        plan.push((epoch.key, recovered, decision.version));
        let window_ms = epoch.dedup_window_ms;
        let Some(from) = trim::ids_after(view, shard, epoch.key, window_ms) else {
            continue;
        };
        for stretch in retained(from, decision.end, &decision.losses) {
            let after = Offset::new(stretch.first().get() - 1).unwrap_or(Offset::ZERO);
            todo.push_back((epoch.key, window_ms, after, stretch.last()));
        }
    }
    Some((plan, todo))
}
