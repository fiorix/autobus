//! The registry seam: what is proposed to the replicated registry, what it
//! answers, and the applied state every other component reads.
//!
//! Commands carry evidence and never a conclusion. Apply derives the end,
//! the loss and the repair range from the evidence, so a proposer cannot
//! state an outcome that its evidence does not support.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use crate::disk::{Disk, DiskWork};
use crate::id::{
    ClientKey, ClusterId, Epoch, EpochKey, GenerationId, Incarnation, Member, NodeId, NodeKey,
    Offset, Paths, Permissions, ReplicaId, Roles, ShardId, Slot, TokenId,
};
use crate::metrics::Page;
use crate::peer::PeerId;
use crate::position::{Cursor, LogPoint};
use crate::range::{LossRange, OffsetRange, intersect, retained, union};
use crate::time::MonoTime;
use crate::wire::Digest;
use crate::{codec_enum, codec_struct};

/// The largest `max_payload` a cluster can be created with. A record of
/// such a message, with the longest queue name and message ID, is the
/// largest a link carries in one message
/// ([`MAX_RECORD_BYTES`](crate::peer::MAX_RECORD_BYTES)).
pub const MAX_PAYLOAD: u32 =
    (crate::peer::MAX_RECORD_BYTES - crate::record::Record::max_encoded_len(0)) as u32;

/// The most shards a cluster can be created with. Every node holds state
/// per shard, so the count is bounded where it is fixed.
pub const MAX_SHARDS: u32 = 65_536;

macro_rules! settings {
    ($($(#[$doc:meta])* $name:ident: $type:ty = $default:expr,)+) => {
        /// Mutable cluster settings. The defaults are the starting values of
        /// the design and are meant to be measured, not trusted.
        #[derive(Clone, Debug, Eq, PartialEq)]
        pub struct Settings {
            $($(#[$doc])* pub $name: $type,)+
        }

        impl Default for Settings {
            fn default() -> Self {
                Self { $($name: $default,)+ }
            }
        }

        codec_struct!(Settings { $($name,)+ });

        /// What of the settings is to change. Two admins who change
        /// different ones do not undo each other that way.
        #[derive(Clone, Debug, Default, Eq, PartialEq)]
        pub struct SettingsChange {
            $($(#[$doc])* pub $name: Option<$type>,)+
        }

        codec_struct!(SettingsChange { $($name,)+ });

        impl Settings {
            /// These settings with `change` made.
            pub fn with(&self, change: &SettingsChange) -> Self {
                Self { $($name: change.$name.unwrap_or(self.$name),)+ }
            }
        }
    };
}

settings! {
    /// Replicas per new epoch: 1 or 3.
    replication: u8 = 3,
    /// Age, in registry time, after which a released record can be trimmed.
    retention_ms: u64 = 72 * 60 * 60 * 1_000,
    /// Deduplication window of new epochs.
    dedup_window_ms: u64 = 120_000,
    /// Interval of node heartbeats, reverse probes and ingress barriers.
    liveness_interval_ms: u64 = 1_000,
    /// Local time a proposer waits after a base tick applies.
    tick_interval_ms: u64 = 1_000,
    /// Silence after which a node is suspected.
    node_timeout_ms: u64 = 5_000,
    /// Silence from a replica after which its sequencer asks for a reseat.
    store_timeout_ms: u64 = 3_000,
    /// Window in which repeated reseats of a shard move its sequencer.
    reseat_cooldown_ms: u64 = 30_000,
    /// Polling interval of nodes that follow decided slots.
    follow_interval_ms: u64 = 200,
    /// Largest registry time advance one tick can carry.
    max_tick_delta_ms: u64 = 60_000,
    /// Delay before placing unassigned shards on a cold start.
    placement_holddown_ms: u64 = 30_000,
    /// Background rebalance pace, in shards per minute. Zero disables it.
    trickle_rebalance_rate: u32 = 1,
    /// Registry time without a transition before the next ranked candidate
    /// may take over a recovery.
    recovery_takeover_timeout_ms: u64 = 15_000,
    /// Interval between fresh TLS dials of each node.
    fresh_dial_interval_ms: u64 = 60_000,
    /// Total time a sequencer accepts `behind` and `busy` replies before it
    /// asks for a reseat.
    lag_reply_budget_ms: u64 = 10_000,
    /// Wait after the first fence receipt for the remaining clean answers.
    seal_clean_wait_ms: u64 = 500,
    /// Planned handoffs in progress at once. Zero pauses new ones.
    max_planned_moves: u32 = 8,
    /// Handoffs that may sit in the stalled set.
    max_stalled_moves: u32 = 8,
    /// Encoded bytes a shard may accept while a predecessor is unrecovered.
    unrecovered_write_cap_bytes: u64 = 64 << 20,
    /// Registry time a shard may accept writes while a predecessor is
    /// unrecovered.
    unrecovered_write_cap_age_ms: u64 = 600_000,
}

/// Shortest deduplication window. Release is sampled four times per window,
/// and one millisecond is the finest interval.
const MIN_DEDUP_WINDOW_MS: u64 = 4;

/// The longest interval or timeout, one day. A longer one is a slip that
/// would hit all nodes at once.
const MAX_TIMER_MS: u64 = 24 * 60 * 60 * 1_000;

/// The least for what repeats all the time, and for a disk to sync a record.
const OFTEN_MS: u64 = 100;

const SECOND_MS: u64 = 1_000;

/// A setting that a cluster cannot run with, and what it can be while the
/// others are as they are.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BadSetting {
    /// The name of the setting, as the field is called.
    pub name: &'static str,
    /// The least that it can be.
    pub least: u64,
    /// The most that it can be. If this is below `least`, one of the others
    /// has to change first.
    pub most: u64,
}

impl fmt::Display for BadSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { name, least, most } = self;
        match *most {
            _ if *name == "replication" => write!(f, "{name} is either {least} or {most}"),
            u64::MAX => write!(f, "{name} is at least {least}"),
            _ => write!(f, "{name} is from {least} to {most}"),
        }
    }
}

impl Settings {
    /// Whether a cluster whose longest deduplication window is
    /// `max_dedup_window_ms` can run with these.
    ///
    /// Every voter decides by this what it applies, so these ranges belong to
    /// the format of the registry: two versions of them are two formats.
    ///
    /// # Errors
    ///
    /// The first setting that is out of its range.
    pub fn check(&self, max_dedup_window_ms: u64) -> Result<(), BadSetting> {
        let bad = |name, least, most| BadSetting { name, least, most };
        if !matches!(self.replication, 1 | 3) {
            return Err(bad("replication", 1, 3));
        }
        // Below these a cluster can shut out whoever could set them right, or
        // have no time for anything else. The next start reads the same ones
        // again.
        let day = MAX_TIMER_MS;
        let ranges = [
            // A proof of contact is an answer of a majority. If it takes
            // longer than this, no node is ready and no admin can connect.
            ("node_timeout_ms", self.node_timeout_ms, SECOND_MS, day),
            // Each of these is a round of messages, and a tick a slot in
            // every log as well. After a beat that is lost the next one still
            // comes in time, with a whole interval to spare.
            (
                "liveness_interval_ms",
                self.liveness_interval_ms,
                OFTEN_MS,
                self.node_timeout_ms / 3,
            ),
            ("tick_interval_ms", self.tick_interval_ms, OFTEN_MS, day),
            ("follow_interval_ms", self.follow_interval_ms, OFTEN_MS, day),
            // A member has to sync a record in that time, or each write costs
            // the shard its epoch.
            (
                "store_timeout_ms",
                self.store_timeout_ms,
                OFTEN_MS,
                self.node_timeout_ms.saturating_sub(1),
            ),
            // The members of a new epoch hear of it after its sequencer does,
            // and are behind until then. They would end it at once.
            (
                "lag_reply_budget_ms",
                self.lag_reply_budget_ms,
                SECOND_MS,
                day,
            ),
            // Everybody would begin the same recovery, and every node open
            // connections to every other without a pause.
            (
                "recovery_takeover_timeout_ms",
                self.recovery_takeover_timeout_ms,
                SECOND_MS,
                day,
            ),
            (
                "fresh_dial_interval_ms",
                self.fresh_dial_interval_ms,
                SECOND_MS,
                day,
            ),
            // Registry time would fall behind the clock with every tick, and
            // whatever waits by it would hardly end.
            (
                "max_tick_delta_ms",
                self.max_tick_delta_ms,
                self.tick_interval_ms,
                day,
            ),
            // These only put something off.
            ("reseat_cooldown_ms", self.reseat_cooldown_ms, 0, day),
            ("placement_holddown_ms", self.placement_holddown_ms, 0, day),
            ("seal_clean_wait_ms", self.seal_clean_wait_ms, 0, day),
            (
                "dedup_window_ms",
                self.dedup_window_ms,
                MIN_DEDUP_WINDOW_MS,
                max_dedup_window_ms,
            ),
            (
                "retention_ms",
                self.retention_ms,
                max_dedup_window_ms.saturating_add(1),
                u64::MAX,
            ),
        ];
        let is_out = |&&(_, value, least, most): &&(_, u64, _, _)| !(least..=most).contains(&value);
        match ranges.iter().find(is_out) {
            Some(&(name, _, least, most)) => Err(bad(name, least, most)),
            None => Ok(()),
        }
    }
}

impl Settings {
    /// The age, in registry time, at which a mark is trimmed: the retention,
    /// and never before the longest window of message IDs is over. Voters
    /// apply it, so it belongs to the format of the registry.
    pub fn trim_after_ms(&self, max_dedup_window_ms: u64) -> u64 {
        self.retention_ms.max(window_over_ms(max_dedup_window_ms))
    }

    /// The least time, in registry time, between two marks of a shard. What
    /// is trimmed goes by so much later than it could, and a shard has no
    /// more than seventeen marks. Voters apply it, so it belongs to the
    /// format of the registry.
    pub fn mark_every_ms(&self, max_dedup_window_ms: u64) -> u64 {
        (self.trim_after_ms(max_dedup_window_ms) / 16).max(self.tick_interval_ms)
    }
}

/// Registry time without a transition after which a handoff counts as
/// stalled.
pub const STALLED_AFTER_MS: u64 = 60_000;

/// The planned moves of a cluster. None is on record: which shards have to
/// move follows from the nodes, the settings and the epochs, and a move that
/// runs is a handoff like any other. So a recovery that is owed for another
/// reason counts here as well, and goes first.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Moves {
    /// Shards whose open epoch has a seat that has to move, or another number
    /// of members than new epochs have.
    pub waiting: u32,
    /// Shards with an epoch that is superseded and not recovered.
    pub unresolved: u32,
    /// Those of them without a transition for [`STALLED_AFTER_MS`].
    pub blocked: u32,
}

impl Moves {
    /// The handoffs in the stalled set.
    pub fn stalled(&self, settings: &Settings) -> u32 {
        self.blocked.min(settings.max_stalled_moves)
    }

    /// How many may start now. A limit that is lowered stops starts and
    /// nothing else.
    pub fn may_start(&self, settings: &Settings) -> u32 {
        let active = self.unresolved.saturating_sub(self.stalled(settings));
        settings.max_planned_moves.saturating_sub(active)
    }
}

/// Whether a node keeps the seats it has for `role`. That it is down or full
/// plays no part: the one is a failure and handled at once, and the other
/// only keeps new seats away.
pub fn keeps_seat(state: NodeState, roles: Roles, weight: u32, role: Roles) -> bool {
    state == NodeState::Active && weight > 0 && roles.contains(role)
}

/// The age, in registry time, at which a deduplication window of `window_ms`
/// is over for certain. Windows run on the clocks of sequencers, which may
/// be slower than the registry's by the small margin that is added.
pub fn window_over_ms(window_ms: u64) -> u64 {
    window_ms.saturating_add(window_ms.div_ceil(64))
}

/// Where a shard epoch stands on the way from writing to released.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Phase {
    /// The current assignment. Its sequencer issues positions.
    Open,
    /// Superseded. Committed reads continue, successors may not store.
    Closing,
    /// One original member durably refuses further stores.
    Fenced,
    /// The end is fixed. Successors may store within the write limits.
    Decided,
    /// The required copies are verified. Reads may cross the boundary.
    Recovered,
}

codec_enum!(Phase {
    0 => Open,
    1 => Closing,
    2 => Fenced,
    3 => Decided,
    4 => Recovered,
});

/// Administrative state of a node.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum NodeState {
    /// Eligible for assignments.
    Active,
    /// Serving existing assignments, receiving no new ones.
    Draining,
    /// Banned: peers close and refuse its links.
    Blocked,
    /// No longer a member.
    Removed,
}

impl NodeState {
    /// Whether the node takes part in the cluster. A draining node still
    /// serves and answers for what it holds.
    pub fn is_member(self) -> bool {
        matches!(self, Self::Active | Self::Draining)
    }
}

codec_enum!(NodeState {
    0 => Active,
    1 => Draining,
    2 => Blocked,
    3 => Removed,
});

/// A durable refusal of further stores for one epoch by one original
/// member. It proves the refusal and nothing about the stored tail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FenceReceipt {
    /// The fenced epoch.
    pub key: EpochKey,
    /// The replica incarnation the assignment names.
    pub member: Incarnation,
    /// The boot of that node which answers: `member` itself, or a later
    /// boot on the same continuous store. A fence is synced once, and
    /// whichever boot holds the store speaks for it from then on. So a
    /// boot that is banned after it synced one leaves the fence, and not
    /// its name, to the next.
    pub answered_by: Incarnation,
    /// The registry slot the node had applied when it fenced. It is at
    /// least the slot that superseded the epoch.
    pub applied: Slot,
}

codec_struct!(FenceReceipt {
    key,
    member,
    answered_by,
    applied
});

/// What a fenced member reports about its stored tail after flushing it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TailReport {
    /// Whether the tail holds every record the member accepted. A member
    /// that may have lost accepted records reports dirty and offers only
    /// its verified prefix. A copy of the member's disk can be clean and
    /// lack what came later.
    pub clean: bool,
    /// The floor the member's store was told: everything through it is
    /// trimmed. It can be behind the floor of the registry, never ahead.
    pub floor: Offset,
    /// The verified durable prefix: every offset in `(floor, tail]` is on
    /// disk and checked. Never below the floor.
    pub tail: Offset,
    /// Verified durable ranges above `tail`, beyond a hole. They never
    /// extend the contiguous prefix.
    pub beyond: Vec<OffsetRange>,
    /// Ranges above `tail` that a synced marker proves were durable here
    /// and that no longer verify. Known damage, as opposed to a suffix
    /// that was never confirmed.
    pub unavailable: Vec<OffsetRange>,
    /// The highest commit the member learned from its sequencer.
    pub committed: Offset,
    /// Encoded size of the records in `(floor, tail]`. After a trim it can
    /// be more than that, as nobody reads what goes. It is zero exactly
    /// when there is none.
    pub retained_bytes: u64,
    /// No record of the epoch that the member has is stamped later. Zero
    /// when it has none. The sequencer of the next epoch can have a clock
    /// that is behind.
    pub newest_ms: u64,
}

codec_struct!(TailReport {
    clean,
    floor,
    tail,
    beyond,
    unavailable,
    committed,
    retained_bytes,
    newest_ms
});

/// One member's answer to a seal: its fence receipt and, once the tail is
/// flushed, its tail report.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SealAnswer {
    /// The durable refusal.
    pub fence: FenceReceipt,
    /// The tail report, absent while the member is still flushing.
    pub tail: Option<TailReport>,
}

codec_struct!(SealAnswer { fence, tail });

/// A sequencer's statement that every replica of its epoch held the records
/// through `committed` in memory.
///
/// The report names the epoch it was made for. One incarnation sequences
/// many shards, so a report that named only the sequencer could be counted
/// for another of its epochs. Apply counts it only for the epoch it names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitReport {
    /// The epoch the commit belongs to.
    pub key: EpochKey,
    /// The sequencer incarnation of the epoch.
    pub sequencer: Incarnation,
    /// The committed offset.
    pub committed: Offset,
}

codec_struct!(CommitReport {
    key,
    sequencer,
    committed
});

/// What a sequencer tells of its open epoch, so that the age of what is
/// readable by now can be measured.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Release {
    /// How far the epoch is committed.
    pub commit: CommitReport,
    /// No record through there has a later timestamp, in this epoch or, if
    /// they are not marked yet, in those before it. It can be more than the
    /// newest there is. For the earlier epochs it is the clock of this
    /// sequencer after all of them were recovered, so it is as good as the
    /// clocks of two nodes agree.
    pub newest_ms: u64,
}

codec_struct!(Release { commit, newest_ms });

/// A member's statement that a completed sync covers its contiguous prefix
/// through `through`.
///
/// The report names the whole assignment, as the member's reply did. One
/// incarnation is a replica of many shards, so apply counts a report only
/// for the epoch, sequencer and replica it names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableReport {
    /// The member that synced.
    pub member: Member,
    /// The durable offset.
    pub through: Offset,
}

codec_struct!(DurableReport { member, through });

/// A store's statement that it holds verified, synced copies of ranges of a
/// decided epoch. It is bound to the decision by the slot that fixed the
/// end, which never changes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepairReceipt {
    /// The decided epoch.
    pub key: EpochKey,
    /// The slot that fixed the end of the epoch.
    pub decided_at: Slot,
    /// The current boot of the node that holds the copies.
    pub holder: Incarnation,
    /// The verified ranges.
    pub ranges: Vec<OffsetRange>,
}

codec_struct!(RepairReceipt {
    key,
    decided_at,
    holder,
    ranges
});

/// The most stretches that a node names of one epoch as lacking. One that
/// lacks more joins the nearest, see [`joined`](crate::range::joined).
pub const MAX_LACKS: usize = 8;

/// All that a node lacks of one epoch, as far as its store has looked: of
/// what is on record for it, and of what it took and is not on record yet.
///
/// It takes the place of what the node said of that epoch before. So a copy
/// that was made again needs no word of its own, and nobody but the node
/// can take back what the node said.
///
/// Good records can be among it, where stretches were joined. It is a
/// reason to ask others first, to copy, and to keep other copies. It is
/// never a reason to give a record up.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lacks {
    /// The epoch.
    pub key: EpochKey,
    /// The stretches, ascending, at most [`MAX_LACKS`], and none that
    /// touches the next. There are none where the node has everything.
    pub ranges: Vec<OffsetRange>,
    /// The slot of the node's last word on this epoch that is on record, or
    /// zero if there is none. If it is another one, this word is late and
    /// changes nothing.
    pub seen: Slot,
}

codec_struct!(Lacks { key, ranges, seen });

impl Lacks {
    /// Whether the stretches are as a node has to name them.
    pub fn is_sound(&self) -> bool {
        let apart = |pair: &[OffsetRange]| {
            let next = pair[0].last().next();
            next.is_some_and(|next| next < pair[1].first())
        };
        self.ranges.len() <= MAX_LACKS && self.ranges.windows(2).all(apart)
    }
}

/// Proof that a superseded sequencer can no longer advance commit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StopEvidence {
    /// The sequencer closed admission, froze its commit and answered. The
    /// receipt is kept whole: apply counts it only for the epoch and the
    /// sequencer it names, whatever command carries it.
    Stopped {
        /// The epoch the sequencer stopped.
        key: EpochKey,
        /// The sequencer that answered.
        sequencer: Incarnation,
        /// The final committed offset.
        committed: Offset,
    },
    /// The process that ran the sequencer exited. A later boot of the same
    /// node attests it while holding the lock on the original, continuous
    /// store.
    ProcessExited {
        /// The attesting boot.
        attested_by: Incarnation,
    },
    /// An operator confirms the sequencer was fenced or destroyed by means
    /// outside the cluster.
    Operator {
        /// The admin key that confirmed it.
        key: ClientKey,
        /// The operator's stated reason.
        reason: String,
    },
    /// The generation of the epoch is over. Whoever recovers a cluster sees
    /// to it before that no process of the old generation runs any more.
    /// Only the recovery itself puts this on record: no command may carry
    /// it.
    Recovery {
        /// The generation that the cluster went on in.
        generation: GenerationId,
        /// Whether the epoch was still open in the state that this
        /// generation began with. Otherwise it was superseded there, and the
        /// voters that were lost can have ended it.
        was_open: bool,
    },
}

codec_enum!(StopEvidence {
    0 => Stopped { key, sequencer, committed },
    1 => ProcessExited { attested_by },
    2 => Operator { key, reason },
    3 => Recovery { generation, was_open },
});

/// The state an admin expects an epoch to be in. A conditional command is
/// rejected if the epoch moved on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExpectedState {
    /// The expected phase.
    pub phase: Phase,
    /// The expected decision version, for a decided or recovered epoch.
    pub version: Option<u32>,
}

codec_struct!(ExpectedState { phase, version });

/// What an admin reviewed before ending a fenced epoch by force: the end
/// and the losses the registry was expected to derive.
///
/// Evidence can change between the review and apply, for example when a
/// surviving member restarts with damage and reports a shorter tail. Apply
/// derives the end and the losses again from what it holds and from the
/// answers of the command, and rejects the command when either differs, so
/// a delayed request never declares more loss than was accepted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReviewedEnd {
    /// The surviving prefix the admin reviewed.
    pub end: Offset,
    /// The losses the admin accepted, in ascending order.
    pub losses: Vec<LossRange>,
}

codec_struct!(ReviewedEnd { end, losses });

/// The consensus configuration every member of a generation starts from.
/// It is fixed when the generation is created and never changes: a node
/// that joins later receives the same values and keeps them beside its
/// identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Genesis {
    /// The generation.
    pub generation: GenerationId,
    /// The first voters.
    pub voters: Vec<ReplicaId>,
    /// The order in which the first voters lead.
    pub leader_order: Vec<ReplicaId>,
    /// The largest consensus entry, in bytes.
    pub max_entry_bytes: u32,
    /// The largest consensus message, in bytes. It is at most
    /// [`MAX_CONSENSUS_FRAME`](crate::peer::MAX_CONSENSUS_FRAME), so that
    /// it crosses a control link whole.
    pub max_message_bytes: u32,
}

codec_struct!(Genesis {
    generation,
    voters,
    leader_order,
    max_entry_bytes,
    max_message_bytes
});

/// The first command of a cluster: its fixed and initial settings, its
/// first node and its first admin key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Bootstrap {
    /// The logical cluster.
    pub cluster_id: ClusterId,
    /// The first recovery generation.
    pub generation: GenerationId,
    /// The initial cluster version.
    pub cluster_version: u32,
    /// Number of shards, 1 through [`MAX_SHARDS`], fixed for the life of
    /// the cluster.
    pub shard_count: u32,
    /// Largest client message, headers and payload together, fixed for the
    /// life of the cluster. At most [`MAX_PAYLOAD`].
    pub max_payload: u32,
    /// Largest deduplication window the cluster can ever configure.
    pub max_dedup_window_ms: u64,
    /// The initial mutable settings.
    pub settings: Settings,
    /// Public key of the first node.
    pub node_key: NodeKey,
    /// Advertised URL of the first node.
    pub url: String,
    /// Zone of the first node.
    pub zone: Option<String>,
    /// Roles of the first node.
    pub roles: Roles,
    /// Placement weight of the first node, 1 through 64.
    pub weight: u32,
    /// The first admin key. It receives every permission.
    pub admin_key: ClientKey,
}

codec_struct!(Bootstrap {
    cluster_id,
    generation,
    cluster_version,
    shard_count,
    max_payload,
    max_dedup_window_ms,
    settings,
    node_key,
    url,
    zone,
    roles,
    weight,
    admin_key,
});

/// One input to the replicated registry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    /// Creates the cluster. Valid only on an empty registry.
    Bootstrap(Box<Bootstrap>),
    /// Advances registry time by the proposer's elapsed local time since
    /// the base tick applied. Each base advances once.
    Tick {
        /// Sequence of the latest tick the proposer had applied.
        base_seq: u64,
        /// Whole milliseconds elapsed locally since that tick applied.
        delta_ms: u64,
    },
    /// Records a new incarnation of a node and supersedes the assignments
    /// of its previous one.
    Boot {
        /// The generation the node believes is active.
        generation: GenerationId,
        /// The booting node.
        node: NodeId,
        /// The boot slot the node last held, or `None` on its first boot.
        expected_prev: Option<Slot>,
        /// Fresh per process start. A retry of the same start repeats it.
        nonce: [u8; 16],
        /// Version of the booting binary.
        binary_version: String,
        /// Highest cluster version the binary supports.
        max_cluster_version: u32,
    },
    /// Reports a graceful shutdown, superseding the node's assignments.
    Down {
        /// The incarnation shutting down.
        incarnation: Incarnation,
    },
    /// A sequencer asks for a new epoch after replicas stopped answering.
    Reseat {
        /// The epoch to supersede, which must be the current assignment.
        key: EpochKey,
        /// The requesting sequencer.
        sequencer: Incarnation,
        /// Replicas that exhausted the store timeout or the lag budget.
        /// Empty when the reseat is for offset exhaustion, which excludes
        /// nobody.
        timed_out: Vec<NodeId>,
        /// The sequencer's committed offset.
        committed: Offset,
        /// The latest durability report of each member, where known.
        durable: Vec<DurableReport>,
        /// Encoded bytes admitted but not released, reservations included.
        unreleased_bytes: u64,
    },
    /// Records that original members durably refuse further stores, and
    /// what they hold.
    ///
    /// An answer counts after the end is fixed as well. The end stays, and
    /// so do the sources it was fixed from. But a member that has lost
    /// records since is no longer taken for a holder of them, and whoever
    /// has to declare them lost sees that nobody has them.
    Fenced {
        /// The superseded epoch.
        key: EpochKey,
        /// The answers collected so far, at least one.
        answers: Vec<SealAnswer>,
    },
    /// Completes a handoff in one step when every original member answered
    /// clean, and none of them ends before the end that they give.
    SealClean {
        /// The superseded epoch.
        key: EpochKey,
        /// One clean answer per original member.
        answers: Vec<SealAnswer>,
        /// Commit evidence, kept for message ID reconstruction.
        commits: Vec<CommitReport>,
    },
    /// Fixes the end of an epoch from the clean tails that are enough for it,
    /// or from what all members hold together. See
    /// [`end_of`](crate::evidence::end_of).
    Decided {
        /// The superseded epoch.
        key: EpochKey,
        /// The answers the end is derived from.
        answers: Vec<SealAnswer>,
        /// Commit evidence.
        commits: Vec<CommitReport>,
        /// Earlier durability reports of members that have not answered.
        durable: Vec<DurableReport>,
    },
    /// Merges later commit and durability evidence into a superseded epoch
    /// without changing its end.
    AdvanceProven {
        /// The superseded epoch.
        key: EpochKey,
        /// Commit evidence.
        commits: Vec<CommitReport>,
        /// Durability evidence.
        durable: Vec<DurableReport>,
    },
    /// Records proof that a superseded sequencer can no longer advance
    /// commit. Required before any loss in its epoch is released.
    StopSequencer {
        /// The superseded epoch.
        key: EpochKey,
        /// Its sequencer.
        sequencer: Incarnation,
        /// The proof.
        evidence: StopEvidence,
    },
    /// Publishes a decided epoch as recovered once the required copies are
    /// verified.
    Recovered {
        /// The decided epoch.
        key: EpochKey,
        /// The slot that fixed its end.
        decided_at: Slot,
        /// The decision version the receipts were collected against.
        version: u32,
        /// Receipts covering the repair range.
        receipts: Vec<RepairReceipt>,
    },
    /// An admin explicitly abandons unrecoverable data under a recorded
    /// fence.
    ForceEnd {
        /// Identifies the request across relay retries.
        request_id: [u8; 16],
        /// The admin key that issued it.
        by: ClientKey,
        /// The epoch.
        key: EpochKey,
        /// The state the admin reviewed.
        expect: ExpectedState,
        /// The exact range to declare lost in a decided or recovered
        /// epoch, or `None` to end a fenced epoch.
        range: Option<OffsetRange>,
        /// The end and losses the admin reviewed, required to end a fenced
        /// epoch and absent otherwise.
        reviewed: Option<ReviewedEnd>,
        /// Holders the admin declares permanently lost.
        gone: Vec<Incarnation>,
        /// Answers of surviving members, for a fenced epoch.
        answers: Vec<SealAnswer>,
        /// Explicit acceptance of the loss. Apply rejects `false`.
        accept_loss: bool,
        /// The operator's stated reason.
        reason: String,
    },
    /// Creates a join token. Repeated with the same fields it changes
    /// nothing, for as long as the token exists, used up or not. Once
    /// registry time has reached `expires_ms` the command creates nothing
    /// and is refused, so a copy that arrives late never gives a token a
    /// second life with all its uses. It is also refused if the token was
    /// revoked before.
    TokenCreate {
        /// The admin who asks.
        by: ClientKey,
        /// The token's name.
        token: TokenId,
        /// SHA-256 over the 16 bytes `autobus-token-v1`, one zero byte, the
        /// cluster id, the token id and the 32 bytes of the secret. The
        /// secret itself never enters the registry.
        secret_sha256: [u8; 32],
        /// The registry time at which the token stops admitting. Whoever
        /// issues the command fixes it once, from the registry time a
        /// node reports plus the lifetime wanted, and repeats it
        /// unchanged. At most [`MAX_TOKEN_LIFE_MS`] ahead.
        expires_ms: u64,
        /// How many nodes it admits.
        uses: u32,
        /// The roles a node may ask for with it.
        roles: Roles,
    },
    /// Admits a node: pins its key to a new node id and a new consensus
    /// member id. The seed the node joined through proposes it, after it
    /// checked the token's secret and reached the node at `url` under the
    /// same key. A key the token already admitted gets its first answer
    /// again, and no further use is taken.
    Admit {
        /// The token the node presented.
        token: TokenId,
        /// The hash of the secret the seed checked, as
        /// [`Command::TokenCreate`] defines it. A new key is admitted
        /// only against a token that holds this hash, so an admission
        /// never spends a token that was created later under the same
        /// name. The secret itself never enters the registry.
        secret_sha256: [u8; 32],
        /// The expiry of the token the seed checked. A token made again
        /// under the same name with the same secret has a later one, so
        /// hash and expiry together name one creation, and an admission
        /// that was held up never spends a later one.
        expires_ms: u64,
        /// The node's public key.
        key: NodeKey,
        /// The URL the node advertises.
        url: String,
        /// Its zone.
        zone: Option<String>,
        /// The roles it asks for.
        roles: Roles,
        /// Its placement weight, 1 through 64.
        weight: u32,
    },
    /// A voter reports that it cannot reach a node. The proposer is the
    /// reporter. A node is down once more than half of the effective
    /// voters hold such a report for its current boot.
    Suspect {
        /// The boot that is silent.
        target: Incarnation,
        /// Orders the reports of one reporter about one target. Only the
        /// latest counts.
        seq: u64,
        /// The paths that failed, at least one.
        failed: Paths,
    },
    /// A voter withdraws its report: every path works again for the same
    /// boot.
    Unsuspect {
        /// The boot that answers again.
        target: Incarnation,
        /// Orders this against the reporter's earlier reports.
        seq: u64,
    },
    /// Records that these nodes are to vote as well. The registry only
    /// records the change here. The leading voter then drives it through
    /// consensus, and the voters change at the slot consensus fixes for
    /// it.
    Promote {
        /// The admin who asks.
        by: ClientKey,
        /// Since when the voters that the admin saw decide
        /// ([`ClusterView::elected`]).
        expect: Slot,
        /// The nodes to add, in ascending order, at least one.
        nodes: Vec<NodeId>,
    },
    /// An admin abandons an epoch whose members can never return a
    /// fence. It is the last resort: every record of the epoch is
    /// declared lost, the order of success against writers of the epoch
    /// that may still run is given up, and the incarnations named are
    /// banned for good. Apply refuses it once any member has a fence on
    /// record: a forced end is the way then.
    AbandonEpoch {
        /// Identifies the request across relay retries.
        request_id: [u8; 16],
        /// The admin key that issued it.
        by: ClientKey,
        /// The epoch.
        key: EpochKey,
        /// Its sequencer, exactly as the registry has it. It is banned
        /// like the members, also where it holds no copy.
        sequencer: Incarnation,
        /// Every member of the epoch, exactly as the registry has them.
        /// The operator has confirmed by means outside the cluster that
        /// each of them, and the sequencer, is destroyed or fenced.
        members: Vec<Incarnation>,
        /// Explicit waiver of the order of success across the epoch.
        /// Apply rejects `false`.
        waive_order: bool,
        /// Explicit acceptance of the loss of the whole epoch. Apply
        /// rejects `false`.
        accept_loss: bool,
        /// The operator's stated reason.
        reason: String,
    },
    /// Copies of an epoch whose end is fixed, put on record beside those
    /// that count for its recovery. Nobody else would know of them: the
    /// node that holds one can go down, or be back only after the recovery,
    /// and its records be declared lost although they are there.
    ///
    /// They join the locations of the epoch and change nothing else, before
    /// the recovery and after it. What is on record already, or lies in a
    /// declared loss, is accepted and adds nothing.
    Repaired {
        /// The epoch, decided or recovered.
        key: EpochKey,
        /// What the stores that hold them say.
        receipts: Vec<RepairReceipt>,
    },
    /// Sequencers tell how far their epochs are committed, so that the age
    /// of what is readable by now can be measured. It is, wherever no
    /// earlier epoch of the shard is unresolved.
    ///
    /// Apply notes each as a [`Mark`]. It passes over an epoch that is not
    /// open, one behind an unresolved epoch, a commit that is on record
    /// already and one that comes too soon after the last mark; the others
    /// count all the same. When the floor rises, so do the commit and what
    /// each member is proven to hold.
    Released {
        /// The commits, all of one sequencer: the proposer.
        commits: Vec<Release>,
    },
    /// A node is to give up its seats. It gets no new ones from here on, and
    /// its shards move away at the pace the settings allow. It serves what it
    /// has until then, and what it holds for as long as that is retained.
    ///
    /// A node that drains already is left as it is.
    Drain {
        /// The admin who asks.
        by: ClientKey,
        /// The node, which has to be active.
        node: NodeId,
        /// The last change of the node that the admin saw
        /// ([`NodeView::changed`]).
        expect: Slot,
        /// Whether to pass over the concerns that an operator may pass over.
        force: bool,
    },
    /// A node that drains takes seats again. What has moved stays where it
    /// is, and what is under way goes on. An active node is left as it is.
    Undrain {
        /// The admin who asks.
        by: ClientKey,
        /// The node.
        node: NodeId,
        /// The last change of the node that the admin saw.
        expect: Slot,
    },
    /// Changes settings. All that is asked for is checked together with what
    /// stays, and either all of it holds afterwards or none.
    SetConfig {
        /// The admin who asks.
        by: ClientKey,
        /// The last change of the settings that the admin saw
        /// ([`ClusterView::configured`]).
        expect: Slot,
        /// What to change.
        change: Box<SettingsChange>,
        /// Whether to pass over the concerns that an operator may pass over.
        force: bool,
    },
    /// A node reports whether its store has room for new epochs. A full one
    /// gets no new seats.
    Capacity {
        /// The incarnation that reports: the proposer.
        incarnation: Incarnation,
        /// Whether it is full.
        full: bool,
    },
    /// Records that this node is to vote no longer. As with `Promote` the
    /// leading voter then drives it through consensus, and only once more
    /// than half of the voters hold what was decided before them.
    Demote {
        /// The admin who asks.
        by: ClientKey,
        /// Since when the voters that the admin saw decide
        /// ([`ClusterView::elected`]).
        expect: Slot,
        /// The voter to take away, which need not be up. The last one stays.
        node: NodeId,
    },
    /// Calls off a change of the voters that is recorded and not decided.
    /// The leading voter then puts the voters in force to consensus instead
    /// of the change. Whichever of the two consensus decides holds, so this
    /// can come too late.
    CancelVoters {
        /// The admin who asks.
        by: ClientKey,
        /// The change: the slot that recorded it.
        requested: Slot,
    },
    /// Shuts a node out: nobody talks to it any more, its open epochs end at
    /// once, and what it holds counts as out of reach. It can be let in again
    /// with all it has.
    Block {
        /// The admin who asks.
        by: ClientKey,
        /// The node, which is active or drains.
        node: NodeId,
        /// The last change of the node that the admin saw
        /// ([`NodeView::changed`]).
        expect: Slot,
        /// Whether to pass over the concerns that an operator may pass over.
        force: bool,
    },
    /// Lets a blocked node in again. It is active then, also if it drained
    /// before, and takes seats again.
    Unblock {
        /// The admin who asks.
        by: ClientKey,
        /// The node.
        node: NodeId,
        /// The last change of the node that the admin saw.
        expect: Slot,
    },
    /// Takes a node out for good, with its key: it can come back only as
    /// another one. It must have no part in anything any more, so it is
    /// drained or blocked first, and no voter.
    Remove {
        /// The admin who asks.
        by: ClientKey,
        /// The node.
        node: NodeId,
        /// The last change of the node that the admin saw.
        expect: Slot,
        /// Whether to pass over the concerns that an operator may pass over.
        force: bool,
    },
    /// Changes where a node is reached or what it may be assigned.
    UpdateNode {
        /// The admin who asks.
        by: ClientKey,
        /// The node, which is not removed.
        node: NodeId,
        /// The last change of the node that the admin saw.
        expect: Slot,
        /// What is to change, at least one thing.
        change: Box<NodeChange>,
        /// Whether to pass over the concerns that an operator may pass over.
        force: bool,
    },
    /// Says what a client may do from now on. With no permissions left the
    /// key is revoked: what it asks for later fails, and the tokens it made
    /// admit nobody any more. Some key always keeps the admin permission.
    SetKey {
        /// The admin who asks.
        by: ClientKey,
        /// The key.
        key: ClientKey,
        /// The last change of the key that the admin saw
        /// ([`KeyView::changed`]), zero for one the registry does not hold.
        expect: Slot,
        /// All that it may do, not only what is new.
        permissions: Permissions,
        /// What operators call it, at most [`MAX_KEY_NAME`] bytes. `None`
        /// leaves the name as it is.
        name: Option<String>,
    },
    /// Makes a token admit nobody any more. It stays on record until it
    /// expires, so that a late copy of its creation does not bring it back.
    ///
    /// One that the registry does not hold is recorded as revoked for
    /// [`MAX_TOKEN_LIFE_MS`], because its creation can still be on its way.
    /// So the answer does not say whether there ever was such a token.
    RevokeToken {
        /// The admin who asks.
        by: ClientKey,
        /// The token.
        token: TokenId,
    },
    /// Moves every shard that lies elsewhere than a placement from nothing
    /// would put it. Goes once through all shards, as fast as the limits of
    /// planned moves allow, and then once more from the first one that it
    /// passed over because that had failed lately. One that runs starts over.
    Rebalance {
        /// The admin who asks.
        by: ClientKey,
        /// When the last one began that the admin saw
        /// ([`Rebalance::started`]), zero if there was none. The same admin
        /// with the same value again repeats a request that was carried out.
        expect: Slot,
    },
    /// Makes a client key an admin on the word of a voter. An operator left it
    /// on the disk of that node, because the cluster has no admin whose key is
    /// at hand. Each grant counts once, whatever becomes of its key, and not
    /// at all if the key was changed after the operator left it: then it was
    /// brought in by another one, and can have been revoked since.
    NodeGrant {
        /// The boot of the voter, which proposes this itself.
        from: Incarnation,
        /// Drawn once, together with the file that holds the key.
        grant: [u8; 16],
        /// The key. It keeps what it may do already.
        key: ClientKey,
        /// The last slot that the registry of the node had applied when the
        /// operator left the key.
        seen: Slot,
    },
    /// Gives a node another consensus member ID, because its registry is lost
    /// or cannot be read. What it promised in consensus is lost as well, so a
    /// node that votes gets none, and the ID that it had never comes back. Its
    /// epochs and its boot stay. A seed proposes this, like an admission.
    Rebind {
        /// The generation the node ran in last.
        generation: GenerationId,
        /// The node.
        node: NodeId,
        /// The member ID that it had.
        expect: ReplicaId,
        /// Drawn once by the node, and kept until it has the answer. The same
        /// one again gets the same answer.
        operation: [u8; 16],
        /// The last boot that its store began. If the registry has another
        /// one as the last, the store was set back.
        last_boot: Option<Incarnation>,
    },
    /// Lets clients in again after a recovery. The state that the generation
    /// began with can be older than what admins changed last: a key that was
    /// revoked counts again, and a node that was blocked is in again. So an
    /// admin looks at the keys and the nodes first, and
    /// [`ClusterView::admins_only`] holds until then. Where clients are let
    /// in already nothing changes.
    AdmitClients {
        /// The admin who looked.
        by: ClientKey,
        /// The generation that was looked at: the active one.
        generation: GenerationId,
    },
    /// Has the cluster go on in a later version: with the commands, rules and
    /// formats that every node can follow by now. There is no way back, and
    /// a binary that cannot follow stops.
    ///
    /// Every node counts that is neither removed nor blocked, whether it is up
    /// or not. One that is down for good is blocked or removed first.
    ///
    /// All versions know this command, so that each can be left.
    UpgradeFinalize {
        /// The admin who asks.
        by: ClientKey,
        /// The version to go on in. Where the cluster is in it already
        /// nothing changes.
        target: u32,
    },
    /// A node held what is on record for it against what its store knows,
    /// and says what it lacks.
    ///
    /// A copy counts as one that is surely there only from a node that is up
    /// and has compared since its last start: a disk can have been changed,
    /// or a record have been damaged, while the process was down.
    Compared {
        /// The current boot of the node. Another one is refused.
        holder: Incarnation,
        /// What it lacks, for each epoch in which that is not what it said
        /// before.
        epochs: Vec<Lacks>,
        /// With this, the node has compared everything that was on record
        /// for it at that slot. It counts only if no word in `epochs` is
        /// late. A node that needs several commands says it in the last,
        /// once the others are on record.
        whole: Option<Slot>,
    },
}

impl Command {
    /// The client key a command names as its author, for the commands an
    /// admin issues. A node relays such a command only for the client that
    /// authenticated as this key, and apply checks the key's permission
    /// again.
    pub fn admin_key(&self) -> Option<ClientKey> {
        match self {
            Self::ForceEnd { by, .. }
            | Self::TokenCreate { by, .. }
            | Self::Promote { by, .. }
            | Self::Demote { by, .. }
            | Self::CancelVoters { by, .. }
            | Self::Drain { by, .. }
            | Self::Undrain { by, .. }
            | Self::Block { by, .. }
            | Self::Unblock { by, .. }
            | Self::Remove { by, .. }
            | Self::UpdateNode { by, .. }
            | Self::SetKey { by, .. }
            | Self::RevokeToken { by, .. }
            | Self::Rebalance { by, .. }
            | Self::SetConfig { by, .. }
            | Self::AdmitClients { by, .. }
            | Self::UpgradeFinalize { by, .. }
            | Self::AbandonEpoch { by, .. } => Some(*by),
            // A stop that an operator confirms is the operator's command,
            // and the key that confirmed it is its author. A stop that the
            // sequencer or a later boot of its node proves is a node's own.
            Self::StopSequencer {
                evidence: StopEvidence::Operator { key, .. },
                ..
            } => Some(*key),
            _ => None,
        }
    }
}

codec_enum!(Command {
    0 => Bootstrap(bootstrap),
    1 => Tick { base_seq, delta_ms },
    2 => Boot { generation, node, expected_prev, nonce, binary_version, max_cluster_version },
    3 => Down { incarnation },
    4 => Reseat { key, sequencer, timed_out, committed, durable, unreleased_bytes },
    5 => Fenced { key, answers },
    6 => SealClean { key, answers, commits },
    7 => Decided { key, answers, commits, durable },
    8 => AdvanceProven { key, commits, durable },
    9 => StopSequencer { key, sequencer, evidence },
    10 => Recovered { key, decided_at, version, receipts },
    11 => ForceEnd {
        request_id,
        by,
        key,
        expect,
        range,
        reviewed,
        gone,
        answers,
        accept_loss,
        reason
    },
    12 => TokenCreate { by, token, secret_sha256, expires_ms, uses, roles },
    13 => Admit { token, secret_sha256, expires_ms, key, url, zone, roles, weight },
    14 => Suspect { target, seq, failed },
    15 => Unsuspect { target, seq },
    16 => Promote { by, expect, nodes },
    17 => AbandonEpoch {
        request_id,
        by,
        key,
        sequencer,
        members,
        waive_order,
        accept_loss,
        reason
    },
    18 => Repaired { key, receipts },
    19 => Released { commits },
    20 => Drain { by, node, expect, force },
    21 => Undrain { by, node, expect },
    22 => SetConfig { by, expect, change, force },
    23 => Capacity { incarnation, full },
    24 => Demote { by, expect, node },
    25 => CancelVoters { by, requested },
    26 => Block { by, node, expect, force },
    27 => Unblock { by, node, expect },
    28 => Remove { by, node, expect, force },
    29 => UpdateNode { by, node, expect, change, force },
    30 => SetKey { by, key, expect, permissions, name },
    31 => RevokeToken { by, token },
    32 => Rebalance { by, expect },
    33 => NodeGrant { from, grant, key, seen },
    34 => Rebind { generation, node, expect, operation, last_boot },
    35 => AdmitClients { by, generation },
    36 => UpgradeFinalize { by, target },
    37 => Compared { holder, epochs, whole },
});

/// Names one submission across its retries and across the voters it is
/// sent through. A node that hands a proposal to another node's voter
/// recognises it by this name when it applies.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ProposalId {
    /// The nonce of the process start that submitted it.
    pub process: [u8; 16],
    /// Counts the submissions of that process.
    pub seq: u64,
}

codec_struct!(ProposalId { process, seq });

/// One consensus payload: commands from one proposer, applied in order and
/// independently of each other.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Proposal {
    /// The cluster version whose schema encodes this payload. It is always
    /// the first field, so a binary that cannot decode the rest can still
    /// name the version it would need.
    pub version: u32,
    /// The submission. The same proposal can reach the log through two
    /// voters; the first occurrence supplies the outcome.
    pub id: ProposalId,
    /// The authenticated incarnation the commands come from. `None` only
    /// for `Bootstrap` and `Boot`, which precede any incarnation. For a
    /// proposal that reached the log through another node's voter, that
    /// voter checked it against the link the proposal arrived on.
    pub from: Option<Incarnation>,
    /// The commands.
    pub commands: Vec<Command>,
}

codec_struct!(Proposal {
    version,
    id,
    from,
    commands
});

/// What an accepted command did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Applied {
    /// The cluster exists.
    Bootstrap {
        /// Identity of the first node.
        node: NodeId,
        /// Its consensus member id.
        replica: ReplicaId,
    },
    /// Registry time advanced.
    Tick {
        /// The new registry time.
        time_ms: u64,
        /// The new tick sequence.
        seq: u64,
    },
    /// The node has a new incarnation. An exact replay of the current boot
    /// returns the same value.
    Boot {
        /// The incarnation.
        incarnation: Incarnation,
    },
    /// The shutdown is recorded.
    Down {
        /// Assignments superseded.
        superseded: u32,
    },
    /// The epoch is superseded.
    Reseat {
        /// The successor, or `None` when placement has no writable one.
        successor: Option<EpochKey>,
    },
    /// The fences are recorded.
    Fenced {
        /// The phase of the epoch afterwards.
        phase: Phase,
    },
    /// The epoch is recovered, and every member has all of it.
    SealClean {
        /// The slot that fixed the end.
        decided_at: Slot,
        /// The end.
        end: Offset,
    },
    /// The end is fixed.
    Decided {
        /// The slot that fixed the end.
        decided_at: Slot,
        /// The decision version.
        version: u32,
        /// The end.
        end: Offset,
        /// Loss recorded with the decision.
        losses: Vec<LossRange>,
        /// The stretches that need verified copies before recovery, as
        /// [`retained`](crate::range::retained) splits them.
        repair: Vec<OffsetRange>,
    },
    /// The evidence is merged.
    AdvanceProven {
        /// The commit prefix afterwards.
        committed_prefix: Offset,
        /// The durable prefix afterwards.
        durable_prefix: Offset,
        /// The stretches that still need verified copies.
        repair: Vec<OffsetRange>,
    },
    /// The stop is recorded. A repeat is accepted and changes nothing.
    StopSequencer,
    /// The epoch is recovered.
    Recovered {
        /// Whether every predecessor of the current epoch is now recovered.
        all_recovered: bool,
    },
    /// The loss is recorded.
    ForceEnd {
        /// The decision version afterwards.
        version: u32,
        /// Every loss range of the epoch afterwards.
        losses: Vec<LossRange>,
    },
    /// The token exists.
    TokenCreate,
    /// The node is admitted.
    Admit {
        /// Its permanent identity.
        node: NodeId,
        /// Its consensus member id.
        replica: ReplicaId,
    },
    /// The report is recorded.
    Suspect {
        /// Whether the target still counts as up.
        up: bool,
    },
    /// The report is withdrawn.
    Unsuspect {
        /// Whether the target counts as up.
        up: bool,
    },
    /// The change is recorded.
    Promote {
        /// The voters once it is in effect.
        voters: Vec<ReplicaId>,
    },
    /// The epoch is abandoned.
    AbandonEpoch {
        /// The incarnations that are banned for good.
        banned: Vec<Incarnation>,
    },
    /// The copies are on record.
    Repaired,
    /// The commits that could be marked are.
    Released,
    /// The node drains.
    Drain {
        /// The slot of the last change of the node, to be expected next.
        changed: Slot,
    },
    /// The node is active.
    Undrain {
        /// The slot of the last change of the node, to be expected next.
        changed: Slot,
    },
    /// The settings are as asked.
    SetConfig {
        /// The slot of their last change, to be expected next.
        changed: Slot,
    },
    /// The report is recorded.
    Capacity,
    /// The change is recorded.
    Demote {
        /// The voters once it is in effect.
        voters: Vec<ReplicaId>,
    },
    /// It is on record that the change is not wanted any more. The view tells
    /// how it ends.
    CancelVoters,
    /// The node is shut out.
    Block {
        /// The slot of its last change.
        changed: Slot,
    },
    /// The node is let in.
    Unblock {
        /// The slot of its last change.
        changed: Slot,
    },
    /// The node is out for good.
    Remove {
        /// The slot of its last change.
        changed: Slot,
    },
    /// The node is as asked.
    UpdateNode {
        /// The slot of its last change.
        changed: Slot,
    },
    /// The key is as asked.
    SetKey {
        /// The slot of its last change.
        changed: Slot,
    },
    /// The token admits nobody.
    RevokeToken,
    /// The rebalance runs, or has run already.
    Rebalance {
        /// The slot at which it began.
        started: Slot,
    },
    /// The key is one of an admin.
    NodeGrant {
        /// The slot of its last change. That is an earlier one if it was the
        /// key of an admin already.
        changed: Slot,
    },
    /// The node has another member ID.
    Rebind {
        /// That ID.
        replica: ReplicaId,
    },
    /// Clients are let in.
    AdmitClients,
    /// The cluster is in the version that was asked for.
    UpgradeFinalize {
        /// Whether this command brought it there.
        is_new: bool,
    },
    /// What the node said is on record, except for a word that was late.
    Compared,
}

codec_enum!(Applied {
    0 => Bootstrap { node, replica },
    1 => Tick { time_ms, seq },
    2 => Boot { incarnation },
    3 => Down { superseded },
    4 => Reseat { successor },
    5 => Fenced { phase },
    6 => SealClean { decided_at, end },
    7 => Decided { decided_at, version, end, losses, repair },
    8 => AdvanceProven { committed_prefix, durable_prefix, repair },
    9 => StopSequencer,
    10 => Recovered { all_recovered },
    11 => ForceEnd { version, losses },
    12 => TokenCreate,
    13 => Admit { node, replica },
    14 => Suspect { up },
    15 => Unsuspect { up },
    16 => Promote { voters },
    17 => AbandonEpoch { banned },
    18 => Repaired,
    19 => Released,
    20 => Drain { changed },
    21 => Undrain { changed },
    22 => SetConfig { changed },
    23 => Capacity,
    24 => Demote { voters },
    25 => CancelVoters,
    26 => Block { changed },
    27 => Unblock { changed },
    28 => Remove { changed },
    29 => UpdateNode { changed },
    30 => SetKey { changed },
    31 => RevokeToken,
    32 => Rebalance { started },
    33 => NodeGrant { changed },
    34 => Rebind { replica },
    35 => AdmitClients,
    36 => UpgradeFinalize { is_new },
    37 => Compared,
});

/// Why a command changed nothing. A rejected command leaves the registry
/// exactly as it was.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Rejected {
    /// The registry holds no cluster yet.
    NotBootstrapped,
    /// The registry already holds a cluster.
    AlreadyBootstrapped,
    /// The tick names a base that is no longer current.
    StaleTick {
        /// The current tick sequence.
        seq: u64,
    },
    /// The boot expects a slot other than the node's current one.
    StaleBoot {
        /// The node's current boot slot.
        current: Option<Slot>,
        /// The nonce of the process that booted there. A node knows by it
        /// whether that was a process of its own.
        nonce: Option<[u8; 16]>,
    },
    /// The boot repeats a nonce with different fields.
    NonceConflict,
    /// The binary supports no cluster version this recent.
    VersionTooOld {
        /// The cluster version it must support.
        need: u32,
    },
    /// The command names an incarnation that is no longer current.
    StaleIncarnation {
        /// The node's current boot slot.
        current: Option<Slot>,
    },
    /// The command names a node the registry does not hold.
    UnknownNode,
    /// The command names an epoch the registry does not hold.
    UnknownEpoch,
    /// The epoch is not in a state the command applies to. A coordinator
    /// that reads `Recovered` here has nothing left to do.
    WrongState {
        /// The phase of the epoch.
        phase: Phase,
        /// Its decision version, once decided.
        version: Option<u32>,
    },
    /// The evidence names a node that is not a member of the epoch.
    NotMember {
        /// The node.
        node: NodeId,
    },
    /// The command needs evidence from members that did not supply it.
    IncompleteEvidence {
        /// The members without evidence.
        missing: Vec<NodeId>,
    },
    /// The evidence of a member contradicts itself or recorded state. An
    /// operator should look at that node.
    Contradiction {
        /// The member whose evidence conflicts.
        node: NodeId,
    },
    /// Too few verified copies of part of the repair range.
    InsufficientCopies {
        /// The first stretch that falls short.
        range: OffsetRange,
        /// Copies presented.
        have: u32,
        /// Copies required: the R of the original epoch.
        need: u32,
    },
    /// The epoch has loss and no sequencer stop evidence yet.
    StopRequired,
    /// The command is paced. Retry once registry time reaches the value.
    RetryAfter {
        /// The registry time to wait for.
        registry_ms: u64,
    },
    /// The proposer or admin key may not issue this command.
    NotPermitted,
    /// A field is outside its allowed bounds.
    Invalid,
    /// An identifier space is used up.
    Exhausted,
    /// The epoch no longer yields the end and the losses the admin
    /// reviewed. Nothing was declared lost.
    ReviewChanged {
        /// What the registry derives now. Two reviews can have the same
        /// end and differ in what is missing before it.
        now: ReviewedEnd,
    },
    /// The token is unknown, expired or used up, it holds another secret
    /// or another expiry than the one the seed checked, or it does not
    /// allow the roles asked for. Also the answer to a creation at or
    /// after its own expiry, or of a token that was revoked before.
    TokenRefused,
    /// A change of the voters is recorded and not yet in effect. Changes
    /// never overlap.
    ChangePending,
    /// A node the command depends on is not up: one to promote, or the
    /// node that proposes an admission, which has to be active and up
    /// itself.
    NotReady {
        /// The node.
        node: NodeId,
    },
    /// The reporter has a later report about the same target.
    StaleReport {
        /// The sequence of that report.
        seq: u64,
    },
    /// What the command is about is trimmed. That is final.
    Trimmed {
        /// How far the shard is trimmed.
        floor: LogPoint,
    },
    /// What the command would change was changed since the admin looked, and
    /// is not as the command asks.
    Changed {
        /// The slot to expect now.
        current: Slot,
    },
    /// The command would do harm. Repeated with `force` it is accepted if
    /// every concern [yields](Concern::yields_to_force).
    Unsafe {
        /// All that speaks against it, at least one.
        concerns: Vec<Concern>,
    },
    /// The command does not lead from the state that the node is in.
    NodeIs {
        /// That state.
        state: NodeState,
    },
    /// The node is a voter, or is about to become one or to stop being one.
    StillVotes,
    /// Epochs that are open or not recovered name the node.
    StillAssigned {
        /// How many shards have one.
        shards: u32,
    },
    /// No key with the admin permission would be left.
    LastAdmin,
    /// The node had this grant recorded before, be it by the same request.
    /// What its key may do now is another matter: it can have been revoked.
    GrantUsed,
    /// The node that proposes this does not vote.
    NotVoter,
    /// The node does not have the member ID that the request names. It never
    /// had it, or has got another one since.
    Rebound {
        /// The one that it has.
        replica: ReplicaId,
        /// The operation that gave it, if one did.
        operation: Option<[u8; 16]>,
    },
    /// The node counts as up. Either it runs, or it has just stopped and the
    /// voters have yet to notice.
    StillRuns,
    /// Some nodes cannot follow into the version that the cluster is asked to
    /// go on in, or have never said that they can.
    NodesTooOld {
        /// Each of them, with the latest version that its last boot can
        /// follow, or `None` for a node that has not booted yet.
        nodes: Vec<(NodeId, Option<u32>)>,
    },
    /// The cluster has left the version that it is asked to go on in.
    VersionOver {
        /// The one that it is in.
        now: u32,
    },
}

/// What speaks against a command of an operator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Concern {
    /// Fewer nodes could hold new records than an epoch has members, so a
    /// shard whose epoch ends would take no more.
    TooFewStores {
        /// The nodes left that [take seats](NodeView::takes_seat).
        left: u32,
        /// The members of an epoch.
        need: u32,
    },
    /// No node that is active and up could sequence a shard.
    NoSequencer,
    /// Fewer voters would be up than a majority. The registry could decide
    /// nothing any more, not even the way back.
    NoMajority {
        /// The voters left that are up.
        left: u32,
        /// A majority of those there would be.
        need: u32,
    },
    /// Every shard moves to epochs with another number of members. What is on
    /// record already stays on as many nodes as it is.
    Replication {
        /// The members of an epoch now.
        now: u8,
    },
    /// Records that are retained now are deleted at once, and that is final.
    ShorterRetention {
        /// The retention now.
        now_ms: u64,
    },
    /// The recovery of epochs that are not finished has to do without the
    /// node, and may find less.
    Unfinished {
        /// How many shards have such an epoch.
        shards: u32,
    },
    /// Nobody can read some records for as long as the node is shut out: it
    /// has the only copy.
    HidesLastCopy {
        /// How many shards have such records.
        shards: u32,
    },
    /// Some records would be gone for good, with readers that wait for them:
    /// the node has the only copy, and nobody declared them lost.
    TakesLastCopy {
        /// How many shards have such records.
        shards: u32,
    },
    /// The node has a copy of records that are retained. Others have them as
    /// well, and fewer once it is gone.
    HasCopies {
        /// How many shards have such records.
        shards: u32,
        /// How many copies stay of the record that has the fewest then.
        /// Only what is on record counts, and only nodes that are up.
        left: u32,
        /// How long it takes until the last of them is trimmed, if the shards
        /// go on as they do. Never, if one of these shards has no open epoch:
        /// nothing says of its newest records how old they are.
        for_ms: Option<u64>,
    },
    /// The copies of a shard would lie in fewer zones than they can now.
    FewerZones {
        /// The zones left that can store.
        left: u32,
        /// The zones needed to put each copy in one of its own, or all there
        /// are now if they are fewer.
        need: u32,
    },
}

codec_enum!(Concern {
    0 => TooFewStores { left, need },
    1 => NoSequencer,
    2 => NoMajority { left, need },
    3 => Replication { now },
    4 => ShorterRetention { now_ms },
    5 => Unfinished { shards },
    6 => HidesLastCopy { shards },
    7 => TakesLastCopy { shards },
    8 => HasCopies { shards, left, for_ms },
    9 => FewerZones { left, need },
});

impl Concern {
    /// Whether an operator can pass over it with `--force`. That holds for
    /// what can be taken back, and for what an operator can know better.
    pub fn yields_to_force(&self) -> bool {
        !matches!(self, Self::NoMajority { .. } | Self::TakesLastCopy { .. })
    }
}

codec_enum!(Rejected {
    0 => NotBootstrapped,
    1 => AlreadyBootstrapped,
    2 => StaleTick { seq },
    3 => StaleBoot { current, nonce },
    4 => NonceConflict,
    5 => VersionTooOld { need },
    6 => StaleIncarnation { current },
    7 => UnknownNode,
    8 => UnknownEpoch,
    9 => WrongState { phase, version },
    10 => NotMember { node },
    11 => IncompleteEvidence { missing },
    12 => Contradiction { node },
    13 => InsufficientCopies { range, have, need },
    14 => StopRequired,
    15 => RetryAfter { registry_ms },
    16 => NotPermitted,
    17 => Invalid,
    18 => Exhausted,
    19 => ReviewChanged { now },
    20 => TokenRefused,
    21 => ChangePending,
    22 => NotReady { node },
    23 => StaleReport { seq },
    24 => Trimmed { floor },
    25 => Changed { current },
    26 => Unsafe { concerns },
    27 => NodeIs { state },
    28 => StillVotes,
    29 => StillAssigned { shards },
    30 => LastAdmin,
    31 => GrantUsed,
    32 => NotVoter,
    33 => Rebound { replica, operation },
    34 => StillRuns,
    35 => NodesTooOld { nodes },
    36 => VersionOver { now },
});

/// The result of applying one command.
pub type Outcome = Result<Applied, Rejected>;

/// Applied registry state at one slot, as plain data.
///
/// A view is immutable and internally consistent. Parts that did not change
/// between two slots are shared, so holding or cloning a view is cheap.
#[derive(Clone, Debug)]
pub struct RegistryView {
    /// The last slot applied. A new generation of the cluster goes on with
    /// the slots of the one before it.
    pub applied: Slot,
    /// Registry time in milliseconds.
    pub time_ms: u64,
    /// Sequence of the last accepted tick.
    pub tick_seq: u64,
    /// Cluster-wide state.
    pub cluster: Arc<ClusterView>,
    /// Every node the registry holds.
    pub nodes: Arc<BTreeMap<NodeId, NodeView>>,
    /// Every client key that was ever let in, revoked or not.
    pub keys: Arc<BTreeMap<ClientKey, KeyView>>,
    /// The join tokens the registry holds: every one that has not expired,
    /// whether it has uses left or not. A token that is used up stays
    /// until it expires, so that creating it again changes nothing.
    pub tokens: Arc<BTreeMap<TokenId, TokenView>>,
    /// Every shard, indexed by [`ShardId`].
    pub shards: Vec<Arc<ShardView>>,
}

impl RegistryView {
    /// The view of `shard`, or `None` past the shard count.
    pub fn shard(&self, shard: ShardId) -> Option<&ShardView> {
        self.shards.get(shard.0 as usize).map(Arc::as_ref)
    }

    /// The retained epoch `key`.
    pub fn epoch(&self, key: EpochKey) -> Option<&EpochView> {
        self.shard(key.shard)?.epoch(key)
    }

    /// What of the epoch `key` is trimmed, or `None` where this state does
    /// not know: the epoch may have come after it.
    pub fn trimmed(&self, key: EpochKey) -> Option<Trimmed> {
        let shard = self.shard(key.shard)?;
        if let Some(epoch) = shard.epoch(key) {
            return Some(epoch.trimmed());
        }
        // Generations have an order only in the registry's history.
        let place = |generation| {
            let known = &self.cluster.generations;
            known.iter().position(|known| *known == generation)
        };
        let floor = shard.floor()?;
        let gone = (place(key.generation)?, key.epoch) < (place(floor.generation)?, floor.epoch);
        gone.then_some(Trimmed::Whole)
    }

    /// Whether `shard` has to move: its open epoch has a seat on a node that
    /// does not keep it, or another number of members than new epochs have.
    pub fn has_to_move(&self, shard: &ShardView) -> bool {
        let keeps = |id: NodeId, role| {
            let node = self.nodes.get(&id);
            node.is_some_and(|node| keeps_seat(node.state, node.roles, node.weight, role))
        };
        shard.current().is_some_and(|epoch| {
            let mut members = epoch.replicas.iter();
            epoch.replicas.len() != usize::from(self.cluster.settings.replication)
                || !keeps(epoch.sequencer.node, Roles::SEQUENCER)
                || !members.all(|member| keeps(member.node, Roles::STORAGE))
        })
    }

    /// Whether new epochs can be placed. If not, a shard that has to move
    /// waits for a node, and otherwise for a free slot. It is the same for
    /// every shard.
    pub fn has_place(&self) -> bool {
        self.has_place_among(|_| true)
    }

    /// The same without a seat on `node`. It can have told that it is full
    /// before the registry knows.
    pub fn has_place_besides(&self, node: NodeId) -> bool {
        self.has_place_among(|other| other != node)
    }

    fn has_place_among(&self, counts: impl Fn(NodeId) -> bool) -> bool {
        let taking = |role| {
            let nodes = self.nodes.iter().filter(|(id, _)| counts(**id));
            nodes.filter(move |(_, node)| node.takes_seat(role))
        };
        let need = usize::from(self.cluster.settings.replication);
        taking(Roles::STORAGE).count() >= need && taking(Roles::SEQUENCER).next().is_some()
    }

    /// The planned moves at this state.
    pub fn moves(&self) -> Moves {
        let mut moves = Moves::default();
        for shard in &self.shards {
            let last = shard.unresolved().map(|epoch| epoch.last_transition_ms);
            if let Some(last_ms) = last.max() {
                moves.unresolved += 1;
                let waited_ms = self.time_ms.saturating_sub(last_ms);
                moves.blocked += u32::from(waited_ms >= STALLED_AFTER_MS);
            } else {
                moves.waiting += u32::from(self.has_to_move(shard));
            }
        }
        moves
    }

    /// What `key` may do. A key the registry does not hold may do nothing.
    pub fn permissions(&self, key: &ClientKey) -> Permissions {
        let known = self.keys.get(key);
        known.map_or(Permissions::NONE, |known| known.permissions)
    }

    /// The generation new appends target.
    pub fn active_generation(&self) -> Option<GenerationId> {
        self.cluster.generations.last().copied()
    }

    /// The last boot of `node`, if it is known and ever ran. If that was in
    /// an earlier generation, the node has not run since the cluster was
    /// recovered.
    pub fn incarnation(&self, node: NodeId) -> Option<Incarnation> {
        let boot_slot = self.nodes.get(&node)?.boot?;
        Some(Incarnation {
            generation: self.cluster.generation_at(boot_slot)?,
            node,
            boot_slot,
        })
    }

    /// Whether `boot` is banned for good, because an epoch it held was
    /// abandoned. Nothing that boot says is taken, whoever passes it on.
    pub fn is_banned(&self, boot: Incarnation) -> bool {
        self.nodes
            .get(&boot.node)
            .is_some_and(|node| node.banned.contains(&boot))
    }

    /// Whether nothing that `boot` says now is taken: it is banned, or its
    /// node is blocked or removed. A blocked node can be let in again, and
    /// the same boot is heard again then.
    pub fn is_shut_out(&self, boot: Incarnation) -> bool {
        let node = self.nodes.get(&boot.node);
        self.is_banned(boot) || node.is_some_and(|node| !node.state.is_member())
    }
}

/// Cluster-wide registry state.
#[derive(Clone, Debug)]
pub struct ClusterView {
    /// The logical cluster.
    pub cluster_id: ClusterId,
    /// The active cluster version.
    pub cluster_version: u32,
    /// Every generation in history order, the active one last.
    pub generations: Vec<GenerationId>,
    /// The first slot of each of them, in the same order. Slots go on from
    /// one generation to the next, so [`generation_at`](Self::generation_at)
    /// tells which one decided a slot.
    pub begins: Vec<Slot>,
    /// The nodes that an operator named as destroyed when the cluster was
    /// recovered, for any of the generations. They count as gone for every
    /// epoch, and what only they held is lost.
    pub destroyed: BTreeSet<NodeId>,
    /// Whether only admins are served, because the cluster was recovered and
    /// none of them has let the clients in yet.
    pub admins_only: bool,
    /// Number of shards.
    pub shard_count: u32,
    /// Largest client message, headers and payload together.
    pub max_payload: u32,
    /// Largest deduplication window the cluster can configure.
    pub max_dedup_window_ms: u64,
    /// The mutable settings.
    pub settings: Settings,
    /// The slot that changed them last.
    pub configured: Slot,
    /// The consensus members that currently vote.
    pub voters: Vec<ReplicaId>,
    /// The first slot that they decide. Where a change of the voters was
    /// called off, the same ones begin again. So no two sets of voters share
    /// one, also when a set comes back.
    pub elected: Slot,
    /// A change of the voters that is recorded and not yet in effect.
    pub change: Option<VoterChange>,
    /// The last rebalance that an operator asked for.
    pub rebalance: Option<Rebalance>,
}

impl ClusterView {
    /// The generation that decided `slot`, or `None` for a slot from before
    /// the first one. A boot, a fence or a decision of the history is of the
    /// generation of its slot. One that only the lost part of an earlier
    /// generation knew of can have a slot that a later one decided anew.
    pub fn generation_at(&self, slot: Slot) -> Option<GenerationId> {
        let all = self.generations.iter().zip(&self.begins);
        let begun = all.take_while(|(_, begins)| **begins <= slot);
        begun.last().map(|(generation, _)| *generation)
    }
}

/// What of a node is to change. Two admins who change different things do not
/// undo each other that way.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct NodeChange {
    /// The URL its peers reach it at. The node that proposes this has reached
    /// it there first, under its own key.
    pub url: Option<String>,
    /// Its zone, or `Some(None)` for none.
    pub zone: Option<Option<String>>,
    /// Its placement weight, at most 64. With 0 it gets no shards, and those
    /// it has move away.
    pub weight: Option<u32>,
    /// What it may be assigned, at least one role.
    pub roles: Option<Roles>,
}

codec_struct!(NodeChange {
    url,
    zone,
    weight,
    roles
});

/// The last rebalance that an operator asked for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rebalance {
    /// Who asked.
    pub by: ClientKey,
    /// When the one before it began, as the request named it.
    pub expected: Slot,
    /// The slot at which it began.
    pub started: Slot,
    /// The next shard to look at, or `None` once it went through all. It
    /// goes back once if it passed over shards that had failed lately.
    pub next: Option<ShardId>,
}

/// How long a join token can be good for, in milliseconds: 365 days. A bound
/// on it is also one on how long a revocation has to be remembered.
pub const MAX_TOKEN_LIFE_MS: u64 = 365 * 24 * 3_600_000;

/// The longest name of a client key, in bytes.
pub const MAX_KEY_NAME: usize = 64;

/// What the registry holds about a client key. A revoked one stays, without
/// permissions, so that a late copy of a command does not bring it back.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyView {
    /// What it may do.
    pub permissions: Permissions,
    /// What operators call it.
    pub name: Option<String>,
    /// Who changed it last. `None` for the first key of a cluster as long as
    /// nobody did.
    pub by: Option<KeyAuthor>,
    /// The slot of that change.
    pub changed: Slot,
}

/// Who says what a client key may do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyAuthor {
    /// An admin, with [`Command::SetKey`].
    Admin(ClientKey),
    /// Whoever could write to the disk of a voter, with
    /// [`Command::NodeGrant`].
    Node {
        /// The voter.
        node: NodeId,
        /// The grant.
        grant: [u8; 16],
    },
}

codec_enum!(KeyAuthor {
    0 => Admin(key),
    1 => Node { node, grant },
});

/// A recorded change of the voters on its way into effect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VoterChange {
    /// The slot that recorded it.
    pub requested: Slot,
    /// The voters once it is in effect.
    pub voters: Vec<ReplicaId>,
    /// The slot at which it takes effect, once consensus has fixed one.
    pub effective: Option<Slot>,
    /// Whether an admin has called it off. Until consensus decides, it can
    /// still take effect.
    pub cancelled: bool,
}

/// A join token as the registry holds it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TokenView {
    /// The admin who made it.
    pub by: ClientKey,
    /// The hash of its secret, as [`Command::TokenCreate`] defines it.
    pub secret_sha256: [u8; 32],
    /// The registry time at which it stops admitting.
    pub expires_ms: u64,
    /// How many more nodes it admits.
    pub uses_left: u32,
    /// The roles a node may ask for with it.
    pub roles: Roles,
}

/// One voter's standing report that a node is silent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Suspicion {
    /// The boot of the voter that reported.
    pub reporter: Incarnation,
    /// The sequence of the report.
    pub seq: u64,
    /// The paths that failed.
    pub failed: Paths,
}

/// How a node got the consensus member ID that it has, if it had another one
/// before.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rebind {
    /// The operation, as [`Command::Rebind`] named it.
    pub operation: [u8; 16],
    /// The ID that it had.
    pub previous: ReplicaId,
}

codec_struct!(Rebind {
    operation,
    previous
});

/// What a boot of a node said that its binary is and can do.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BinaryVersion {
    /// The version of the binary.
    pub name: String,
    /// The latest cluster version that it can follow.
    pub max_cluster: u32,
}

/// One node as the registry sees it.
#[derive(Clone, Debug)]
pub struct NodeView {
    /// Its consensus member id.
    pub replica: ReplicaId,
    /// How it got that one, or `None` if it has it since it was admitted.
    pub rebind: Option<Rebind>,
    /// Its pinned public key.
    pub key: NodeKey,
    /// Its advertised URL.
    pub url: String,
    /// Its zone.
    pub zone: Option<String>,
    /// What it may be assigned.
    pub roles: Roles,
    /// Its placement weight.
    pub weight: u32,
    /// Its administrative state.
    pub state: NodeState,
    /// The slot that changed its administrative state, its roles, its URL,
    /// its zone or its weight last.
    pub changed: Slot,
    /// Whether its current boot reported that its store has no room for new
    /// epochs.
    pub full: bool,
    /// Whether the registry currently counts it as up.
    pub up: bool,
    /// The slot of its current boot, or `None` before its first.
    pub boot: Option<Slot>,
    /// What that boot said of its binary.
    pub binary: Option<BinaryVersion>,
    /// Whether its current boot reported its own shutdown. Such a node
    /// stays down until it boots again, whatever voters report.
    pub stopped: bool,
    /// Whether its current boot has held everything that is on record for it
    /// against its store, and said what it lacks. A boot clears this. So does
    /// a block, because nobody hears then what the store finds, and a word on
    /// what an older boot had synced, if it adds to the record: that is
    /// something the node has not looked at yet.
    pub compared: bool,
    /// The standing reports about its current boot, by reporting node.
    pub suspected_by: BTreeMap<NodeId, Suspicion>,
    /// The boots of this node that are banned for good, because an epoch
    /// they held was abandoned. Nothing is taken from one of them again:
    /// no link, no proposal, no receipt. A later boot of the node is
    /// another incarnation and is not among them.
    pub banned: Vec<Incarnation>,
}

impl NodeView {
    /// Whether the node can be given a seat for `role` in a new epoch.
    pub fn takes_seat(&self, role: Roles) -> bool {
        keeps_seat(self.state, self.roles, self.weight, role)
            && self.up
            && self.boot.is_some()
            && !self.full
    }
}

/// One shard as the registry sees it.
#[derive(Clone, Debug)]
pub struct ShardView {
    /// The shard.
    pub shard: ShardId,
    /// The current assignment, or `None` when the shard has no writable
    /// epoch.
    pub current: Option<EpochKey>,
    /// Every retained epoch in history order. What came before the first
    /// is trimmed. The last epoch of a shard is always retained, whatever
    /// is left of its records.
    pub epochs: Vec<Arc<EpochView>>,
    /// The highest epoch allocated in the active generation, or `None`
    /// before the first.
    pub high_water: Option<Epoch>,
    /// The cursor right after the last record or gap that is trimmed, or
    /// `None` while nothing is. Whoever has read this far missed nothing.
    ///
    /// It agrees with [`floor`](Self::floor) wherever that names a record.
    /// Where the floor is the start of an epoch, this is the end of what the
    /// epochs before it had, which nobody else knows by then.
    pub trim: Option<Cursor>,
    /// The same for each generation before the one of [`trim`](Self::trim)
    /// of which anything is trimmed, in history order. Nothing changes these
    /// any more.
    pub earlier_trims: Vec<Cursor>,
    /// No record that is trimmed has a later timestamp. A read that starts
    /// at a later time has missed nothing. Zero while nothing is trimmed.
    /// It never goes back.
    pub trim_ms: u64,
    /// What was readable at a time and is not trimmed yet, oldest first.
    pub marks: Vec<Mark>,
    /// Whether the current epoch may store. `None`: a predecessor has no
    /// fixed end yet, or the shard has no current epoch. `Some(slot)`:
    /// open, and a store must require at least `slot`, the later of the
    /// epoch's creation and the latest decision among its predecessors.
    /// Ends can be decided out of epoch order, so that is not always the
    /// decision of the immediate predecessor.
    pub store_gate: Option<Slot>,
    /// The limits on writes while a predecessor is decided but unrecovered,
    /// or `None` when every predecessor is recovered.
    pub write_cap: Option<WriteCap>,
    /// The hold on publishes that carry a message ID, or `None` when the
    /// registry imposes none.
    pub id_hold: Option<IdHold>,
}

impl ShardView {
    /// The retained epoch `key`.
    pub fn epoch(&self, key: EpochKey) -> Option<&EpochView> {
        self.epochs
            .iter()
            .map(Arc::as_ref)
            .find(|epoch| epoch.key == key)
    }

    /// The current assignment.
    pub fn current(&self) -> Option<&EpochView> {
        self.epoch(self.current?)
    }

    /// Where what is retained of the shard begins, or `None` before its first
    /// epoch. Whether anything came before that, [`ShardView::trim`] tells.
    pub fn floor(&self) -> Option<LogPoint> {
        let first = self.epochs.first()?;
        Some(LogPoint {
            generation: first.key.generation,
            epoch: first.key.epoch,
            offset: first.floor,
        })
    }

    /// The cursor right after what is trimmed of `generation`, or `None` if
    /// nothing of it is. Whoever has read this far of it missed nothing.
    pub fn trimmed_in(&self, generation: GenerationId) -> Option<Cursor> {
        let mut all = self.earlier_trims.iter().chain(&self.trim);
        all.find(|trim| trim.generation() == generation).copied()
    }

    /// Superseded epochs that are not yet recovered, oldest first.
    pub fn unresolved(&self) -> impl Iterator<Item = &EpochView> {
        self.epochs
            .iter()
            .map(Arc::as_ref)
            .filter(|epoch| !matches!(epoch.phase, Phase::Open | Phase::Recovered))
    }
}

/// A stretch of a shard's history that was readable at a time. Once that is
/// long enough ago the stretch is trimmed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Mark {
    /// Everything through here was readable.
    pub through: LogPoint,
    /// Registry time after the first tick that followed the mark, or `None`
    /// before one did. That tick can include time from before the mark, and
    /// every later one measures from when this one applied. So the age that
    /// counts from here is never more than the time that has passed.
    pub since_ms: Option<u64>,
    /// No record through here has a later timestamp: the latest of what was
    /// reported with this mark or with any before it.
    pub newest_ms: u64,
}

codec_struct!(Mark {
    through,
    since_ms,
    newest_ms
});

/// How much of an epoch the stores are done with. It is not what a reader is
/// told: see [`ShardView::trim`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trimmed {
    /// Nothing of it is trimmed.
    Nothing,
    /// Everything through this offset is trimmed. More may follow it, also
    /// where all that is committed so far is trimmed.
    Through(Offset),
    /// No record of it is left and none can follow: all are trimmed, or it
    /// ended without any. What a store has of it past its end was never
    /// part of it. A loss at its end can still be there to be told of.
    Whole,
}

/// The budget of writes a shard may accept while a predecessor is decided
/// but unrecovered. It spans every successor epoch and never resets on a
/// reseat.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriteCap {
    /// Registry time of the first superseding transition.
    pub since_ms: u64,
    /// Encoded bytes used by earlier successor epochs, or `None` while one
    /// of them has not reported its usage, which leaves no budget.
    pub used_bytes: Option<u64>,
}

/// A hold on publishes that carry a message ID after a loss or an
/// abandonment.
///
/// It is absent while a predecessor is unresolved, because the hold starts
/// when the last one recovers, and apply clears it on the tick that reaches
/// `base_ms + window_ms`. A sequencer adds its own waits on top, such as
/// the one after a rebuild it could not complete.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IdHold {
    /// The slot whose transition started the hold.
    pub since: Slot,
    /// Registry time of the first tick accepted after that transition, or
    /// `None` until one is. The hold may be measured in registry time only
    /// from this point: an earlier tick can carry time from before the
    /// transition.
    pub base_ms: Option<u64>,
    /// The window to wait out.
    pub window_ms: u64,
}

/// One shard epoch as the registry sees it.
#[derive(Clone, Debug)]
pub struct EpochView {
    /// The epoch.
    pub key: EpochKey,
    /// Its sequencer incarnation.
    pub sequencer: Incarnation,
    /// Its replica incarnations in ascending node order. Their number is
    /// the R of the epoch.
    pub replicas: Vec<Incarnation>,
    /// Its deduplication window.
    pub dedup_window_ms: u64,
    /// The slot that created it.
    pub created: Slot,
    /// Everything through this offset is trimmed. It is above zero only in
    /// the oldest epoch that is retained, stands still while a repair may
    /// need what lies above it, and never passes the end.
    pub floor: Offset,
    /// The slot that superseded it.
    pub superseded: Option<Slot>,
    /// Where it stands.
    pub phase: Phase,
    /// Registry time of its last transition.
    pub last_transition_ms: u64,
    /// Members with a recorded fence.
    pub fenced: Vec<NodeId>,
    /// The highest proven commit, capped at the end once decided.
    pub committed_prefix: Offset,
    /// The last verified durable offset of each member, parallel to
    /// `replicas`.
    pub durable: Vec<Offset>,
    /// The decision, once the end is fixed.
    pub decision: Option<Decision>,
    /// Whether sequencer stop evidence is recorded.
    pub stopped: bool,
    /// The slot that recovered it.
    pub recovered: Option<Slot>,
    /// Verified locations of its ranges. Once the epoch is recovered they
    /// cover all that is retained, and more can join them: a member that
    /// was away tells of what it has when it is back. Before that they are
    /// the copies made so far, if it takes longer: readers ask `replicas`,
    /// and repairs read from the sources of the decision.
    pub locations: Vec<Location>,
    /// What nodes said they lack of it, in ascending node order, whether it
    /// is on record for them or not. A node that lacks nothing any more is
    /// still listed.
    pub lacking: Vec<Lacking>,
    /// What was recorded about its end. Whoever has to judge the epoch
    /// reads it. The machines do not: what they act on is in the fields
    /// above, which come from the same state.
    pub evidence: Arc<EpochEvidence>,
}

/// Everything the registry recorded about how an epoch ended, for an
/// operator who has to confirm a stop, force an end or abandon it.
///
/// The keys of operators and the reasons they gave are in it. They are
/// for admins: whoever shows this to a client that may only read leaves
/// them out.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EpochEvidence {
    /// What each member answered, parallel to the epoch's `replicas`.
    /// Read it with [`EpochView::evidence_of`]: a view that was built by
    /// hand has none.
    pub members: Vec<MemberEvidence>,
    /// The bytes the sequencer reported as admitted when it asked for a
    /// reseat.
    pub reported_bytes: Option<u64>,
    /// The first proof that the sequencer stopped.
    pub stop: Option<StopEvidence>,
    /// The final commit from the sequencer's own receipt, which can
    /// arrive after another proof of the stop.
    pub final_commit: Option<Offset>,
    /// What the recovery was proven with, one receipt per holder.
    pub receipts: Vec<RepairReceipt>,
    /// What operators declared lost, in the order it applied.
    pub forced: Vec<ForcedLoss>,
    /// The abandonment, if the epoch ended by one.
    pub abandoned: Option<Abandoned>,
}

/// What one member of an epoch answered when the epoch was closed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MemberEvidence {
    /// Its fence.
    pub fence: Option<FenceReceipt>,
    /// Its report of the tail it holds.
    pub tail: Option<TailReport>,
    /// The boot that gave this report, if there is one. A store gives one
    /// report in each boot, so the latest boot knows best what is held.
    pub reported_by: Option<Slot>,
}

/// One loss that an operator declared.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForcedLoss {
    /// The slot that applied it.
    pub slot: Slot,
    /// The admin who declared it.
    pub by: ClientKey,
    /// The declared range, or `None` if the declaration fixed the end.
    pub range: Option<OffsetRange>,
    /// The holders the admin declared gone for good.
    pub gone: Vec<Incarnation>,
    /// The operator's stated reason.
    pub reason: String,
}

/// The abandonment of an epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Abandoned {
    /// The slot that applied it.
    pub slot: Slot,
    /// The admin who issued it.
    pub by: ClientKey,
    /// The incarnations it banned.
    pub banned: Vec<Incarnation>,
    /// The operator's stated reason.
    pub reason: String,
}

impl EpochView {
    /// What `node` answered as a member of this epoch, or `None` if it
    /// is no member or nothing is recorded.
    pub fn evidence_of(&self, node: NodeId) -> Option<&MemberEvidence> {
        let index = self
            .replicas
            .iter()
            .position(|member| member.node == node)?;
        self.evidence.members.get(index)
    }

    /// The incarnation of `node` that is a member of this epoch, if any.
    pub fn replica(&self, node: NodeId) -> Option<Incarnation> {
        self.replicas.iter().copied().find(|r| r.node == node)
    }

    /// What of `ranges` somebody may still ask for, in ascending order: it is
    /// not trimmed, not declared lost and not behind the end.
    pub fn kept(&self, ranges: Vec<OffsetRange>) -> Vec<OffsetRange> {
        // Most epochs ask for nothing here, and there can be very many.
        if ranges.is_empty() {
            return Vec::new();
        }
        let kept = self
            .retained()
            .unwrap_or_else(|| Vec::from_iter(OffsetRange::after(self.floor, Offset::MAX)));
        let within = |range: &OffsetRange| {
            let parts = kept.iter().filter_map(|part| intersect(*range, *part));
            parts.collect::<Vec<_>>()
        };
        union(ranges).iter().flat_map(within).collect()
    }

    /// What is on record as held by `node` and still [`kept`](Self::kept):
    /// what it proved as a member, and its verified copies. It can lack some
    /// of that, see [`lacks`](Self::lacks).
    pub fn on_record(&self, node: NodeId) -> Vec<OffsetRange> {
        let at = self.replicas.iter().position(|r| r.node == node);
        let proven = at.and_then(|at| self.durable.get(at));
        let proven = proven.and_then(|proven| OffsetRange::after(Offset::ZERO, *proven));
        let copies = self.locations.iter().filter(|copy| copy.node == node);
        self.kept(copies.map(|copy| copy.range).chain(proven).collect())
    }

    /// What `node` said last that it lacks.
    pub fn lacks(&self, node: NodeId) -> &[OffsetRange] {
        let said = self.lacking.iter().find(|said| said.node == node);
        said.map_or(&[], |said| &said.ranges)
    }

    /// The slot of what `node` said last of what it lacks, for
    /// [`Lacks::seen`].
    pub fn lacks_said(&self, node: NodeId) -> Slot {
        let said = self.lacking.iter().find(|said| said.node == node);
        said.map_or(Slot(0), |said| said.at)
    }

    /// The offset through which every member is proven durable: the lowest
    /// of the per-member offsets.
    pub fn durable_prefix(&self) -> Offset {
        self.durable.iter().copied().min().unwrap_or(Offset::ZERO)
    }

    /// The offset after which verified copies are required before the
    /// epoch can be recovered: the lower of the commit and durable
    /// prefixes, and nothing that is trimmed.
    pub fn repair_from(&self) -> Offset {
        self.committed_prefix
            .min(self.durable_prefix())
            .max(self.floor)
    }

    /// How much of it the stores are done with.
    pub fn trimmed(&self) -> Trimmed {
        let end = match self.phase {
            Phase::Recovered => self.decision.as_ref().map(|decision| decision.end),
            _ => None,
        };
        if end.is_some_and(|end| end <= self.floor) {
            Trimmed::Whole
        } else if self.floor == Offset::ZERO {
            Trimmed::Nothing
        } else {
            Trimmed::Through(self.floor)
        }
    }

    /// The stretches that are retained: what is neither trimmed nor lost, up
    /// to the end. `None` while no end is fixed.
    pub fn retained(&self) -> Option<Vec<OffsetRange>> {
        let decision = self.decision.as_ref()?;
        Some(retained(self.floor, decision.end, &decision.losses))
    }
}

/// The fixed end of an epoch and what is known lost within it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Decision {
    /// The slot that fixed the end. It identifies the decision and never
    /// changes.
    pub decided_at: Slot,
    /// Counts loss declarations added since. It guards conditional
    /// commands.
    pub version: u32,
    /// The end: the last offset of the epoch that is not an unknown tail.
    pub end: Offset,
    /// Loss ranges in ascending order.
    pub losses: Vec<LossRange>,
    /// The verified sources of the retained range.
    pub sources: Vec<Location>,
    /// Encoded size of the retained records through the end, or `None`
    /// where nobody knows it. A member's report gives the size up to its
    /// first hole, and there may be no member that has none. It is more than
    /// that if every member has records behind the end.
    pub retained_bytes: Option<u64>,
}

/// A verified copy of a range of an epoch on one node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Location {
    /// The node that holds the copy.
    pub node: NodeId,
    /// The range it holds.
    pub range: OffsetRange,
}

/// What a node said that it lacks of an epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lacking {
    /// The node.
    pub node: NodeId,
    /// The stretches, ascending and without what is trimmed. Good records
    /// can be among them, see [`Lacks`].
    pub ranges: Vec<OffsetRange>,
    /// The slot in which it said so.
    pub at: Slot,
}

/// Identifies one submission or barrier of a [`RegistryClient`].
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RequestId(pub u64);

/// Where a consumer should look after an entry applied. It says where, not
/// what: a consumer compares the new view with what it last acted on, which
/// also holds across a snapshot install. The applied slot, registry time
/// and tick sequence can change with nothing set here, as an idle tick
/// does. So can the join tokens: an entry that only creates, uses up or
/// expires one sets nothing, because nothing acts on a token except the
/// node that is asked to admit with it, and that node looks when asked.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Changed {
    /// Everything may have changed, as after a snapshot install.
    pub all: bool,
    /// Cluster-wide state changed.
    pub cluster: bool,
    /// These nodes changed.
    pub nodes: Vec<NodeId>,
    /// The client keys changed.
    pub keys: bool,
    /// These shards changed.
    pub shards: Vec<ShardId>,
}

/// Why a registry handle stopped serving for good.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HaltReason {
    /// A state digest disagrees with a peer at the same slot.
    DigestMismatch,
    /// The registry holds an entry or version this binary does not support.
    UnsupportedVersion {
        /// The cluster version the binary would need.
        needed: u32,
    },
    /// A boot this process did not request applied for its node.
    Superseded {
        /// The slot of that boot.
        by: Slot,
    },
    /// The registry takes no boot from this node. It does not know the last
    /// one that the store of the node began, or not the node.
    BootRefused,
    /// The local registry log failed.
    Storage,
    /// An operator removed the node of this process from the cluster.
    Removed,
    /// The node of this process has another consensus member ID than the one
    /// that the process runs with, because it was rebound. The old ID never
    /// comes back.
    Rebound {
        /// The ID that the node has.
        replica: ReplicaId,
    },
    /// The current boot of this node still answers at its registered address.
    /// It is not this process, so this one has a copy of its files.
    RunsElsewhere {
        /// The slot of the boot that answered.
        boot: Slot,
    },
    /// A disk was asked and answered nothing for too long. It has not
    /// failed: calls on it do not return.
    DiskStuck {
        /// The disk.
        disk: Disk,
    },
    /// A payload of a supported version does not decode.
    Corrupt {
        /// The slot that holds it.
        slot: Slot,
    },
}

/// Why a submission or barrier was not started and never will be.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmitError {
    /// Too many submissions are in flight.
    Busy,
    /// The encoded payload exceeds what one consensus entry can carry.
    TooLarge {
        /// The largest payload accepted, in bytes.
        limit: u32,
    },
    /// The node has no incarnation yet and the commands need one. Also
    /// the answer to a boot that does not stand alone or names another
    /// node than the one that submits it: a boot is one command, for the
    /// sender itself.
    NotBooted,
    /// The handle has halted.
    Halted,
    /// A boot was asked for while the node's current boot still answers at
    /// its registered address. The voter that says so did not propose it, but
    /// another one still can. The process that asked has to end: if it waited
    /// for the original to go, a forgotten copy would take over with what it
    /// had when it was made.
    Running {
        /// The slot of the boot that answered.
        boot: Slot,
    },
}

/// How many nodes the new connections of a voter reach.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reached {
    /// Those that the last connection worked to, or the one before it.
    pub nodes: u32,
    /// How many it dials.
    pub of: u32,
}

/// What a [`RegistryClient`] reports, in order.
#[derive(Clone, Debug)]
pub enum RegistryEvent {
    /// One or more slots applied. What the view shows is durable in
    /// this node's registry: after a restart the registry shows no less,
    /// so a consumer may record that it relied on a slot it was shown.
    Applied {
        /// The state afterwards.
        view: Arc<RegistryView>,
        /// Where to look.
        changed: Changed,
    },
    /// A submission applied. It always follows an `Applied` event of its slot
    /// or of a later one.
    Completed {
        /// The submission.
        request: RequestId,
        /// The slot that applied it.
        slot: Slot,
        /// One outcome per command, in order.
        outcomes: Vec<Outcome>,
    },
    /// What a command would have done, as [`RegistryClient::rehearse`]
    /// asked.
    Rehearsed {
        /// The question.
        request: RequestId,
        /// The slot it was tried on.
        slot: Slot,
        /// The outcome there.
        outcome: Outcome,
    },
    /// A read barrier completed and the local state is applied through
    /// `slot`. Freshness counts from `started`, not from completion.
    Barrier {
        /// The barrier.
        request: RequestId,
        /// The local time it was requested.
        started: MonoTime,
        /// The slot it proves.
        slot: Slot,
    },
    /// The fate of a submission or barrier is unknown. A submission may
    /// still apply. A barrier that ends this way proves nothing.
    Unknown {
        /// The submission or barrier.
        request: RequestId,
    },
    /// The submission or barrier was not started and never will be.
    Refused {
        /// The submission or barrier.
        request: RequestId,
        /// Why.
        reason: SubmitError,
    },
    /// Whether this node's voter is now the one that should propose what
    /// one voter proposes for all: ticks and the work of a coordinator
    /// that leads. A node that is no voter never leads.
    Leads(bool),
    /// Whether more than half of the voters hold everything that was decided
    /// before they began to vote. Until then a voter from before them can
    /// still be needed, and must not be taken away. False when other voters
    /// begin, and after a start until enough voters have been heard. It is
    /// what this node knows, so no command is accepted or refused by it. A
    /// node that is behind goes by voters that others may have replaced, but
    /// when a [`Barrier`](Self::Barrier) is handed out, what this said last
    /// is about the state that the barrier proves, or a later one.
    VotersHoldAll(bool),
    /// The handle needs to know who answers at `url`. It asks before it
    /// lets a boot of `node` through, which a live original refuses, and
    /// from time to time to see that new connections to `node` still work.
    /// The consumer opens a new one there and always answers with
    /// [`RegistryClient::probed`], also if nobody answered there in time. How
    /// long that takes says nothing about the other node: without an answer the
    /// question is put again, and a boot goes back to its sender.
    ProbeNode {
        /// Names the question.
        probe: u64,
        /// The node that is asked for.
        node: NodeId,
        /// Its registered URL.
        url: String,
        /// Its pinned key.
        key: NodeKey,
    },
    /// The state digest of `node` differs from the one of this node at
    /// the same slot, and too few voters are against this node for it
    /// to stop. One of the two holds a state the other does not: an
    /// operator has to look at both. Comes once for each pair. The node
    /// keeps serving.
    DigestDiffers {
        /// The other node.
        node: NodeId,
        /// What this node computed.
        own: Digest,
        /// What the other one reported, for the same slot.
        theirs: Digest,
    },
    /// `node` sent a state that does not go on from the one of this node: the
    /// two are of different histories of the cluster, and one of them was set
    /// back. This node lacks slots that nobody sends one by one any more, so
    /// it gets no further. Comes once for each node.
    OtherHistory {
        /// The other node.
        node: NodeId,
        /// The last slot that this node applied.
        own: Slot,
        /// The last slot of the state that came.
        theirs: Slot,
    },
    /// New connections of this voter fail to more than half of the other
    /// nodes, or, with `None`, half of them were reached again for a whole
    /// `fresh_dial_interval`. The fault is as likely here as there, or one
    /// that all share, such as certificates that expire one after the other.
    /// Until it is over this voter holds no node for down because of such
    /// dials, and takes back what it said for that reason alone. Links that
    /// are up go on, and what they do counts as before. It comes again when
    /// the number changes, which can be half already.
    DialsFew(Option<Reached>),
    /// The handle stopped serving for good.
    Halted(HaltReason),
}

/// The handle through which one consumer follows and feeds the registry.
///
/// A handle exists only once `Bootstrap` has applied: a new cluster writes
/// its first log entry before it opens one, and a joining node starts from
/// a snapshot.
///
/// The handle does no IO in these calls. Work proceeds elsewhere and its
/// results are picked up with [`poll`](Self::poll). An implementation that
/// completes work on another thread takes a waker when it is built and
/// wakes it whenever `poll` would return an event after returning `None`.
pub trait RegistryClient {
    /// The latest applied state.
    fn view(&self) -> Arc<RegistryView>;

    /// Proposes `commands` as one payload. They apply in order and
    /// independently, one outcome each. A command is safe to submit again
    /// after an unknown fate: apply rejects what no longer holds.
    ///
    /// The handle stamps the proposal with the incarnation of the boot this
    /// process requested and saw applied, never with the node's current
    /// boot in the view, so a superseded process cannot speak as its
    /// successor.
    fn submit(&mut self, commands: Vec<Command>) -> RequestId;

    /// Asks what `command` would do to the state this node has applied. That
    /// state is left as it is, and nothing is proposed.
    fn rehearse(&mut self, command: Command) -> RequestId;

    /// Requests proof that the local state includes everything decided
    /// before `now`.
    fn read_barrier(&mut self, now: MonoTime) -> RequestId;

    /// The next event, or `None` when there is none yet.
    fn poll(&mut self) -> Option<RegistryEvent>;

    /// Answers [`RegistryEvent::ProbeNode`]: who answered under the
    /// node's key, or `None` when nobody did or another key answered. A
    /// handle that never asks has nothing to do here.
    fn probed(&mut self, probe: u64, answer: Option<PeerId>) {
        let _ = (probe, answer);
    }

    /// Ends whatever works behind this handle and waits for it. What it
    /// had to say stays to be polled, and nothing is added once this
    /// returns. Only [`poll`](Self::poll) is called after it. A handle
    /// with nothing working behind it has nothing to do here.
    fn close(&mut self) {}

    /// What the disk with the registry's log was asked and has answered. A
    /// handle that does not count shows a disk that owes nothing.
    fn disk(&self) -> DiskWork {
        DiskWork::default()
    }

    /// Writes the numbers that the registry of this node keeps of itself onto
    /// `page`. It is asked often and between other calls, so it only reads
    /// what is counted already.
    fn metrics(&self, page: &mut Page) {
        let _ = page;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{Decode, DecodeError, Encode};

    #[test]
    fn a_setting_that_no_cluster_can_run_with_is_named_with_its_range() {
        const WINDOW: u64 = 120_000;
        const DAY: u64 = 86_400_000;
        let checked = |change: &SettingsChange| Settings::default().with(change).check(WINDOW);
        assert_eq!(checked(&SettingsChange::default()), Ok(()));
        macro_rules! ranges {
            ($($name:ident: $least:expr, $most:expr;)+) => {$(
                let at = |value: u64| checked(&SettingsChange {
                    $name: Some(value),
                    ..SettingsChange::default()
                });
                let bad = BadSetting {
                    name: stringify!($name),
                    least: $least,
                    most: $most,
                };
                assert_eq!(at($least), Ok(()));
                assert_eq!(at($most), Ok(()));
                if let Some(less) = u64::checked_sub($least, 1) {
                    assert_eq!(at(less), Err(bad));
                }
                if let Some(more) = u64::checked_add($most, 1) {
                    assert_eq!(at(more), Err(bad));
                }
            )+};
        }
        // With all others as they are by default.
        ranges! {
            follow_interval_ms: 100, DAY;
            store_timeout_ms: 100, 4_999;
            liveness_interval_ms: 100, 1_666;
            lag_reply_budget_ms: 1_000, DAY;
            recovery_takeover_timeout_ms: 1_000, DAY;
            fresh_dial_interval_ms: 1_000, DAY;
            max_tick_delta_ms: 1_000, DAY;
            reseat_cooldown_ms: 0, DAY;
            placement_holddown_ms: 0, DAY;
            seal_clean_wait_ms: 0, DAY;
            dedup_window_ms: 4, WINDOW;
            retention_ms: WINDOW + 1, u64::MAX;
        }
        for replication in [0, 2, 4] {
            let change = SettingsChange {
                replication: Some(replication),
                ..SettingsChange::default()
            };
            let bad = checked(&change).expect_err("neither one nor three");
            assert_eq!(bad.to_string(), "replication is either 1 or 3");
        }
        // One that others go by can be right and leave them out of range.
        let tick = |ms| SettingsChange {
            tick_interval_ms: Some(ms),
            ..SettingsChange::default()
        };
        assert_eq!(checked(&tick(100)), Ok(()));
        assert_eq!(checked(&tick(60_000)), Ok(()));
        let bad = checked(&tick(99)).expect_err("too often");
        let range = "tick_interval_ms is from 100 to 86400000";
        assert_eq!(bad.to_string(), range);
        let bad = checked(&tick(60_001)).expect_err("longer than a step of the clock");
        let range = "max_tick_delta_ms is from 60001 to 86400000";
        assert_eq!(bad.to_string(), range);
        let timeout = |ms| SettingsChange {
            node_timeout_ms: Some(ms),
            ..SettingsChange::default()
        };
        let bad = checked(&timeout(999)).expect_err("too short");
        let range = "node_timeout_ms is from 1000 to 86400000";
        assert_eq!(bad.to_string(), range);
        let bad = checked(&timeout(2_000)).expect_err("too short for the others");
        let range = "liveness_interval_ms is from 100 to 666";
        assert_eq!(bad.to_string(), range);
    }

    fn generation() -> GenerationId {
        GenerationId([0x11; 16])
    }

    fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    fn key() -> EpochKey {
        EpochKey {
            generation: generation(),
            shard: ShardId(17),
            epoch: Epoch::new(7).expect("epoch"),
        }
    }

    fn incarnation(node: u64, slot: u64) -> Incarnation {
        Incarnation {
            generation: generation(),
            node: NodeId(node),
            boot_slot: Slot(slot),
        }
    }

    fn member(node: u64, slot: u64) -> Member {
        Member {
            key: key(),
            sequencer: incarnation(1, 5),
            replica: incarnation(node, slot),
        }
    }

    fn answer(node: u64, tail: u64) -> SealAnswer {
        SealAnswer {
            fence: FenceReceipt {
                key: key(),
                member: incarnation(node, 5),
                answered_by: incarnation(node, 40),
                applied: Slot(41),
            },
            tail: Some(TailReport {
                clean: true,
                floor: Offset::ZERO,
                tail: offset(tail),
                beyond: Vec::new(),
                unavailable: Vec::new(),
                committed: offset(tail),
                retained_bytes: 4_096,
                newest_ms: 0,
            }),
        }
    }

    fn commands() -> Vec<Command> {
        let range = OffsetRange::new(offset(51), offset(100)).expect("range");
        vec![
            Command::Bootstrap(Box::new(Bootstrap {
                cluster_id: ClusterId([0x22; 16]),
                generation: generation(),
                cluster_version: 1,
                shard_count: 256,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                node_key: NodeKey([0x33; 32]),
                url: "wss://n1.example.com".to_owned(),
                zone: Some("zone-a".to_owned()),
                roles: Roles::ALL,
                weight: 1,
                admin_key: ClientKey([0x44; 32]),
            })),
            Command::Tick {
                base_seq: 9,
                delta_ms: 1_000,
            },
            Command::Boot {
                generation: generation(),
                node: NodeId(1),
                expected_prev: Some(Slot(5)),
                nonce: [0x55; 16],
                binary_version: "0.1.0".to_owned(),
                max_cluster_version: 1,
            },
            Command::Down {
                incarnation: incarnation(1, 5),
            },
            Command::Reseat {
                key: key(),
                sequencer: incarnation(1, 5),
                timed_out: vec![NodeId(3)],
                committed: offset(100),
                durable: vec![DurableReport {
                    member: member(2, 6),
                    through: offset(50),
                }],
                unreleased_bytes: 1 << 20,
            },
            Command::Fenced {
                key: key(),
                answers: vec![SealAnswer {
                    tail: None,
                    ..answer(1, 0)
                }],
            },
            Command::SealClean {
                key: key(),
                answers: vec![answer(1, 101), answer(2, 100), answer(3, 100)],
                commits: vec![CommitReport {
                    key: key(),
                    sequencer: incarnation(1, 5),
                    committed: offset(100),
                }],
            },
            Command::Decided {
                key: key(),
                answers: vec![answer(1, 100)],
                commits: Vec::new(),
                durable: Vec::new(),
            },
            Command::AdvanceProven {
                key: key(),
                commits: Vec::new(),
                durable: vec![DurableReport {
                    member: member(3, 7),
                    through: offset(100),
                }],
            },
            Command::StopSequencer {
                key: key(),
                sequencer: incarnation(1, 5),
                evidence: StopEvidence::ProcessExited {
                    attested_by: incarnation(1, 40),
                },
            },
            Command::Recovered {
                key: key(),
                decided_at: Slot(44),
                version: 0,
                receipts: vec![RepairReceipt {
                    key: key(),
                    decided_at: Slot(44),
                    holder: incarnation(1, 40),
                    ranges: vec![range],
                }],
            },
            Command::ForceEnd {
                request_id: [0x66; 16],
                by: ClientKey([0x44; 32]),
                key: key(),
                expect: ExpectedState {
                    phase: Phase::Recovered,
                    version: Some(0),
                },
                range: Some(range),
                reviewed: None,
                gone: vec![incarnation(2, 6)],
                answers: Vec::new(),
                accept_loss: true,
                reason: "disk destroyed".to_owned(),
            },
            Command::TokenCreate {
                by: ClientKey([0x44; 32]),
                token: TokenId([0x77; 16]),
                secret_sha256: [0x88; 32],
                expires_ms: 1_800_003_600_000,
                uses: 2,
                roles: Roles::ALL,
            },
            Command::Admit {
                token: TokenId([0x77; 16]),
                secret_sha256: [0x88; 32],
                expires_ms: 1_800_003_600_000,
                key: NodeKey([0x99; 32]),
                url: "wss://n2.example.com".to_owned(),
                zone: Some("b".to_owned()),
                roles: Roles::STORAGE,
                weight: 1,
            },
            Command::Suspect {
                target: incarnation(2, 6),
                seq: 3,
                failed: Paths::HEARTBEAT.union(Paths::PROBE),
            },
            Command::Unsuspect {
                target: incarnation(2, 6),
                seq: 4,
            },
            Command::Promote {
                by: ClientKey([0x44; 32]),
                expect: Slot(1),
                nodes: vec![NodeId(2), NodeId(3)],
            },
            Command::AbandonEpoch {
                request_id: [0x77; 16],
                by: ClientKey([0x44; 32]),
                key: key(),
                sequencer: incarnation(1, 5),
                members: vec![incarnation(1, 5), incarnation(2, 6), incarnation(3, 7)],
                waive_order: true,
                accept_loss: true,
                reason: "the rack burned".to_owned(),
            },
            Command::Repaired {
                key: key(),
                receipts: vec![RepairReceipt {
                    key: key(),
                    decided_at: Slot(44),
                    holder: incarnation(4, 41),
                    ranges: vec![range],
                }],
            },
            Command::Released {
                commits: vec![Release {
                    commit: CommitReport {
                        key: key(),
                        sequencer: incarnation(1, 5),
                        committed: Offset::ZERO,
                    },
                    newest_ms: 1_900_000_000_000,
                }],
            },
            Command::Drain {
                by: ClientKey([0x44; 32]),
                node: NodeId(2),
                expect: Slot(3),
                force: true,
            },
            Command::Undrain {
                by: ClientKey([0x44; 32]),
                node: NodeId(2),
                expect: Slot(12),
            },
            Command::SetConfig {
                by: ClientKey([0x44; 32]),
                expect: Slot(1),
                change: Box::new(SettingsChange {
                    replication: Some(1),
                    ..SettingsChange::default()
                }),
                force: false,
            },
            Command::Capacity {
                incarnation: incarnation(2, 6),
                full: true,
            },
            Command::Demote {
                by: ClientKey([0x44; 32]),
                expect: Slot(90),
                node: NodeId(2),
            },
            Command::CancelVoters {
                by: ClientKey([0x44; 32]),
                requested: Slot(14),
            },
            Command::Block {
                by: ClientKey([0x44; 32]),
                node: NodeId(3),
                expect: Slot(91),
                force: true,
            },
            Command::Unblock {
                by: ClientKey([0x44; 32]),
                node: NodeId(3),
                expect: Slot(92),
            },
            Command::Remove {
                by: ClientKey([0x44; 32]),
                node: NodeId(3),
                expect: Slot(93),
                force: false,
            },
            Command::UpdateNode {
                by: ClientKey([0x44; 32]),
                node: NodeId(3),
                expect: Slot(94),
                change: Box::new(NodeChange {
                    url: Some("wss://three.example".into()),
                    zone: Some(None),
                    weight: Some(0),
                    roles: Some(Roles::STORAGE),
                }),
                force: true,
            },
            Command::SetKey {
                by: ClientKey([0x44; 32]),
                key: ClientKey([0x45; 32]),
                expect: Slot(0),
                permissions: Permissions::READ,
                name: Some("reports".into()),
            },
            Command::RevokeToken {
                by: ClientKey([0x44; 32]),
                token: TokenId([0x66; 16]),
            },
            Command::Rebalance {
                by: ClientKey([0x44; 32]),
                expect: Slot(95),
            },
            Command::NodeGrant {
                from: incarnation(1, 40),
                grant: [0x77; 16],
                key: ClientKey([0x45; 32]),
                seen: Slot(97),
            },
            Command::Rebind {
                generation: generation(),
                node: NodeId(2),
                expect: ReplicaId(2),
                operation: [0x78; 16],
                last_boot: Some(incarnation(2, 41)),
            },
            Command::AdmitClients {
                by: ClientKey([9; 32]),
                generation: generation(),
            },
            Command::UpgradeFinalize {
                by: ClientKey([9; 32]),
                target: 2,
            },
            Command::Compared {
                holder: incarnation(2, 6),
                epochs: vec![Lacks {
                    key: key(),
                    ranges: vec![range],
                    seen: Slot(40),
                }],
                whole: Some(Slot(44)),
            },
        ]
    }

    #[test]
    fn only_an_admin_command_names_its_author() {
        let authors: Vec<bool> = commands()
            .iter()
            .map(|command| command.admin_key().is_some())
            .collect();
        let expected: Vec<bool> = (0..38)
            .map(|tag| matches!(tag, 11 | 12 | 16 | 17 | 20..=22 | 24..=32 | 35 | 36))
            .collect();
        assert_eq!(authors, expected);
    }

    #[test]
    fn a_stop_that_an_operator_confirms_names_the_operator() {
        let operator = ClientKey([0x55; 32]);
        let stop = |evidence| Command::StopSequencer {
            key: key(),
            sequencer: incarnation(1, 5),
            evidence,
        };
        let confirmed = stop(StopEvidence::Operator {
            key: operator,
            reason: "the machine was scrapped".to_owned(),
        });
        assert_eq!(confirmed.admin_key(), Some(operator));
        // What a node proves by itself has no author among the clients.
        let proved = stop(StopEvidence::Stopped {
            key: key(),
            sequencer: incarnation(1, 5),
            committed: offset(40),
        });
        assert_eq!(proved.admin_key(), None);
        let attested = stop(StopEvidence::ProcessExited {
            attested_by: incarnation(1, 9),
        });
        assert_eq!(attested.admin_key(), None);
    }

    #[test]
    fn evidence_names_what_it_was_made_for() {
        // A receipt that named only an offset could be counted for another
        // epoch of the same sequencer. The identity travels in the value.
        let stopped = StopEvidence::Stopped {
            key: key(),
            sequencer: incarnation(1, 5),
            committed: offset(40),
        };
        let other = StopEvidence::Stopped {
            key: EpochKey {
                shard: ShardId(18),
                ..key()
            },
            sequencer: incarnation(1, 5),
            committed: offset(40),
        };
        assert_ne!(stopped.to_bytes(), other.to_bytes());
        assert_eq!(StopEvidence::from_slice(&stopped.to_bytes()), Ok(stopped));
        let recovery = StopEvidence::Recovery {
            generation: key().generation,
            was_open: true,
        };
        assert_eq!(StopEvidence::from_slice(&recovery.to_bytes()), Ok(recovery));

        let commit = CommitReport {
            key: key(),
            sequencer: incarnation(1, 5),
            committed: offset(100),
        };
        assert_eq!(CommitReport::from_slice(&commit.to_bytes()), Ok(commit));
        let durable = DurableReport {
            member: member(2, 6),
            through: offset(50),
        };
        assert_eq!(DurableReport::from_slice(&durable.to_bytes()), Ok(durable));
    }

    #[test]
    fn a_forced_end_of_a_fenced_epoch_carries_what_was_reviewed() {
        let range = OffsetRange::new(offset(31), offset(100)).expect("range");
        let command = Command::ForceEnd {
            request_id: [0x67; 16],
            by: ClientKey([0x44; 32]),
            key: key(),
            expect: ExpectedState {
                phase: Phase::Fenced,
                version: None,
            },
            range: None,
            reviewed: Some(ReviewedEnd {
                end: offset(30),
                losses: vec![LossRange::bounded(range)],
            }),
            gone: vec![incarnation(2, 6), incarnation(3, 7)],
            answers: vec![answer(1, 30)],
            accept_loss: true,
            reason: "two disks destroyed".to_owned(),
        };
        assert_eq!(Command::from_slice(&command.to_bytes()), Ok(command));
    }

    #[test]
    fn every_command_round_trips_under_its_tag() {
        for (tag, command) in commands().into_iter().enumerate() {
            let encoded = command.to_bytes();
            assert_eq!(usize::from(encoded[0]), tag, "{command:?}");
            assert_eq!(Command::from_slice(&encoded), Ok(command));
        }
        assert_eq!(
            Command::from_slice(&[38]),
            Err(DecodeError::InvalidTag {
                type_name: "Command",
                tag: 38
            })
        );
    }

    #[test]
    fn a_node_names_few_stretches_that_are_apart() {
        let lacks = |ranges: &[(u64, u64)]| {
            let range =
                |(first, last): &(u64, u64)| OffsetRange::new(offset(*first), offset(*last));
            Lacks {
                key: key(),
                ranges: ranges.iter().filter_map(range).collect(),
                seen: Slot(0),
            }
        };
        assert!(lacks(&[]).is_sound());
        assert!(lacks(&[(1, 2), (4, 4)]).is_sound());
        assert!(!lacks(&[(1, 2), (3, 4)]).is_sound(), "they touch");
        assert!(!lacks(&[(1, 3), (2, 5)]).is_sound(), "they overlap");
        assert!(!lacks(&[(4, 4), (1, 2)]).is_sound(), "they descend");
        assert!(!lacks(&[(4, Offset::MAX.get()), (1, 2)]).is_sound());
        let some = |count: u64| (1..=count).map(|n| (n * 2, n * 2)).collect::<Vec<_>>();
        assert!(lacks(&some(MAX_LACKS as u64)).is_sound());
        assert!(!lacks(&some(MAX_LACKS as u64 + 1)).is_sound());
    }

    #[test]
    fn what_is_on_record_for_a_node_ends_where_the_epoch_does() {
        let range = |first, last| OffsetRange::new(offset(first), offset(last)).expect("a range");
        let copy = |node, first, last| Location {
            node: NodeId(node),
            range: range(first, last),
        };
        let mut epoch = epoch_view(Phase::Open, 40, &[60, 50, 40]);
        let [first, second, _] = epoch.replicas[..] else {
            panic!("three members");
        };
        assert_eq!(epoch.on_record(first.node), [range(1, 60)]);
        assert_eq!(epoch.on_record(NodeId(9)), []);
        assert_eq!(epoch.lacks(first.node), []);
        assert_eq!(epoch.lacks_said(first.node), Slot(0));

        epoch.locations = vec![copy(9, 1, 5), copy(9, 20, 55), copy(second.node.0, 51, 55)];
        epoch.decision = Some(Decision {
            decided_at: Slot(50),
            version: 0,
            end: offset(55),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: None,
        });
        assert_eq!(epoch.on_record(first.node), [range(1, 55)]);
        assert_eq!(epoch.on_record(second.node), [range(1, 55)]);
        assert_eq!(epoch.on_record(NodeId(9)), [range(1, 5), range(20, 55)]);
        // Nobody asks for what was declared lost.
        let decision = epoch.decision.as_mut().expect("an end");
        decision.losses = vec![LossRange::bounded(range(4, 24))];
        assert_eq!(epoch.on_record(first.node), [range(1, 3), range(25, 55)]);
        assert_eq!(epoch.on_record(NodeId(9)), [range(1, 3), range(25, 55)]);

        epoch.floor = offset(30);
        epoch.lacking = vec![Lacking {
            node: NodeId(9),
            ranges: vec![range(40, 41)],
            at: Slot(70),
        }];
        assert_eq!(epoch.on_record(first.node), [range(31, 55)]);
        assert_eq!(epoch.on_record(NodeId(9)), [range(31, 55)]);
        assert_eq!(epoch.lacks(NodeId(9)), [range(40, 41)]);
        assert_eq!(epoch.lacks_said(NodeId(9)), Slot(70));
        epoch.floor = offset(55);
        assert_eq!(epoch.on_record(NodeId(9)), []);
    }

    #[test]
    fn a_proposal_carries_its_proposer_and_commands_in_order() {
        let id = ProposalId {
            process: [0x55; 16],
            seq: 2,
        };
        let proposal = Proposal {
            version: 1,
            id,
            from: Some(incarnation(1, 5)),
            commands: commands(),
        };
        let encoded = proposal.to_bytes();
        assert_eq!(Proposal::from_slice(&encoded), Ok(proposal));

        let first_boot = Proposal {
            version: 3,
            id,
            from: None,
            commands: vec![Command::Tick {
                base_seq: 0,
                delta_ms: 1,
            }],
        };
        // Version first, then the submission, no proposer, one command,
        // tag 1, two u64 fields.
        let mut expected = vec![3, 0, 0, 0];
        expected.extend_from_slice(&[0x55; 16]);
        expected.extend_from_slice(&2_u64.to_le_bytes());
        expected.extend_from_slice(&[0, 1, 0, 0, 0, 1]);
        expected.extend_from_slice(&0_u64.to_le_bytes());
        expected.extend_from_slice(&1_u64.to_le_bytes());
        assert_eq!(first_boot.to_bytes(), expected);
    }

    #[test]
    fn a_fence_receipt_has_a_fixed_layout() {
        let receipt = answer(2, 100).fence;
        let mut expected = Vec::new();
        expected.extend_from_slice(&[0x11; 16]);
        expected.extend_from_slice(&17_u32.to_le_bytes());
        expected.extend_from_slice(&7_u32.to_le_bytes());
        for slot in [5_u64, 40] {
            expected.extend_from_slice(&[0x11; 16]);
            expected.extend_from_slice(&2_u64.to_le_bytes());
            expected.extend_from_slice(&slot.to_le_bytes());
        }
        expected.extend_from_slice(&41_u64.to_le_bytes());
        assert_eq!(receipt.to_bytes(), expected);
    }

    #[test]
    fn outcomes_round_trip() {
        let range = OffsetRange::new(offset(51), offset(100)).expect("range");
        let applied = [
            Applied::Bootstrap {
                node: NodeId(1),
                replica: ReplicaId(1),
            },
            Applied::Tick {
                time_ms: 1_000,
                seq: 1,
            },
            Applied::Boot {
                incarnation: incarnation(1, 5),
            },
            Applied::Down { superseded: 256 },
            Applied::Reseat {
                successor: Some(key()),
            },
            Applied::Fenced {
                phase: Phase::Fenced,
            },
            Applied::SealClean {
                decided_at: Slot(44),
                end: offset(100),
            },
            Applied::Decided {
                decided_at: Slot(44),
                version: 0,
                end: offset(100),
                losses: vec![LossRange::unknown_tail(offset(101)).expect("tail")],
                repair: vec![range],
            },
            Applied::AdvanceProven {
                committed_prefix: offset(100),
                durable_prefix: offset(50),
                repair: Vec::new(),
            },
            Applied::StopSequencer,
            Applied::Recovered {
                all_recovered: true,
            },
            Applied::ForceEnd {
                version: 1,
                losses: vec![LossRange::bounded(range)],
            },
            Applied::TokenCreate,
            Applied::Admit {
                node: NodeId(2),
                replica: ReplicaId(2),
            },
            Applied::Suspect { up: false },
            Applied::Unsuspect { up: true },
            Applied::Promote {
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            },
            Applied::AbandonEpoch {
                banned: vec![incarnation(1, 5), incarnation(2, 6)],
            },
            Applied::Repaired,
            Applied::Released,
            Applied::Drain { changed: Slot(12) },
            Applied::Undrain { changed: Slot(13) },
            Applied::SetConfig { changed: Slot(14) },
            Applied::Capacity,
            Applied::Demote {
                voters: vec![ReplicaId(1), ReplicaId(3)],
            },
            Applied::CancelVoters,
            Applied::Block { changed: Slot(92) },
            Applied::Unblock { changed: Slot(93) },
            Applied::Remove { changed: Slot(94) },
            Applied::UpdateNode { changed: Slot(95) },
            Applied::SetKey { changed: Slot(96) },
            Applied::RevokeToken,
            Applied::Rebalance { started: Slot(97) },
            Applied::NodeGrant { changed: Slot(98) },
            Applied::Rebind {
                replica: ReplicaId(6),
            },
            Applied::AdmitClients,
            Applied::UpgradeFinalize { is_new: true },
            Applied::Compared,
        ];
        for (tag, value) in applied.into_iter().enumerate() {
            let encoded = value.to_bytes();
            assert_eq!(usize::from(encoded[0]), tag);
            assert_eq!(Applied::from_slice(&encoded), Ok(value));
        }

        let rejected = [
            Rejected::NotBootstrapped,
            Rejected::AlreadyBootstrapped,
            Rejected::StaleTick { seq: 3 },
            Rejected::StaleBoot {
                current: Some(Slot(9)),
                nonce: Some([0x5a; 16]),
            },
            Rejected::NonceConflict,
            Rejected::VersionTooOld { need: 2 },
            Rejected::StaleIncarnation { current: None },
            Rejected::UnknownNode,
            Rejected::UnknownEpoch,
            Rejected::WrongState {
                phase: Phase::Recovered,
                version: Some(1),
            },
            Rejected::NotMember { node: NodeId(4) },
            Rejected::IncompleteEvidence {
                missing: vec![NodeId(2), NodeId(3)],
            },
            Rejected::Contradiction { node: NodeId(2) },
            Rejected::InsufficientCopies {
                range,
                have: 1,
                need: 3,
            },
            Rejected::StopRequired,
            Rejected::RetryAfter {
                registry_ms: 30_000,
            },
            Rejected::NotPermitted,
            Rejected::Invalid,
            Rejected::Exhausted,
            Rejected::ReviewChanged {
                now: ReviewedEnd {
                    end: offset(30),
                    losses: vec![LossRange::bounded(
                        OffsetRange::new(offset(4), offset(5)).expect("a range"),
                    )],
                },
            },
            Rejected::TokenRefused,
            Rejected::ChangePending,
            Rejected::NotReady { node: NodeId(3) },
            Rejected::StaleReport { seq: 9 },
            Rejected::Trimmed {
                floor: LogPoint {
                    generation: GenerationId([0x11; 16]),
                    epoch: Epoch::new(7).expect("epoch"),
                    offset: Offset::ZERO,
                },
            },
            Rejected::Changed { current: Slot(12) },
            Rejected::Unsafe {
                concerns: vec![
                    Concern::TooFewStores { left: 2, need: 3 },
                    Concern::NoSequencer,
                    Concern::NoMajority { left: 1, need: 2 },
                    Concern::Replication { now: 3 },
                    Concern::ShorterRetention {
                        now_ms: 259_200_000,
                    },
                    Concern::Unfinished { shards: 1 },
                    Concern::HidesLastCopy { shards: 2 },
                    Concern::TakesLastCopy { shards: 3 },
                    Concern::HasCopies {
                        shards: 40,
                        left: 2,
                        for_ms: Some(7_200_000),
                    },
                    Concern::HasCopies {
                        shards: 1,
                        left: 0,
                        for_ms: None,
                    },
                    Concern::FewerZones { left: 2, need: 3 },
                ],
            },
            Rejected::NodeIs {
                state: NodeState::Blocked,
            },
            Rejected::StillVotes,
            Rejected::StillAssigned { shards: 7 },
            Rejected::LastAdmin,
            Rejected::GrantUsed,
            Rejected::NotVoter,
            Rejected::Rebound {
                replica: ReplicaId(6),
                operation: Some([0x78; 16]),
            },
            Rejected::StillRuns,
            Rejected::NodesTooOld {
                nodes: vec![(NodeId(2), Some(1)), (NodeId(4), None)],
            },
            Rejected::VersionOver { now: 3 },
        ];
        for (tag, value) in rejected.into_iter().enumerate() {
            let encoded = value.to_bytes();
            assert_eq!(usize::from(encoded[0]), tag);
            assert_eq!(Rejected::from_slice(&encoded), Ok(value));
        }
    }

    #[test]
    fn default_settings_are_the_design_starting_values() {
        let settings = Settings::default();
        assert_eq!(settings.replication, 3);
        assert_eq!(settings.retention_ms, 259_200_000);
        assert!(settings.store_timeout_ms < settings.node_timeout_ms);
        assert!(settings.retention_ms > settings.dedup_window_ms);
        assert_eq!(settings.unrecovered_write_cap_bytes, 67_108_864);
        // A mark every four and a half hours, and short times are bounded.
        assert_eq!(settings.mark_every_ms(120_000), 16_200_000);
        assert_eq!(settings.trim_after_ms(120_000), 259_200_000);
        let short = Settings {
            retention_ms: 12_001,
            ..settings.clone()
        };
        assert_eq!(short.mark_every_ms(12_000), 1_000);
        assert_eq!(short.trim_after_ms(12_000), 12_188);
        // The marks stay few where the window is what keeps the records.
        assert_eq!(short.trim_after_ms(3_600_000), 3_656_250);
        assert_eq!(short.mark_every_ms(3_600_000), 228_515);
        assert_eq!(Settings::from_slice(&settings.to_bytes()), Ok(settings));
    }

    #[test]
    fn a_change_of_settings_leaves_the_others_alone() {
        let now = Settings {
            max_planned_moves: 2,
            ..Settings::default()
        };
        assert_eq!(now.with(&SettingsChange::default()), now);
        let change = SettingsChange {
            retention_ms: Some(300_000),
            max_planned_moves: Some(0),
            ..SettingsChange::default()
        };
        let then = Settings {
            retention_ms: 300_000,
            max_planned_moves: 0,
            ..Settings::default()
        };
        assert_eq!(now.with(&change), then);
        assert_eq!(SettingsChange::from_slice(&change.to_bytes()), Ok(change));
    }

    #[test]
    fn a_handoff_that_is_stalled_makes_room_for_another() {
        let settings = |max_planned_moves, max_stalled_moves| Settings {
            max_planned_moves,
            max_stalled_moves,
            ..Settings::default()
        };
        let may_start = |unresolved, blocked, settings: &Settings| {
            let waiting = 100;
            let moves = Moves {
                waiting,
                unresolved,
                blocked,
            };
            moves.may_start(settings)
        };
        let some = settings(8, 2);
        assert_eq!(may_start(0, 0, &some), 8);
        assert_eq!(may_start(5, 0, &some), 3);
        assert_eq!(may_start(5, 1, &some), 4);
        // Only so many count as stalled, and the rest stay in the way.
        assert_eq!(may_start(9, 9, &some), 1);
        assert_eq!(may_start(10, 10, &some), 0);
        // Failures and a limit that was lowered can exceed both.
        assert_eq!(may_start(500, 3, &some), 0);
        assert_eq!(may_start(0, 0, &settings(0, 8)), 0);
        assert_eq!(may_start(5, 5, &settings(0, 8)), 0);
    }

    fn node_view(node: u8, state: NodeState) -> NodeView {
        NodeView {
            replica: ReplicaId(node.into()),
            rebind: None,
            key: NodeKey([node; 32]),
            url: format!("ws://10.0.0.{node}:7001"),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            state,
            changed: Slot(3),
            full: false,
            up: true,
            boot: Some(Slot(5)),
            binary: None,
            stopped: false,
            compared: false,
            suspected_by: BTreeMap::new(),
            banned: Vec::new(),
        }
    }

    #[test]
    fn a_shard_has_to_move_off_a_node_that_does_not_keep_its_seat() {
        let shard = |last_ms: &[u64]| {
            let mut epochs = Vec::new();
            for (number, last_ms) in (1..).zip(last_ms) {
                let mut epoch = epoch_view(Phase::Closing, 0, &[0, 0, 0]);
                epoch.key.epoch = Epoch::new(number).expect("epoch");
                epoch.last_transition_ms = *last_ms;
                epochs.push(Arc::new(epoch));
            }
            let mut open = epoch_view(Phase::Open, 0, &[0, 0, 0]);
            open.last_transition_ms = 1;
            epochs.push(Arc::new(open));
            Arc::new(ShardView {
                shard: key().shard,
                current: Some(key()),
                epochs,
                high_water: Epoch::new(7),
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })
        };
        // The epoch has its three members on the nodes 1 to 3.
        let view = |replication, nodes: &[NodeView], shards: Vec<Arc<ShardView>>| RegistryView {
            applied: Slot(9),
            time_ms: 100_000,
            tick_seq: 0,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x22; 16]),
                cluster_version: 1,
                generations: vec![generation()],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings {
                    replication,
                    ..Settings::default()
                },
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new((1..).map(NodeId).zip(nodes.iter().cloned()).collect()),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards,
        };
        let active = [1, 2, 3].map(|node| node_view(node, NodeState::Active));
        let moves = |nodes: &[NodeView]| view(3, nodes, vec![shard(&[])]).moves().waiting;
        assert_eq!(moves(&active), 0);
        assert_eq!(view(1, &active, vec![shard(&[])]).moves().waiting, 1);
        assert_eq!(moves(&active[..2]), 1);
        let changed = |node: usize, change: fn(&mut NodeView)| {
            let mut nodes = active.clone();
            change(&mut nodes[node - 1]);
            moves(&nodes)
        };
        // A failure is not for a planned move, and nor is a full disk.
        assert_eq!(changed(2, |node| node.up = false), 0);
        assert_eq!(changed(2, |node| node.full = true), 0);
        assert_eq!(changed(2, |node| node.state = NodeState::Draining), 1);
        assert_eq!(changed(2, |node| node.weight = 0), 1);
        assert_eq!(changed(2, |node| node.roles = Roles::SEQUENCER), 1);
        assert_eq!(changed(1, |node| node.roles = Roles::STORAGE), 1);
        assert_eq!(changed(2, |node| node.roles = Roles::STORAGE), 0);

        // Where it could go is another question.
        let has_place = |change: fn(&mut NodeView)| {
            let mut nodes = active.clone();
            nodes
                .iter_mut()
                .for_each(|node| node.roles = Roles::STORAGE);
            nodes[0].roles = Roles::ALL;
            change(&mut nodes[0]);
            (
                view(3, &nodes, Vec::new()).has_place(),
                view(1, &nodes, Vec::new()).has_place(),
            )
        };
        assert_eq!(has_place(|_| {}), (true, true));
        assert_eq!(has_place(|node| node.up = false), (false, false));
        assert_eq!(has_place(|node| node.full = true), (false, false));
        assert_eq!(has_place(|node| node.boot = None), (false, false));
        assert_eq!(
            has_place(|node| node.roles = Roles::SEQUENCER),
            (false, true)
        );
        assert_eq!(
            has_place(|node| node.roles = Roles::STORAGE),
            (false, false)
        );
        // One node more than an epoch needs, and one is not counted.
        let more = [1, 2, 3, 4].map(|node| node_view(node, NodeState::Active));
        for (nodes, expected) in [(&more[..3], false), (&more, true)] {
            let view = view(3, nodes, Vec::new());
            assert!(view.has_place());
            assert_eq!(view.has_place_besides(NodeId(2)), expected);
        }

        // A shard that is handed off already does not wait for a move, and
        // it is stalled once nothing of it went on for a minute.
        let shards = [&[40_001][..], &[40_000], &[1, 90_000], &[1, 2]].map(shard);
        let moves = view(1, &active, shards.to_vec()).moves();
        let expected = Moves {
            waiting: 0,
            unresolved: 4,
            blocked: 2,
        };
        assert_eq!(moves, expected);
    }

    fn epoch_view(phase: Phase, committed: u64, durable: &[u64]) -> EpochView {
        EpochView {
            key: key(),
            sequencer: incarnation(1, 5),
            replicas: vec![incarnation(1, 5), incarnation(2, 6), incarnation(3, 7)],
            dedup_window_ms: 120_000,
            created: Slot(8),
            floor: Offset::ZERO,
            superseded: None,
            phase,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: offset(committed),
            durable: durable.iter().map(|d| offset(*d)).collect(),
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
            lacking: Vec::new(),
            evidence: Arc::default(),
        }
    }

    #[test]
    fn a_members_evidence_is_found_by_its_node() {
        let mut epoch = epoch_view(Phase::Fenced, 10, &[10, 10, 10]);
        // A view that was built by hand has none, and says so.
        assert_eq!(epoch.evidence_of(NodeId(2)), None);
        let tail = MemberEvidence::default();
        let fenced = MemberEvidence {
            fence: Some(FenceReceipt {
                key: key(),
                member: incarnation(2, 6),
                answered_by: incarnation(2, 6),
                applied: Slot(9),
            }),
            ..MemberEvidence::default()
        };
        epoch.evidence = Arc::new(EpochEvidence {
            members: vec![tail.clone(), fenced.clone(), tail],
            ..EpochEvidence::default()
        });
        // The lists are parallel: the second member is node 2.
        assert_eq!(epoch.evidence_of(NodeId(2)), Some(&fenced));
        assert_eq!(epoch.evidence_of(NodeId(9)), None);
    }

    #[test]
    fn repair_starts_at_the_lower_of_commit_and_durable_prefixes() {
        // A clean at 100 with commit 100 while B and C last proved 50.
        let epoch = epoch_view(Phase::Decided, 100, &[100, 50, 50]);
        assert_eq!(epoch.durable_prefix(), offset(50));
        assert_eq!(epoch.repair_from(), offset(50));
        // Commit raised from 10 to 100 cannot lift a missing sync floor.
        assert_eq!(
            epoch_view(Phase::Decided, 10, &[100, 100, 100]).repair_from(),
            offset(10)
        );
        assert_eq!(epoch.replica(NodeId(2)), Some(incarnation(2, 6)));
        assert_eq!(epoch.replica(NodeId(9)), None);
    }

    #[test]
    fn what_is_left_of_an_epoch_follows_from_its_floor_and_its_end() {
        let mut epoch = epoch_view(Phase::Open, 100, &[100, 100, 100]);
        assert_eq!(epoch.trimmed(), Trimmed::Nothing);
        assert_eq!(epoch.retained(), None);
        // More can follow, also where all that is there is trimmed.
        epoch.floor = offset(100);
        assert_eq!(epoch.trimmed(), Trimmed::Through(offset(100)));
        epoch.decision = Some(Decision {
            decided_at: Slot(50),
            version: 0,
            end: offset(100),
            losses: vec![LossRange::bounded(
                OffsetRange::new(offset(60), offset(69)).expect("range"),
            )],
            sources: Vec::new(),
            retained_bytes: None,
        });
        // The end can still be fixed and not yet be recovered.
        epoch.phase = Phase::Decided;
        assert_eq!(epoch.trimmed(), Trimmed::Through(offset(100)));
        epoch.phase = Phase::Recovered;
        assert_eq!(epoch.trimmed(), Trimmed::Whole);
        assert_eq!(epoch.retained(), Some(Vec::new()));
        epoch.floor = offset(65);
        assert_eq!(epoch.trimmed(), Trimmed::Through(offset(65)));
        let kept = OffsetRange::new(offset(70), offset(100)).expect("range");
        assert_eq!(epoch.retained(), Some(vec![kept]));
        // An epoch that ended without a record leaves nothing.
        epoch.floor = Offset::ZERO;
        epoch.decision.as_mut().expect("decided").end = Offset::ZERO;
        assert_eq!(epoch.trimmed(), Trimmed::Whole);
    }

    #[test]
    fn no_repair_begins_below_the_floor() {
        // A member that never answered proves nothing, and what it would
        // have to be given is gone by now.
        let mut epoch = epoch_view(Phase::Closing, 90, &[100, 100, 0]);
        assert_eq!(epoch.repair_from(), Offset::ZERO);
        epoch.floor = offset(80);
        assert_eq!(epoch.repair_from(), offset(80));
    }

    #[test]
    fn view_lookups_follow_shard_and_epoch_keys() {
        let mut older = epoch_view(Phase::Decided, 0, &[0, 0, 0]);
        older.key.shard = ShardId(0);
        older.key.epoch = Epoch::new(6).expect("epoch");
        let mut current = epoch_view(Phase::Open, 0, &[0, 0, 0]);
        current.key.shard = ShardId(0);
        let shard = ShardView {
            shard: ShardId(0),
            current: Some(current.key),
            epochs: vec![Arc::new(older), Arc::new(current)],
            high_water: Epoch::new(7),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(8)),
            write_cap: None,
            id_hold: None,
        };
        assert_eq!(shard.current().map(|e| e.phase), Some(Phase::Open));
        let unresolved: Vec<u32> = shard.unresolved().map(|e| e.key.epoch.get()).collect();
        assert_eq!(unresolved, [6]);

        let admin = ClientKey([0x44; 32]);
        let revoked = ClientKey([0x45; 32]);
        let may = |permissions, by| KeyView {
            permissions,
            name: None,
            by,
            changed: Slot(1),
        };
        let view = RegistryView {
            applied: Slot(9),
            time_ms: 0,
            tick_seq: 0,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x22; 16]),
                cluster_version: 1,
                generations: vec![GenerationId([0; 16]), generation()],
                begins: vec![Slot(2), Slot(5)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(BTreeMap::new()),
            keys: Arc::new(BTreeMap::from([
                (admin, may(Permissions::ALL, None)),
                (
                    revoked,
                    may(Permissions::NONE, Some(KeyAuthor::Admin(admin))),
                ),
            ])),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![Arc::new(shard)],
        };
        assert_eq!(view.active_generation(), Some(generation()));
        assert_eq!(view.permissions(&admin), Permissions::ALL);
        assert_eq!(view.permissions(&revoked), Permissions::NONE);
        assert_eq!(view.permissions(&ClientKey([0; 32])), Permissions::NONE);
        assert!(view.shard(ShardId(1)).is_none());
        // Epoch 6 is the oldest that is left. What an epoch is of which this
        // state has not heard it does not say.
        let at = |generation, epoch, shard| EpochKey {
            generation,
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).expect("epoch"),
        };
        let floor = view.shards[0].floor().expect("it has an epoch");
        assert_eq!((floor.epoch.get(), floor.offset), (6, Offset::ZERO));
        for (key, trimmed) in [
            (at(generation(), 5, 0), Some(Trimmed::Whole)),
            (at(generation(), 6, 0), Some(Trimmed::Nothing)),
            (at(generation(), 8, 0), None),
            (at(GenerationId([0; 16]), 9, 0), Some(Trimmed::Whole)),
            (at(GenerationId([9; 16]), 1, 0), None),
            (at(generation(), 6, 1), None),
        ] {
            assert_eq!(view.trimmed(key), trimmed, "{key:?}");
        }
        let mut wanted = key();
        wanted.shard = ShardId(0);
        assert!(view.epoch(wanted).is_some());
        let before = GenerationId([0; 16]);
        for (slot, decided_by) in [
            (1, None),
            (2, Some(before)),
            (4, Some(before)),
            (5, Some(generation())),
            (900, Some(generation())),
        ] {
            assert_eq!(view.cluster.generation_at(Slot(slot)), decided_by);
        }
        // A boot is of the generation that decided it.
        let mut view = view;
        for (boot, of) in [
            (None, None),
            (Some(4), Some(before)),
            (Some(5), Some(generation())),
        ] {
            let node = NodeView {
                boot: boot.map(Slot),
                ..node_view(1, NodeState::Active)
            };
            view.nodes = Arc::new(BTreeMap::from([(NodeId(1), node)]));
            let expected = of.zip(boot).map(|(generation, slot)| Incarnation {
                generation,
                node: NodeId(1),
                boot_slot: Slot(slot),
            });
            assert_eq!(view.incarnation(NodeId(1)), expected);
        }
        assert_eq!(view.incarnation(NodeId(2)), None);
    }

    #[test]
    fn each_generation_was_trimmed_as_far_as_its_own_end_says() {
        let mut shard = ShardView {
            shard: ShardId(0),
            current: None,
            epochs: Vec::new(),
            high_water: None,
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        };
        let [first, second, third] = [1, 2, 3].map(|id| GenerationId([id; 16]));
        let end = |generation| Cursor::EpochEnd {
            generation,
            epoch: Epoch::FIRST,
        };
        let trims = |shard: &ShardView| [first, second, third].map(|of| shard.trimmed_in(of));
        assert_eq!(trims(&shard), [None; 3]);
        shard.trim = Some(end(first));
        assert_eq!(trims(&shard), [Some(end(first)), None, None]);
        shard.earlier_trims = vec![end(first)];
        shard.trim = Some(end(third));
        assert_eq!(trims(&shard), [Some(end(first)), None, Some(end(third))]);
    }
}
