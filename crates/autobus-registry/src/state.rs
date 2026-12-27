//! Replicated state and its canonical form.
//!
//! Everything here is a pure function of the log. The order in which each
//! struct lists its fields for the codec is the snapshot schema.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::id::{
    ClientKey, ClusterId, Epoch, EpochKey, GenerationId, Incarnation, NodeId, NodeKey, Offset,
    Permissions, ReplicaId, Roles, ShardId, Slot, TokenId,
};
use autobus_core::position::Cursor;
use autobus_core::range::{LossRange, OffsetRange, retained};
use autobus_core::registry::{
    Applied, KeyAuthor, MAX_PAYLOAD, MAX_SHARDS, Mark, NodeState, Phase, Rebind, Rejected,
    Settings, StopEvidence, TailReport, keeps_seat, window_over_ms,
};

use crate::moves::counts_still;
use crate::record::Record;
use crate::reports::Report;
use crate::voters::Change;

/// The latest cluster version that this binary can follow. It says how
/// commands and the state are encoded and by which rules commands apply, and
/// each of these goes by the version that the cluster is in, not by this one.
///
/// That version can go back. A cluster that is recovered after a disaster goes
/// on from a snapshot that can be from before the switch, while its stores may
/// have written since in the way of the later version. So whoever lets the
/// layout of a file depend on the version has to read the later one then too.
///
/// With `--cfg autobus_next_version` it is one more, and nothing else differs.
/// No release is built like that: such a binary is there to try out how the
/// nodes of a cluster are updated one by one. Only `RUSTFLAGS` can ask for it,
/// so that no crate of a build turns it on for the others.
pub const SCHEMA_VERSION: u32 = 1 + cfg!(autobus_next_version) as u32;
/// The version that every cluster could begin in.
pub(crate) const FIRST_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct State {
    pub cluster: Cluster,
    pub clock: Clock,
    pub nodes: BTreeMap<NodeId, Node>,
    /// The identities the next admission grants. Neither ever comes back,
    /// whatever becomes of the node.
    pub next_node: NodeId,
    pub next_replica: ReplicaId,
    /// Every one that was ever set, revoked or not, so that a late copy of a
    /// command brings none back.
    pub keys: BTreeMap<ClientKey, Key>,
    /// None of them has expired. One that is used up stays until it does,
    /// so that creating it again changes nothing.
    pub tokens: BTreeMap<TokenId, Token>,
    /// Registry time of the first boot applied while no shard had an
    /// assignment. Set until every shard has one, or the wait that begins
    /// there is over and any shard has one.
    pub cold_since_ms: Option<u64>,
    /// Registry time of the last move that brought a shard closer to an even
    /// spread without anybody asking.
    pub trickled_ms: u64,
    /// How many shards, from the first one on, lie where a placement from
    /// nothing would put them. Whoever changes what that goes by sets it back.
    pub in_place: u32,
    /// Results of the latest accepted admin requests, oldest first, so that
    /// a relay retry returns the first result instead of acting twice.
    pub admin_results: Vec<AdminResult>,
    pub shards: Shards,
}

codec_struct!(State {
    cluster,
    clock,
    nodes,
    next_node,
    next_replica,
    keys,
    tokens,
    cold_since_ms,
    trickled_ms,
    in_place,
    admin_results,
    shards
});

/// A client key and what it may do. One without permissions is revoked.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Key {
    pub permissions: Permissions,
    pub name: Option<String>,
    /// Who set it last. Nobody set the first one.
    pub by: Option<KeyAuthor>,
    pub changed: Slot,
}

codec_struct!(Key {
    permissions,
    name,
    by,
    changed
});

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Token {
    /// All but the uses left are the request, which tells a retry from
    /// another one.
    pub by: ClientKey,
    pub secret_sha256: [u8; 32],
    pub uses: u32,
    pub roles: Roles,
    /// The registry time from which it admits nobody.
    pub expires_ms: u64,
    pub uses_left: u32,
}

codec_struct!(Token {
    by,
    secret_sha256,
    uses,
    roles,
    expires_ms,
    uses_left
});

/// How many admin results are kept.
pub(crate) const MAX_ADMIN_RESULTS: usize = 128;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AdminResult {
    pub by: ClientKey,
    pub request_id: [u8; 16],
    /// SHA-256 of the canonical command, which tells a retry from another
    /// request under the same identifier.
    pub command: [u8; 32],
    pub applied: Applied,
}

codec_struct!(AdminResult {
    by,
    request_id,
    command,
    applied
});

/// A part of the history that one line of voters decided. The next one goes
/// on from a snapshot of it, and what was decided after that is lost.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Generation {
    pub id: GenerationId,
    /// Its first slot. Everything that the state holds from the generation
    /// before is of an earlier one, so a slot tells the generation.
    pub begins: Slot,
    /// The nodes of which an operator said then that they never come back.
    /// No epoch waits for one, and what only they held is lost.
    pub destroyed: BTreeSet<NodeId>,
}

codec_struct!(Generation {
    id,
    begins,
    destroyed
});

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Cluster {
    pub id: ClusterId,
    pub version: u32,
    /// History order, the active generation last. Never empty.
    pub generations: Vec<Generation>,
    pub shard_count: u32,
    pub max_payload: u32,
    pub max_dedup_window_ms: u64,
    pub settings: Settings,
    /// The slot that changed them last.
    pub configured: Slot,
    /// The ones that decide the slots as of now.
    pub voters: Vec<ReplicaId>,
    /// The first slot that they decided. The same ones can begin again, and
    /// then from another slot.
    pub elected: Slot,
    pub change: Option<Change>,
    /// The last one that an operator asked for.
    pub rebalance: Option<Rebalance>,
    /// Whether an admin has still to let the clients in after a recovery.
    pub admins_only: bool,
}

impl Cluster {
    /// The nodes that were named as destroyed, in any recovery.
    pub fn destroyed(&self) -> BTreeSet<NodeId> {
        let named = self.generations.iter().flat_map(|known| &known.destroyed);
        named.copied().collect()
    }
}

codec_struct!(Cluster {
    id,
    version,
    generations,
    shard_count,
    max_payload,
    max_dedup_window_ms,
    settings,
    configured,
    voters,
    elected,
    change,
    rebalance,
    admins_only
});

/// A pass through all shards that moves each to where a placement from
/// nothing would put it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Rebalance {
    pub by: ClientKey,
    /// When the one before it began, as the request named it. With `by` that
    /// tells a repeated request.
    pub expected: Slot,
    pub started: Slot,
    /// `None` once it is through.
    pub left: Option<Left>,
}

codec_struct!(Rebalance {
    by,
    expected,
    started,
    left
});

/// What a rebalance has not looked at yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Left {
    /// The next shard to look at.
    pub next: ShardId,
    /// The first one that was passed over, to come back to.
    pub passed: Option<ShardId>,
    /// From which registry time on the second look goes on, once it is that.
    pub again_ms: Option<u64>,
}

codec_struct!(Left {
    next,
    passed,
    again_ms
});

impl Left {
    pub const ALL: Self = Self {
        next: ShardId(0),
        passed: None,
        again_ms: None,
    };
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Clock {
    pub time_ms: u64,
    pub seq: u64,
}

codec_struct!(Clock { time_ms, seq });

/// The reseats that gave up on a node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GivenUp {
    /// Registry time of the first one.
    pub first_ms: u64,
    /// That of the last one.
    pub last_ms: u64,
    /// Whether the node went down so soon after the first one that it must
    /// have been ending then, and has not come up again. That says nothing
    /// against its disk or its link, so the next boot is not held to it.
    pub was_ending: bool,
}

codec_struct!(GivenUp {
    first_ms,
    last_ms,
    was_ending
});

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Node {
    pub replica: ReplicaId,
    /// The last time that it got another [`replica`](Self::replica).
    pub rebind: Option<Rebind>,
    pub key: NodeKey,
    pub url: String,
    pub zone: Option<String>,
    pub roles: Roles,
    pub weight: u32,
    pub state: NodeState,
    /// The slot that changed the state, the roles, the URL, the zone or the
    /// weight last.
    pub changed: Slot,
    /// Whether the store of the current boot has no room for new epochs.
    pub full: bool,
    /// The reseats that gave up on it, until the last one is long ago.
    pub given_up: Option<GivenUp>,
    /// Whether it runs, as [`State::is_up`] found when that last changed.
    pub up: bool,
    pub boot: Option<Boot>,
    /// The last slot that put something on record for it of which its current
    /// boot has not said whether it is there. That begins with the boot itself,
    /// and with a block: nobody hears then what the store finds. `None` once
    /// the process has compared.
    pub to_compare: Option<Slot>,
    /// Whether the current boot has reported its own end, or was in an
    /// earlier generation: all of those were stopped before the cluster was
    /// recovered.
    pub stopped: bool,
    /// What the voters last said about the current boot.
    pub reports: BTreeMap<NodeId, Report>,
    /// The nonces of all earlier boots. A nonce names one process, so none
    /// may come back.
    pub used_nonces: BTreeSet<[u8; 16]>,
    /// The admin keys it brought in, by the IDs of their grants. They stay for
    /// good, or a revoked key could come back from its disk.
    pub used_grants: BTreeSet<[u8; 16]>,
    /// The boots that were given up together with an epoch they held. All of
    /// them are on record, so no two of a node have the same slot, whatever
    /// their generations.
    pub banned: BTreeSet<Incarnation>,
    /// Of the current boot.
    pub record: Record,
}

codec_struct!(Node {
    replica,
    rebind,
    key,
    url,
    zone,
    roles,
    weight,
    state,
    changed,
    full,
    given_up,
    up,
    boot,
    to_compare,
    stopped,
    reports,
    used_nonces,
    used_grants,
    banned,
    record
});

impl Node {
    /// A node that was entered in `slot` and never ran.
    pub fn new(
        replica: ReplicaId,
        key: NodeKey,
        url: String,
        zone: Option<String>,
        roles: Roles,
        weight: u32,
        slot: Slot,
    ) -> Self {
        Self {
            replica,
            rebind: None,
            key,
            url,
            zone,
            roles,
            weight,
            state: NodeState::Active,
            changed: slot,
            full: false,
            given_up: None,
            up: false,
            boot: None,
            to_compare: None,
            stopped: false,
            reports: BTreeMap::new(),
            used_nonces: BTreeSet::new(),
            used_grants: BTreeSet::new(),
            banned: BTreeSet::new(),
            record: Record::default(),
        }
    }

    /// Whether nothing is on record of what a boot said or was accused of.
    fn has_said_nothing(&self) -> bool {
        !self.stopped && !self.full && self.reports.is_empty()
    }

    pub fn boot_slot(&self) -> Option<Slot> {
        self.boot.as_ref().map(|boot| boot.slot)
    }

    /// Refuses whoever takes another boot for the last one, and says whose
    /// that is.
    pub fn stale_boot(&self) -> Rejected {
        Rejected::StaleBoot {
            current: self.boot_slot(),
            nonce: self.boot.as_ref().map(|boot| boot.nonce),
        }
    }

    /// Whether the current boot is banned. Only a later one brings the node
    /// back.
    pub fn is_banned(&self) -> bool {
        let boot = self.boot_slot();
        self.banned.iter().any(|b| Some(b.boot_slot) == boot)
    }

    /// Whether the node runs and is there to stay.
    pub fn is_ready(&self) -> bool {
        self.state == NodeState::Active && self.up
    }

    /// Whether the node takes part in the cluster. A draining node still
    /// serves and answers for what it holds.
    pub fn is_member(&self) -> bool {
        self.state.is_member()
    }

    /// Whether the node keeps the seats it has for `role`.
    pub fn keeps_seat(&self, role: Roles) -> bool {
        keeps_seat(self.state, self.roles, self.weight, role)
    }

    /// Whether the node may be given a seat for `role` in a new epoch, as
    /// [`NodeView::takes_seat`] says it. That goes for a shard that it held
    /// until now as well.
    ///
    /// [`NodeView::takes_seat`]: autobus_core::registry::NodeView::takes_seat
    pub fn is_eligible(&self, role: Roles) -> bool {
        self.keeps_seat(role) && self.up && self.boot.is_some() && !self.full
    }
}

/// Largest placement weight. The score of a node hashes one ticket per unit.
pub(crate) const MAX_WEIGHT: u32 = 64;

/// The boot a node currently runs under, with every field of its request so
/// that an exact replay can be told from a conflicting one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Boot {
    pub slot: Slot,
    pub expected_prev: Option<Slot>,
    pub nonce: [u8; 16],
    pub binary_version: String,
    pub max_cluster_version: u32,
}

codec_struct!(Boot {
    slot,
    expected_prev,
    nonce,
    binary_version,
    max_cluster_version
});

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Shard {
    /// The highest epoch allocated in the active generation.
    pub high_water: Option<Epoch>,
    /// Retained epochs in history order. Only the last can be open, and it
    /// always stays.
    pub epochs: Vec<Arc<EpochState>>,
    /// The cursor right after the last record or gap that is trimmed. It
    /// outlives the epoch that it names.
    pub trim: Option<Cursor>,
    /// Where that ended in each generation before, if it had anything.
    pub earlier_trims: Vec<Cursor>,
    /// No record that is trimmed has a later timestamp. It moves only with
    /// [`trim`](Self::trim).
    pub trim_ms: u64,
    /// What was readable at a time, oldest first, until it is trimmed.
    pub marks: Vec<Mark>,
    /// The latest slot that fixed the end of any epoch of the shard. It
    /// outlives the epochs, so the store gate never moves backwards.
    pub last_decision: Option<Slot>,
    /// The first supersession of the current unresolved chain.
    pub chain: Option<Chain>,
    /// The window owed for a loss that waits for a predecessor to recover.
    pub pending_loss_window_ms: Option<u64>,
    pub hold: Option<Hold>,
    /// When a replica last timed out here, in registry time.
    pub exclusions: BTreeMap<NodeId, u64>,
    /// Registry times of the reseats inside the cooldown, oldest first.
    pub reseats: Vec<u64>,
}

codec_struct!(Shard {
    high_water,
    epochs,
    trim,
    earlier_trims,
    trim_ms,
    marks,
    last_decision,
    chain,
    pending_loss_window_ms,
    hold,
    exclusions,
    reseats
});

/// All shards, in the order of their IDs. They are most of the state, so a
/// copy of it shares them until either side changes one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Shards(Arc<Vec<Shard>>);

impl Deref for Shards {
    type Target = [Shard];

    fn deref(&self) -> &[Shard] {
        &self.0
    }
}

impl DerefMut for Shards {
    fn deref_mut(&mut self) -> &mut [Shard] {
        Arc::make_mut(&mut self.0).as_mut_slice()
    }
}

impl FromIterator<Shard> for Shards {
    fn from_iter<I: IntoIterator<Item = Shard>>(shards: I) -> Self {
        Self(Arc::new(shards.into_iter().collect()))
    }
}

impl<'a> IntoIterator for &'a Shards {
    type Item = &'a Shard;
    type IntoIter = std::slice::Iter<'a, Shard>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl Encode for Shards {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
}

impl Decode for Shards {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self(Arc::new(Vec::decode(reader)?)))
    }
}

/// Where an unresolved chain of epochs started. Writes of every epoch after
/// `first` count against one budget until no epoch is left unresolved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Chain {
    pub first: EpochKey,
    pub since_ms: u64,
}

codec_struct!(Chain { first, since_ms });

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Hold {
    pub since: Slot,
    pub base_ms: Option<u64>,
    pub window_ms: u64,
}

codec_struct!(Hold {
    since,
    base_ms,
    window_ms
});

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EpochState {
    pub key: EpochKey,
    pub sequencer: Incarnation,
    /// The original members in ascending node order. Their number is the R
    /// of the epoch for as long as it is retained.
    pub members: Vec<MemberState>,
    pub dedup_window_ms: u64,
    pub created: Slot,
    /// Everything through here is trimmed. Zero in all epochs but the first
    /// that the shard retains.
    pub floor: Offset,
    pub superseded: Option<Slot>,
    pub phase: Phase,
    pub last_transition_ms: u64,
    /// Capped at the end once decided.
    pub committed: Offset,
    /// Bytes the sequencer reported as admitted when it asked for a reseat.
    pub reported_bytes: Option<u64>,
    pub decision: Option<DecisionState>,
    /// The first proof that the sequencer stopped.
    pub stop: Option<StopEvidence>,
    /// The final commit from the sequencer's own stop receipt, which can
    /// arrive after another proof.
    pub final_commit: Option<Offset>,
    pub recovered: Option<Slot>,
    /// What receipts proved once the end was fixed, ascending by holder. A
    /// node has one entry for each boot that vouched for copies. It stays
    /// as it was when locations are withdrawn later.
    pub receipts: Vec<Receipt>,
    /// Ascending by node, then range. Before the epoch is recovered they
    /// are only the copies that were made since the end was fixed.
    pub locations: Vec<Copies>,
    /// What nodes said last that they lack, ascending by node.
    pub lacking: Vec<Lacked>,
    /// What an operator declared lost, in the order it applied.
    pub forced: Vec<Forced>,
    /// Set if an operator gave the whole epoch up.
    pub abandoned: Option<Abandonment>,
}

codec_struct!(EpochState {
    key,
    sequencer,
    members,
    dedup_window_ms,
    created,
    floor,
    superseded,
    phase,
    last_transition_ms,
    committed,
    reported_bytes,
    decision,
    stop,
    final_commit,
    recovered,
    receipts,
    locations,
    lacking,
    forced,
    abandoned
});

/// The ranges one holder verified for a decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Receipt {
    pub holder: Incarnation,
    /// Ascending, not touching each other.
    pub ranges: Vec<OffsetRange>,
}

codec_struct!(Receipt { holder, ranges });

/// What a node lacks by its own word.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Lacked {
    pub node: NodeId,
    /// Ascending, not touching each other, above the floor. None where the
    /// node lacks nothing any more.
    pub ranges: Vec<OffsetRange>,
    /// The slot of the word, by which a later one shows that it is not late.
    pub at: Slot,
}

codec_struct!(Lacked { node, ranges, at });

/// The record of one explicit loss declaration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Forced {
    pub slot: Slot,
    pub by: ClientKey,
    /// The declared range, or `None` if the declaration fixed the end.
    pub range: Option<OffsetRange>,
    /// Ascending holders the operator declared permanently lost.
    pub gone: Vec<Incarnation>,
    pub reason: String,
}

codec_struct!(Forced {
    slot,
    by,
    range,
    gone,
    reason
});

/// The record of an epoch that was given up without a fence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Abandonment {
    pub slot: Slot,
    pub by: ClientKey,
    /// The sequencer and every member, ascending.
    pub banned: Vec<Incarnation>,
    pub reason: String,
}

codec_struct!(Abandonment {
    slot,
    by,
    banned,
    reason
});

impl EpochState {
    pub fn member(&self, node: NodeId) -> Option<&MemberState> {
        self.members.iter().find(|m| m.replica.node == node)
    }

    /// Whether the assignment gives `node` any role.
    pub fn names(&self, node: NodeId) -> bool {
        self.sequencer.node == node || self.member(node).is_some()
    }

    /// The sequencer and the members. A sequencer that is a member as well
    /// comes twice.
    pub fn incarnations(&self) -> impl Iterator<Item = Incarnation> {
        let members = self.members.iter().map(|member| member.replica);
        std::iter::once(self.sequencer).chain(members)
    }

    /// Superseded and not yet recovered.
    pub fn is_unresolved(&self) -> bool {
        !matches!(self.phase, Phase::Open | Phase::Recovered)
    }

    pub fn losses(&self) -> &[LossRange] {
        self.decision.as_ref().map_or(&[], |d| &d.losses)
    }

    /// The offset every member once proved durable, or that is trimmed.
    pub fn durable_prefix(&self) -> Offset {
        self.members
            .iter()
            .map(|m| m.durable)
            .min()
            .unwrap_or(Offset::ZERO)
    }

    /// Below this offset the epoch is proven both committed and durable on
    /// every member, so it needs no new copies.
    pub fn repair_from(&self) -> Offset {
        self.committed.min(self.durable_prefix())
    }

    /// The stretches that need verified copies before recovery. Empty while
    /// no end is fixed.
    pub fn repair(&self) -> Vec<OffsetRange> {
        self.decision
            .as_ref()
            .map(|d| retained(self.repair_from(), d.end, &d.losses))
            .unwrap_or_default()
    }

    /// Every slot the epoch refers to.
    fn slots(&self) -> impl Iterator<Item = Slot> {
        let members = self.members.iter().flat_map(|m| {
            let fence = m.fence.map(|f| [f.answered_by.boot_slot, f.applied]);
            std::iter::once(m.replica.boot_slot).chain(fence.into_iter().flatten())
        });
        let attested = match &self.stop {
            Some(StopEvidence::ProcessExited { attested_by }) => Some(attested_by.boot_slot),
            _ => None,
        };
        let decided = self.decision.as_ref().map(|d| d.decided_at);
        [self.created, self.sequencer.boot_slot]
            .into_iter()
            .chain(
                [self.superseded, decided, self.recovered, attested]
                    .into_iter()
                    .flatten(),
            )
            .chain(members)
            .chain(self.receipts.iter().map(|r| r.holder.boot_slot))
            .chain(self.lacking.iter().map(|said| said.at))
            .chain(self.forced.iter().map(|f| f.slot))
            .chain(self.abandoned.iter().map(|a| a.slot))
    }

    pub fn version(&self) -> Option<u32> {
        self.decision.as_ref().map(|d| d.version)
    }

    /// Bytes this epoch holds against the write budget of its shard, or
    /// `None` while they are unknown.
    pub fn used_bytes(&self) -> Option<u64> {
        self.decision
            .as_ref()
            .and_then(|d| d.retained_bytes)
            .or(self.reported_bytes)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MemberState {
    /// The incarnation the assignment names.
    pub replica: Incarnation,
    pub fence: Option<Fence>,
    /// The tail report of the latest boot that gave one.
    pub tail: Option<TailReport>,
    /// That boot. A report of an earlier one, however late it comes, says
    /// nothing about what the member holds now.
    pub reported_by: Option<Slot>,
    /// The highest offset through which the member ever proved a contiguous
    /// sync, capped at the end once decided. It states history, not what is
    /// available now.
    pub durable: Offset,
}

codec_struct!(MemberState {
    replica,
    fence,
    tail,
    reported_by,
    durable
});

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Fence {
    pub answered_by: Incarnation,
    pub applied: Slot,
}

codec_struct!(Fence {
    answered_by,
    applied
});

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DecisionState {
    pub decided_at: Slot,
    pub version: u32,
    pub end: Offset,
    /// Ascending and disjoint. Adjacent declarations stay separate, so a
    /// recorded gap never changes.
    pub losses: Vec<LossRange>,
    /// Ascending by node, then range.
    pub sources: Vec<Copies>,
    /// The size a member reported whose copy has no hole up to the end.
    /// `None` if there is no such member: what a report says of its size
    /// ends at the first hole. If all of them have more than is kept, it is
    /// as much as there can be.
    pub retained_bytes: Option<u64>,
    /// No record through the end is stamped later, as the members said when
    /// it was fixed. What one of them has lost since can be there in a copy.
    pub newest_ms: u64,
}

codec_struct!(DecisionState {
    decided_at,
    version,
    end,
    losses,
    sources,
    retained_bytes,
    newest_ms
});

/// A verified range on one node.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Copies {
    pub node: NodeId,
    pub range: OffsetRange,
}

codec_struct!(Copies { node, range });

impl Cluster {
    /// The place of `generation` in the history of the cluster, which is the
    /// only order that generations have.
    pub fn place(&self, generation: GenerationId) -> Option<usize> {
        self.generations
            .iter()
            .position(|known| known.id == generation)
    }

    /// The generation that decided `slot`.
    pub fn generation_at(&self, slot: Slot) -> Option<GenerationId> {
        let mut known = self.generations.iter().rev();
        Some(known.find(|known| known.begins <= slot)?.id)
    }

    /// The active generation.
    pub fn active(&self) -> &Generation {
        let last = self.generations.last();
        last.expect("bootstrap records the first generation")
    }
}

impl State {
    pub fn generation(&self) -> GenerationId {
        self.cluster.active().id
    }

    /// The last incarnation of `node`, if it is known and has booted. After
    /// a recovery of the cluster it can be one of an earlier generation,
    /// until the node boots again.
    pub fn incarnation(&self, node: NodeId) -> Option<Incarnation> {
        let boot_slot = self.nodes.get(&node)?.boot_slot()?;
        Some(Incarnation {
            generation: self.cluster.generation_at(boot_slot)?,
            node,
            boot_slot,
        })
    }

    /// Whether `incarnation` can be a boot of this history. One that an
    /// earlier generation decided after the snapshot from which the cluster
    /// was recovered is not: its slot is of a later generation here.
    pub fn is_of_history(&self, incarnation: Incarnation) -> bool {
        self.cluster.generation_at(incarnation.boot_slot) == Some(incarnation.generation)
    }

    /// The node of `incarnation`, if that is its current boot.
    pub fn booted(&self, incarnation: Incarnation) -> Option<&Node> {
        self.is_current(incarnation)
            .then(|| self.nodes.get(&incarnation.node))?
    }

    /// Whether `incarnation` is the last boot of its node, and of the active
    /// generation. No other can say anything about today.
    pub fn is_current(&self, incarnation: Incarnation) -> bool {
        incarnation.generation == self.generation()
            && self.incarnation(incarnation.node) == Some(incarnation)
    }

    pub fn is_banned(&self, incarnation: Incarnation) -> bool {
        let node = self.nodes.get(&incarnation.node);
        node.is_some_and(|node| node.banned.contains(&incarnation))
    }

    /// Whether nothing that `incarnation` says counts any more, because it
    /// is banned or its node is blocked or removed.
    pub fn is_shut_out(&self, incarnation: Incarnation) -> bool {
        let node = self.nodes.get(&incarnation.node);
        node.is_some_and(|node| !node.is_member()) || self.is_banned(incarnation)
    }

    /// Whether `replica` votes, or would after the change that is on its way.
    pub fn is_elected(&self, replica: ReplicaId) -> bool {
        let change = self.cluster.change.iter();
        let voters = change.flat_map(|change| &change.voters);
        voters
            .chain(&self.cluster.voters)
            .any(|voter| *voter == replica)
    }

    pub fn shard(&self, shard: ShardId) -> Option<&Shard> {
        self.shards.get(shard.0 as usize)
    }

    /// Whether the tail on record of `member` names the boot that reported
    /// it, one from the assigned boot through the one its node runs as.
    fn has_sound_report(&self, member: &MemberState) -> bool {
        let assigned = member.replica;
        match (&member.tail, member.reported_by) {
            (None, None) => true,
            (Some(_), Some(by)) => {
                let current = self.incarnation(assigned.node);
                assigned.boot_slot <= by && current.is_some_and(|boot| by <= boot.boot_slot)
            }
            _ => false,
        }
    }

    /// Checks the invariants that the transitions through `applied`
    /// maintain, so that a snapshot no transition could have written is
    /// refused.
    pub fn check(&self, applied: Slot) -> Result<(), &'static str> {
        let ensure = |ok: bool, what| if ok { Ok(()) } else { Err(what) };
        let generations = &self.cluster.generations;
        let distinct: BTreeSet<_> = generations.iter().map(|known| known.id).collect();
        ensure(
            generations
                .first()
                .is_some_and(|known| known.begins <= applied)
                && distinct.len() == generations.len()
                && generations.is_sorted_by_key(|known| known.begins)
                && self.cluster.active().begins.0 <= applied.0.saturating_add(1),
            "generations that do not follow each other",
        )?;
        let destroyed = self.cluster.destroyed();
        ensure(
            generations
                .first()
                .is_some_and(|first| first.destroyed.is_empty())
                && destroyed.iter().all(|id| self.nodes.contains_key(id)),
            "a destroyed node that nobody knows",
        )?;
        // Every epoch counts it as gone. So it can hold nothing of a later
        // one, and nothing that it says may be missed.
        ensure(
            destroyed.iter().all(|id| !self.nodes[id].is_member()),
            "a destroyed node that takes part",
        )?;
        ensure(
            !self.cluster.admins_only || generations.len() > 1,
            "clients kept out without a recovery",
        )?;
        ensure(
            self.shards.len() as u64 == u64::from(self.cluster.shard_count),
            "shard count",
        )?;
        ensure(self.cluster.version > 0, "cluster version")?;
        let cluster = &self.cluster;
        ensure(
            (1..=MAX_SHARDS).contains(&cluster.shard_count)
                && (1..=MAX_PAYLOAD).contains(&cluster.max_payload),
            "a cluster beyond the limits",
        )?;
        ensure(
            cluster.settings.check(cluster.max_dedup_window_ms).is_ok(),
            "settings",
        )?;
        let known: BTreeSet<_> = self.nodes.values().map(|node| node.replica).collect();
        let are_nodes = |voters: &[ReplicaId]| {
            let is_ascending = voters.is_sorted_by(|a, b| a < b);
            !voters.is_empty() && is_ascending && voters.iter().all(|voter| known.contains(voter))
        };
        // A command that shuts a voter out leaves a majority of the others.
        let can_decide = |voters: &[ReplicaId]| {
            let voters = self.nodes.values().filter(|n| voters.contains(&n.replica));
            let mut states = voters.clone().map(|node| node.state);
            let members = voters.clone().filter(|node| node.is_member()).count();
            states.all(|state| state != NodeState::Removed) && 2 * members > voters.count()
        };
        let are_voters = |voters: &[ReplicaId]| are_nodes(voters) && can_decide(voters);
        ensure(are_voters(&self.cluster.voters), "voters")?;
        ensure(
            self.cluster.change.as_ref().is_none_or(|change| {
                are_voters(&change.voters)
                    && change.requested >= self.cluster.elected
                    && change.is_valid(&self.cluster.voters, applied)
            }),
            "change of the voters",
        )?;
        ensure(
            cluster.configured.max(cluster.elected) <= applied
                && self.nodes.values().all(|n| n.changed <= applied)
                && self.keys.values().all(|key| key.changed <= applied),
            "a change from a later slot",
        )?;
        ensure(
            cluster.rebalance.is_none_or(|last| {
                let is_possible = |left: Left| {
                    left.next.0 < cluster.shard_count
                        && left.passed.is_none_or(|passed| passed < left.next)
                        && (left.passed.is_none() || left.again_ms.is_none())
                };
                last.expected < last.started
                    && last.started <= applied
                    && last.left.is_none_or(is_possible)
            }) && self.trickled_ms <= self.clock.time_ms
                && self.in_place <= cluster.shard_count,
            "a rebalance that nobody can have begun",
        )?;
        let given_up = |node: &Node| node.given_up.map(|given_up| (node.up, given_up));
        let mut given_up = self.nodes.values().filter_map(given_up);
        ensure(
            given_up.all(|(up, given_up)| {
                given_up.first_ms <= given_up.last_ms
                    && counts_still(given_up.last_ms, self.clock.time_ms)
                    && !(up && given_up.was_ending)
            }),
            "a reseat that is yet to come, or too long ago, or of a node that did not end",
        )?;
        self.check_keys()?;
        ensure(
            self.nodes.values().all(|n| n.boot_slot() <= Some(applied)),
            "boot from a later slot",
        )?;
        ensure(
            self.nodes
                .values()
                .all(|n| n.record.is_valid(n.boot_slot(), applied)),
            "a proposal that cannot have applied",
        )?;
        ensure(
            self.nodes
                .values()
                .all(|node| node.boot.is_some() || node.has_said_nothing()),
            "a word of a node that never ran, or about it",
        )?;
        ensure(
            self.nodes.iter().all(|(id, node)| {
                let mut banned = node.banned.iter();
                banned.all(|b| {
                    let is_known = b.node == *id && Some(b.boot_slot) <= node.boot_slot();
                    is_known && self.is_of_history(*b)
                })
            }),
            "a ban of a boot that never was",
        )?;
        let is_over = |node: &Node| node.boot_slot() < Some(self.cluster.active().begins);
        ensure(
            self.nodes
                .values()
                .all(|node| node.boot.is_none() || node.stopped || !is_over(node)),
            "a boot of an earlier generation that still runs",
        )?;
        ensure(
            self.nodes.iter().all(|(id, node)| {
                node.reports.iter().all(|(reporter, report)| {
                    let reporter = (reporter != id).then(|| self.nodes.get_key_value(reporter));
                    reporter.flatten().is_some_and(|(id, node)| {
                        let counts = self.is_voter(*id) && node.is_member();
                        node.state != NodeState::Removed
                            && node.boot_slot() >= Some(report.boot)
                            && (counts || !report.stands())
                    })
                })
            }),
            "a report that nobody can have made",
        )?;
        ensure(
            self.nodes.values().all(|node| node.up == self.is_up(node)),
            "a node is up or down for no reason",
        )?;
        ensure(
            self.cold_since_ms.is_none() || self.shards.iter().any(|shard| shard.open().is_none()),
            "a wait that no shard waits for",
        )?;
        ensure(
            self.nodes.values().all(|node| match node.to_compare {
                Some(slot) => node.boot_slot().is_some_and(|boot| boot <= slot) && slot <= applied,
                None => node.boot.is_none() || !is_over(node),
            }),
            "a comparison that nobody can have made, or that nobody waits for",
        )?;
        let mut removed = self
            .nodes
            .values()
            .filter(|n| n.state == NodeState::Removed);
        ensure(
            removed.all(Node::is_forgotten),
            "a removed node that can come back",
        )?;
        let keys = self.nodes.values().map(|node| node.key);
        ensure(
            keys.collect::<BTreeSet<_>>().len() == self.nodes.len()
                && known.len() == self.nodes.len(),
            "two nodes with one identity",
        )?;
        // One that a node had is given to nobody again.
        let mut given: BTreeSet<_> = known.clone();
        ensure(
            self.nodes.values().all(|node| {
                node.rebind
                    .is_none_or(|last| last.previous < node.replica && given.insert(last.previous))
            }),
            "a member ID that another node had",
        )?;
        ensure(
            self.nodes.values().all(Node::is_described),
            "a node beyond the limits",
        )?;
        ensure(
            self.nodes.keys().all(|id| *id < self.next_node)
                && known.last() < Some(&self.next_replica),
            "a node beyond the allocated ones",
        )?;
        ensure(
            self.tokens
                .values()
                .all(|t| t.is_possible(self.clock.time_ms, self.last_expiry_ms())),
            "a token beyond its terms",
        )?;
        for (index, shard) in self.shards.iter().enumerate() {
            let latest = shard.last_decision.max(shard.hold.map(|hold| hold.since));
            ensure(
                latest <= Some(applied),
                "decision or hold from a later slot",
            )?;
            let mut unresolved = false;
            for (i, epoch) in shard.epochs.iter().enumerate() {
                let last = i + 1 == shard.epochs.len();
                ensure(epoch.key.shard.0 as usize == index, "epoch in wrong shard")?;
                let generation = epoch.key.generation;
                ensure(
                    self.cluster.generation_at(epoch.created) == Some(generation)
                        && epoch.incarnations().all(|named| {
                            named.generation == generation && self.is_of_history(named)
                        }),
                    "epoch of another generation",
                )?;
                let place = |epoch: &EpochState| {
                    let generation = self.cluster.place(epoch.key.generation);
                    (generation, epoch.key.epoch)
                };
                ensure(
                    i == 0 || place(&shard.epochs[i - 1]) < place(epoch),
                    "epochs out of order",
                )?;
                ensure(
                    generation != self.generation() || shard.high_water >= Some(epoch.key.epoch),
                    "epoch above the high-water mark",
                )?;
                ensure(
                    !epoch.members.is_empty()
                        && epoch
                            .members
                            .windows(2)
                            .all(|pair| pair[0].replica.node < pair[1].replica.node),
                    "epoch members",
                )?;
                ensure(
                    epoch.phase != Phase::Open || last && generation == self.generation(),
                    "open epoch in history",
                )?;
                ensure(
                    (epoch.phase == Phase::Open) == epoch.superseded.is_none(),
                    "supersession and phase disagree",
                )?;
                ensure(
                    (epoch.phase >= Phase::Decided) == epoch.decision.is_some(),
                    "decision and phase disagree",
                )?;
                ensure(
                    (epoch.phase == Phase::Recovered) == epoch.recovered.is_some(),
                    "recovery and phase disagree",
                )?;
                ensure(
                    epoch.slots().all(|slot| slot <= applied),
                    "epoch from a later slot",
                )?;
                ensure(
                    epoch.phase > Phase::Closing
                        || epoch.members.iter().all(|member| member.fence.is_none()),
                    "a fence and no fenced epoch",
                )?;
                ensure(
                    epoch
                        .members
                        .iter()
                        .all(|member| self.has_sound_report(member)),
                    "a tail report of no boot of its member",
                )?;
                // An end is fixed at the clean tail of a member itself without
                // a loss, and would leave out what the member has beyond it.
                ensure(
                    epoch
                        .members
                        .iter()
                        .all(|m| m.own_clean_tail().is_none_or(|tail| m.durable <= tail)),
                    "a clean tail below what its member has synced",
                )?;
                ensure(
                    epoch.phase != Phase::Open
                        || !epoch.incarnations().any(|named| self.is_banned(named)),
                    "an open epoch of a banned boot",
                )?;
                let nodes = epoch
                    .incarnations()
                    .map(|named| self.nodes.get(&named.node));
                let nodes = nodes.collect::<Option<Vec<_>>>();
                let nodes = nodes.ok_or("an epoch of a node that nobody knows")?;
                ensure(
                    nodes.iter().all(|node| match epoch.phase {
                        Phase::Open => {
                            matches!(node.state, NodeState::Active | NodeState::Draining)
                        }
                        Phase::Recovered => true,
                        _ => node.state != NodeState::Removed,
                    }),
                    "an epoch that waits for a node that is shut out",
                )?;
                ensure(
                    epoch.abandoned.as_ref().is_none_or(|abandoned| {
                        epoch.is_abandoned_as(abandoned)
                            && epoch.incarnations().all(|named| self.is_banned(named))
                    }),
                    "an abandoned epoch that is not given up",
                )?;
                let stopped_by = match &epoch.stop {
                    Some(StopEvidence::Recovery { generation, .. }) => Some(*generation),
                    _ => None,
                };
                let place = |generation| self.cluster.place(generation);
                ensure(
                    stopped_by.is_none_or(|by| place(by) > place(generation)),
                    "a sequencer that a recovery cannot have stopped",
                )?;
                ensure(
                    generation == self.generation() || epoch.stop.is_some(),
                    "a sequencer of an earlier generation that may still run",
                )?;
                ensure(
                    epoch.stop.is_some() || epoch.final_commit.is_none(),
                    "final commit without a stop",
                )?;
                ensure(
                    epoch.phase >= Phase::Decided || epoch.receipts.is_empty(),
                    "receipts before a decision",
                )?;
                ensure(epoch.has_sound_receipts(), "receipts out of order")?;
                // Nothing is retained of an epoch without an end.
                ensure(epoch.has_sound_locations(), "locations out of order")?;
                ensure(epoch.has_sound_lacks(), "lacking stretches out of order")?;
                let mut lacking = epoch.lacking.iter();
                ensure(
                    lacking.all(|said| {
                        let node = self.nodes.get(&said.node);
                        node.is_some_and(|node| node.state != NodeState::Removed)
                    }),
                    "a word of a node that is gone for good",
                )?;
                if let Some(decision) = &epoch.decision {
                    ensure(
                        epoch.committed <= decision.end
                            && epoch.members.iter().all(|m| m.durable <= decision.end),
                        "progress beyond the end",
                    )?;
                    ensure(
                        decision
                            .losses
                            .windows(2)
                            .all(|pair| pair[0].last().is_some_and(|last| last < pair[1].first()))
                            && decision.losses.iter().all(|loss| match loss.last() {
                                Some(last) => last <= decision.end,
                                None => Some(loss.first()) == decision.end.next(),
                            }),
                        "losses out of order",
                    )?;
                    ensure(
                        decision.losses.is_empty()
                            || epoch.phase != Phase::Recovered
                            || epoch.stop.is_some(),
                        "loss released before the sequencer stopped",
                    )?;
                    ensure(
                        shard.last_decision >= Some(decision.decided_at),
                        "decision above the latest",
                    )?;
                }
                unresolved |= epoch.is_unresolved();
            }
            ensure(
                shard.chain.is_some() == unresolved,
                "unresolved chain disagrees",
            )?;
            ensure(
                unresolved || shard.pending_loss_window_ms.is_none(),
                "loss waits for nothing",
            )?;
            shard.check_retention(&self.cluster, self.clock.time_ms)?;
        }
        Ok(())
    }
}

impl Shard {
    /// The current assignment.
    pub fn open(&self) -> Option<&EpochState> {
        self.epochs
            .last()
            .map(Arc::as_ref)
            .filter(|epoch| epoch.phase == Phase::Open)
    }

    pub fn position(&self, key: EpochKey) -> Option<usize> {
        self.epochs.iter().rposition(|epoch| epoch.key == key)
    }

    pub fn has_unresolved(&self) -> bool {
        self.epochs.iter().any(|epoch| epoch.is_unresolved())
    }

    /// Expires what registry time bounds: reseat exclusions and pacing, and
    /// the message ID hold. Returns whether the hold changed.
    pub fn elapse(&mut self, now_ms: u64, cooldown_ms: u64) -> bool {
        // Elapsed time cannot overflow, and a deadline near the end of the
        // clock could.
        let elapsed = |since_ms: u64| now_ms.saturating_sub(since_ms);
        let cooling = |at: &u64| elapsed(*at) < cooldown_ms;
        self.exclusions.retain(|_, at| cooling(at));
        self.reseats.retain(cooling);
        let Some(hold) = &mut self.hold else {
            return false;
        };
        // The first tick after the transition can carry time from before
        // it, so the window counts from that tick and not from the hold.
        let stamped = hold.base_ms.is_none();
        let base_ms = *hold.base_ms.get_or_insert(now_ms);
        // A sequencer that is there from before the end of the hold allows for
        // a slower clock, and so must this: one that begins later sees no hold.
        let over = elapsed(base_ms) >= window_over_ms(hold.window_ms);
        if over {
            self.hold = None;
        }
        stamped || over
    }

    /// Notes that message IDs accepted within `window_ms` may be lost. The
    /// wait starts when no epoch is left unresolved.
    pub fn owe_id_hold(&mut self, window_ms: u64) {
        let owed = self.pending_loss_window_ms.unwrap_or(0);
        self.pending_loss_window_ms = Some(owed.max(window_ms));
    }

    /// Releases what waits for the last unresolved epoch, once there is
    /// none: the write budget resets and an owed hold starts at `slot`.
    pub fn settle(&mut self, slot: Slot) {
        if self.has_unresolved() {
            return;
        }
        self.chain = None;
        if let Some(owed) = self.pending_loss_window_ms.take() {
            // A hold still running covers earlier losses, so the new one is
            // at least as long.
            let running = self.hold.map_or(0, |hold| hold.window_ms);
            self.hold = Some(Hold {
                since: slot,
                base_ms: None,
                window_ms: owed.max(running),
            });
        }
    }

    /// The slot a store of the current epoch must require, or `None` while
    /// stores are closed.
    pub fn store_gate(&self) -> Option<Slot> {
        let open = self.open()?;
        let undecided = self
            .epochs
            .iter()
            .any(|epoch| matches!(epoch.phase, Phase::Closing | Phase::Fenced));
        (!undecided).then(|| {
            self.last_decision
                .map_or(open.created, |d| d.max(open.created))
        })
    }

    /// Bytes used by the superseded successors in the unresolved chain, or
    /// `None` if one of them never reported.
    pub fn chain_bytes(&self, chain: &Chain) -> Option<u64> {
        let first = self.position(chain.first)?;
        self.epochs[first + 1..]
            .iter()
            .filter(|epoch| epoch.phase != Phase::Open)
            .try_fold(0_u64, |sum, epoch| {
                Some(sum.saturating_add(epoch.used_bytes()?))
            })
    }
}
