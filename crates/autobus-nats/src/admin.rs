//! Admin API JSON wire types, token hashing, role/hex helpers, and sans-IO
//! response builders shared between the NATS edge server, client, and CLI.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;

use autobus_core::id::{
    ClientKey, Epoch, EpochKey, GenerationId, Incarnation, JoinToken, NodeId, Offset, Paths,
    Permissions, Roles, ShardId, Slot, TokenId,
};
use autobus_core::ingress::{Holding, QueueEntry, QueueInfo, QueuePage, ReadError};
use autobus_core::position::{Cursor, LogPoint};
use autobus_core::queue::QueueName;
use autobus_core::range::{LossRange, OffsetRange, intersect, retained, union, without};
use autobus_core::registry::{
    Abandoned, Concern, Decision, EpochView, ExpectedState, FenceReceipt, ForcedLoss, IdHold,
    KeyAuthor, KeyView, Lacking, Location, MAX_KEY_NAME, NodeChange, NodeState, NodeView, Phase,
    Rebalance, RegistryView, Rejected, RepairReceipt, ReviewedEnd, Settings, SettingsChange,
    ShardView, StopEvidence, TailReport, TokenView, Trimmed, VoterChange, WriteCap, keeps_seat,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::nkey::{decode_user_public_key, encode_user_public_key};

/// Maximum wire bytes added by `,"next_cursor":"18446744073709551615"` to a
/// paginated numeric `.LIST` JSON reply.
const NEXT_CURSOR_JSON_RESERVE: usize = 37;

/// Exact wire bytes added by `,"next_cursor":"<32 lowercase hex>"` to a
/// paginated `$AB.API.TOKEN.LIST` JSON reply.
const TOKEN_CURSOR_JSON_RESERVE: usize = 17 + 32;

/// Exact wire bytes added by `,"next_cursor":"<56-char U... NKey>"` to a
/// paginated `$AB.API.KEY.LIST` JSON reply.
const KEY_CURSOR_JSON_RESERVE: usize = 17 + 56;

/// Maximum wire bytes added by `,"next_after_shard":4294967295` to a paginated
/// `$AB.API.SHARD.FORCE_END` dry-run plan JSON reply.
const PLAN_CURSOR_JSON_RESERVE: usize = 32;

/// Computes the canonical SHA-256 digest stored in `Command::TokenCreate`:
/// `SHA-256("autobus-token-v1\0" || cluster_id || token_id || secret)`.
pub fn token_hash(token: &JoinToken) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"autobus-token-v1\0");
    hasher.update(token.cluster.0);
    hasher.update(token.token.0);
    hasher.update(token.secret);
    hasher.finalize().into()
}

/// Failure produced when validating an admin request or building a reply from a
/// [`RegistryView`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdminBuildError {
    /// Request parameters or cursor syntax were invalid (`400`).
    InvalidRequest(String),
    /// Named resource does not exist in the applied view (`404`).
    NotFound(String),
    /// Even a single reply item exceeds the connection `max_payload` (`413`).
    TooLarge {
        /// Serialized byte length required for the reply.
        required_bytes: u64,
    },
}

impl fmt::Display for AdminBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(msg) | Self::NotFound(msg) => f.write_str(msg),
            Self::TooLarge { required_bytes } => {
                write!(
                    f,
                    "response requires {required_bytes} bytes and exceeds max_payload"
                )
            }
        }
    }
}

impl std::error::Error for AdminBuildError {}

/// JSON request payload for `$AB.API.TOKEN.CREATE`.
///
/// The client generates the secret locally and sends only its SHA-256 hash; the
/// plaintext secret never crosses the wire or enters the registry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenCreateRequest {
    /// Public token identifier (32 lowercase hex characters).
    pub token_id: String,
    /// SHA-256 digest of the token secret (64 lowercase hex characters).
    pub secret_sha256: String,
    /// Registry time in milliseconds at which the token stops admitting (`> 0`).
    pub expires_ms: u64,
    /// Number of nodes this token may admit (`>= 1`).
    pub uses: u32,
    /// Node roles permitted by this token (`"storage"`, `"sequencer"`).
    pub roles: Vec<String>,
}

/// JSON reply payload for `$AB.API.TOKEN.CREATE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenCreateResponse {
    /// Public token identifier.
    pub token_id: String,
    /// Registry time in milliseconds at which the token stops admitting.
    pub expires_ms: u64,
    /// Remaining admissions granted at creation.
    pub uses: u32,
    /// Node roles permitted by this token.
    pub roles: Vec<String>,
}

/// Validated fields extracted from [`TokenCreateRequest`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedTokenCreate {
    /// Public token identifier.
    pub token: TokenId,
    /// Canonical SHA-256 digest of the token secret.
    pub secret_sha256: [u8; 32],
    /// Registry time in milliseconds at which the token stops admitting.
    pub expires_ms: u64,
    /// Number of admissions allowed.
    pub uses: u32,
    /// Allowed node roles.
    pub roles: Roles,
}

impl TokenCreateRequest {
    /// Builds a [`TokenCreateRequest`] from a locally generated [`JoinToken`]
    /// without exposing the plaintext secret.
    pub fn from_join_token(token: &JoinToken, expires_ms: u64, uses: u32, roles: Roles) -> Self {
        let digest = token_hash(token);
        Self {
            token_id: token.token.to_string(),
            secret_sha256: encode_lower_hex(&digest),
            expires_ms,
            uses,
            roles: roles_to_strings(roles),
        }
    }

    /// Parses and validates the JSON request fields before proposing
    /// `Command::TokenCreate`.
    pub fn parse_and_validate(&self) -> Result<ParsedTokenCreate, String> {
        let token_bytes = parse_lower_hex::<16>(&self.token_id)
            .ok_or_else(|| "token_id must be 32 lowercase hex digits".to_owned())?;
        let secret_sha256 = parse_lower_hex::<32>(&self.secret_sha256)
            .ok_or_else(|| "secret_sha256 must be 64 lowercase hex digits".to_owned())?;
        if self.expires_ms == 0 {
            return Err("expires_ms must be greater than zero".into());
        }
        if self.uses == 0 {
            return Err("uses must be at least 1".into());
        }
        let roles = parse_roles(&self.roles)?;
        Ok(ParsedTokenCreate {
            token: TokenId(token_bytes),
            secret_sha256,
            expires_ms: self.expires_ms,
            uses: self.uses,
            roles,
        })
    }
}

/// Mutable cluster settings reported by `$AB.API.INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClusterSettingsInfo {
    /// Replicas per new epoch (`1` or `3`).
    pub replication: u8,
    /// Retention age in registry milliseconds.
    pub retention_ms: u64,
    /// Deduplication window for new epochs in milliseconds.
    pub dedup_window_ms: u64,
    /// Heartbeat, reverse probe and ingress barrier interval in milliseconds.
    pub liveness_interval_ms: u64,
    /// Base tick interval in milliseconds.
    pub tick_interval_ms: u64,
    /// Silence threshold after which a node is suspected.
    pub node_timeout_ms: u64,
    /// Replica store silence threshold before requesting a reseat.
    pub store_timeout_ms: u64,
    /// Cooldown window for repeated reseats.
    pub reseat_cooldown_ms: u64,
    /// Polling interval for nodes following decided registry slots.
    pub follow_interval_ms: u64,
    /// Maximum registry time delta carried by one tick.
    pub max_tick_delta_ms: u64,
    /// Cold-start placement holddown delay.
    pub placement_holddown_ms: u64,
    /// Background rebalance pace in shards per minute (`0` disables it).
    pub trickle_rebalance_rate: u32,
    /// Registry time before the next ranked recovery candidate takes over.
    pub recovery_takeover_timeout_ms: u64,
    /// Fresh TLS dial interval in milliseconds.
    pub fresh_dial_interval_ms: u64,
    /// Lag reply budget before requesting a reseat.
    pub lag_reply_budget_ms: u64,
    /// Wait after the first fence receipt for remaining clean answers.
    pub seal_clean_wait_ms: u64,
    /// Maximum planned handoffs active concurrently.
    pub max_planned_moves: u32,
    /// Maximum stalled handoffs tracked concurrently.
    pub max_stalled_moves: u32,
    /// Cumulative encoded byte cap per shard while a predecessor is unrecovered.
    pub unrecovered_write_cap_bytes: u64,
    /// Registry time cap per shard while a predecessor is unrecovered.
    pub unrecovered_write_cap_age_ms: u64,
}

impl From<&Settings> for ClusterSettingsInfo {
    fn from(s: &Settings) -> Self {
        Self {
            replication: s.replication,
            retention_ms: s.retention_ms,
            dedup_window_ms: s.dedup_window_ms,
            liveness_interval_ms: s.liveness_interval_ms,
            tick_interval_ms: s.tick_interval_ms,
            node_timeout_ms: s.node_timeout_ms,
            store_timeout_ms: s.store_timeout_ms,
            reseat_cooldown_ms: s.reseat_cooldown_ms,
            follow_interval_ms: s.follow_interval_ms,
            max_tick_delta_ms: s.max_tick_delta_ms,
            placement_holddown_ms: s.placement_holddown_ms,
            trickle_rebalance_rate: s.trickle_rebalance_rate,
            recovery_takeover_timeout_ms: s.recovery_takeover_timeout_ms,
            fresh_dial_interval_ms: s.fresh_dial_interval_ms,
            lag_reply_budget_ms: s.lag_reply_budget_ms,
            seal_clean_wait_ms: s.seal_clean_wait_ms,
            max_planned_moves: s.max_planned_moves,
            max_stalled_moves: s.max_stalled_moves,
            unrecovered_write_cap_bytes: s.unrecovered_write_cap_bytes,
            unrecovered_write_cap_age_ms: s.unrecovered_write_cap_age_ms,
        }
    }
}

impl From<&ClusterSettingsInfo> for Settings {
    fn from(s: &ClusterSettingsInfo) -> Self {
        Self {
            replication: s.replication,
            retention_ms: s.retention_ms,
            dedup_window_ms: s.dedup_window_ms,
            liveness_interval_ms: s.liveness_interval_ms,
            tick_interval_ms: s.tick_interval_ms,
            node_timeout_ms: s.node_timeout_ms,
            store_timeout_ms: s.store_timeout_ms,
            reseat_cooldown_ms: s.reseat_cooldown_ms,
            follow_interval_ms: s.follow_interval_ms,
            max_tick_delta_ms: s.max_tick_delta_ms,
            placement_holddown_ms: s.placement_holddown_ms,
            trickle_rebalance_rate: s.trickle_rebalance_rate,
            recovery_takeover_timeout_ms: s.recovery_takeover_timeout_ms,
            fresh_dial_interval_ms: s.fresh_dial_interval_ms,
            lag_reply_budget_ms: s.lag_reply_budget_ms,
            seal_clean_wait_ms: s.seal_clean_wait_ms,
            max_planned_moves: s.max_planned_moves,
            max_stalled_moves: s.max_stalled_moves,
            unrecovered_write_cap_bytes: s.unrecovered_write_cap_bytes,
            unrecovered_write_cap_age_ms: s.unrecovered_write_cap_age_ms,
        }
    }
}

/// Explains why the registry rejected `change` against `current` settings,
/// naming the setting that is out of its range and the range it must lie in.
///
/// Returns `None` when `current.with(change)` passes [`Settings::check`],
/// such as when a newer cluster enforces different bounds.
pub fn explain_invalid_settings(
    current: &Settings,
    max_dedup_window_ms: u64,
    change: &SettingsChange,
) -> Option<String> {
    current
        .with(change)
        .check(max_dedup_window_ms)
        .err()
        .map(|bad| bad.to_string())
}

/// Maximum number of consensus voters (matches `autobus-registry`'s `MAX_VOTERS`).
const MAX_VOTERS: usize = 1_024;

/// Explains why the registry rejected `Command::Promote` with `Rejected::Invalid`
/// against `view`, returning `None` when `view` does not explain the refusal.
pub fn explain_invalid_promote(view: &RegistryView, nodes: &[NodeId]) -> Option<String> {
    let voters = &view.cluster.voters;
    let need = if voters.len() == 1 { 2 } else { 1 };
    if nodes.len() != need {
        let named = nodes.len();
        let verb = if named == 1 { "was" } else { "were" };
        return Some(if voters.len() == 1 {
            format!(
                "this cluster has 1 voter: promote exactly two nodes at once ({named} {verb} named)"
            )
        } else {
            format!(
                "this cluster has {} voters: promote exactly one node at a time ({named} {verb} named)",
                voters.len()
            )
        });
    }
    if voters.len().saturating_add(nodes.len()) > MAX_VOTERS {
        return Some(format!(
            "this cluster already has {} voters (the maximum is {MAX_VOTERS})",
            voters.len()
        ));
    }
    if !nodes.is_sorted_by(|a, b| a < b) {
        return None;
    }
    for id in nodes {
        let node = view.nodes.get(id)?;
        if voters.contains(&node.replica) {
            return Some(format!("node {} already votes", id.0));
        }
    }
    None
}

/// Explains why the registry rejected `Command::Demote` with `Rejected::Invalid`
/// against `view`, returning `None` when `view` does not explain the refusal.
pub fn explain_invalid_demote(view: &RegistryView, id: NodeId) -> Option<String> {
    let voters = &view.cluster.voters;
    let node = view.nodes.get(&id)?;
    if !voters.contains(&node.replica) {
        return Some(format!("node {} does not vote", id.0));
    }
    if voters.len() == 1 {
        return Some(format!(
            "node {} is the only voter and cannot be demoted",
            id.0
        ));
    }
    None
}

/// One safety concern returned when a registry command is rejected as `Unsafe`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ConcernInfo {
    /// Machine-readable concern kind (`"too_few_stores"`, `"no_sequencer"`,
    /// `"fewer_zones"`, `"no_majority"`, `"replication"`, `"shorter_retention"`,
    /// `"unfinished"`, `"hides_last_copy"`, `"takes_last_copy"`, `"has_copies"`).
    pub kind: String,
    /// Whether retrying the command with `force: true` passes over this
    /// concern.
    pub forceable: bool,
    /// Operator-readable sentence explaining the concern with its numbers.
    pub description: String,
    /// Remaining eligible nodes, zones, up voters, or fewest copies left on up
    /// nodes (`"too_few_stores"`, `"fewer_zones"`, `"no_majority"`,
    /// `"has_copies"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<u32>,
    /// Required nodes, zones, or majority voters (`"too_few_stores"`,
    /// `"fewer_zones"`, `"no_majority"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub need: Option<u32>,
    /// Current replication factor (`"replication"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<u8>,
    /// Current retention window in milliseconds (`"shorter_retention"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_ms: Option<u64>,
    /// Affected shard count (`"unfinished"`, `"hides_last_copy"`,
    /// `"takes_last_copy"`, `"has_copies"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<u32>,
    /// Estimated milliseconds until the last retained copy is trimmed
    /// (`"has_copies"`), omitted when unknown because a shard has no open
    /// epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub for_ms: Option<u64>,
    /// Up member nodes on record in an epoch with the target that have not yet
    /// compared what they hold since starting (`"takes_last_copy"`,
    /// `"hides_last_copy"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uncompared_nodes: Vec<u64>,
    /// Up member nodes on record in an epoch with the target that currently
    /// lack something of that epoch (`"takes_last_copy"`,
    /// `"hides_last_copy"`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lacking_nodes: Vec<u64>,
}

impl From<Concern> for ConcernInfo {
    fn from(concern: Concern) -> Self {
        let forceable = concern.yields_to_force();
        match concern {
            Concern::TooFewStores { left, need } => Self {
                kind: "too_few_stores".to_owned(),
                forceable,
                description: format!(
                    "only {left} eligible storage {} would remain, fewer than the {need} needed per epoch, so a shard whose epoch ends could take no more; retry with force to override",
                    if left == 1 { "node" } else { "nodes" }
                ),
                left: Some(left),
                need: Some(need),
                current: None,
                current_ms: None,
                shards: None,
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::NoSequencer => Self {
                kind: "no_sequencer".to_owned(),
                forceable,
                description: "no active, up node with the sequencer role would remain to sequence shards; retry with force to override".to_owned(),
                left: None,
                need: None,
                current: None,
                current_ms: None,
                shards: None,
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::FewerZones { left, need } => Self {
                kind: "fewer_zones".to_owned(),
                forceable,
                description: format!(
                    "only {left} placement {} with eligible storage nodes would remain, fewer than the {need} needed to keep replicas across zones; retry with force to override",
                    if left == 1 { "zone" } else { "zones" }
                ),
                left: Some(left),
                need: Some(need),
                current: None,
                current_ms: None,
                shards: None,
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::NoMajority { left, need } => Self {
                kind: "no_majority".to_owned(),
                forceable,
                description: format!(
                    "only {left} up {} would remain, below the majority of {need} needed to keep consensus deciding; cannot be overridden with force",
                    if left == 1 { "voter" } else { "voters" }
                ),
                left: Some(left),
                need: Some(need),
                current: None,
                current_ms: None,
                shards: None,
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::Replication { now } => Self {
                kind: "replication".to_owned(),
                forceable,
                description: format!(
                    "changing replication from {now} will move every shard to new epochs with the new replica count while existing records keep their current copies; retry with force to override"
                ),
                left: None,
                need: None,
                current: Some(now),
                current_ms: None,
                shards: None,
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::ShorterRetention { now_ms } => Self {
                kind: "shorter_retention".to_owned(),
                forceable,
                description: format!(
                    "shortening retention from {now_ms} ms will permanently trim records already older than the new window; retry with force to override"
                ),
                left: None,
                need: None,
                current: None,
                current_ms: Some(now_ms),
                shards: None,
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::Unfinished { shards } => Self {
                kind: "unfinished".to_owned(),
                forceable,
                description: format!(
                    "{shards} {} an unfinished recovery that would have to continue without this node and may find less; retry with force to override",
                    if shards == 1 { "shard has" } else { "shards have" }
                ),
                left: None,
                need: None,
                current: None,
                current_ms: None,
                shards: Some(shards),
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::HidesLastCopy { shards } => Self {
                kind: "hides_last_copy".to_owned(),
                forceable,
                description: format!(
                    "this node holds the only copy of retained records on {shards} {}, so nobody can read them while it is blocked; retry with force to override",
                    if shards == 1 { "shard" } else { "shards" }
                ),
                left: None,
                need: None,
                current: None,
                current_ms: None,
                shards: Some(shards),
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::TakesLastCopy { shards } => Self {
                kind: "takes_last_copy".to_owned(),
                forceable,
                description: format!(
                    "this node holds the only copy of retained records on {shards} {} that nobody declared lost, so removing it would lose them permanently and leave readers waiting; cannot be overridden with force",
                    if shards == 1 { "shard" } else { "shards" }
                ),
                left: None,
                need: None,
                current: None,
                current_ms: None,
                shards: Some(shards),
                for_ms: None,
                uncompared_nodes: Vec::new(),
                lacking_nodes: Vec::new(),
            },
            Concern::HasCopies {
                shards,
                left,
                for_ms,
            } => {
                let noun = if shards == 1 { "shard" } else { "shards" };
                let copies_clause = match left {
                    0 => {
                        "0 copies would stay on up nodes, so at least one record would have no copy left"
                            .to_owned()
                    }
                    1 => {
                        "only 1 copy would stay of at least one record on up nodes, so one more failure loses it"
                            .to_owned()
                    }
                    n => format!("at least {n} copies would stay on other up nodes"),
                };
                let description = match for_ms {
                    Some(ms) => format!(
                        "this node still holds retained copies on {shards} {noun} ({copies_clause}; the last of them is trimmed in about {ms} ms); retry with force to override"
                    ),
                    None => format!(
                        "this node still holds retained copies on {shards} {noun} ({copies_clause}; no time is known because at least one shard has no open epoch, so such records go only once the shard has one again); retry with force to override"
                    ),
                };
                Self {
                    kind: "has_copies".to_owned(),
                    forceable,
                    description,
                    left: Some(left),
                    need: None,
                    current: None,
                    current_ms: None,
                    shards: Some(shards),
                    for_ms,
                    uncompared_nodes: Vec::new(),
                    lacking_nodes: Vec::new(),
                }
            }
        }
    }
}

fn epoch_nodes(epoch: &EpochView) -> impl Iterator<Item = NodeId> + '_ {
    epoch
        .replicas
        .iter()
        .map(|r| r.node)
        .chain(epoch.locations.iter().map(|c| c.node))
        .chain(
            epoch
                .decision
                .iter()
                .flat_map(|d| d.sources.iter().map(|c| c.node)),
        )
}

/// Appends a note to `takes_last_copy` and `hides_last_copy` concerns on a
/// `node remove` or `node block` refusal when any up member node on record in
/// an epoch with `target` has not yet compared what it holds since starting, or
/// lacks records that `target` itself can still supply in a recovered epoch (or
/// in an open epoch, where draining `target` ends the epoch so repair can run).
pub fn enrich_node_unsafe_concerns(
    view: &RegistryView,
    target: NodeId,
    env: &mut crate::envelope::ErrorEnvelope,
) {
    let Some(concerns) = env.error.concerns.as_mut() else {
        return;
    };
    if !concerns
        .iter()
        .any(|c| c.kind == "takes_last_copy" || c.kind == "hides_last_copy")
    {
        return;
    }
    let gives = view.nodes.get(&target).is_some_and(|n| {
        n.up && n.compared && matches!(n.state, NodeState::Active | NodeState::Draining)
    });
    let mut uncompared = BTreeSet::new();
    let mut lacking = BTreeSet::new();
    let mut open_lacking = BTreeSet::new();
    for shard in &view.shards {
        for epoch in &shard.epochs {
            if !epoch_nodes(epoch).any(|n| n == target) {
                continue;
            }
            let target_has = (gives && matches!(epoch.phase, Phase::Recovered | Phase::Open))
                .then(|| without(&epoch.on_record(target), epoch.lacks(target)));
            for node in epoch_nodes(epoch) {
                if node == target {
                    continue;
                }
                let Some(nv) = view.nodes.get(&node) else {
                    continue;
                };
                if !nv.up || !nv.state.is_member() {
                    continue;
                }
                if !nv.compared {
                    uncompared.insert(node.0);
                }
                if let Some(has) = target_has.as_deref()
                    && epoch
                        .lacks(node)
                        .iter()
                        .any(|hole| has.iter().any(|h| intersect(*h, *hole).is_some()))
                {
                    if epoch.phase == Phase::Recovered {
                        lacking.insert(node.0);
                    } else {
                        open_lacking.insert(node.0);
                    }
                }
            }
        }
    }
    if uncompared.is_empty() && lacking.is_empty() && open_lacking.is_empty() {
        return;
    }
    let uncompared_nodes: Vec<u64> = uncompared.into_iter().collect();
    let lacking_nodes: Vec<u64> = lacking.into_iter().collect();
    let open_lacking_nodes: Vec<u64> = open_lacking.into_iter().collect();
    let note = if !uncompared_nodes.is_empty() {
        if let [only] = uncompared_nodes.as_slice() {
            format!(
                "node {only} has not compared what it holds since it started, which takes a few seconds; what it has counts after that, so try again then"
            )
        } else {
            let joined = uncompared_nodes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "nodes {joined} have not compared what they hold since they started, which takes a few seconds; what they have counts after that, so try again then"
            )
        }
    } else if !lacking_nodes.is_empty() {
        if let [only] = lacking_nodes.as_slice() {
            format!(
                "node {only} lacks some of it and is getting it again from others, which takes a moment; try again then"
            )
        } else {
            let joined = lacking_nodes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "nodes {joined} lack some of it and are getting it again from others, which takes a moment; try again then"
            )
        }
    } else if let [only] = open_lacking_nodes.as_slice() {
        format!(
            "node {only} lacks some of an open epoch; draining node {} ends the epoch so node {only} can get those records back",
            target.0
        )
    } else {
        let joined = open_lacking_nodes
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "nodes {joined} lack some of an open epoch; draining node {} ends the epoch so they can get those records back",
            target.0
        )
    };
    for concern in concerns.iter_mut() {
        if concern.kind == "takes_last_copy" || concern.kind == "hides_last_copy" {
            concern.uncompared_nodes = uncompared_nodes.clone();
            concern.lacking_nodes = lacking_nodes.clone();
            concern.description = format!("{}; {note}", concern.description);
        }
    }
    env.error.description = concerns
        .iter()
        .map(|c| c.description.as_str())
        .collect::<Vec<_>>()
        .join("; ");
}

/// Summary of planned and active shard handoffs reported by `$AB.API.INFO`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct MovesInfo {
    /// Shards whose open epoch has to move and are waiting to start.
    pub waiting: u32,
    /// Active handoffs consuming `max_planned_moves` slots
    /// (`unresolved - stalled`).
    pub running: u32,
    /// Handoffs in the stalled set (`blocked.min(max_stalled_moves)`).
    pub stalled: u32,
    /// Total shards with an unresolved superseded epoch (`running + stalled`).
    pub unresolved: u32,
    /// Unresolved shards without a transition for `STALLED_AFTER_MS`.
    pub blocked: u32,
    /// Free planned-move slots available to start now.
    pub may_start: u32,
    /// Whether new epochs can currently be placed (`RegistryView::has_place`).
    pub has_place: bool,
}

/// Pending consensus voter reconfiguration reported by `$AB.API.INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VoterChangeInfo {
    /// Registry slot that recorded the voter change.
    pub requested_slot: u64,
    /// Target voter consensus replica IDs once the change takes effect.
    pub voter_replicas: Vec<u32>,
    /// Slot at which the new voter set activates, once fixed by consensus.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_slot: Option<u64>,
    /// Whether an admin has called off this pending change.
    #[serde(default)]
    pub cancelled: bool,
}

impl From<&VoterChange> for VoterChangeInfo {
    fn from(change: &VoterChange) -> Self {
        Self {
            requested_slot: change.requested.0,
            voter_replicas: change.voters.iter().map(|r| r.0).collect(),
            effective_slot: change.effective.map(|s| s.0),
            cancelled: change.cancelled,
        }
    }
}

/// Progress of the latest operator-started shard rebalance reported by
/// `$AB.API.INFO`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RebalanceInfo {
    /// `true` while the rebalance is still stepping through shards.
    pub running: bool,
    /// Registry slot that started this rebalance (`Rebalance::started`).
    pub started_slot: u64,
    /// Next shard index to inspect (`Rebalance::next`), omitted once finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_shard: Option<u32>,
    /// Number of shards already checked (`0..=total_shards`).
    pub checked_shards: u32,
    /// Total shard count of the cluster (`ClusterView::shard_count`).
    pub total_shards: u32,
}

impl RebalanceInfo {
    fn from_rebalance(rebalance: Rebalance, shard_count: u32) -> Self {
        let next_shard = rebalance.next.map(|s| s.0);
        let checked_shards = next_shard.map_or(shard_count, |n| n.min(shard_count));
        Self {
            running: next_shard.is_some(),
            started_slot: rebalance.started.0,
            next_shard,
            checked_shards,
            total_shards: shard_count,
        }
    }
}

/// JSON reply payload for `$AB.API.INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClusterInfoResponse {
    /// Logical cluster identifier (32 lowercase hex characters).
    pub cluster_id: String,
    /// Active cluster schema version.
    pub cluster_version: u32,
    /// Active recovery generation (32 lowercase hex characters), if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_generation: Option<String>,
    /// All recovery generations in history order, active generation last.
    pub generations: Vec<String>,
    /// Last applied registry slot.
    pub applied_slot: u64,
    /// Applied registry time in milliseconds.
    pub registry_time_ms: u64,
    /// Sequence number of the last applied tick.
    pub tick_seq: u64,
    /// Fixed number of shards in the cluster.
    pub shard_count: u32,
    /// Fixed maximum client message size (headers plus payload).
    pub max_payload: u32,
    /// Fixed upper bound on configurable deduplication window in milliseconds.
    pub max_dedup_window_ms: u64,
    /// Slot that last changed mutable cluster settings
    /// (`ClusterView::configured`).
    pub configured_slot: u64,
    /// First slot decided by the current voter set (`ClusterView::elected`).
    pub elected_slot: u64,
    /// Consensus replica IDs currently voting.
    pub voter_replicas: Vec<u32>,
    /// Permanent node IDs corresponding to `voter_replicas`, where resolved in the view.
    pub voter_nodes: Vec<u64>,
    /// Pending voter reconfiguration, if one is in progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voter_change: Option<VoterChangeInfo>,
    /// Current mutable cluster settings.
    pub settings: ClusterSettingsInfo,
    /// Summary of planned, running, and stalled shard moves.
    pub moves: MovesInfo,
    /// Progress of the latest operator-started shard rebalance, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebalance: Option<RebalanceInfo>,
    /// Total registered nodes in the view.
    pub node_count: usize,
    /// Active join tokens still able to admit.
    pub active_tokens: usize,
    /// `true` after cluster recovery while only admin keys are admitted,
    /// until an admin runs `cluster admit-clients`.
    #[serde(default)]
    pub admins_only: bool,
}

/// Builds a [`ClusterInfoResponse`] directly from an applied [`RegistryView`].
pub fn build_cluster_info(view: &RegistryView) -> ClusterInfoResponse {
    let voter_nodes = view
        .cluster
        .voters
        .iter()
        .filter_map(|voter_replica| {
            view.nodes
                .iter()
                .find(|(_, node)| node.replica == *voter_replica)
                .map(|(node_id, _)| node_id.0)
        })
        .collect();
    let raw_moves = view.moves();
    let stalled = raw_moves.stalled(&view.cluster.settings);
    let moves = MovesInfo {
        waiting: raw_moves.waiting,
        running: raw_moves.unresolved.saturating_sub(stalled),
        stalled,
        unresolved: raw_moves.unresolved,
        blocked: raw_moves.blocked,
        may_start: raw_moves.may_start(&view.cluster.settings),
        has_place: view.has_place(),
    };
    let rebalance = view
        .cluster
        .rebalance
        .map(|r| RebalanceInfo::from_rebalance(r, view.cluster.shard_count));
    ClusterInfoResponse {
        cluster_id: view.cluster.cluster_id.to_string(),
        cluster_version: view.cluster.cluster_version,
        active_generation: view.active_generation().map(|g| g.to_string()),
        generations: view
            .cluster
            .generations
            .iter()
            .map(ToString::to_string)
            .collect(),
        applied_slot: view.applied.0,
        registry_time_ms: view.time_ms,
        tick_seq: view.tick_seq,
        shard_count: view.cluster.shard_count,
        max_payload: view.cluster.max_payload,
        max_dedup_window_ms: view.cluster.max_dedup_window_ms,
        configured_slot: view.cluster.configured.0,
        elected_slot: view.cluster.elected.0,
        voter_replicas: view.cluster.voters.iter().map(|r| r.0).collect(),
        voter_nodes,
        voter_change: view.cluster.change.as_ref().map(VoterChangeInfo::from),
        settings: ClusterSettingsInfo::from(&view.cluster.settings),
        moves,
        rebalance,
        node_count: view.nodes.len(),
        active_tokens: view.tokens.len(),
        admins_only: view.cluster.admins_only,
    }
}

/// JSON request payload for `$AB.API.CONFIG.SET`.
///
/// Only named settings are changed; omitted settings keep their current values.
/// Setting values and cross-field constraints are checked by the registry.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigSetRequest {
    /// Optional expected settings slot (`ClusterView::configured`); when
    /// omitted, the edge reads `view.cluster.configured` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// Whether to pass over forceable safety concerns.
    #[serde(default)]
    pub force: bool,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
    /// Replicas per new epoch (`1` or `3`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication: Option<u8>,
    /// Age, in registry time, after which a released record can be trimmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_ms: Option<u64>,
    /// Deduplication window of new epochs in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_window_ms: Option<u64>,
    /// Interval of node heartbeats, reverse probes and ingress barriers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_interval_ms: Option<u64>,
    /// Local time a proposer waits after a base tick applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tick_interval_ms: Option<u64>,
    /// Silence after which a node is suspected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_timeout_ms: Option<u64>,
    /// Silence from a replica after which its sequencer asks for a reseat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_timeout_ms: Option<u64>,
    /// Window in which repeated reseats of a shard move its sequencer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reseat_cooldown_ms: Option<u64>,
    /// Polling interval of nodes that follow decided slots. Takes effect with
    /// the next start of each node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follow_interval_ms: Option<u64>,
    /// Largest registry time advance one tick can carry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tick_delta_ms: Option<u64>,
    /// Delay before placing unassigned shards on a cold start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_holddown_ms: Option<u64>,
    /// Background rebalance pace, in shards per minute. Zero disables it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trickle_rebalance_rate: Option<u32>,
    /// Registry time without a transition before the next ranked candidate
    /// may take over a recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_takeover_timeout_ms: Option<u64>,
    /// Interval between fresh TLS dials of each node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fresh_dial_interval_ms: Option<u64>,
    /// Total time a sequencer accepts `behind` and `busy` replies before it
    /// asks for a reseat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lag_reply_budget_ms: Option<u64>,
    /// Wait after the first fence receipt for the remaining clean answers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal_clean_wait_ms: Option<u64>,
    /// Planned handoffs in progress at once. Zero pauses new ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_planned_moves: Option<u32>,
    /// Handoffs that may sit in the stalled set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_stalled_moves: Option<u32>,
    /// Encoded bytes a shard may accept while a predecessor is unrecovered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrecovered_write_cap_bytes: Option<u64>,
    /// Registry time a shard may accept writes while a predecessor is
    /// unrecovered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrecovered_write_cap_age_ms: Option<u64>,
}

impl ConfigSetRequest {
    /// Converts the requested setting updates into [`SettingsChange`].
    pub fn to_settings_change(&self) -> SettingsChange {
        SettingsChange {
            replication: self.replication,
            retention_ms: self.retention_ms,
            dedup_window_ms: self.dedup_window_ms,
            liveness_interval_ms: self.liveness_interval_ms,
            tick_interval_ms: self.tick_interval_ms,
            node_timeout_ms: self.node_timeout_ms,
            store_timeout_ms: self.store_timeout_ms,
            reseat_cooldown_ms: self.reseat_cooldown_ms,
            follow_interval_ms: self.follow_interval_ms,
            max_tick_delta_ms: self.max_tick_delta_ms,
            placement_holddown_ms: self.placement_holddown_ms,
            trickle_rebalance_rate: self.trickle_rebalance_rate,
            recovery_takeover_timeout_ms: self.recovery_takeover_timeout_ms,
            fresh_dial_interval_ms: self.fresh_dial_interval_ms,
            lag_reply_budget_ms: self.lag_reply_budget_ms,
            seal_clean_wait_ms: self.seal_clean_wait_ms,
            max_planned_moves: self.max_planned_moves,
            max_stalled_moves: self.max_stalled_moves,
            unrecovered_write_cap_bytes: self.unrecovered_write_cap_bytes,
            unrecovered_write_cap_age_ms: self.unrecovered_write_cap_age_ms,
        }
    }
}

/// JSON reply payload for `$AB.API.CONFIG.SET`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ConfigSetResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// The `expect` slot used for the command (`ClusterView::configured`).
    pub expect: u64,
    /// Resulting settings-change slot (`Applied::SetConfig::changed`), omitted
    /// on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
    /// `true` when `follow_interval_ms` was named in the change and therefore
    /// takes effect on the next start of each node.
    #[serde(default, skip_serializing_if = "is_false")]
    pub restart_required: bool,
    /// Operator-facing note when a setting requires restart (such as
    /// `follow_interval_ms`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}

/// JSON request payload for `$AB.API.NODE.UPDATE`.
///
/// Only named fields (`url`, `zone`, `weight`) are changed. For `zone`, a
/// string sets the zone, `null` removes the zone, and omitting `"zone"` leaves
/// it unchanged.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeUpdateRequest {
    /// Permanent node ID to update.
    pub node: u64,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// Whether to pass over forceable safety concerns.
    #[serde(default)]
    pub force: bool,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
    /// New advertised URL (dial-back verified under the node's key before
    /// proposing). Omit to leave unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// New placement zone: `Some(Some(z))` sets the zone, `Some(None)`
    /// (`"zone": null`) removes it, `None` (omitted) leaves it unchanged.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    pub zone: Option<Option<String>>,
    /// New placement weight (`0..=64`). Omit to leave unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u32>,
}

impl NodeUpdateRequest {
    /// Converts the requested metadata updates into a registry [`NodeChange`].
    pub fn to_node_change(&self) -> NodeChange {
        NodeChange {
            url: self.url.clone(),
            zone: self.zone.clone(),
            weight: self.weight,
            roles: None,
        }
    }
}

/// JSON reply payload for `$AB.API.NODE.UPDATE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeUpdateResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Resulting node-change slot (`Applied::UpdateNode::changed`), omitted on
    /// `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.ROLES`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeRolesRequest {
    /// Permanent node ID whose roles are changing.
    pub node: u64,
    /// Complete set of roles the node is to hold (`"storage"`, `"sequencer"`).
    pub roles: Vec<String>,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// Whether to pass over forceable safety concerns.
    #[serde(default)]
    pub force: bool,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`NodeRolesRequest`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedNodeRoles {
    /// Target permanent node ID.
    pub node: NodeId,
    /// Canonical non-empty role set.
    pub roles: Roles,
    /// Optional caller-supplied expected node-change slot.
    pub expect: Option<Slot>,
    /// Whether to pass over forceable safety concerns.
    pub force: bool,
    /// Whether to rehearse without proposing.
    pub dry_run: bool,
}

impl NodeRolesRequest {
    /// Parses and validates role strings into [`ParsedNodeRoles`].
    pub fn parse_and_validate(&self) -> Result<ParsedNodeRoles, String> {
        let roles = parse_roles(&self.roles)?;
        Ok(ParsedNodeRoles {
            node: NodeId(self.node),
            roles,
            expect: self.expect.map(Slot),
            force: self.force,
            dry_run: self.dry_run,
        })
    }
}

/// JSON reply payload for `$AB.API.NODE.ROLES`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeRolesResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Canonical roles applied to the node.
    pub roles: Vec<String>,
    /// Resulting node-change slot (`Applied::UpdateNode::changed`), omitted on
    /// `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.KEY.ADD`.
///
/// Sets the complete set of permissions for `key` (not only new ones).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyAddRequest {
    /// NATS user public NKey (`U...`).
    pub key: String,
    /// Complete list of permissions the key is to have (`"publish"`, `"read"`,
    /// `"admin"`). Must be non-empty; use `$AB.API.KEY.REVOKE` to revoke.
    pub permissions: Vec<String>,
    /// Optional human label (`1..=64` UTF-8 bytes); omitting preserves any
    /// existing label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional expected last key-change slot (`KeyView::changed`, or `0` for
    /// a new key); when omitted, the edge reads `view.keys[key].changed`
    /// (including revoked keys on record) from `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`KeyAddRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedKeyAdd {
    /// Decoded client key.
    pub key: ClientKey,
    /// Canonical encoded public key (`U...`).
    pub encoded_key: String,
    /// Complete permission set to assign.
    pub permissions: Permissions,
    /// Optional validated label.
    pub name: Option<String>,
    /// Optional caller-supplied expected change slot.
    pub expect: Option<Slot>,
    /// Whether to rehearse without proposing.
    pub dry_run: bool,
}

impl KeyAddRequest {
    /// Parses and validates key, permissions, and optional label.
    pub fn parse_and_validate(&self) -> Result<ParsedKeyAdd, String> {
        let key = decode_user_public_key(&self.key).map_err(|e| e.to_string())?;
        let permissions = parse_permissions(&self.permissions)?;
        if let Some(ref name) = self.name
            && (name.is_empty() || name.len() > MAX_KEY_NAME)
        {
            return Err(format!(
                "key name must be between 1 and {MAX_KEY_NAME} bytes"
            ));
        }
        Ok(ParsedKeyAdd {
            key,
            encoded_key: encode_user_public_key(key),
            permissions,
            name: self.name.clone(),
            expect: self.expect.map(Slot),
            dry_run: self.dry_run,
        })
    }
}

/// JSON reply payload for `$AB.API.KEY.ADD`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyAddResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Canonical NATS user public NKey (`U...`).
    pub key: String,
    /// Complete permissions granted to the key.
    pub permissions: Vec<String>,
    /// Optional label passed in the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The `expect` slot used for the command (`KeyView::changed`).
    pub expect: u64,
    /// Resulting key-change slot (`Applied::SetKey::changed`), omitted on
    /// `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.KEY.REVOKE`.
///
/// Removes all permissions from `key` (`Permissions::NONE`). Never accepts
/// `force`: revoking the last active admin key is always refused.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyRevokeRequest {
    /// NATS user public NKey (`U...`) to revoke.
    pub key: String,
    /// Optional expected last key-change slot (`KeyView::changed`, or `0` if
    /// never recorded); when omitted, the edge reads `view.keys[key].changed`
    /// from `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`KeyRevokeRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedKeyRevoke {
    /// Decoded client key.
    pub key: ClientKey,
    /// Canonical encoded public key (`U...`).
    pub encoded_key: String,
    /// Optional caller-supplied expected change slot.
    pub expect: Option<Slot>,
    /// Whether to rehearse without proposing.
    pub dry_run: bool,
}

impl KeyRevokeRequest {
    /// Parses and validates the target NKey.
    pub fn parse_and_validate(&self) -> Result<ParsedKeyRevoke, String> {
        let key = decode_user_public_key(&self.key).map_err(|e| e.to_string())?;
        Ok(ParsedKeyRevoke {
            key,
            encoded_key: encode_user_public_key(key),
            expect: self.expect.map(Slot),
            dry_run: self.dry_run,
        })
    }
}

/// JSON reply payload for `$AB.API.KEY.REVOKE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyRevokeResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Canonical NATS user public NKey (`U...`).
    pub key: String,
    /// The `expect` slot used for the command (`KeyView::changed`).
    pub expect: u64,
    /// Resulting key-change slot (`Applied::SetKey::changed`), omitted on
    /// `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.TOKEN.REVOKE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRevokeRequest {
    /// Public join token identifier (32 lowercase hex characters).
    pub token_id: String,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`TokenRevokeRequest`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedTokenRevoke {
    /// Parsed token identifier.
    pub token: TokenId,
    /// Whether to rehearse without proposing.
    pub dry_run: bool,
}

impl TokenRevokeRequest {
    /// Parses and validates `token_id`.
    pub fn parse_and_validate(&self) -> Result<ParsedTokenRevoke, String> {
        let bytes = parse_lower_hex::<16>(&self.token_id)
            .ok_or_else(|| "token_id must be 32 lowercase hex digits".to_owned())?;
        Ok(ParsedTokenRevoke {
            token: TokenId(bytes),
            dry_run: self.dry_run,
        })
    }
}

/// JSON reply payload for `$AB.API.TOKEN.REVOKE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenRevokeResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Public token identifier.
    pub token_id: String,
}

/// JSON request payload for `$AB.API.SHARD.REBALANCE`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardRebalanceRequest {
    /// Optional expected slot of the previous rebalance
    /// (`ClusterView::rebalance.started`, or `0` when none has run); when
    /// omitted, the edge reads it from `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.SHARD.REBALANCE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardRebalanceResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// The `expect` slot used for the command.
    pub expect: u64,
    /// Slot that started this rebalance (`Applied::Rebalance::started`),
    /// omitted on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.DRAIN`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeDrainRequest {
    /// Permanent node ID to drain.
    pub node: u64,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// Whether to pass over forceable safety concerns.
    #[serde(default)]
    pub force: bool,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.DRAIN`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeDrainResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Resulting node-change slot (`Applied::Drain::changed`), omitted on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.UNDRAIN`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeUndrainRequest {
    /// Permanent node ID to undrain.
    pub node: u64,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.UNDRAIN`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeUndrainResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Resulting node-change slot (`Applied::Undrain::changed`), omitted on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.BLOCK`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeBlockRequest {
    /// Permanent node ID to block.
    pub node: u64,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// Whether to pass over forceable safety concerns.
    #[serde(default)]
    pub force: bool,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.BLOCK`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeBlockResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Resulting node-change slot (`Applied::Block::changed`), omitted on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.UNBLOCK`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeUnblockRequest {
    /// Permanent node ID to let back in.
    pub node: u64,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.UNBLOCK`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeUnblockResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Resulting node-change slot (`Applied::Unblock::changed`), omitted on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.REMOVE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeRemoveRequest {
    /// Permanent node ID to remove permanently.
    pub node: u64,
    /// Optional expected last node-change slot (`NodeView::changed`); when
    /// omitted, the edge reads `view.nodes[node].changed` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// Whether to pass over forceable safety concerns.
    #[serde(default)]
    pub force: bool,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.REMOVE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeRemoveResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID.
    pub node: u64,
    /// The `expect` slot used for the command (`NodeView::changed`).
    pub expect: u64,
    /// Resulting node-change slot (`Applied::Remove::changed`), omitted on `dry_run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_slot: Option<u64>,
}

/// JSON request payload for `$AB.API.NODE.PROMOTE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodePromoteRequest {
    /// One or more permanent node IDs to add to the consensus voter set.
    pub nodes: Vec<u64>,
    /// Optional expected voter election slot (`ClusterView::elected`); when
    /// omitted, the edge reads `view.cluster.elected` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`NodePromoteRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedNodePromote {
    /// Deduplicated node IDs in ascending order (at least one).
    pub nodes: Vec<NodeId>,
    /// Optional caller-supplied expected voter election slot.
    pub expect: Option<Slot>,
    /// Whether to rehearse without proposing.
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.PROMOTE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodePromoteResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// The `expect` slot used for the command (`ClusterView::elected`).
    pub expect: u64,
    /// Consensus replica IDs that will vote once the recorded change activates.
    pub voter_replicas: Vec<u32>,
}

impl NodePromoteRequest {
    /// Validates and canonicalizes the node list (non-empty, unique, ascending)
    /// without imposing voter-count width policy (which belongs to the registry).
    pub fn parse_and_validate(&self) -> Result<ParsedNodePromote, String> {
        if self.nodes.is_empty() {
            return Err("at least one node id is required".into());
        }
        let mut nodes: Vec<NodeId> = self.nodes.iter().copied().map(NodeId).collect();
        nodes.sort_unstable();
        for pair in nodes.windows(2) {
            if pair[0] == pair[1] {
                return Err(format!("duplicate node id {}", pair[0]));
            }
        }
        Ok(ParsedNodePromote {
            nodes,
            expect: self.expect.map(Slot),
            dry_run: self.dry_run,
        })
    }
}

/// JSON request payload for `$AB.API.NODE.DEMOTE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeDemoteRequest {
    /// Permanent node ID of the voter to remove from the consensus voter set.
    pub node: u64,
    /// Optional expected voter election slot (`ClusterView::elected`); when
    /// omitted, the edge reads `view.cluster.elected` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.NODE.DEMOTE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeDemoteResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Permanent node ID being demoted.
    pub node: u64,
    /// The `expect` slot used for the command (`ClusterView::elected`).
    pub expect: u64,
    /// Consensus replica IDs that will vote once the recorded change activates.
    pub voter_replicas: Vec<u32>,
}

/// JSON request payload for `$AB.API.CLUSTER.CANCEL_VOTERS`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterCancelVotersRequest {
    /// Optional slot that recorded the pending voter change
    /// (`VoterChange::requested`); when omitted, the edge reads
    /// `view.cluster.change.requested` from `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_slot: Option<u64>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// JSON reply payload for `$AB.API.CLUSTER.CANCEL_VOTERS`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClusterCancelVotersResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// The `requested_slot` used for the command (`VoterChange::requested`).
    pub requested_slot: u64,
}

/// JSON request payload for `$AB.API.CLUSTER.ADMIT_CLIENTS`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterAdmitClientsRequest {
    /// Active recovery generation (32 lowercase hex characters) reviewed by the
    /// operator. When omitted, the edge reads `view.active_generation()` from
    /// `Backend::registry()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`ClusterAdmitClientsRequest`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedClusterAdmitClients {
    /// Optional caller-supplied recovery generation.
    pub generation: Option<GenerationId>,
    /// Whether to rehearse without proposing.
    pub dry_run: bool,
}

impl ClusterAdmitClientsRequest {
    /// Validates `generation` (when present) as 32 lowercase hex digits.
    pub fn parse_and_validate(&self) -> Result<ParsedClusterAdmitClients, String> {
        let generation = match self.generation.as_deref() {
            Some(raw) => Some(
                raw.parse::<GenerationId>()
                    .map_err(|_| "generation must be 32 lowercase hex digits".to_owned())?,
            ),
            None => None,
        };
        Ok(ParsedClusterAdmitClients {
            generation,
            dry_run: self.dry_run,
        })
    }
}

/// JSON reply payload for `$AB.API.CLUSTER.ADMIT_CLIENTS`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClusterAdmitClientsResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Active recovery generation admitted (32 lowercase hex characters).
    pub generation: String,
}

/// JSON request payload for `$AB.API.CLUSTER.UPGRADE_FINALIZE`.
///
/// The operator supplies no target version; the answering node chooses the
/// highest cluster version every counting (`active` or `draining`, up or down)
/// node can follow.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterUpgradeFinalizeRequest {
    /// When `true`, rehearse the command via `Backend::rehearse` without
    /// proposing any change.
    #[serde(default)]
    pub dry_run: bool,
}

/// Per-node upgrade readiness reported by `$AB.API.CLUSTER.UPGRADE_FINALIZE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UpgradeNodeInfo {
    /// Permanent node ID.
    pub node_id: u64,
    /// Administrative state (`"active"`, `"draining"`, `"blocked"`, `"removed"`).
    pub state: String,
    /// Whether the registry currently considers this node up.
    pub up: bool,
    /// Binary version string reported by the node's current boot, or `None` if
    /// the node has not booted yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_version: Option<String>,
    /// Latest cluster version the node's current boot can follow, or `None` if
    /// the node has not booted yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cluster_version: Option<u32>,
    /// Whether this node counts toward the upgrade check (`active` or
    /// `draining`; `blocked` and `removed` nodes are excluded).
    pub counts: bool,
    /// Whether this node is in the way of advancing the cluster version.
    pub blocking: bool,
}

/// JSON reply payload for `$AB.API.CLUSTER.UPGRADE_FINALIZE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClusterUpgradeFinalizeResponse {
    /// `true` when this reply came from `dry_run` (nothing was proposed or changed).
    #[serde(default)]
    pub dry_run: bool,
    /// Cluster version before this command (`target_version` when already at
    /// that version or when nothing changed).
    pub current_version: u32,
    /// Highest cluster version every counting node can follow (`current_version`
    /// when the cluster cannot advance).
    pub target_version: u32,
    /// `true` when this command actually advanced `cluster_version` (never
    /// `true` on `dry_run`, no-op, or idempotent repeat).
    #[serde(default)]
    pub changed: bool,
    /// Per-node binary versions, supported cluster versions, and blocking
    /// status in ascending `node_id` order.
    pub nodes: Vec<UpgradeNodeInfo>,
}

/// Derived upgrade plan computed from a fresh [`RegistryView`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpgradePlan {
    /// Active cluster version in the view.
    pub current_version: u32,
    /// Highest cluster version every counting node can follow, or
    /// `current_version` when the cluster cannot advance.
    pub target_version: u32,
    /// Per-node readiness across all nodes in ascending `node_id` order.
    pub nodes: Vec<UpgradeNodeInfo>,
}

/// Computes the highest cluster version all counting (`active` or `draining`,
/// up or down) nodes can follow, marking each counting node that holds the
/// cluster back (`binary: None` or unable to advance past `current_version`
/// while another counting node can follow a newer version).
pub fn plan_upgrade_finalize(view: &RegistryView) -> UpgradePlan {
    let current_version = view.cluster.cluster_version;
    let mut any_counting = false;
    let mut any_unbooted = false;
    let mut min_max = u32::MAX;
    let mut highest_seen = current_version;

    for node in view.nodes.values() {
        if !node.state.is_member() {
            continue;
        }
        any_counting = true;
        match &node.binary {
            Some(bin) => {
                min_max = min_max.min(bin.max_cluster);
                highest_seen = highest_seen.max(bin.max_cluster);
            }
            None => {
                any_unbooted = true;
            }
        }
    }

    let target_version = if !any_counting || any_unbooted || min_max <= current_version {
        current_version
    } else {
        min_max
    };

    let held_back = target_version == current_version && highest_seen > current_version;
    let nodes = view
        .nodes
        .iter()
        .map(|(node_id, node)| {
            let counts = node.state.is_member();
            let blocking = counts
                && match &node.binary {
                    None => true,
                    Some(bin) => held_back && bin.max_cluster <= current_version,
                };
            UpgradeNodeInfo {
                node_id: node_id.0,
                state: node_state_str(node.state).to_owned(),
                up: node.up,
                binary_version: node.binary.as_ref().map(|b| b.name.clone()),
                max_cluster_version: node.binary.as_ref().map(|b| b.max_cluster),
                counts,
                blocking,
            }
        })
        .collect();

    UpgradePlan {
        current_version,
        target_version,
        nodes,
    }
}

/// JSON request payload for `$AB.API.NODE.LIST`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeListRequest {
    /// Opaque pagination token returned as `next_cursor` by the previous page
    /// (canonical decimal node ID to resume strictly after).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Maximum number of nodes to return in this page (`>= 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// Standing voter suspicion against a node's current boot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SuspicionInfo {
    /// Reporting voter node ID.
    pub reporter_node_id: u64,
    /// Reporting voter incarnation (`generation:node:slot`).
    pub reporter: String,
    /// Monotonic sequence number of the report.
    pub seq: u64,
    /// Peer paths that failed (`"heartbeat"`, `"probe"`, `"fresh_dial"`).
    pub failed_paths: Vec<String>,
}

/// One peer node entry returned by `$AB.API.NODE.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeInfo {
    /// Permanent node ID allocated at admission.
    pub node_id: u64,
    /// Consensus member replica ID.
    pub replica_id: u32,
    /// Previous consensus member replica ID if the node was rebound after
    /// losing its registry, omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_replica: Option<u32>,
    /// Pinned Ed25519 node public key (64 lowercase hex characters).
    pub key: String,
    /// Advertised peer/client URL.
    pub url: String,
    /// Placement zone, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    /// Assigned node roles (`"storage"`, `"sequencer"`).
    pub roles: Vec<String>,
    /// Placement weight (`1..=64`).
    pub weight: u32,
    /// Administrative state (`"active"`, `"draining"`, `"blocked"`, `"removed"`).
    pub state: String,
    /// Slot that last changed this node's administrative state, roles, URL,
    /// zone, or weight (`NodeView::changed`).
    pub changed_slot: u64,
    /// Whether this node's current boot reported its store full.
    pub full: bool,
    /// Whether this node is currently draining (`state == "draining"`).
    pub draining: bool,
    /// Number of shards whose open epoch still has a seat this node must give up.
    pub shards_to_give_up: u32,
    /// Whether the registry currently considers this node up.
    pub up: bool,
    /// Slot of the node's current boot, or `null` before first boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_slot: Option<u64>,
    /// Binary version string reported by the node's current boot, or omitted
    /// before first boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_version: Option<String>,
    /// Latest cluster version the node's current boot can follow, or omitted
    /// before first boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cluster_version: Option<u32>,
    /// Whether the current boot recorded graceful shutdown.
    pub stopped: bool,
    /// Whether this node's current boot has compared everything on record for
    /// it against its store (`NodeView::compared`).
    #[serde(default)]
    pub compared: bool,
    /// Number of retained epochs across all shards where this node currently
    /// lacks one or more offset ranges.
    #[serde(default)]
    pub lacking_epochs: u32,
    /// Whether this node's consensus replica is currently a voter.
    pub voter: bool,
    /// Standing liveness suspicion reports for the node's current boot.
    pub suspected_by: Vec<SuspicionInfo>,
    /// Permanently banned incarnations of this node (`generation:node:slot`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub banned: Vec<String>,
    /// Whether this node was declared destroyed in cluster recovery (cannot be
    /// unblocked; a replacement joins with a fresh identity).
    #[serde(default)]
    pub destroyed: bool,
}

/// JSON reply payload for `$AB.API.NODE.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeListResponse {
    /// Applied registry slot this page was read from.
    pub applied_slot: u64,
    /// Page of nodes in ascending `node_id` order.
    pub nodes: Vec<NodeInfo>,
    /// Opaque pagination token to pass as `after` for the next page, omitted
    /// once all nodes have been returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Builds a paginated [`NodeListResponse`] from `view`, ensuring the serialized
/// JSON fits within `max_payload` bytes.
pub fn build_node_list(
    view: &RegistryView,
    req: &NodeListRequest,
    max_payload: usize,
) -> Result<NodeListResponse, AdminBuildError> {
    let after_id = match req.after.as_deref() {
        Some(raw) => Some(parse_canonical_u64(raw).ok_or_else(|| {
            AdminBuildError::InvalidRequest(format!("invalid node pagination cursor {raw:?}"))
        })?),
        None => None,
    };
    let max_items = match req.limit {
        Some(0) => {
            return Err(AdminBuildError::InvalidRequest(
                "limit must be at least 1".into(),
            ));
        }
        Some(n) => n as usize,
        None => usize::MAX,
    };

    let empty_resp = NodeListResponse {
        applied_slot: view.applied.0,
        nodes: Vec::new(),
        next_cursor: None,
    };
    let mut running_bytes = serde_json::to_vec(&empty_resp)
        .expect("NodeListResponse serialization cannot fail")
        .len();

    let mut nodes: Vec<NodeInfo> = Vec::new();
    let mut next_cursor: Option<String> = None;

    let mut iter = view
        .nodes
        .iter()
        .filter(|(id, _)| after_id.is_none_or(|a| id.0 > a))
        .peekable();

    while let Some((&node_id, node_view)) = iter.next() {
        let info = build_node_info(view, node_id, node_view);
        let item_len = serde_json::to_vec(&info)
            .expect("NodeInfo serialization cannot fail")
            .len();
        let comma = usize::from(!nodes.is_empty());
        let has_more = iter.peek().is_some();
        let cursor_reserve = if has_more {
            NEXT_CURSOR_JSON_RESERVE
        } else {
            0
        };
        let projected = running_bytes + comma + item_len + cursor_reserve;

        if projected > max_payload {
            if nodes.is_empty() {
                return Err(AdminBuildError::TooLarge {
                    required_bytes: projected as u64,
                });
            }
            if let Some(last) = nodes.last() {
                next_cursor = Some(last.node_id.to_string());
            }
            break;
        }

        running_bytes += comma + item_len;
        nodes.push(info);

        if nodes.len() >= max_items {
            if has_more {
                next_cursor = Some(node_id.0.to_string());
            }
            break;
        }
    }

    let resp = NodeListResponse {
        applied_slot: view.applied.0,
        nodes,
        next_cursor,
    };
    let encoded_len = serde_json::to_vec(&resp)
        .expect("NodeListResponse serialization cannot fail")
        .len();
    if encoded_len > max_payload {
        return Err(AdminBuildError::TooLarge {
            required_bytes: encoded_len as u64,
        });
    }
    Ok(resp)
}

fn shards_to_give_up_for_node(view: &RegistryView, node_id: NodeId, node: &NodeView) -> u32 {
    let keeps_seq = keeps_seat(node.state, node.roles, node.weight, Roles::SEQUENCER);
    let keeps_store = keeps_seat(node.state, node.roles, node.weight, Roles::STORAGE);
    if keeps_seq && keeps_store {
        return 0;
    }
    view.shards
        .iter()
        .filter(|shard| {
            shard.current().is_some_and(|epoch| {
                (!keeps_seq && epoch.sequencer.node == node_id)
                    || (!keeps_store && epoch.replicas.iter().any(|r| r.node == node_id))
            })
        })
        .count() as u32
}

fn lacking_epochs_for_node(view: &RegistryView, node_id: NodeId) -> u32 {
    view.shards
        .iter()
        .flat_map(|shard| shard.epochs.iter())
        .filter(|epoch| !epoch.lacks(node_id).is_empty())
        .count() as u32
}

fn build_node_info(view: &RegistryView, node_id: NodeId, node: &NodeView) -> NodeInfo {
    let suspected_by = node
        .suspected_by
        .iter()
        .map(|(reporter_id, s)| SuspicionInfo {
            reporter_node_id: reporter_id.0,
            reporter: s.reporter.to_string(),
            seq: s.seq,
            failed_paths: paths_to_strings(s.failed),
        })
        .collect();
    NodeInfo {
        node_id: node_id.0,
        replica_id: node.replica.0,
        previous_replica: node.rebind.map(|r| r.previous.0),
        key: node.key.to_string(),
        url: node.url.clone(),
        zone: node.zone.clone(),
        roles: roles_to_strings(node.roles),
        weight: node.weight,
        state: node_state_str(node.state).to_owned(),
        changed_slot: node.changed.0,
        full: node.full,
        draining: node.state == NodeState::Draining,
        shards_to_give_up: shards_to_give_up_for_node(view, node_id, node),
        up: node.up,
        boot_slot: node.boot.map(|s| s.0),
        binary_version: node.binary.as_ref().map(|b| b.name.clone()),
        max_cluster_version: node.binary.as_ref().map(|b| b.max_cluster),
        stopped: node.stopped,
        compared: node.compared,
        lacking_epochs: lacking_epochs_for_node(view, node_id),
        voter: view.cluster.voters.contains(&node.replica),
        suspected_by,
        banned: node.banned.iter().map(ToString::to_string).collect(),
        destroyed: view.cluster.destroyed.contains(&node_id),
    }
}

/// JSON request payload for `$AB.API.TOKEN.LIST`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenListRequest {
    /// Opaque pagination token returned as `next_cursor` by the previous page
    /// (32 lowercase hex characters naming the last `token_id` returned).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Maximum number of tokens to return in this page (`>= 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// One join token entry returned by `$AB.API.TOKEN.LIST`.
///
/// Never carries the token secret or its SHA-256 hash.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenInfo {
    /// Public token identifier (32 lowercase hex characters).
    pub token_id: String,
    /// Admin NKey (`U...`) that created this token.
    pub by: String,
    /// Registry time in milliseconds at which the token stops admitting.
    pub expires_ms: u64,
    /// Remaining node admissions allowed by this token.
    pub uses_left: u32,
    /// Node roles permitted by this token (`"storage"`, `"sequencer"`).
    pub roles: Vec<String>,
}

/// JSON reply payload for `$AB.API.TOKEN.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenListResponse {
    /// Applied registry slot this page was read from.
    pub applied_slot: u64,
    /// Applied registry time in milliseconds.
    pub registry_time_ms: u64,
    /// Page of tokens in ascending `token_id` order.
    pub tokens: Vec<TokenInfo>,
    /// Opaque pagination token to pass as `after` for the next page, omitted
    /// once all tokens have been returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Builds a paginated [`TokenListResponse`] from `view`, ensuring the
/// serialized JSON fits within `max_payload` bytes.
pub fn build_token_list(
    view: &RegistryView,
    req: &TokenListRequest,
    max_payload: usize,
) -> Result<TokenListResponse, AdminBuildError> {
    let after_id = match req.after.as_deref() {
        Some(raw) => Some(TokenId(parse_lower_hex::<16>(raw).ok_or_else(|| {
            AdminBuildError::InvalidRequest(format!("invalid token pagination cursor {raw:?}"))
        })?)),
        None => None,
    };
    let max_items = match req.limit {
        Some(0) => {
            return Err(AdminBuildError::InvalidRequest(
                "limit must be at least 1".into(),
            ));
        }
        Some(n) => n as usize,
        None => usize::MAX,
    };

    let empty_resp = TokenListResponse {
        applied_slot: view.applied.0,
        registry_time_ms: view.time_ms,
        tokens: Vec::new(),
        next_cursor: None,
    };
    let mut running_bytes = serde_json::to_vec(&empty_resp)
        .expect("TokenListResponse serialization cannot fail")
        .len();

    let mut tokens: Vec<TokenInfo> = Vec::new();
    let mut next_cursor: Option<String> = None;

    let mut iter = view
        .tokens
        .iter()
        .filter(|(id, _)| after_id.is_none_or(|a| **id > a))
        .peekable();

    while let Some((&token_id, token_view)) = iter.next() {
        let info = build_token_info(token_id, token_view);
        let item_len = serde_json::to_vec(&info)
            .expect("TokenInfo serialization cannot fail")
            .len();
        let comma = usize::from(!tokens.is_empty());
        let has_more = iter.peek().is_some();
        let cursor_reserve = if has_more {
            TOKEN_CURSOR_JSON_RESERVE
        } else {
            0
        };
        let projected = running_bytes + comma + item_len + cursor_reserve;

        if projected > max_payload {
            if tokens.is_empty() {
                return Err(AdminBuildError::TooLarge {
                    required_bytes: projected as u64,
                });
            }
            if let Some(last) = tokens.last() {
                next_cursor = Some(last.token_id.clone());
            }
            break;
        }

        running_bytes += comma + item_len;
        tokens.push(info);

        if tokens.len() >= max_items {
            if has_more {
                next_cursor = Some(token_id.to_string());
            }
            break;
        }
    }

    let resp = TokenListResponse {
        applied_slot: view.applied.0,
        registry_time_ms: view.time_ms,
        tokens,
        next_cursor,
    };
    let encoded_len = serde_json::to_vec(&resp)
        .expect("TokenListResponse serialization cannot fail")
        .len();
    if encoded_len > max_payload {
        return Err(AdminBuildError::TooLarge {
            required_bytes: encoded_len as u64,
        });
    }
    Ok(resp)
}

fn build_token_info(token_id: TokenId, token: &TokenView) -> TokenInfo {
    TokenInfo {
        token_id: token_id.to_string(),
        by: encode_user_public_key(token.by),
        expires_ms: token.expires_ms,
        uses_left: token.uses_left,
        roles: roles_to_strings(token.roles),
    }
}

/// JSON request payload for `$AB.API.KEY.LIST`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyListRequest {
    /// Opaque pagination token returned as `next_cursor` by the previous page
    /// (canonical NATS user public NKey `U...` of the last key returned).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Maximum number of keys to return in this page (`>= 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// When `true`, include revoked keys (`permissions: []`) kept on record
    /// along with their last change slot. Defaults to `false`.
    #[serde(default)]
    pub include_revoked: bool,
}

/// One client key entry returned by `$AB.API.KEY.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyInfo {
    /// NATS user public NKey (`U...`).
    pub key: String,
    /// Permissions granted to this key (`"publish"`, `"read"`, `"admin"`),
    /// empty when the key is revoked.
    pub permissions: Vec<String>,
    /// Optional human label assigned to the key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Admin NKey (`U...`) that last changed this key, omitted for the
    /// bootstrap key and for keys granted from a voter's disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// Voter node ID that brought this key in from its disk
    /// (`Command::NodeGrant`), omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_node: Option<u64>,
    /// Registry slot that created or last changed this key (`KeyView::changed`).
    pub changed_slot: u64,
}

/// JSON reply payload for `$AB.API.KEY.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyListResponse {
    /// Applied registry slot this page was read from.
    pub applied_slot: u64,
    /// Page of active client keys in ascending [`ClientKey`] order.
    pub keys: Vec<KeyInfo>,
    /// Opaque pagination token to pass as `after` for the next page, omitted
    /// once all keys have been returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Builds a paginated [`KeyListResponse`] from `view`, ensuring the serialized
/// JSON fits within `max_payload` bytes.
pub fn build_key_list(
    view: &RegistryView,
    req: &KeyListRequest,
    max_payload: usize,
) -> Result<KeyListResponse, AdminBuildError> {
    let after_key = match req.after.as_deref() {
        Some(raw) => Some(decode_user_public_key(raw).map_err(|_| {
            AdminBuildError::InvalidRequest(format!("invalid key pagination cursor {raw:?}"))
        })?),
        None => None,
    };
    let max_items = match req.limit {
        Some(0) => {
            return Err(AdminBuildError::InvalidRequest(
                "limit must be at least 1".into(),
            ));
        }
        Some(n) => n as usize,
        None => usize::MAX,
    };

    let empty_resp = KeyListResponse {
        applied_slot: view.applied.0,
        keys: Vec::new(),
        next_cursor: None,
    };
    let mut running_bytes = serde_json::to_vec(&empty_resp)
        .expect("KeyListResponse serialization cannot fail")
        .len();

    let mut keys: Vec<KeyInfo> = Vec::new();
    let mut next_cursor: Option<String> = None;

    let mut iter = view
        .keys
        .iter()
        .filter(|(key, _)| after_key.is_none_or(|a| **key > a))
        .filter(|(_, kv)| req.include_revoked || kv.permissions != Permissions::NONE)
        .peekable();

    while let Some((&client_key, key_view)) = iter.next() {
        let info = build_key_info(client_key, key_view);
        let item_len = serde_json::to_vec(&info)
            .expect("KeyInfo serialization cannot fail")
            .len();
        let comma = usize::from(!keys.is_empty());
        let has_more = iter.peek().is_some();
        let cursor_reserve = if has_more { KEY_CURSOR_JSON_RESERVE } else { 0 };
        let projected = running_bytes + comma + item_len + cursor_reserve;

        if projected > max_payload {
            if keys.is_empty() {
                return Err(AdminBuildError::TooLarge {
                    required_bytes: projected as u64,
                });
            }
            if let Some(last) = keys.last() {
                next_cursor = Some(last.key.clone());
            }
            break;
        }

        running_bytes += comma + item_len;
        let cursor_for_item = info.key.clone();
        keys.push(info);

        if keys.len() >= max_items {
            if has_more {
                next_cursor = Some(cursor_for_item);
            }
            break;
        }
    }

    let resp = KeyListResponse {
        applied_slot: view.applied.0,
        keys,
        next_cursor,
    };
    let encoded_len = serde_json::to_vec(&resp)
        .expect("KeyListResponse serialization cannot fail")
        .len();
    if encoded_len > max_payload {
        return Err(AdminBuildError::TooLarge {
            required_bytes: encoded_len as u64,
        });
    }
    Ok(resp)
}

fn build_key_info(key: ClientKey, key_view: &KeyView) -> KeyInfo {
    let (by, by_node) = match key_view.by {
        Some(KeyAuthor::Admin(by)) => (Some(encode_user_public_key(by)), None),
        Some(KeyAuthor::Node { node, .. }) => (None, Some(node.0)),
        None => (None, None),
    };
    KeyInfo {
        key: encode_user_public_key(key),
        permissions: permissions_to_strings(key_view.permissions),
        name: key_view.name.clone(),
        by,
        by_node,
        changed_slot: key_view.changed.0,
    }
}

/// JSON request payload for `$AB.API.SHARD.LIST`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardListRequest {
    /// Opaque pagination token returned as `next_cursor` by the previous page
    /// (canonical decimal shard ID to resume strictly after).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Maximum number of shards to return in this page (`>= 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// When `true`, include only shards that are unassigned, have unresolved
    /// predecessor epochs, have a closed store gate, or carry a write cap or ID
    /// hold.
    #[serde(default)]
    pub stalled: bool,
}

/// Active write cap reported for a shard with an unrecovered predecessor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WriteCapInfo {
    /// Registry time of the first superseding transition.
    pub since_ms: u64,
    /// Encoded bytes consumed by earlier successor epochs, or `null` while
    /// usage is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_bytes: Option<u64>,
}

impl From<WriteCap> for WriteCapInfo {
    fn from(cap: WriteCap) -> Self {
        Self {
            since_ms: cap.since_ms,
            used_bytes: cap.used_bytes,
        }
    }
}

/// Active hold on message-ID-bearing publishes for a shard.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IdHoldInfo {
    /// Registry slot whose transition started the hold.
    pub since_slot: u64,
    /// First tick registry time after `since_slot`, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ms: Option<u64>,
    /// Deduplication window duration to wait out in milliseconds.
    pub window_ms: u64,
}

impl From<IdHold> for IdHoldInfo {
    fn from(hold: IdHold) -> Self {
        Self {
            since_slot: hold.since.0,
            base_ms: hold.base_ms,
            window_ms: hold.window_ms,
        }
    }
}

/// Summary of one shard returned by `$AB.API.SHARD.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardSummary {
    /// Shard identifier.
    pub shard: u32,
    /// Generation of the current writable assignment, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_generation: Option<String>,
    /// Current writable epoch number, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_epoch: Option<u32>,
    /// Phase of the current epoch, if assigned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// Current sequencer incarnation (`generation:node:slot`), if assigned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer: Option<String>,
    /// Current replica incarnations (`generation:node:slot`).
    pub replicas: Vec<String>,
    /// Total retained epochs in history order.
    pub retained_epochs: usize,
    /// Number of superseded epochs not yet `recovered`.
    pub unresolved_count: usize,
    /// Highest epoch allocated in the active generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub highest_epoch: Option<u32>,
    /// Trim cursor right after the last trimmed record or gap (`generation:epoch:offset`
    /// or `generation:epoch:end`), absent while nothing is trimmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trim: Option<String>,
    /// Store gate slot required for writes to the current epoch, if open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_gate: Option<u64>,
    /// Active unrecovered-predecessor write cap, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_cap: Option<WriteCapInfo>,
    /// Active hold on ID-bearing publishes, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_hold: Option<IdHoldInfo>,
    /// Whether the shard currently allows ID-bearing publishes at the registry
    /// level.
    pub id_ready: bool,
    /// Whether the shard needs recovery/placement attention (unassigned,
    /// unresolved predecessor, closed store gate, active write cap, or ID hold).
    pub stalled: bool,
    /// Whether this shard's open epoch has to move (`RegistryView::has_to_move`).
    #[serde(default)]
    pub has_to_move: bool,
    /// When `has_to_move` is `true`, whether the move waits for a free planned-move
    /// `"slot"` or for an eligible `"node"` (from `RegistryView::has_place`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_waiting_for: Option<String>,
    /// Registry-time age in milliseconds of the oldest unresolved epoch since
    /// its last transition, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_unresolved_age_ms: Option<u64>,
    /// Summary of outstanding blockers across the shard.
    pub blocked_on: Vec<String>,
    /// Total recorded loss ranges across all retained epochs' decisions.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub loss_ranges_count: usize,
    /// Total operator-declared forced losses across all retained epochs.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub forced_loss_count: usize,
    /// Number of retained epochs ended by break-glass abandonment.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub abandoned_epochs: usize,
    /// Total recovery repair receipts recorded across all retained epochs.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub receipt_count: usize,
    /// Sum of known decided `retained_bytes` across retained epochs.
    /// When `retained_bytes_lower_bound` is `true`, at least one decided epoch
    /// has unknown size and this sum is a lower bound.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub retained_bytes: u64,
    /// True when at least one decided epoch on this shard has unknown
    /// `retained_bytes`, making `retained_bytes` a lower bound.
    #[serde(default, skip_serializing_if = "is_false")]
    pub retained_bytes_lower_bound: bool,
    /// Sum of sequencer `reported_bytes` across retained epochs that reported usage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_bytes: Option<u64>,
    /// Sequencer stop evidence kind for the oldest unresolved epoch, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_unresolved_stop_kind: Option<String>,
    /// Final commit offset recorded on the oldest unresolved epoch, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_unresolved_final_commit: Option<u64>,
    /// Count of members with a recorded tail report on the oldest unresolved epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_unresolved_tails_reported: Option<usize>,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// JSON reply payload for `$AB.API.SHARD.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardListResponse {
    /// Applied registry slot this page was read from.
    pub applied_slot: u64,
    /// Applied registry time in milliseconds.
    pub registry_time_ms: u64,
    /// Page of shards in ascending `shard` order.
    pub shards: Vec<ShardSummary>,
    /// Opaque pagination token to pass as `after` for the next page, omitted
    /// once all matching shards have been returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Builds a paginated [`ShardListResponse`] from `view`, ensuring the
/// serialized JSON fits within `max_payload` bytes.
pub fn build_shard_list(
    view: &RegistryView,
    req: &ShardListRequest,
    max_payload: usize,
) -> Result<ShardListResponse, AdminBuildError> {
    let after_id = match req.after.as_deref() {
        Some(raw) => Some(parse_canonical_u32(raw).ok_or_else(|| {
            AdminBuildError::InvalidRequest(format!("invalid shard pagination cursor {raw:?}"))
        })?),
        None => None,
    };
    let max_items = match req.limit {
        Some(0) => {
            return Err(AdminBuildError::InvalidRequest(
                "limit must be at least 1".into(),
            ));
        }
        Some(n) => n as usize,
        None => usize::MAX,
    };

    let empty_resp = ShardListResponse {
        applied_slot: view.applied.0,
        registry_time_ms: view.time_ms,
        shards: Vec::new(),
        next_cursor: None,
    };
    let mut running_bytes = serde_json::to_vec(&empty_resp)
        .expect("ShardListResponse serialization cannot fail")
        .len();

    let mut shards: Vec<ShardSummary> = Vec::new();
    let mut next_cursor: Option<String> = None;

    let mut iter = view
        .shards
        .iter()
        .map(std::sync::Arc::as_ref)
        .filter(|s| after_id.is_none_or(|a| s.shard.0 > a))
        .filter(|s| !req.stalled || is_shard_stalled(s))
        .peekable();

    while let Some(shard_view) = iter.next() {
        let summary = build_shard_summary(view, shard_view);
        let item_len = serde_json::to_vec(&summary)
            .expect("ShardSummary serialization cannot fail")
            .len();
        let comma = usize::from(!shards.is_empty());
        let has_more = iter.peek().is_some();
        let cursor_reserve = if has_more {
            NEXT_CURSOR_JSON_RESERVE
        } else {
            0
        };
        let projected = running_bytes + comma + item_len + cursor_reserve;

        if projected > max_payload {
            if shards.is_empty() {
                return Err(AdminBuildError::TooLarge {
                    required_bytes: projected as u64,
                });
            }
            if let Some(last) = shards.last() {
                next_cursor = Some(last.shard.to_string());
            }
            break;
        }

        running_bytes += comma + item_len;
        shards.push(summary);

        if shards.len() >= max_items {
            if has_more {
                next_cursor = Some(shard_view.shard.0.to_string());
            }
            break;
        }
    }

    let resp = ShardListResponse {
        applied_slot: view.applied.0,
        registry_time_ms: view.time_ms,
        shards,
        next_cursor,
    };
    let encoded_len = serde_json::to_vec(&resp)
        .expect("ShardListResponse serialization cannot fail")
        .len();
    if encoded_len > max_payload {
        return Err(AdminBuildError::TooLarge {
            required_bytes: encoded_len as u64,
        });
    }
    Ok(resp)
}

/// Maximum UTF-8 byte length of an operator reason string recorded in the
/// registry (matches `autobus-registry`'s `MAX_REASON`).
pub const MAX_OPERATOR_REASON_BYTES: usize = 1_024;

/// JSON request payload for `$AB.API.SHARD.CONFIRM_STOP`.
///
/// Records operator confirmation that a superseded sequencer has been fenced
/// externally. The authenticated caller's key is always bound server-side as
/// the operator author; callers cannot supply another key.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardConfirmStopRequest {
    /// Shard identifier.
    pub shard: u32,
    /// Recovery generation owning the epoch (32 lowercase hex digits).
    pub generation: String,
    /// Superseded epoch number (`1..=Epoch::MAX`).
    pub epoch: u32,
    /// Sequencer incarnation (`GENERATION:NODE:SLOT`).
    pub sequencer: String,
    /// Explicit confirmation that the sequencer has been fenced externally;
    /// must be `true`.
    pub confirm_fenced: bool,
    /// Optional operator reason (`0..=1024` UTF-8 bytes; empty when omitted).
    #[serde(default)]
    pub reason: String,
}

/// Validated fields extracted from [`ShardConfirmStopRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedShardConfirmStop {
    /// Target epoch key.
    pub key: EpochKey,
    /// Target sequencer incarnation.
    pub sequencer: Incarnation,
    /// Operator reason text.
    pub reason: String,
}

/// JSON reply payload for `$AB.API.SHARD.CONFIRM_STOP`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardConfirmStopResponse {
    /// Shard identifier.
    pub shard: u32,
    /// Recovery generation owning the epoch.
    pub generation: String,
    /// Superseded epoch number.
    pub epoch: u32,
    /// Sequencer incarnation (`GENERATION:NODE:SLOT`).
    pub sequencer: String,
    /// Always `true`: stop evidence is on record for this epoch (whether
    /// recorded by this call or already present).
    pub stopped: bool,
}

impl ShardConfirmStopRequest {
    /// Parses and validates the JSON request fields before proposing
    /// `Command::StopSequencer`.
    pub fn parse_and_validate(&self) -> Result<ParsedShardConfirmStop, String> {
        if !self.confirm_fenced {
            return Err(
                "confirm_fenced must be true to confirm external sequencer fencing (confirm-stop cannot stop a running process)"
                    .into(),
            );
        }
        let generation: GenerationId = self
            .generation
            .parse()
            .map_err(|_| "generation must be 32 lowercase hex digits".to_owned())?;
        let epoch = Epoch::new(self.epoch).ok_or_else(|| {
            format!(
                "epoch {} is out of range (must be 1..={})",
                self.epoch,
                Epoch::MAX.get()
            )
        })?;
        let sequencer: Incarnation = self
            .sequencer
            .parse()
            .map_err(|_| "sequencer must be GENERATION:NODE:SLOT".to_owned())?;
        if sequencer.generation != generation {
            return Err("sequencer generation does not match epoch generation".into());
        }
        if self.reason.trim().is_empty() {
            return Err("reason must not be empty".into());
        }
        if self.reason.len() > MAX_OPERATOR_REASON_BYTES {
            return Err(format!(
                "reason exceeds maximum length of {MAX_OPERATOR_REASON_BYTES} bytes"
            ));
        }
        Ok(ParsedShardConfirmStop {
            key: EpochKey {
                generation,
                shard: ShardId(self.shard),
                epoch,
            },
            sequencer,
            reason: self.reason.clone(),
        })
    }
}

/// JSON request payload for `$AB.API.SHARD.ABANDON_EPOCH`.
///
/// Break-glass abandonment of an unfenced superseded epoch whose sequencer and
/// replica incarnations are confirmed destroyed or fenced externally. The
/// authenticated caller's key is always bound server-side as the operator
/// author; callers cannot supply another key.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardAbandonEpochRequest {
    /// Optional idempotency identifier (32 lowercase hex digits, 16 bytes)
    /// reused across retries; when omitted the edge generates a fresh ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Shard identifier.
    pub shard: u32,
    /// Recovery generation owning the epoch (32 lowercase hex digits).
    pub generation: String,
    /// Epoch number (`1..=Epoch::MAX`).
    pub epoch: u32,
    /// Sequencer incarnation (`GENERATION:NODE:SLOT`).
    pub sequencer: String,
    /// Every replica member incarnation of the epoch (`GENERATION:NODE:SLOT`).
    pub members: Vec<String>,
    /// Explicit waiver of linearizability across the abandoned epoch; must be
    /// `true`.
    pub waive_linearizability: bool,
    /// Explicit acceptance of loss of the entire epoch; must be `true`.
    pub accept_loss: bool,
    /// Optional operator reason (`0..=1024` UTF-8 bytes; empty when omitted).
    #[serde(default)]
    pub reason: String,
}

/// Validated fields extracted from [`ShardAbandonEpochRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedShardAbandonEpoch {
    /// Optional client-supplied idempotency identifier (`None` means generate).
    pub request_id: Option<[u8; 16]>,
    /// Target epoch key.
    pub key: EpochKey,
    /// Target sequencer incarnation.
    pub sequencer: Incarnation,
    /// Canonical ascending-by-node list of replica member incarnations.
    pub members: Vec<Incarnation>,
    /// Operator reason text.
    pub reason: String,
}

/// JSON reply payload for `$AB.API.SHARD.ABANDON_EPOCH`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardAbandonEpochResponse {
    /// Shard identifier.
    pub shard: u32,
    /// Recovery generation owning the epoch.
    pub generation: String,
    /// Abandoned epoch number.
    pub epoch: u32,
    /// Sequencer incarnation (`GENERATION:NODE:SLOT`).
    pub sequencer: String,
    /// Incarnations permanently banned by the abandonment (`GENERATION:NODE:SLOT`).
    pub banned: Vec<String>,
}

impl ShardAbandonEpochRequest {
    /// Parses and validates the JSON request fields before proposing
    /// `Command::AbandonEpoch`.
    pub fn parse_and_validate(&self) -> Result<ParsedShardAbandonEpoch, String> {
        if !self.waive_linearizability {
            return Err(
                "waive_linearizability must be true to abandon an epoch (abandonment waives linearizability across the epoch)"
                    .into(),
            );
        }
        if !self.accept_loss {
            return Err(
                "accept_loss must be true to abandon an epoch (abandonment declares the whole epoch lost)"
                    .into(),
            );
        }
        let request_id = match self.request_id.as_deref() {
            Some(raw) => Some(
                parse_lower_hex::<16>(raw)
                    .ok_or_else(|| "request_id must be 32 lowercase hex digits".to_owned())?,
            ),
            None => None,
        };
        let generation: GenerationId = self
            .generation
            .parse()
            .map_err(|_| "generation must be 32 lowercase hex digits".to_owned())?;
        let epoch = Epoch::new(self.epoch).ok_or_else(|| {
            format!(
                "epoch {} is out of range (must be 1..={})",
                self.epoch,
                Epoch::MAX.get()
            )
        })?;
        let sequencer: Incarnation = self
            .sequencer
            .parse()
            .map_err(|_| "sequencer must be GENERATION:NODE:SLOT".to_owned())?;
        if sequencer.generation != generation {
            return Err("sequencer generation does not match epoch generation".into());
        }
        if self.members.is_empty() {
            return Err("at least one member incarnation is required".into());
        }
        let mut members: Vec<Incarnation> = Vec::with_capacity(self.members.len());
        for raw in &self.members {
            let inc: Incarnation = raw
                .parse()
                .map_err(|_| format!("member incarnation {raw:?} must be GENERATION:NODE:SLOT"))?;
            if inc.generation != generation {
                return Err(format!(
                    "member incarnation {raw:?} generation does not match epoch generation"
                ));
            }
            members.push(inc);
        }
        members.sort_by_key(|inc| (inc.node, inc.boot_slot));
        for pair in members.windows(2) {
            if pair[0] == pair[1] {
                return Err(format!("duplicate member incarnation {}", pair[0]));
            }
            if pair[0].node == pair[1].node {
                return Err(format!(
                    "duplicate member node {} in members",
                    pair[0].node.0
                ));
            }
        }
        if self.reason.len() > MAX_OPERATOR_REASON_BYTES {
            return Err(format!(
                "reason exceeds maximum length of {MAX_OPERATOR_REASON_BYTES} bytes"
            ));
        }
        Ok(ParsedShardAbandonEpoch {
            request_id,
            key: EpochKey {
                generation,
                shard: ShardId(self.shard),
                epoch,
            },
            sequencer,
            members,
            reason: self.reason.clone(),
        })
    }
}

/// Reviewed end offset and accepted loss ranges reviewed by an operator before
/// applying `$AB.API.SHARD.FORCE_END` on a fenced epoch.
///
/// Unknown fields are rejected on purpose: this is what an operator reviews and
/// confirms to give up records, so an older client must show it whole or refuse
/// it rather than silently dropping a field it cannot display.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewedEndInfo {
    /// Highest surviving offset (`0` if everything is lost).
    pub end: u64,
    /// Accepted loss ranges in ascending order (empty when nothing would be lost).
    #[serde(default)]
    pub losses: Vec<LossRangeInfo>,
}

impl ReviewedEndInfo {
    /// Converts into core [`ReviewedEnd`], validating offset bounds and strict
    /// ascending disjointness of `losses`.
    pub fn to_core(&self) -> Result<ReviewedEnd, String> {
        let end = Offset::new(self.end)
            .ok_or_else(|| format!("reviewed.end {} exceeds maximum offset", self.end))?;
        let mut losses = Vec::with_capacity(self.losses.len());
        for raw in &self.losses {
            let first = Offset::new(raw.first)
                .filter(|o| *o != Offset::ZERO)
                .ok_or_else(|| {
                    format!(
                        "reviewed loss range first offset {} must be in 1..={}",
                        raw.first,
                        Offset::MAX.get()
                    )
                })?;
            let loss = match raw.last {
                Some(last_raw) => {
                    let last = Offset::new(last_raw).ok_or_else(|| {
                        format!("reviewed loss range last offset {last_raw} out of range")
                    })?;
                    let range = OffsetRange::new(first, last).ok_or_else(|| {
                        format!(
                            "reviewed loss range {}:{} requires first <= last",
                            raw.first, last_raw
                        )
                    })?;
                    LossRange::bounded(range)
                }
                None => LossRange::unknown_tail(first)
                    .ok_or_else(|| "unknown tail start offset must be >= 1".to_owned())?,
            };
            losses.push(loss);
        }
        for pair in losses.windows(2) {
            let Some(prev_last) = pair[0].last() else {
                return Err("unknown tail loss range must be last".into());
            };
            if prev_last >= pair[1].first() {
                return Err("reviewed.losses must be strictly ascending and disjoint".into());
            }
        }
        Ok(ReviewedEnd { end, losses })
    }
}

impl From<&ReviewedEnd> for ReviewedEndInfo {
    fn from(r: &ReviewedEnd) -> Self {
        Self {
            end: r.end.get(),
            losses: r.losses.iter().copied().map(LossRangeInfo::from).collect(),
        }
    }
}

/// JSON request payload for `$AB.API.SHARD.FORCE_END`.
///
/// Supports both preflight review (`dry_run: true`, invoking `EpochView::review`
/// or `EpochView::may_hold` without proposing) and conditional apply
/// (`dry_run: false`, proposing `Command::ForceEnd` under the caller's key).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardForceEndRequest {
    /// Optional idempotency identifier (32 lowercase hex digits, 16 bytes)
    /// reused across retries; ignored for `dry_run: true`, generated when
    /// omitted for `dry_run: false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Shard identifier.
    pub shard: u32,
    /// Recovery generation owning the epoch (32 lowercase hex digits).
    pub generation: String,
    /// Epoch number (`1..=Epoch::MAX`).
    pub epoch: u32,
    /// Expected lifecycle phase (`"fenced"`, `"decided"`, or `"recovered"`).
    pub expected_state: String,
    /// Expected decision version, required for `"decided"` and `"recovered"`
    /// and forbidden for `"fenced"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_version: Option<u32>,
    /// Inclusive offset range to declare lost, required for `"decided"` and
    /// `"recovered"` and forbidden for `"fenced"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_range: Option<OffsetRangeInfo>,
    /// Reviewed end and losses, required when `dry_run` is `false` and
    /// `expected_state` is `"fenced"`, and forbidden otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed: Option<ReviewedEndInfo>,
    /// Last-boot incarnations (`GENERATION:NODE:SLOT`) of nodes declared
    /// permanently gone.
    #[serde(default)]
    pub gone: Vec<String>,
    /// Explicit acceptance of loss; must be `true`.
    pub accept_loss: bool,
    /// Optional operator reason (`0..=1024` UTF-8 bytes; empty when omitted).
    #[serde(default)]
    pub reason: String,
    /// When `true`, compute and return the review from the applied view without
    /// proposing `Command::ForceEnd`.
    #[serde(default)]
    pub dry_run: bool,
}

/// Validated fields extracted from [`ShardForceEndRequest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedShardForceEnd {
    /// Optional client-supplied idempotency identifier.
    pub request_id: Option<[u8; 16]>,
    /// Target epoch key.
    pub key: EpochKey,
    /// Expected phase and optional decision version.
    pub expect: ExpectedState,
    /// Bounded offset range to declare lost (`Some` for decided/recovered).
    pub range: Option<OffsetRange>,
    /// Reviewed end and losses (`Some` for fenced apply, `None` otherwise).
    pub reviewed: Option<ReviewedEnd>,
    /// Canonical ascending-by-node list of last-boot incarnations declared gone.
    pub gone: Vec<Incarnation>,
    /// Operator reason text (empty when omitted).
    pub reason: String,
    /// Whether this request is a preflight review only.
    pub dry_run: bool,
}

/// Result of asking one holder on record whether it still holds any records of
/// a requested loss range (`Backend::who_has`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HolderCheckInfo {
    /// Holder node ID.
    pub node_id: u64,
    /// Current boot incarnation of this node (`GENERATION:NODE:SLOT`), if
    /// recorded in the registry view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
    /// Whether the registry currently counts this node as up.
    pub up: bool,
    /// What the node reported for the requested range: `"all"`, `"parts"`,
    /// `"none"`, or `"no_answer"`.
    pub status: String,
    /// Inclusive offset ranges verified intact within the requested range
    /// (non-empty when `status` is `"all"` or `"parts"`, omitted otherwise).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub has_ranges: Vec<OffsetRangeInfo>,
}

/// JSON reply payload for `$AB.API.SHARD.FORCE_END` (both `dry_run: true`
/// review and `dry_run: false` apply).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardForceEndResponse {
    /// `true` when this reply is a preflight review only (nothing proposed).
    #[serde(default)]
    pub dry_run: bool,
    /// Shard identifier.
    pub shard: u32,
    /// Recovery generation owning the epoch.
    pub generation: String,
    /// Epoch number.
    pub epoch: u32,
    /// Lifecycle phase (`"fenced"` during fenced dry-run; `"decided"` or
    /// `"recovered"` otherwise).
    pub phase: String,
    /// Resulting decision version (or expected version during a decided/recovered
    /// dry-run).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_version: Option<u32>,
    /// Reviewed or decided surviving end offset (`0` when everything is lost).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
    /// Bounded range declared lost (present for decided/recovered form).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_range: Option<OffsetRangeInfo>,
    /// Reviewed or resulting loss ranges in ascending order (empty when nothing
    /// would be lost).
    pub losses: Vec<LossRangeInfo>,
    /// Canonical ascending-by-node list of gone incarnations (`GENERATION:NODE:SLOT`).
    #[serde(default)]
    pub gone: Vec<String>,
    /// Node IDs (epoch members, or active/draining storage nodes with an
    /// unbanned boot) that are currently down and may still hold an unrecorded
    /// copy of the range. Populated on `dry_run: true` decided/recovered
    /// reviews when `gone` is empty and no holder is on record.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unheld_down_nodes: Vec<u64>,
    /// Per-holder `who_has` results for decided/recovered range checks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub holders: Vec<HolderCheckInfo>,
    /// Plain operator-facing warnings (for example, naming down holders whose
    /// contents are unknown and will be given up with the rest if they return).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Old sequencer incarnation (`GENERATION:NODE:SLOT`) when the epoch's
    /// sequencer stop is not yet on record and `confirm-stop` is needed before
    /// applying (recovered) or finishing recovery (decided).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_required_sequencer: Option<String>,
}

/// One member or potential copy holder missing from `--gone` during a
/// preflight `$AB.API.SHARD.FORCE_END` review.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MissingGoneNode {
    /// Node ID that has not reported (fenced form) or may still hold the range
    /// (decided/recovered form).
    pub node: NodeId,
    /// Whether the node is currently marked up in the registry view.
    pub up: bool,
    /// Last boot incarnation (`GENERATION:NODE:SLOT`) offered for `--gone`,
    /// populated only when the node is down.
    pub down_boot: Option<String>,
}

/// Failure building a preflight `$AB.API.SHARD.FORCE_END` (`dry_run: true`)
/// review or checking `who_has` before applying a range force-end.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ForceEndReviewError {
    /// Required `--gone` nodes were not named; records each missing node's
    /// liveness and offers a boot incarnation only when the node is down.
    MissingGone {
        /// True for the decided/recovered bounded-range form
        /// (`EpochView::may_hold`), false for the fenced form
        /// (`EpochView::review`).
        range_form: bool,
        /// Missing nodes in ascending order.
        missing: Vec<MissingGoneNode>,
    },
    /// At least one holder verified that it still holds records of the
    /// requested range.
    StillHeld {
        /// Requested loss range.
        range: OffsetRange,
        /// Per-holder `who_has` results.
        holders: Vec<HolderCheckInfo>,
        /// Sub-ranges of `range` held by no answering node (empty if all of
        /// `range` is held or an up holder did not answer).
        unheld_ranges: Vec<OffsetRangeInfo>,
    },
    /// At least one up holder did not answer `who_has` (timed out or disk
    /// error); nothing can be given up until it answers or is down.
    HolderNoAnswer {
        /// Requested loss range.
        range: OffsetRange,
        /// Per-holder `who_has` results.
        holders: Vec<HolderCheckInfo>,
    },
    /// The loss range exceeds the decided end or overlaps an existing loss.
    InvalidRange(String),
    /// Standard registry rejection mirrored from `apply`.
    Rejected(Rejected),
}

/// Builds [`MissingGoneNode`] entries for missing `--gone` node IDs using the
/// registry view, offering each down node's last boot incarnation (including
/// prior-generation boots) and omitting boots for live nodes.
pub fn describe_missing_gone(view: &RegistryView, missing: &[NodeId]) -> Vec<MissingGoneNode> {
    missing
        .iter()
        .map(|&node_id| {
            let nv = view.nodes.get(&node_id);
            let up = nv.is_some_and(|n| n.up);
            let down_boot = if up {
                None
            } else {
                view.incarnation(node_id).map(|boot| boot.to_string())
            };
            MissingGoneNode {
                node: node_id,
                up,
                down_boot,
            }
        })
        .collect()
}

/// Formats the operator-facing refusal description for missing `--gone` nodes
/// in `$AB.API.SHARD.FORCE_END` (`dry_run: true`). Live nodes state that they
/// are up and may still answer without offering a boot to pass in `--gone`;
/// down nodes offer their last boot incarnation where recorded.
pub fn format_missing_gone_description(range_form: bool, missing: &[MissingGoneNode]) -> String {
    let ids: Vec<String> = missing.iter().map(|m| m.node.0.to_string()).collect();
    let details: Vec<String> = missing
        .iter()
        .map(|m| {
            if m.up {
                if range_form {
                    format!(
                        "node {} is up and may still hold a surviving copy and answer (wait or inspect before naming it gone)",
                        m.node.0
                    )
                } else {
                    format!(
                        "node {} is up and may still answer (wait or inspect why it has not reported before naming it gone)",
                        m.node.0
                    )
                }
            } else if let Some(ref boot) = m.down_boot {
                format!("node {} is down (--gone {boot})", m.node.0)
            } else {
                format!("node {} is down (no boot recorded)", m.node.0)
            }
        })
        .collect();
    let prefix = if range_form {
        "range may still be held by"
    } else {
        "missing tail reports from"
    };
    format!("{prefix} nodes [{}]: {}", ids.join(","), details.join("; "))
}

impl ShardForceEndRequest {
    /// Parses and validates the JSON request fields before reviewing or
    /// proposing `Command::ForceEnd`.
    pub fn parse_and_validate(&self) -> Result<ParsedShardForceEnd, String> {
        if !self.accept_loss {
            return Err(
                "accept_loss must be true to force-end an epoch (explicit acceptance of loss is required)"
                    .into(),
            );
        }
        let request_id = match self.request_id.as_deref() {
            Some(raw) => Some(
                parse_lower_hex::<16>(raw)
                    .ok_or_else(|| "request_id must be 32 lowercase hex digits".to_owned())?,
            ),
            None => None,
        };
        let generation: GenerationId = self
            .generation
            .parse()
            .map_err(|_| "generation must be 32 lowercase hex digits".to_owned())?;
        let epoch = Epoch::new(self.epoch).ok_or_else(|| {
            format!(
                "epoch {} is out of range (must be 1..={})",
                self.epoch,
                Epoch::MAX.get()
            )
        })?;
        let phase = match self.expected_state.as_str() {
            "fenced" => Phase::Fenced,
            "decided" => Phase::Decided,
            "recovered" => Phase::Recovered,
            other => {
                return Err(format!(
                    "invalid expected_state {other:?} (must be \"fenced\", \"decided\", or \"recovered\")"
                ));
            }
        };

        let (expect, range, reviewed) = match phase {
            Phase::Fenced => {
                if self.decision_version.is_some() {
                    return Err(
                        "decision_version must be omitted when expected_state is \"fenced\"".into(),
                    );
                }
                if self.loss_range.is_some() {
                    return Err(
                        "loss_range must be omitted when expected_state is \"fenced\"".into(),
                    );
                }
                let reviewed = match (&self.reviewed, self.dry_run) {
                    (Some(r), false) => Some(r.to_core()?),
                    (None, false) => {
                        return Err(
                            "fenced force-end requires reviewed end and losses; run with dry_run=true first to review"
                                .into(),
                        );
                    }
                    (Some(_), true) => {
                        return Err("reviewed must be omitted when dry_run is true".into());
                    }
                    (None, true) => None,
                };
                (
                    ExpectedState {
                        phase: Phase::Fenced,
                        version: None,
                    },
                    None,
                    reviewed,
                )
            }
            Phase::Decided | Phase::Recovered => {
                let version = self.decision_version.ok_or_else(|| {
                    format!(
                        "decision_version is required when expected_state is {:?}",
                        self.expected_state
                    )
                })?;
                let raw_range = self.loss_range.ok_or_else(|| {
                    format!(
                        "loss_range is required when expected_state is {:?}",
                        self.expected_state
                    )
                })?;
                if self.reviewed.is_some() {
                    return Err(format!(
                        "reviewed must be omitted when expected_state is {:?}",
                        self.expected_state
                    ));
                }
                let first = Offset::new(raw_range.first)
                    .filter(|o| *o != Offset::ZERO)
                    .ok_or_else(|| {
                        format!(
                            "loss_range.first {} must be in 1..={}",
                            raw_range.first,
                            Offset::MAX.get()
                        )
                    })?;
                let last = Offset::new(raw_range.last).ok_or_else(|| {
                    format!(
                        "loss_range.last {} exceeds maximum offset {}",
                        raw_range.last,
                        Offset::MAX.get()
                    )
                })?;
                let range = OffsetRange::new(first, last).ok_or_else(|| {
                    format!(
                        "loss_range {}:{} requires 1 <= first <= last",
                        raw_range.first, raw_range.last
                    )
                })?;
                (
                    ExpectedState {
                        phase,
                        version: Some(version),
                    },
                    Some(range),
                    None,
                )
            }
            Phase::Open | Phase::Closing => unreachable!("filtered above"),
        };

        let mut gone: Vec<Incarnation> = Vec::with_capacity(self.gone.len());
        for raw in &self.gone {
            let inc: Incarnation = raw
                .parse()
                .map_err(|_| format!("gone incarnation {raw:?} must be GENERATION:NODE:SLOT"))?;
            gone.push(inc);
        }
        gone.sort_by_key(|inc| (inc.node, inc.boot_slot));
        for pair in gone.windows(2) {
            if pair[0] == pair[1] {
                return Err(format!("duplicate gone incarnation {}", pair[0]));
            }
            if pair[0].node == pair[1].node {
                return Err(format!("duplicate gone node {} in gone", pair[0].node.0));
            }
        }
        if self.reason.len() > MAX_OPERATOR_REASON_BYTES {
            return Err(format!(
                "reason exceeds maximum length of {MAX_OPERATOR_REASON_BYTES} bytes"
            ));
        }

        Ok(ParsedShardForceEnd {
            request_id,
            key: EpochKey {
                generation,
                shard: ShardId(self.shard),
                epoch,
            },
            expect,
            range,
            reviewed,
            gone,
            reason: self.reason.clone(),
            dry_run: self.dry_run,
        })
    }
}

/// JSON request payload for generating a node-scoped `$AB.API.SHARD.FORCE_END`
/// dry-run plan for a destroyed node incarnation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardForceEndPlanRequest {
    /// Destroyed node incarnation (`GENERATION:NODE:SLOT`) to scope the plan to.
    pub destroyed_node: String,
    /// Must be `true`; plan generation proposes nothing.
    pub dry_run: bool,
    /// Optional shard pagination cursor (resume strictly after this shard ID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_shard: Option<u32>,
}

/// Validated parameters for [`build_force_end_plan`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedShardForceEndPlan {
    /// Destroyed node incarnation (`GENERATION:NODE:SLOT`).
    pub destroyed_node: Incarnation,
    /// Optional shard pagination cursor.
    pub after_shard: Option<u32>,
}

impl ShardForceEndPlanRequest {
    /// Parses and validates a node-scoped plan generation request.
    pub fn parse_and_validate(&self) -> Result<ParsedShardForceEndPlan, String> {
        if !self.dry_run {
            return Err(
                "destroyed-node plan generation requires dry_run=true; apply plan entries individually"
                    .into(),
            );
        }
        let destroyed_node: Incarnation = self.destroyed_node.parse().map_err(|_| {
            format!(
                "destroyed_node {:?} must be GENERATION:NODE:SLOT",
                self.destroyed_node
            )
        })?;
        Ok(ParsedShardForceEndPlan {
            destroyed_node,
            after_shard: self.after_shard,
        })
    }
}

/// One conditional `ForceEnd` action included in a destroyed-node plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ForceEndPlanEntry {
    /// Recovery generation owning the epoch (32 lowercase hex digits).
    pub generation: String,
    /// Target shard identifier.
    pub shard: u32,
    /// Target epoch number.
    pub epoch: u32,
    /// Expected recovery phase (`"fenced"`, `"decided"`, or `"recovered"`).
    pub expected_state: String,
    /// Expected decision version (absent for `"fenced"`, present for `"decided"`
    /// and `"recovered"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_version: Option<u32>,
    /// Decided surviving end offset (absent for `"fenced"`, present for
    /// `"decided"` and `"recovered"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_end: Option<u64>,
    /// Reviewed end and losses from `EpochView::review` (present for `"fenced"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed: Option<ReviewedEndInfo>,
    /// Inclusive offset range declared lost (present for `"decided"` and
    /// `"recovered"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_range: Option<OffsetRangeInfo>,
    /// Surviving inclusive offset ranges retained after this entry applies.
    #[serde(default)]
    pub surviving_ranges: Vec<OffsetRangeInfo>,
    /// Proposed loss ranges declared by this entry in ascending order.
    #[serde(default)]
    pub proposed_losses: Vec<LossRangeInfo>,
    /// Canonical ascending-by-node gone incarnations (`GENERATION:NODE:SLOT`).
    pub gone: Vec<String>,
    /// Operator-facing notes about remaining recovery prerequisites or searches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// One in-scope epoch excluded from a destroyed-node plan and why.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ForceEndPlanExcluded {
    /// Recovery generation owning the epoch.
    pub generation: String,
    /// Shard identifier.
    pub shard: u32,
    /// Epoch number.
    pub epoch: u32,
    /// Lifecycle phase (`"closing"`, `"fenced"`, `"decided"`, or `"recovered"`).
    pub phase: String,
    /// Machine-readable exclusion reason (`"no_fence"`, `"already_destroyed"`,
    /// `"has_ordinary_path"`, `"needs_other_members"`, `"needs_other_holders"`,
    /// `"already_reported"`, `"needs_replacement_storage"`, `"awaiting_stop"`,
    /// `"recovery_searching"`, `"no_holder_on_record"`, `"review_refused"`,
    /// `"missing_decision"`, `"decision_version_overflow"`).
    pub reason: String,
    /// Human-readable explanation of why this epoch was excluded.
    pub detail: String,
}

/// JSON reply payload for a `$AB.API.SHARD.FORCE_END` destroyed-node dry-run plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardForceEndPlanResponse {
    /// Always `true`.
    pub dry_run: bool,
    /// Logical cluster ID of the cluster that produced this plan (32 lowercase hex).
    pub cluster_id: String,
    /// Applied registry slot from which this page was built.
    pub applied_slot: u64,
    /// Destroyed node incarnation (`GENERATION:NODE:SLOT`) scoped by this plan.
    pub destroyed_node: String,
    /// Conditional `ForceEnd` entries in ascending `(shard, epoch, decision_version)` order.
    pub entries: Vec<ForceEndPlanEntry>,
    /// In-scope unresolved epochs excluded from the plan and why.
    pub excluded: Vec<ForceEndPlanExcluded>,
    /// Pagination cursor (last shard ID covered by this page) when more shards remain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_after_shard: Option<u32>,
}

/// Failure building a destroyed-node `$AB.API.SHARD.FORCE_END` dry-run plan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ForceEndPlanError {
    /// The named destroyed node is currently up in the registry view.
    NodeIsUp {
        /// Live node ID.
        node: NodeId,
    },
    /// A single shard's plan output exceeds `max_payload`.
    TooLarge {
        /// Serialized bytes required.
        required_bytes: u64,
    },
    /// Standard registry rejection (`UnknownNode`, `StaleIncarnation`, etc.).
    Rejected(Rejected),
}

fn format_core_offset_ranges(ranges: &[OffsetRange]) -> String {
    ranges
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn node_can_keep_data(view: &RegistryView, epoch: &EpochView, id: NodeId, n: &NodeView) -> bool {
    !view.cluster.destroyed.contains(&id)
        && matches!(n.state, NodeState::Active | NodeState::Draining)
        && (epoch.replica(id).is_some() || n.roles.contains(Roles::STORAGE))
        && view
            .incarnation(id)
            .is_some_and(|boot| !view.is_banned(boot))
}

fn down_candidate_nodes(
    view: &RegistryView,
    epoch: &EpochView,
    exclude: Option<NodeId>,
) -> Vec<u64> {
    view.nodes
        .iter()
        .filter(|(id, n)| {
            exclude != Some(**id) && !n.up && node_can_keep_data(view, epoch, **id, n)
        })
        .map(|(id, _)| id.0)
        .collect()
}

/// Formats a single-line operator warning naming down nodes that may still hold
/// an unrecorded copy of a range. Returns `None` when `down_nodes` is empty.
pub fn format_unheld_down_nodes_warning(down_nodes: &[u64]) -> Option<String> {
    match down_nodes {
        [] => None,
        [id] => Some(format!("node {id} is down and may still have it")),
        many => {
            let ids: Vec<String> = many.iter().map(ToString::to_string).collect();
            Some(format!(
                "nodes {} are down and may still have it",
                ids.join(", ")
            ))
        }
    }
}

/// Computes one paginated page of a destroyed-node `$AB.API.SHARD.FORCE_END`
/// dry-run plan directly from `view` using [`EpochView::review`] and
/// [`EpochView::may_hold`]. Nothing is proposed or mutated.
pub fn build_force_end_plan(
    view: &RegistryView,
    parsed: &ParsedShardForceEndPlan,
    max_payload: usize,
) -> Result<ShardForceEndPlanResponse, ForceEndPlanError> {
    let destroyed = parsed.destroyed_node;
    let Some(node_view) = view.nodes.get(&destroyed.node) else {
        return Err(ForceEndPlanError::Rejected(Rejected::UnknownNode));
    };
    if view.incarnation(destroyed.node) != Some(destroyed) {
        return Err(ForceEndPlanError::Rejected(Rejected::StaleIncarnation {
            current: node_view.boot,
        }));
    }
    if node_view.up {
        return Err(ForceEndPlanError::NodeIsUp {
            node: destroyed.node,
        });
    }

    let gone_set: BTreeSet<NodeId> = [destroyed.node].into_iter().collect();
    let destroyed_str = destroyed.to_string();
    let active_gen = view.active_generation();
    let live_viable_nodes: HashSet<NodeId> = view
        .nodes
        .iter()
        .filter(|(id, n)| {
            !view.cluster.destroyed.contains(id)
                && n.up
                && matches!(n.state, NodeState::Active | NodeState::Draining)
                && view.incarnation(**id).is_some_and(|boot| {
                    !view.is_banned(boot) && active_gen.is_none_or(|g| boot.generation == g)
                })
        })
        .map(|(id, _)| *id)
        .collect();

    let mut entries: Vec<ForceEndPlanEntry> = Vec::new();
    let mut excluded: Vec<ForceEndPlanExcluded> = Vec::new();
    let mut last_included_shard: Option<u32> = None;
    let mut next_after_shard: Option<u32> = None;

    let matching_shards: Vec<&ShardView> = view
        .shards
        .iter()
        .map(std::sync::Arc::as_ref)
        .filter(|s| parsed.after_shard.is_none_or(|a| s.shard.0 > a))
        .collect();

    for (shard_idx, shard) in matching_shards.iter().enumerate() {
        let mut shard_entries: Vec<ForceEndPlanEntry> = Vec::new();
        let mut shard_excluded: Vec<ForceEndPlanExcluded> = Vec::new();
        let shard_id = shard.shard.0;

        for epoch in &shard.epochs {
            if epoch.phase == Phase::Open {
                continue;
            }
            if epoch.phase == Phase::Recovered {
                // Fast zero-allocation skip for recovered epochs that do not
                // mention the destroyed node, have no retained offsets, or
                // have a live viable copy covering the entire retained window.
                let destroyed_mentioned = epoch.locations.iter().any(|c| c.node == destroyed.node)
                    || epoch.replicas.iter().any(|m| m.node == destroyed.node);
                if !destroyed_mentioned {
                    continue;
                }
                let Some(decision) = epoch.decision.as_ref() else {
                    shard_excluded.push(ForceEndPlanExcluded {
                        generation: epoch.key.generation.to_string(),
                        shard: shard_id,
                        epoch: epoch.key.epoch.get(),
                        phase: phase_str(Phase::Recovered).to_owned(),
                        reason: "missing_decision".to_owned(),
                        detail: "recovered epoch has no recorded decision in the registry view"
                            .to_owned(),
                    });
                    continue;
                };
                if decision.end <= epoch.floor {
                    continue;
                }
                if let Some(first_retained) = epoch.floor.next()
                    && epoch.locations.iter().any(|loc| {
                        loc.node != destroyed.node
                            && live_viable_nodes.contains(&loc.node)
                            && loc.range.first() <= first_retained
                            && loc.range.last() >= decision.end
                    })
                {
                    continue;
                }

                let stretches = retained(epoch.floor, decision.end, &decision.losses);
                if stretches.is_empty() {
                    continue;
                }
                let live_other_holders = union(
                    epoch
                        .locations
                        .iter()
                        .filter(|c| c.node != destroyed.node && live_viable_nodes.contains(&c.node))
                        .map(|c| c.range)
                        .collect(),
                );
                let unviable_ranges = without(&stretches, &live_other_holders);
                if unviable_ranges.is_empty() {
                    continue;
                }

                let mut other_holder_ranges: Vec<OffsetRange> = Vec::new();
                let mut d_holder_ranges: Vec<OffsetRange> = Vec::new();
                for copy in epoch.copies() {
                    if copy.node == destroyed.node {
                        d_holder_ranges.push(copy.range);
                    } else if !view.cluster.destroyed.contains(&copy.node) {
                        other_holder_ranges.push(copy.range);
                    }
                }
                let other_holders = union(other_holder_ranges);
                let d_holders = union(d_holder_ranges);
                let unheld_by_others = without(&stretches, &other_holders);
                let no_holder_ranges = without(&unheld_by_others, &d_holders);
                let sole_d_ranges = without(&unheld_by_others, &no_holder_ranges);
                let shared_unviable_all = without(
                    &without(&unviable_ranges, &sole_d_ranges),
                    &no_holder_ranges,
                );
                // Restrict shared unviable ranges to those that `destroyed`
                // itself holds on record.
                let shared_unviable_ranges = without(
                    &shared_unviable_all,
                    &without(&shared_unviable_all, &d_holders),
                );
                if sole_d_ranges.is_empty() && shared_unviable_ranges.is_empty() {
                    continue;
                }

                let mut other_missing_set: BTreeSet<NodeId> = BTreeSet::new();
                for r in &shared_unviable_ranges {
                    for holder in epoch.may_hold(*r) {
                        if holder != destroyed.node && !view.cluster.destroyed.contains(&holder) {
                            other_missing_set.insert(holder);
                        }
                    }
                }
                let other_missing_holders: Vec<NodeId> = other_missing_set.into_iter().collect();

                let gen_str = epoch.key.generation.to_string();
                let epoch_num = epoch.key.epoch.get();

                if sole_d_ranges.is_empty() {
                    let missing_nodes = describe_missing_gone(view, &other_missing_holders);
                    let mut detail = format!(
                        "for range(s) [{}]: {}",
                        format_core_offset_ranges(&shared_unviable_ranges),
                        format_missing_gone_description(true, &missing_nodes)
                    );
                    if !epoch.stopped {
                        detail.push_str(&format!(
                            "; sequencer stop evidence is not yet recorded (run confirm-stop first for sequencer {})",
                            epoch.sequencer
                        ));
                    }
                    shard_excluded.push(ForceEndPlanExcluded {
                        generation: gen_str,
                        shard: shard_id,
                        epoch: epoch_num,
                        phase: phase_str(Phase::Recovered).to_owned(),
                        reason: "needs_other_holders".to_owned(),
                        detail,
                    });
                    continue;
                }

                let last_step = u32::try_from(sole_d_ranges.len().saturating_sub(1)).ok();
                if last_step
                    .and_then(|d| decision.version.checked_add(d))
                    .is_none()
                {
                    shard_excluded.push(ForceEndPlanExcluded {
                        generation: gen_str,
                        shard: shard_id,
                        epoch: epoch_num,
                        phase: phase_str(Phase::Recovered).to_owned(),
                        reason: "decision_version_overflow".to_owned(),
                        detail: format!(
                            "decision version {} cannot chain {} forced-loss entries without overflowing u32",
                            decision.version,
                            sole_d_ranges.len()
                        ),
                    });
                    continue;
                }

                let mut sim_losses = decision.losses.clone();
                let mut notes = Vec::new();
                if !shared_unviable_ranges.is_empty() && !other_missing_holders.is_empty() {
                    let missing_nodes = describe_missing_gone(view, &other_missing_holders);
                    notes.push(format!(
                        "range(s) [{}] also require naming other holder(s): {}",
                        format_core_offset_ranges(&shared_unviable_ranges),
                        format_missing_gone_description(true, &missing_nodes)
                    ));
                }
                if !epoch.stopped {
                    notes.push(format!(
                        "sequencer stop evidence is not yet recorded; run confirm-stop first before applying this entry (autobus shard confirm-stop {shard_id} --generation {gen_str} --epoch {epoch_num} --sequencer {} --confirm-fenced --reason <TEXT>)",
                        epoch.sequencer
                    ));
                }
                for (idx, range) in sole_d_ranges.into_iter().enumerate() {
                    let ver = decision
                        .version
                        .checked_add(idx as u32)
                        .expect("checked above");
                    sim_losses.push(LossRange::bounded(range));
                    sim_losses.sort_unstable();
                    let surviving_ranges: Vec<OffsetRangeInfo> =
                        retained(epoch.floor, decision.end, &sim_losses)
                            .into_iter()
                            .map(OffsetRangeInfo::from)
                            .collect();
                    shard_entries.push(ForceEndPlanEntry {
                        generation: gen_str.clone(),
                        shard: shard_id,
                        epoch: epoch_num,
                        expected_state: phase_str(Phase::Recovered).to_owned(),
                        decision_version: Some(ver),
                        decided_end: Some(decision.end.get()),
                        reviewed: None,
                        loss_range: Some(OffsetRangeInfo::from(range)),
                        surviving_ranges,
                        proposed_losses: vec![LossRangeInfo {
                            first: range.first().get(),
                            last: Some(range.last().get()),
                        }],
                        gone: vec![destroyed_str.clone()],
                        notes: notes.clone(),
                    });
                }
                continue;
            }

            let is_member = epoch.replicas.iter().any(|m| {
                m.node == destroyed.node
                    && (m.generation != destroyed.generation || m.boot_slot <= destroyed.boot_slot)
            });
            let is_copy_holder = epoch.phase == Phase::Decided
                && epoch.copies().iter().any(|c| c.node == destroyed.node);
            if !is_member && !is_copy_holder {
                continue;
            }
            let gen_str = epoch.key.generation.to_string();
            let epoch_num = epoch.key.epoch.get();

            match epoch.phase {
                Phase::Closing => {
                    if view.cluster.destroyed.contains(&destroyed.node) {
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Closing).to_owned(),
                            reason: "already_destroyed".to_owned(),
                            detail: "node was already declared destroyed in cluster recovery; ordinary recovery does not wait for it".to_owned(),
                        });
                        continue;
                    }
                    shard_excluded.push(ForceEndPlanExcluded {
                        generation: gen_str,
                        shard: shard_id,
                        epoch: epoch_num,
                        phase: phase_str(Phase::Closing).to_owned(),
                        reason: "no_fence".to_owned(),
                        detail: "no applied fence on record (ForceEnd requires an applied fence; wait for a surviving member to fence, or use abandon-epoch individually if all original members are permanently destroyed)".to_owned(),
                    });
                }
                Phase::Fenced => {
                    if view.cluster.destroyed.contains(&destroyed.node) {
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Fenced).to_owned(),
                            reason: "already_destroyed".to_owned(),
                            detail: "node was already declared destroyed in cluster recovery; ordinary recovery does not wait for it".to_owned(),
                        });
                        continue;
                    }
                    if epoch
                        .evidence_of(destroyed.node)
                        .is_some_and(|m| m.tail.is_some())
                    {
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Fenced).to_owned(),
                            reason: "already_reported".to_owned(),
                            detail: "destroyed node already has a tail report on record; it does not block ordinary decision".to_owned(),
                        });
                        continue;
                    }
                    if epoch
                        .end_with([], &view.cluster.destroyed, view.active_generation())
                        .is_ok()
                    {
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Fenced).to_owned(),
                            reason: "has_ordinary_path".to_owned(),
                            detail: "evidence already on record suffices for ordinary recovery to decide this epoch".to_owned(),
                        });
                        continue;
                    }
                    match view.review(epoch, &gone_set) {
                        Ok(reviewed) => {
                            let surviving_ranges: Vec<OffsetRangeInfo> =
                                retained(Offset::ZERO, reviewed.end, &reviewed.losses)
                                    .into_iter()
                                    .map(OffsetRangeInfo::from)
                                    .collect();
                            let proposed_losses: Vec<LossRangeInfo> = reviewed
                                .losses
                                .iter()
                                .copied()
                                .map(LossRangeInfo::from)
                                .collect();
                            let mut notes = Vec::new();
                            if !reviewed.losses.is_empty() && !epoch.stopped {
                                notes.push(
                                    "sequencer stop evidence is not yet recorded; confirm-stop will still be required before recovery completes"
                                        .to_owned(),
                                );
                            }
                            shard_entries.push(ForceEndPlanEntry {
                                generation: gen_str,
                                shard: shard_id,
                                epoch: epoch_num,
                                expected_state: phase_str(Phase::Fenced).to_owned(),
                                decision_version: None,
                                decided_end: None,
                                reviewed: Some(ReviewedEndInfo {
                                    end: reviewed.end.get(),
                                    losses: proposed_losses.clone(),
                                }),
                                loss_range: None,
                                surviving_ranges,
                                proposed_losses,
                                gone: vec![destroyed_str.clone()],
                                notes,
                            });
                        }
                        Err(Rejected::IncompleteEvidence { missing }) => {
                            let missing_nodes = describe_missing_gone(view, &missing);
                            shard_excluded.push(ForceEndPlanExcluded {
                                generation: gen_str,
                                shard: shard_id,
                                epoch: epoch_num,
                                phase: phase_str(Phase::Fenced).to_owned(),
                                reason: "needs_other_members".to_owned(),
                                detail: format_missing_gone_description(false, &missing_nodes),
                            });
                        }
                        Err(other) => {
                            let env = crate::envelope::ErrorEnvelope::from_rejected(other);
                            shard_excluded.push(ForceEndPlanExcluded {
                                generation: gen_str,
                                shard: shard_id,
                                epoch: epoch_num,
                                phase: phase_str(Phase::Fenced).to_owned(),
                                reason: "review_refused".to_owned(),
                                detail: format!(
                                    "epoch review refused ({}): {}",
                                    env.error.reason, env.error.description
                                ),
                            });
                        }
                    }
                }
                Phase::Decided => {
                    let Some(decision) = epoch.decision.as_ref() else {
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Decided).to_owned(),
                            reason: "missing_decision".to_owned(),
                            detail: "decided epoch has no recorded decision in the registry view"
                                .to_owned(),
                        });
                        continue;
                    };
                    let stretches = retained(epoch.repair_from(), decision.end, &decision.losses);
                    if stretches.is_empty() {
                        let (reason, detail) = if !decision.losses.is_empty() && !epoch.stopped {
                            (
                                "awaiting_stop",
                                "all retained stretches are covered; epoch is waiting for sequencer stop evidence (confirm-stop), not force-end",
                            )
                        } else {
                            (
                                "has_ordinary_path",
                                "no repair stretches remain; ordinary recovery can complete without loss",
                            )
                        };
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Decided).to_owned(),
                            reason: reason.to_owned(),
                            detail: detail.to_owned(),
                        });
                        continue;
                    }

                    let mut other_holder_ranges: Vec<OffsetRange> = Vec::new();
                    let mut live_other_holder_ranges: Vec<OffsetRange> = Vec::new();
                    let mut d_holder_ranges: Vec<OffsetRange> = Vec::new();
                    for copy in epoch.copies() {
                        if copy.node == destroyed.node {
                            d_holder_ranges.push(copy.range);
                        } else if !view.cluster.destroyed.contains(&copy.node) {
                            other_holder_ranges.push(copy.range);
                            if live_viable_nodes.contains(&copy.node) {
                                live_other_holder_ranges.push(copy.range);
                            }
                        }
                    }
                    let other_holders = union(other_holder_ranges);
                    let live_other_holders = union(live_other_holder_ranges);
                    let d_holders = union(d_holder_ranges);
                    let unheld_by_others = without(&stretches, &other_holders);
                    let no_holder_ranges = without(&unheld_by_others, &d_holders);
                    let sole_d_ranges = without(&unheld_by_others, &no_holder_ranges);
                    let unviable_ranges = without(&stretches, &live_other_holders);
                    let shared_unviable_ranges = without(
                        &without(&unviable_ranges, &sole_d_ranges),
                        &no_holder_ranges,
                    );
                    let mut other_missing_set: BTreeSet<NodeId> = BTreeSet::new();
                    for r in &shared_unviable_ranges {
                        for holder in epoch.may_hold(*r) {
                            if holder != destroyed.node && !view.cluster.destroyed.contains(&holder)
                            {
                                other_missing_set.insert(holder);
                            }
                        }
                    }
                    let other_missing_holders: Vec<NodeId> =
                        other_missing_set.into_iter().collect();

                    let surviving_members = epoch
                        .replicas
                        .iter()
                        .filter(|m| {
                            m.node != destroyed.node
                                && !view.cluster.destroyed.contains(&m.node)
                                && view.nodes.get(&m.node).is_some_and(|n| {
                                    matches!(n.state, NodeState::Active | NodeState::Draining)
                                        && view
                                            .incarnation(m.node)
                                            .is_some_and(|boot| !view.is_banned(boot))
                                })
                        })
                        .count();
                    let spare_storage = view
                        .nodes
                        .iter()
                        .filter(|(id, n)| {
                            let id = **id;
                            id != destroyed.node
                                && !view.cluster.destroyed.contains(&id)
                                && epoch.replica(id).is_none()
                                && n.state == NodeState::Active
                                && n.weight > 0
                                && n.roles.contains(Roles::STORAGE)
                                && view
                                    .incarnation(id)
                                    .is_some_and(|boot| !view.is_banned(boot))
                        })
                        .count();
                    let other_can_keep_data = view.nodes.iter().any(|(id, n)| {
                        let id = *id;
                        id != destroyed.node && node_can_keep_data(view, epoch, id, n)
                    });

                    if sole_d_ranges.is_empty() && no_holder_ranges.is_empty() {
                        if !shared_unviable_ranges.is_empty() && !other_missing_holders.is_empty() {
                            let missing_nodes = describe_missing_gone(view, &other_missing_holders);
                            shard_excluded.push(ForceEndPlanExcluded {
                                generation: gen_str,
                                shard: shard_id,
                                epoch: epoch_num,
                                phase: phase_str(Phase::Decided).to_owned(),
                                reason: "needs_other_holders".to_owned(),
                                detail: format!(
                                    "for range(s) [{}]: {}",
                                    format_core_offset_ranges(&shared_unviable_ranges),
                                    format_missing_gone_description(true, &missing_nodes)
                                ),
                            });
                            continue;
                        }
                        let (reason, detail) = if surviving_members + spare_storage
                            >= epoch.replicas.len()
                        {
                            (
                                "has_ordinary_path",
                                "all remaining repair stretches have surviving holder(s) and spare storage nodes can complete recovery without loss",
                            )
                        } else {
                            (
                                "needs_replacement_storage",
                                "all remaining repair stretches have surviving holder(s); join a replacement storage node to complete recovery without loss",
                            )
                        };
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Decided).to_owned(),
                            reason: reason.to_owned(),
                            detail: detail.to_owned(),
                        });
                        continue;
                    }

                    let wait_ms = view.cluster.settings.recovery_takeover_timeout_ms;
                    let elapsed_ms = view.time_ms.saturating_sub(epoch.last_transition_ms);
                    if other_can_keep_data && elapsed_ms < wait_ms {
                        let remaining_s = (wait_ms - elapsed_ms).div_ceil(1_000);
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Decided).to_owned(),
                            reason: "recovery_searching".to_owned(),
                            detail: format!(
                                "recovery is still looking for a copy, try again after {remaining_s} s"
                            ),
                        });
                        continue;
                    }

                    let other_down_nodes = down_candidate_nodes(view, epoch, Some(destroyed.node));

                    if sole_d_ranges.is_empty() {
                        let first_unheld = no_holder_ranges[0];
                        let mut detail = format!(
                            "nobody is on record for repair stretch(es) [{}] in the registry view; declare lost without --gone via: autobus shard force-end {shard_id} --generation {gen_str} --epoch {epoch_num} --expected-state decided --decision-version {} --loss-range {first_unheld} --accept-loss",
                            format_core_offset_ranges(&no_holder_ranges),
                            decision.version,
                        );
                        if let Some(down_note) = format_unheld_down_nodes_warning(&other_down_nodes)
                        {
                            detail.push_str("; ");
                            detail.push_str(&down_note);
                        }
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Decided).to_owned(),
                            reason: "no_holder_on_record".to_owned(),
                            detail,
                        });
                        continue;
                    }

                    let last_step = u32::try_from(sole_d_ranges.len().saturating_sub(1)).ok();
                    if last_step
                        .and_then(|d| decision.version.checked_add(d))
                        .is_none()
                    {
                        shard_excluded.push(ForceEndPlanExcluded {
                            generation: gen_str,
                            shard: shard_id,
                            epoch: epoch_num,
                            phase: phase_str(Phase::Decided).to_owned(),
                            reason: "decision_version_overflow".to_owned(),
                            detail: format!(
                                "decision version {} cannot chain {} forced-loss entries without overflowing u32",
                                decision.version,
                                sole_d_ranges.len()
                            ),
                        });
                        continue;
                    }

                    let mut sim_losses = decision.losses.clone();
                    let mut notes = Vec::new();
                    if other_can_keep_data {
                        notes.push(
                            "other storage nodes exist that may hold an unrecorded copy from an earlier recovery attempt; verify recovery is no longer searching before applying"
                                .to_owned(),
                        );
                    }
                    if !shared_unviable_ranges.is_empty() && !other_missing_holders.is_empty() {
                        let missing_nodes = describe_missing_gone(view, &other_missing_holders);
                        notes.push(format!(
                            "range(s) [{}] also require naming other holder(s): {}",
                            format_core_offset_ranges(&shared_unviable_ranges),
                            format_missing_gone_description(true, &missing_nodes)
                        ));
                    }
                    if !no_holder_ranges.is_empty() {
                        let first_unheld = no_holder_ranges[0];
                        let next_ver = decision.version.saturating_add(sole_d_ranges.len() as u32);
                        let mut note = format!(
                            "nobody is on record for repair stretch(es) [{}] in the registry view; declare lost without --gone via: autobus shard force-end {shard_id} --generation {gen_str} --epoch {epoch_num} --expected-state decided --decision-version {next_ver} --loss-range {first_unheld} --accept-loss",
                            format_core_offset_ranges(&no_holder_ranges),
                        );
                        if let Some(down_note) = format_unheld_down_nodes_warning(&other_down_nodes)
                        {
                            note.push_str("; ");
                            note.push_str(&down_note);
                        }
                        notes.push(note);
                    } else if let Some(down_note) =
                        format_unheld_down_nodes_warning(&other_down_nodes)
                    {
                        notes.push(down_note);
                    }
                    if !epoch.stopped {
                        notes.push(
                            "sequencer stop evidence is not yet recorded; confirm-stop will still be required before recovery completes"
                                .to_owned(),
                        );
                    }
                    for (idx, range) in sole_d_ranges.into_iter().enumerate() {
                        let ver = decision
                            .version
                            .checked_add(idx as u32)
                            .expect("checked above");
                        sim_losses.push(LossRange::bounded(range));
                        sim_losses.sort_unstable();
                        let surviving_ranges: Vec<OffsetRangeInfo> =
                            retained(Offset::ZERO, decision.end, &sim_losses)
                                .into_iter()
                                .map(OffsetRangeInfo::from)
                                .collect();
                        shard_entries.push(ForceEndPlanEntry {
                            generation: gen_str.clone(),
                            shard: shard_id,
                            epoch: epoch_num,
                            expected_state: phase_str(Phase::Decided).to_owned(),
                            decision_version: Some(ver),
                            decided_end: Some(decision.end.get()),
                            reviewed: None,
                            loss_range: Some(OffsetRangeInfo::from(range)),
                            surviving_ranges,
                            proposed_losses: vec![LossRangeInfo {
                                first: range.first().get(),
                                last: Some(range.last().get()),
                            }],
                            gone: vec![destroyed_str.clone()],
                            notes: notes.clone(),
                        });
                    }
                }
                Phase::Open | Phase::Recovered => {}
            }
        }

        if shard_entries.is_empty() && shard_excluded.is_empty() {
            last_included_shard = Some(shard.shard.0);
            continue;
        }

        let has_more_shards = shard_idx + 1 < matching_shards.len();
        let reserve = if has_more_shards {
            PLAN_CURSOR_JSON_RESERVE
        } else {
            0
        };
        let mut candidate_entries = entries.clone();
        candidate_entries.extend(shard_entries.iter().cloned());
        let mut candidate_excluded = excluded.clone();
        candidate_excluded.extend(shard_excluded.iter().cloned());
        let candidate = ShardForceEndPlanResponse {
            dry_run: true,
            cluster_id: view.cluster.cluster_id.to_string(),
            applied_slot: view.applied.0,
            destroyed_node: destroyed_str.clone(),
            entries: candidate_entries,
            excluded: candidate_excluded,
            next_after_shard: None,
        };
        let encoded_len = serde_json::to_vec(&candidate)
            .expect("ShardForceEndPlanResponse serialization cannot fail")
            .len();
        if encoded_len + reserve > max_payload {
            if entries.is_empty() && excluded.is_empty() {
                return Err(ForceEndPlanError::TooLarge {
                    required_bytes: (encoded_len + reserve) as u64,
                });
            }
            next_after_shard = last_included_shard;
            break;
        }
        entries.extend(shard_entries);
        excluded.extend(shard_excluded);
        last_included_shard = Some(shard.shard.0);
    }

    let resp = ShardForceEndPlanResponse {
        dry_run: true,
        cluster_id: view.cluster.cluster_id.to_string(),
        applied_slot: view.applied.0,
        destroyed_node: destroyed_str,
        entries,
        excluded,
        next_after_shard,
    };
    let final_len = serde_json::to_vec(&resp)
        .expect("ShardForceEndPlanResponse serialization cannot fail")
        .len();
    if final_len > max_payload {
        return Err(ForceEndPlanError::TooLarge {
            required_bytes: final_len as u64,
        });
    }
    Ok(resp)
}

/// Computes a preflight `$AB.API.SHARD.FORCE_END` review from `view` using
/// [`EpochView::review`] (for fenced epochs) and [`EpochView::may_hold`] (for
/// decided or recovered epochs). Nothing is proposed or mutated.
pub fn build_force_end_review(
    view: &RegistryView,
    parsed: &ParsedShardForceEnd,
) -> Result<ShardForceEndResponse, ForceEndReviewError> {
    let Some(shard_view) = view.shard(parsed.key.shard) else {
        return Err(ForceEndReviewError::Rejected(Rejected::UnknownEpoch));
    };
    let Some(epoch) = shard_view.epoch(parsed.key) else {
        if view.trimmed(parsed.key) == Some(Trimmed::Whole)
            && let Some(floor) = shard_view.floor()
        {
            return Err(ForceEndReviewError::Rejected(Rejected::Trimmed { floor }));
        }
        return Err(ForceEndReviewError::Rejected(Rejected::UnknownEpoch));
    };
    let cur_version = epoch.decision.as_ref().map(|d| d.version);
    if !matches!(
        epoch.phase,
        Phase::Fenced | Phase::Decided | Phase::Recovered
    ) || (epoch.phase, cur_version) != (parsed.expect.phase, parsed.expect.version)
    {
        return Err(ForceEndReviewError::Rejected(Rejected::WrongState {
            phase: epoch.phase,
            version: cur_version,
        }));
    }

    for holder in &parsed.gone {
        let Some(node) = view.nodes.get(&holder.node) else {
            return Err(ForceEndReviewError::Rejected(Rejected::UnknownNode));
        };
        if view.incarnation(holder.node) != Some(*holder) {
            return Err(ForceEndReviewError::Rejected(Rejected::StaleIncarnation {
                current: node.boot,
            }));
        }
    }

    let gone_nodes: BTreeSet<NodeId> = parsed.gone.iter().map(|h| h.node).collect();
    let gone_strings: Vec<String> = parsed.gone.iter().map(ToString::to_string).collect();

    match epoch.phase {
        Phase::Fenced => match view.review(epoch, &gone_nodes) {
            Ok(reviewed) => Ok(ShardForceEndResponse {
                dry_run: true,
                shard: parsed.key.shard.0,
                generation: parsed.key.generation.to_string(),
                epoch: parsed.key.epoch.get(),
                phase: phase_str(Phase::Fenced).to_owned(),
                decision_version: None,
                end: Some(reviewed.end.get()),
                loss_range: None,
                losses: reviewed
                    .losses
                    .iter()
                    .copied()
                    .map(LossRangeInfo::from)
                    .collect(),
                gone: gone_strings,
                unheld_down_nodes: Vec::new(),
                holders: Vec::new(),
                warnings: Vec::new(),
                stop_required_sequencer: None,
            }),
            Err(Rejected::IncompleteEvidence { missing }) => {
                Err(ForceEndReviewError::MissingGone {
                    range_form: false,
                    missing: describe_missing_gone(view, &missing),
                })
            }
            Err(other) => Err(ForceEndReviewError::Rejected(other)),
        },
        Phase::Decided | Phase::Recovered => {
            let range = parsed
                .range
                .ok_or(ForceEndReviewError::Rejected(Rejected::Invalid))?;
            let decision = epoch
                .decision
                .as_ref()
                .ok_or(ForceEndReviewError::Rejected(Rejected::WrongState {
                    phase: epoch.phase,
                    version: None,
                }))?;
            if range.first() <= epoch.floor {
                return Err(ForceEndReviewError::Rejected(Rejected::Trimmed {
                    floor: LogPoint {
                        generation: epoch.key.generation,
                        epoch: epoch.key.epoch,
                        offset: epoch.floor,
                    },
                }));
            }
            let overlaps = |loss: &LossRange| {
                loss.first() <= range.last() && loss.last().is_none_or(|last| range.first() <= last)
            };
            if range.last() > decision.end {
                return Err(ForceEndReviewError::InvalidRange(format!(
                    "loss range {range} exceeds decided end {}",
                    decision.end.get()
                )));
            }
            if decision.losses.iter().any(overlaps) {
                return Err(ForceEndReviewError::InvalidRange(format!(
                    "loss range {range} overlaps an existing loss declaration"
                )));
            }
            let required = epoch.may_hold(range);
            let missing: Vec<NodeId> = required
                .into_iter()
                .filter(|node| !gone_nodes.contains(node) && !view.cluster.destroyed.contains(node))
                .collect();
            if !missing.is_empty() {
                return Err(ForceEndReviewError::MissingGone {
                    range_form: true,
                    missing: describe_missing_gone(view, &missing),
                });
            }
            let mut resulting_losses = decision.losses.clone();
            resulting_losses.push(LossRange::bounded(range));
            resulting_losses.sort_unstable();
            let unheld_down_nodes = if parsed.gone.is_empty() {
                down_candidate_nodes(view, epoch, None)
            } else {
                Vec::new()
            };
            Ok(ShardForceEndResponse {
                dry_run: true,
                shard: parsed.key.shard.0,
                generation: parsed.key.generation.to_string(),
                epoch: parsed.key.epoch.get(),
                phase: phase_str(epoch.phase).to_owned(),
                decision_version: Some(decision.version),
                end: Some(decision.end.get()),
                loss_range: Some(OffsetRangeInfo::from(range)),
                losses: resulting_losses
                    .into_iter()
                    .map(LossRangeInfo::from)
                    .collect(),
                gone: gone_strings,
                unheld_down_nodes,
                holders: Vec::new(),
                warnings: Vec::new(),
                stop_required_sequencer: (!epoch.stopped).then(|| epoch.sequencer.to_string()),
            })
        }
        Phase::Open | Phase::Closing => unreachable!("filtered above"),
    }
}

/// Validates a decided/recovered range `$AB.API.SHARD.FORCE_END` preview
/// request against `view` before waiting on `Backend::who_has`.
///
/// Unlike [`build_force_end_review`], this allows `parsed.gone` to be empty so
/// the preview can query `who_has` and name the required incarnations in its
/// answer.
pub fn validate_force_end_range_preview(
    view: &RegistryView,
    parsed: &ParsedShardForceEnd,
) -> Result<(), ForceEndReviewError> {
    let Some(shard_view) = view.shard(parsed.key.shard) else {
        return Err(ForceEndReviewError::Rejected(Rejected::UnknownEpoch));
    };
    let Some(epoch) = shard_view.epoch(parsed.key) else {
        if view.trimmed(parsed.key) == Some(Trimmed::Whole)
            && let Some(floor) = shard_view.floor()
        {
            return Err(ForceEndReviewError::Rejected(Rejected::Trimmed { floor }));
        }
        return Err(ForceEndReviewError::Rejected(Rejected::UnknownEpoch));
    };
    let cur_version = epoch.decision.as_ref().map(|d| d.version);
    if !matches!(epoch.phase, Phase::Decided | Phase::Recovered)
        || (epoch.phase, cur_version) != (parsed.expect.phase, parsed.expect.version)
    {
        return Err(ForceEndReviewError::Rejected(Rejected::WrongState {
            phase: epoch.phase,
            version: cur_version,
        }));
    }
    for holder in &parsed.gone {
        let Some(node) = view.nodes.get(&holder.node) else {
            return Err(ForceEndReviewError::Rejected(Rejected::UnknownNode));
        };
        if view.incarnation(holder.node) != Some(*holder) {
            return Err(ForceEndReviewError::Rejected(Rejected::StaleIncarnation {
                current: node.boot,
            }));
        }
    }
    let range = parsed
        .range
        .ok_or(ForceEndReviewError::Rejected(Rejected::Invalid))?;
    let decision = epoch
        .decision
        .as_ref()
        .ok_or(ForceEndReviewError::Rejected(Rejected::WrongState {
            phase: epoch.phase,
            version: None,
        }))?;
    if range.first() <= epoch.floor {
        return Err(ForceEndReviewError::Rejected(Rejected::Trimmed {
            floor: LogPoint {
                generation: epoch.key.generation,
                epoch: epoch.key.epoch,
                offset: epoch.floor,
            },
        }));
    }
    let overlaps = |loss: &LossRange| {
        loss.first() <= range.last() && loss.last().is_none_or(|last| range.first() <= last)
    };
    if range.last() > decision.end {
        return Err(ForceEndReviewError::InvalidRange(format!(
            "loss range {range} exceeds decided end {}",
            decision.end.get()
        )));
    }
    if decision.losses.iter().any(overlaps) {
        return Err(ForceEndReviewError::InvalidRange(format!(
            "loss range {range} overlaps an existing loss declaration"
        )));
    }
    Ok(())
}

/// Evaluates `Backend::who_has` results for `range` in `key` against `view`.
///
/// Fails closed:
/// - Any holder on record for the kept portion of `range` that is missing from
///   `holdings` is treated as `"no_answer"`.
/// - If any answering holder still holds one or more offsets in `range`,
///   returns [`ForceEndReviewError::StillHeld`] naming every holder's status
///   and the unheld sub-ranges (unless an up holder was silent).
/// - If no answering holder holds offsets in `range` and any up holder did not
///   answer, returns [`ForceEndReviewError::HolderNoAnswer`].
pub fn evaluate_range_holdings(
    view: &RegistryView,
    key: EpochKey,
    range: OffsetRange,
    holdings: &[Holding],
) -> Result<Vec<HolderCheckInfo>, ForceEndReviewError> {
    let mut expected: BTreeSet<NodeId> = view
        .epoch(key)
        .filter(|epoch| epoch.decision.is_some())
        .map(|epoch| {
            epoch
                .kept(vec![range])
                .iter()
                .flat_map(|part| epoch.may_hold(*part))
                .collect()
        })
        .unwrap_or_default();

    let mut by_node: BTreeMap<NodeId, Option<Vec<OffsetRange>>> = BTreeMap::new();
    for h in holdings {
        expected.insert(h.node);
        by_node.insert(h.node, h.has.clone());
    }

    let mut holders = Vec::with_capacity(expected.len());
    let mut held_all = Vec::new();
    let mut any_held = false;
    let mut any_up_silent = false;

    for node in expected {
        let up = view.nodes.get(&node).is_some_and(|n| n.up);
        let incarnation = view.incarnation(node).map(|inc| inc.to_string());
        let answer = by_node.get(&node).and_then(|opt| opt.as_ref());
        let (status, has_ranges) = match answer {
            None => {
                if up {
                    any_up_silent = true;
                }
                ("no_answer".to_owned(), Vec::new())
            }
            Some(parts) => {
                let clipped = union(
                    parts
                        .iter()
                        .filter_map(|part| intersect(*part, range))
                        .collect(),
                );
                if clipped.is_empty() {
                    ("none".to_owned(), Vec::new())
                } else {
                    any_held = true;
                    held_all.extend(clipped.iter().copied());
                    let status = if without(&[range], &clipped).is_empty() {
                        "all"
                    } else {
                        "parts"
                    };
                    let infos = clipped.into_iter().map(OffsetRangeInfo::from).collect();
                    (status.to_owned(), infos)
                }
            }
        };
        holders.push(HolderCheckInfo {
            node_id: node.0,
            incarnation,
            up,
            status,
            has_ranges,
        });
    }

    if any_held {
        let held_union = union(held_all);
        let unheld_ranges = if any_up_silent {
            Vec::new()
        } else {
            without(&[range], &held_union)
                .into_iter()
                .map(OffsetRangeInfo::from)
                .collect()
        };
        return Err(ForceEndReviewError::StillHeld {
            range,
            holders,
            unheld_ranges,
        });
    }

    if any_up_silent {
        return Err(ForceEndReviewError::HolderNoAnswer { range, holders });
    }

    Ok(holders)
}

/// Builds a decided/recovered range `$AB.API.SHARD.FORCE_END` preview from
/// `view` and `Backend::who_has` results.
///
/// - Refuses if any holder still has records of `range` (`StillHeld`) or if an
///   up holder did not say (`HolderNoAnswer`).
/// - Allows empty `parsed.gone`, populating `gone` with every holder on
///   record's current incarnation so the operator does not have to look them up.
/// - Emits a plain warning for every down holder that did not answer.
pub fn build_force_end_range_review(
    view: &RegistryView,
    parsed: &ParsedShardForceEnd,
    holdings: &[Holding],
) -> Result<ShardForceEndResponse, ForceEndReviewError> {
    validate_force_end_range_preview(view, parsed)?;
    let epoch = view
        .epoch(parsed.key)
        .ok_or(ForceEndReviewError::Rejected(Rejected::UnknownEpoch))?;
    let decision = epoch
        .decision
        .as_ref()
        .ok_or(ForceEndReviewError::Rejected(Rejected::WrongState {
            phase: epoch.phase,
            version: None,
        }))?;
    let range = parsed
        .range
        .ok_or(ForceEndReviewError::Rejected(Rejected::Invalid))?;

    let holders = evaluate_range_holdings(view, parsed.key, range, holdings)?;

    let required: BTreeSet<NodeId> = epoch
        .may_hold(range)
        .into_iter()
        .filter(|node| !view.cluster.destroyed.contains(node))
        .collect();
    let gone_strings: Vec<String> = if parsed.gone.is_empty() {
        let mut suggested = Vec::with_capacity(required.len());
        for node in &required {
            let inc = view
                .incarnation(*node)
                .ok_or(ForceEndReviewError::Rejected(Rejected::StaleIncarnation {
                    current: None,
                }))?;
            suggested.push(inc.to_string());
        }
        suggested
    } else {
        let gone_nodes: BTreeSet<NodeId> = parsed.gone.iter().map(|h| h.node).collect();
        let missing: Vec<NodeId> = required
            .iter()
            .copied()
            .filter(|node| !gone_nodes.contains(node))
            .collect();
        if !missing.is_empty() {
            return Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: describe_missing_gone(view, &missing),
            });
        }
        parsed.gone.iter().map(ToString::to_string).collect()
    };

    let warnings: Vec<String> = holders
        .iter()
        .filter(|h| {
            h.status == "no_answer"
                && !h.up
                && !view.cluster.destroyed.contains(&NodeId(h.node_id))
        })
        .map(|h| match h.incarnation.as_deref() {
            Some(inc) => format!(
                "node {} ({inc}) is down and did not say; nobody knows what it has of {range}, and what it holds of {range} is given up with the rest if it comes back",
                h.node_id
            ),
            None => format!(
                "node {} is down and did not say; nobody knows what it has of {range}, and what it holds of {range} is given up with the rest if it comes back",
                h.node_id
            ),
        })
        .collect();

    let mut resulting_losses = decision.losses.clone();
    resulting_losses.push(LossRange::bounded(range));
    resulting_losses.sort_unstable();
    let unheld_down_nodes = if required.is_empty() {
        down_candidate_nodes(view, epoch, None)
    } else {
        Vec::new()
    };

    Ok(ShardForceEndResponse {
        dry_run: true,
        shard: parsed.key.shard.0,
        generation: parsed.key.generation.to_string(),
        epoch: parsed.key.epoch.get(),
        phase: phase_str(epoch.phase).to_owned(),
        decision_version: Some(decision.version),
        end: Some(decision.end.get()),
        loss_range: Some(OffsetRangeInfo::from(range)),
        losses: resulting_losses
            .into_iter()
            .map(LossRangeInfo::from)
            .collect(),
        gone: gone_strings,
        unheld_down_nodes,
        holders,
        warnings,
        stop_required_sequencer: (!epoch.stopped).then(|| epoch.sequencer.to_string()),
    })
}

/// Formats the exact `autobus shard confirm-stop` command for `key` and
/// `sequencer`.
pub fn format_confirm_stop_command(key: EpochKey, sequencer: Incarnation) -> String {
    format!(
        "autobus shard confirm-stop {} --generation {} --epoch {} --sequencer {} --confirm-fenced --reason \"...\"",
        key.shard.0,
        key.generation,
        key.epoch.get(),
        sequencer
    )
}

/// Formats the operator-facing `stop_required` explanation and exact
/// `confirm-stop` command when giving up a range whose old sequencer stop is
/// not yet on record.
pub fn format_stop_required_description(key: EpochKey, sequencer: Incarnation) -> String {
    format!(
        "the old sequencer {sequencer} must be known to have stopped before giving up records (it could still acknowledge records); first make sure that process no longer runs, then run: {}",
        format_confirm_stop_command(key, sequencer)
    )
}

fn format_offset_range_infos(ranges: &[OffsetRangeInfo]) -> String {
    ranges
        .iter()
        .map(|r| format!("{}:{}", r.first, r.last))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Builds the `409 still_held` error envelope when one or more holders still
/// hold records of `range`.
pub fn format_still_held_envelope(
    range: OffsetRange,
    holders: Vec<HolderCheckInfo>,
    unheld_ranges: Vec<OffsetRangeInfo>,
) -> crate::envelope::ErrorEnvelope {
    let held_parts: Vec<String> = holders
        .iter()
        .filter(|h| !h.has_ranges.is_empty())
        .map(|h| {
            if h.status == "all" {
                format!("node {} still has all of {range}", h.node_id)
            } else {
                format!(
                    "node {} still has {}",
                    h.node_id,
                    format_offset_range_infos(&h.has_ranges)
                )
            }
        })
        .collect();
    let up_silent: Vec<u64> = holders
        .iter()
        .filter(|h| h.status == "no_answer" && h.up)
        .map(|h| h.node_id)
        .collect();
    let down_silent: Vec<u64> = holders
        .iter()
        .filter(|h| h.status == "no_answer" && !h.up)
        .map(|h| h.node_id)
        .collect();

    let mut description = format!(
        "range {range} cannot be declared lost because {}",
        held_parts.join(", ")
    );
    if !up_silent.is_empty() {
        let who = if let [only] = up_silent.as_slice() {
            format!("node {only} is up and did not say")
        } else {
            let ids = up_silent
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            format!("nodes {ids} are up and did not say")
        };
        description.push_str(&format!("; {who} (ask again later)"));
    } else if !unheld_ranges.is_empty() {
        let noun = if unheld_ranges.len() == 1 {
            "a request of its own"
        } else {
            "requests of their own"
        };
        description.push_str(&format!(
            "; nobody answering has {}, which can be given up in {noun}",
            format_offset_range_infos(&unheld_ranges)
        ));
        if !down_silent.is_empty() {
            let who = if let [only] = down_silent.as_slice() {
                format!("node {only} is down and did not say")
            } else {
                let ids = down_silent
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("nodes {ids} are down and did not say")
            };
            description.push_str(&format!(" ({who})"));
        }
    } else {
        description.push_str(&format!(" (no part of {range} is unheld)"));
    }

    let mut body = crate::envelope::ErrorBody::new(
        409,
        crate::envelope::ERR_CODE_CONFLICT,
        description,
        false,
        "still_held",
    );
    body.holders = Some(holders);
    body.unheld_ranges = (!unheld_ranges.is_empty()).then_some(unheld_ranges);
    crate::envelope::ErrorEnvelope::from_body(body)
}

/// Builds the `503 holder_no_answer` error envelope when one or more up
/// holders did not answer `who_has`.
pub fn format_holder_no_answer_envelope(
    range: OffsetRange,
    holders: Vec<HolderCheckInfo>,
) -> crate::envelope::ErrorEnvelope {
    let up_silent: Vec<u64> = holders
        .iter()
        .filter(|h| h.status == "no_answer" && h.up)
        .map(|h| h.node_id)
        .collect();
    let description = if let [only] = up_silent.as_slice() {
        format!(
            "node {only} is up and did not say whether it holds {range}; nothing was given up, ask again later"
        )
    } else {
        let ids = up_silent
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "nodes {ids} are up and did not say whether they hold {range}; nothing was given up, ask again later"
        )
    };
    // Non-retryable despite 503: each try asks holders to read their disks for
    // up to 30s and a force-end plan can have many entries, so a client must
    // not loop automatically; the operator decides when to ask again.
    let mut body = crate::envelope::ErrorBody::new(
        503,
        crate::envelope::ERR_CODE_TEMPORARY_UNAVAILABLE,
        description,
        false,
        "holder_no_answer",
    );
    body.holders = Some(holders);
    crate::envelope::ErrorEnvelope::from_body(body)
}

/// Formats a missing-`--gone` refusal after `who_has` completed for a range
/// request, offering the incarnation also for up nodes that confirmed they hold
/// none of `range`.
pub fn format_missing_gone_after_check(
    range: OffsetRange,
    missing: &[MissingGoneNode],
    view: &RegistryView,
    holders: &[HolderCheckInfo],
) -> String {
    let ids: Vec<String> = missing.iter().map(|m| m.node.0.to_string()).collect();
    let mut any_confirmed_empty = false;
    let details: Vec<String> = missing
        .iter()
        .map(|m| {
            let confirmed_empty = holders
                .iter()
                .any(|h| h.node_id == m.node.0 && h.status == "none");
            if m.up && confirmed_empty {
                any_confirmed_empty = true;
                match view.incarnation(m.node) {
                    Some(boot) => format!(
                        "node {} is up and answered it has nothing of {range} (--gone {boot})",
                        m.node.0
                    ),
                    None => format!(
                        "node {} is up and answered it has nothing of {range} (no boot recorded)",
                        m.node.0
                    ),
                }
            } else if m.up {
                format!(
                    "node {} is up and may still hold a surviving copy and answer (wait or inspect before naming it gone)",
                    m.node.0
                )
            } else if let Some(ref boot) = m.down_boot {
                format!("node {} is down (--gone {boot})", m.node.0)
            } else {
                format!("node {} is down (no boot recorded)", m.node.0)
            }
        })
        .collect();
    let prefix = if any_confirmed_empty {
        "holders on record missing from --gone"
    } else {
        "range may still be held by nodes"
    };
    format!("{prefix} [{}]: {}", ids.join(","), details.join("; "))
}

/// JSON request payload for `$AB.API.SHARD.INFO`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardInfoRequest {
    /// Shard identifier to inspect.
    pub shard: u32,
}

/// Inclusive record offset range `[first, last]` within one epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OffsetRangeInfo {
    /// First offset (inclusive, `>= 1`).
    pub first: u64,
    /// Last offset (inclusive).
    pub last: u64,
}

impl From<OffsetRange> for OffsetRangeInfo {
    fn from(r: OffsetRange) -> Self {
        Self {
            first: r.first().get(),
            last: r.last().get(),
        }
    }
}

/// Loss range within a decided or recovered epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LossRangeInfo {
    /// First lost offset (`>= 1`).
    pub first: u64,
    /// Last lost offset, or `null` for an unknown tail to the epoch boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<u64>,
}

impl From<LossRange> for LossRangeInfo {
    fn from(r: LossRange) -> Self {
        Self {
            first: r.first().get(),
            last: r.last().map(|o| o.get()),
        }
    }
}

/// Verified copy location of an offset range on one node.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LocationInfo {
    /// Node holding the verified copy.
    pub node_id: u64,
    /// First offset covered (inclusive).
    pub first: u64,
    /// Last offset covered (inclusive).
    pub last: u64,
}

impl From<Location> for LocationInfo {
    fn from(loc: Location) -> Self {
        Self {
            node_id: loc.node.0,
            first: loc.range.first().get(),
            last: loc.range.last().get(),
        }
    }
}

/// Offset stretches of an epoch that one node currently reports it lacks.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LackingInfo {
    /// Node reporting the lacking stretches.
    pub node_id: u64,
    /// Inclusive offset ranges the node lacks, in ascending order.
    pub ranges: Vec<OffsetRangeInfo>,
    /// Registry slot of the node's report.
    pub at_slot: u64,
}

impl From<&Lacking> for LackingInfo {
    fn from(l: &Lacking) -> Self {
        Self {
            node_id: l.node.0,
            ranges: l
                .ranges
                .iter()
                .copied()
                .map(OffsetRangeInfo::from)
                .collect(),
            at_slot: l.at.0,
        }
    }
}

/// Per-member durability evidence for one epoch replica.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MemberDurableInfo {
    /// Replica node ID.
    pub node_id: u64,
    /// Replica incarnation (`generation:node:slot`).
    pub incarnation: String,
    /// Highest verified durable offset reported by this member.
    pub offset: u64,
}

/// Canonical end decision recorded for an epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DecisionInfo {
    /// Registry slot that fixed the end of the epoch.
    pub decided_at_slot: u64,
    /// Monotonic version counting loss declarations since `decided_at_slot`.
    pub version: u32,
    /// Last surviving offset of the epoch.
    pub end: u64,
    /// Recorded loss ranges in ascending order.
    pub losses: Vec<LossRangeInfo>,
    /// Verified source locations for the retained range.
    pub sources: Vec<LocationInfo>,
    /// Encoded bytes retained through `end`, omitted when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_bytes: Option<u64>,
}

impl From<&Decision> for DecisionInfo {
    fn from(d: &Decision) -> Self {
        Self {
            decided_at_slot: d.decided_at.0,
            version: d.version,
            end: d.end.get(),
            losses: d.losses.iter().copied().map(LossRangeInfo::from).collect(),
            sources: d.sources.iter().copied().map(LocationInfo::from).collect(),
            retained_bytes: d.retained_bytes,
        }
    }
}

/// Recorded fence receipt from one original member of an epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FenceReceiptInfo {
    /// Original member incarnation named in the epoch assignment (`generation:node:slot`).
    pub member: String,
    /// Boot of that node that synced the fence (`generation:node:slot`).
    /// This identifies who fenced the epoch, not necessarily who later
    /// supplied or amended the tail report.
    pub fenced_by: String,
    /// Registry slot applied when the node fenced.
    pub applied_slot: u64,
}

impl From<&FenceReceipt> for FenceReceiptInfo {
    fn from(f: &FenceReceipt) -> Self {
        Self {
            member: f.member.to_string(),
            fenced_by: f.answered_by.to_string(),
            applied_slot: f.applied.0,
        }
    }
}

/// Flushed tail report submitted by a fenced member of an epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TailReportInfo {
    /// Whether the member holds every record it accepted.
    pub clean: bool,
    /// Trim floor offset the report starts from.
    pub floor: u64,
    /// Verified contiguous durable prefix end offset.
    pub tail: u64,
    /// Verified durable ranges above `tail`, beyond a hole.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub beyond: Vec<OffsetRangeInfo>,
    /// Ranges above `tail` proven durable previously that no longer verify.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable: Vec<OffsetRangeInfo>,
    /// Highest commit offset the member learned from its sequencer.
    pub committed: u64,
    /// Encoded bytes of records in `(floor, tail]`.
    pub retained_bytes: u64,
}

impl From<&TailReport> for TailReportInfo {
    fn from(t: &TailReport) -> Self {
        Self {
            clean: t.clean,
            floor: t.floor.get(),
            tail: t.tail.get(),
            beyond: t
                .beyond
                .iter()
                .copied()
                .map(OffsetRangeInfo::from)
                .collect(),
            unavailable: t
                .unavailable
                .iter()
                .copied()
                .map(OffsetRangeInfo::from)
                .collect(),
            committed: t.committed.get(),
            retained_bytes: t.retained_bytes,
        }
    }
}

/// Recorded close/seal evidence for one original replica of an epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MemberEvidenceInfo {
    /// Replica node ID.
    pub node_id: u64,
    /// Replica incarnation (`generation:node:slot`).
    pub incarnation: String,
    /// Fence receipt, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<FenceReceiptInfo>,
    /// Flushed tail report, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<TailReportInfo>,
    /// Boot slot that gave `tail`, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_by: Option<u64>,
}

/// Recorded proof that a superseded sequencer stopped advancing commit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StopEvidenceInfo {
    /// Kind of stop proof (`"stopped"`, `"process_exited"`, `"operator"`, or `"recovery"`).
    pub kind: String,
    /// Sequencer incarnation from a `Stopped` receipt (`generation:node:slot`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer: Option<String>,
    /// Final committed offset carried by a `Stopped` receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed: Option<u64>,
    /// Attesting later boot from a `ProcessExited` proof (`generation:node:slot`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attested_by: Option<String>,
    /// Admin key (`U...` user NKey) that confirmed an `operator` stop; omitted
    /// for callers without `admin` permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_key: Option<String>,
    /// Operator-supplied reason for an `operator` stop; omitted for callers
    /// without `admin` permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl StopEvidenceInfo {
    fn from_evidence(ev: &StopEvidence, include_operator_details: bool) -> Self {
        match ev {
            StopEvidence::Stopped {
                sequencer,
                committed,
                ..
            } => Self {
                kind: "stopped".to_owned(),
                sequencer: Some(sequencer.to_string()),
                committed: Some(committed.get()),
                attested_by: None,
                operator_key: None,
                reason: None,
            },
            StopEvidence::ProcessExited { attested_by } => Self {
                kind: "process_exited".to_owned(),
                sequencer: None,
                committed: None,
                attested_by: Some(attested_by.to_string()),
                operator_key: None,
                reason: None,
            },
            StopEvidence::Operator { key, reason } => Self {
                kind: "operator".to_owned(),
                sequencer: None,
                committed: None,
                attested_by: None,
                operator_key: include_operator_details.then(|| encode_user_public_key(*key)),
                reason: (include_operator_details && !reason.is_empty()).then(|| reason.clone()),
            },
            StopEvidence::Recovery { .. } => Self {
                kind: "recovery".to_owned(),
                sequencer: None,
                committed: None,
                attested_by: None,
                operator_key: None,
                reason: None,
            },
        }
    }
}

fn stop_evidence_kind(ev: &StopEvidence) -> &'static str {
    match ev {
        StopEvidence::Stopped { .. } => "stopped",
        StopEvidence::ProcessExited { .. } => "process_exited",
        StopEvidence::Operator { .. } => "operator",
        StopEvidence::Recovery { .. } => "recovery",
    }
}

/// Verified copy receipt proving recovery of a decided epoch's ranges.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RepairReceiptInfo {
    /// Registry slot that fixed the decision this receipt binds to.
    pub decided_at_slot: u64,
    /// Current boot of the node holding the copies (`generation:node:slot`).
    pub holder: String,
    /// Verified inclusive offset ranges held by `holder`.
    pub ranges: Vec<OffsetRangeInfo>,
}

impl From<&RepairReceipt> for RepairReceiptInfo {
    fn from(r: &RepairReceipt) -> Self {
        Self {
            decided_at_slot: r.decided_at.0,
            holder: r.holder.to_string(),
            ranges: r
                .ranges
                .iter()
                .copied()
                .map(OffsetRangeInfo::from)
                .collect(),
        }
    }
}

/// One operator-declared loss recorded for an epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ForcedLossInfo {
    /// Registry slot that applied the declaration.
    pub slot: u64,
    /// Declared offset range, or omitted when the declaration fixed the end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<OffsetRangeInfo>,
    /// Incarnations declared permanently gone (`generation:node:slot`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gone: Vec<String>,
    /// Admin key (`U...` user NKey) that declared the loss; omitted for callers
    /// without `admin` permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_key: Option<String>,
    /// Operator-supplied reason; omitted for callers without `admin` permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl ForcedLossInfo {
    fn from_forced(f: &ForcedLoss, include_operator_details: bool) -> Self {
        Self {
            slot: f.slot.0,
            range: f.range.map(OffsetRangeInfo::from),
            gone: f.gone.iter().map(ToString::to_string).collect(),
            operator_key: include_operator_details.then(|| encode_user_public_key(f.by)),
            reason: (include_operator_details && !f.reason.is_empty()).then(|| f.reason.clone()),
        }
    }
}

/// Record of an epoch ended by break-glass abandonment.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AbandonedInfo {
    /// Registry slot that applied the abandonment.
    pub slot: u64,
    /// Incarnations permanently banned by the abandonment (`generation:node:slot`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub banned: Vec<String>,
    /// Admin key (`U...` user NKey) that issued the abandonment; omitted for
    /// callers without `admin` permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_key: Option<String>,
    /// Operator-supplied reason; omitted for callers without `admin` permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl AbandonedInfo {
    fn from_abandoned(a: &Abandoned, include_operator_details: bool) -> Self {
        Self {
            slot: a.slot.0,
            banned: a.banned.iter().map(ToString::to_string).collect(),
            operator_key: include_operator_details.then(|| encode_user_public_key(a.by)),
            reason: (include_operator_details && !a.reason.is_empty()).then(|| a.reason.clone()),
        }
    }
}

/// Detailed view of one retained shard epoch returned by `$AB.API.SHARD.INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EpochInfo {
    /// Recovery generation owning this epoch.
    pub generation: String,
    /// Shard identifier.
    pub shard: u32,
    /// Epoch number.
    pub epoch: u32,
    /// Lifecycle phase (`"open"`, `"closing"`, `"fenced"`, `"decided"`, `"recovered"`).
    pub phase: String,
    /// Sequencer incarnation (`generation:node:slot`).
    pub sequencer: String,
    /// Replica incarnations (`generation:node:slot`) in ascending node order.
    pub replicas: Vec<String>,
    /// Epoch deduplication window in milliseconds.
    pub dedup_window_ms: u64,
    /// Registry slot that created this epoch.
    pub created_slot: u64,
    /// Everything through this offset is trimmed in this epoch.
    #[serde(default)]
    pub floor: u64,
    /// Registry slot that superseded this epoch, if superseded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_slot: Option<u64>,
    /// Registry time of the epoch's most recent phase transition.
    pub last_transition_ms: u64,
    /// Original member node IDs with a recorded fence.
    pub fenced: Vec<u64>,
    /// Highest proven committed offset (capped at decision end once decided).
    pub committed_prefix: u64,
    /// Per-member verified durable progress.
    pub durable: Vec<MemberDurableInfo>,
    /// Lowest per-member verified durable offset.
    pub durable_prefix: u64,
    /// Lower of `committed_prefix` and `durable_prefix`, raised to at least `floor`.
    pub repair_from: u64,
    /// Stretches needing verified copies before this epoch can recover.
    pub repair_ranges: Vec<OffsetRangeInfo>,
    /// Repair stretches with no potential holder on record (`EpochView::copies`
    /// leaves them uncovered), e.g. after every source withdrew them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unheld_repair_ranges: Vec<OffsetRangeInfo>,
    /// Remaining milliseconds while recovery may still be searching other nodes
    /// for an unrecorded copy of `unheld_repair_ranges`. Present only while
    /// `unheld_repair_ranges` is non-empty and the takeover wait has not elapsed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unheld_search_remaining_ms: Option<u64>,
    /// Node IDs (epoch members, or active/draining storage nodes with an
    /// unbanned boot) that are currently down while `unheld_repair_ranges` is
    /// non-empty (they may still come back with an unrecorded copy).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unheld_down_nodes: Vec<u64>,
    /// Whether sequencer stop evidence has been recorded.
    pub stopped: bool,
    /// Registry slot that marked this epoch recovered, if recovered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovered_slot: Option<u64>,
    /// Canonical decision details once the end is fixed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<DecisionInfo>,
    /// Verified range locations once recovered.
    pub locations: Vec<LocationInfo>,
    /// Stretches that nodes currently report lacking for this epoch (nodes that
    /// no longer lack anything are omitted).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lacking: Vec<LackingInfo>,
    /// Outstanding conditions blocking recovery of this epoch.
    pub blocked_on: Vec<String>,
    /// Recorded per-member fence receipts and tail reports.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub member_evidence: Vec<MemberEvidenceInfo>,
    /// Encoded bytes the sequencer reported as admitted when requesting a reseat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_bytes: Option<u64>,
    /// First proof recorded that the sequencer stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_evidence: Option<StopEvidenceInfo>,
    /// Final commit offset from the sequencer's own receipt, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_commit: Option<u64>,
    /// Recovery repair receipts proving copies held for this epoch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub receipts: Vec<RepairReceiptInfo>,
    /// Operator-declared forced losses in apply order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forced_losses: Vec<ForcedLossInfo>,
    /// Abandonment record if this epoch was ended by break-glass abandonment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abandoned: Option<AbandonedInfo>,
}

/// Oldest release mark on a shard, as reported by `$AB.API.SHARD.INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OldestMarkInfo {
    /// Log point through which records were readable (`generation:epoch:offset`).
    pub through: String,
    /// Registry time after the first tick following the mark, or absent before
    /// a tick has applied since the mark was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<u64>,
    /// Age of the mark in registry milliseconds (`registry_time_ms - since_ms`),
    /// absent before `since_ms` is stamped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ms: Option<u64>,
    /// Registry time in milliseconds when this mark can be trimmed
    /// (`since_ms + settings.trim_after_ms(max_dedup_window_ms)`), absent
    /// before `since_ms` is stamped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligible_at_ms: Option<u64>,
}

/// An unrecovered epoch holding up trimming on a shard.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrimBlockingEpochInfo {
    /// Recovery generation of the unrecovered epoch.
    pub generation: String,
    /// Epoch number of the unrecovered epoch.
    pub epoch: u32,
    /// Current lifecycle phase (`"closing"`, `"fenced"`, or `"decided"`).
    pub phase: String,
}

/// Diagnostic summary of why old records on a shard have not been trimmed yet.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrimHoldInfo {
    /// What holds trimming up: `"unrecovered_epoch"`, `"no_mark"`,
    /// `"not_old_enough"`, or `"ready"`.
    pub reason: String,
    /// Configured cluster retention window in milliseconds.
    pub retention_ms: u64,
    /// Effective trim age in registry milliseconds
    /// (`settings.trim_after_ms(max_dedup_window_ms)`), present only when it
    /// differs from `retention_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trim_after_ms: Option<u64>,
    /// Oldest release mark on the shard, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_mark: Option<OldestMarkInfo>,
    /// The unrecovered epoch holding up trimming, present when
    /// `reason == "unrecovered_epoch"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocking_epoch: Option<TrimBlockingEpochInfo>,
}

/// Detailed reply payload for `$AB.API.SHARD.INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ShardInfoResponse {
    /// Applied registry slot this response was read from.
    pub applied_slot: u64,
    /// Applied registry time in milliseconds.
    pub registry_time_ms: u64,
    /// Shard identifier.
    pub shard: u32,
    /// Generation of the current writable assignment, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_generation: Option<String>,
    /// Current writable epoch number, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_epoch: Option<u32>,
    /// Highest epoch allocated in the active generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub highest_epoch: Option<u32>,
    /// Trim cursor right after the last trimmed record or gap (`generation:epoch:offset`
    /// or `generation:epoch:end`), absent while nothing is trimmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trim: Option<String>,
    /// Trim cursors for earlier generations before [`trim`](Self::trim) of
    /// which anything was trimmed, in history order; omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier_trims: Vec<String>,
    /// Newest timestamp in milliseconds among trimmed records, absent while
    /// nothing is trimmed. A read by time starting strictly after this time
    /// has missed nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trim_ms: Option<u64>,
    /// Why old records on this shard have not been trimmed yet (oldest mark,
    /// age, when it can go, and what holds it up).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trim_hold: Option<TrimHoldInfo>,
    /// Store gate slot required for writes to the current epoch, if open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_gate: Option<u64>,
    /// Active unrecovered-predecessor write cap, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_cap: Option<WriteCapInfo>,
    /// Active hold on ID-bearing publishes, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_hold: Option<IdHoldInfo>,
    /// Whether the shard currently allows ID-bearing publishes at the registry
    /// level.
    pub id_ready: bool,
    /// Whether the shard needs recovery/placement attention.
    pub stalled: bool,
    /// Whether this shard's open epoch has to move (`RegistryView::has_to_move`).
    #[serde(default)]
    pub has_to_move: bool,
    /// When `has_to_move` is `true`, whether the move waits for a free planned-move
    /// `"slot"` or for an eligible `"node"` (from `RegistryView::has_place`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_waiting_for: Option<String>,
    /// Retained epochs in history order.
    pub epochs: Vec<EpochInfo>,
}

fn shard_move_waiting_for(view: &RegistryView, has_to_move: bool) -> Option<String> {
    if !has_to_move {
        return None;
    }
    Some(if view.has_place() { "slot" } else { "node" }.to_owned())
}

/// Builds a [`ShardInfoResponse`] for `shard` from an applied [`RegistryView`].
///
/// When `include_operator_details` is `false` (a `read`-only caller), operator
/// keys and reasons recorded on stop, forced-loss, and abandonment evidence are
/// omitted.
pub fn build_shard_info(
    view: &RegistryView,
    shard: ShardId,
    include_operator_details: bool,
) -> Result<ShardInfoResponse, AdminBuildError> {
    let Some(shard_view) = view.shard(shard) else {
        return Err(AdminBuildError::NotFound(format!(
            "unknown shard {}",
            shard.0
        )));
    };
    let epochs = shard_view
        .epochs
        .iter()
        .map(|e| build_epoch_info(view, e, include_operator_details))
        .collect();
    let has_to_move = view.has_to_move(shard_view);
    Ok(ShardInfoResponse {
        applied_slot: view.applied.0,
        registry_time_ms: view.time_ms,
        shard: shard_view.shard.0,
        current_generation: shard_view.current.map(|k| k.generation.to_string()),
        current_epoch: shard_view.current.map(|k| k.epoch.get()),
        highest_epoch: shard_view.high_water.map(|e| e.get()),
        trim: shard_view.trim.map(|p| p.to_string()),
        earlier_trims: shard_view
            .earlier_trims
            .iter()
            .map(ToString::to_string)
            .collect(),
        trim_ms: shard_view.trim.map(|_| shard_view.trim_ms),
        trim_hold: Some(build_trim_hold(view, shard_view)),
        store_gate: shard_view.store_gate.map(|s| s.0),
        write_cap: shard_view.write_cap.map(WriteCapInfo::from),
        id_hold: shard_view.id_hold.map(IdHoldInfo::from),
        id_ready: is_shard_id_ready(shard_view),
        stalled: is_shard_stalled(shard_view),
        has_to_move,
        move_waiting_for: shard_move_waiting_for(view, has_to_move),
        epochs,
    })
}

fn generation_order(view: &RegistryView, generation: GenerationId) -> Option<usize> {
    view.cluster
        .generations
        .iter()
        .position(|known| *known == generation)
}

fn epoch_before(view: &RegistryView, a: EpochKey, b_gen: GenerationId, b_epoch: Epoch) -> bool {
    match (
        generation_order(view, a.generation),
        generation_order(view, b_gen),
    ) {
        (Some(ga), Some(gb)) => (ga, a.epoch) < (gb, b_epoch),
        _ => a.generation == b_gen && a.epoch < b_epoch,
    }
}

fn blocking_epoch_info(ep: &EpochView) -> TrimBlockingEpochInfo {
    TrimBlockingEpochInfo {
        generation: ep.key.generation.to_string(),
        epoch: ep.key.epoch.get(),
        phase: phase_str(ep.phase).to_owned(),
    }
}

fn build_trim_hold(view: &RegistryView, shard: &ShardView) -> TrimHoldInfo {
    let retention_ms = view.cluster.settings.retention_ms;
    let effective_ms = view
        .cluster
        .settings
        .trim_after_ms(view.cluster.max_dedup_window_ms);
    let trim_after_ms = (effective_ms != retention_ms).then_some(effective_ms);
    let Some(mark) = shard.marks.first().copied() else {
        if let Some(ep) = shard.unresolved().next() {
            return TrimHoldInfo {
                reason: "unrecovered_epoch".to_owned(),
                retention_ms,
                trim_after_ms,
                oldest_mark: None,
                blocking_epoch: Some(blocking_epoch_info(ep)),
            };
        }
        return TrimHoldInfo {
            reason: "no_mark".to_owned(),
            retention_ms,
            trim_after_ms,
            oldest_mark: None,
            blocking_epoch: None,
        };
    };

    let age_ms = mark.since_ms.map(|s| view.time_ms.saturating_sub(s));
    let eligible_at_ms = mark.since_ms.map(|s| s.saturating_add(effective_ms));
    let oldest_mark = Some(OldestMarkInfo {
        through: mark.through.to_string(),
        since_ms: mark.since_ms,
        age_ms,
        eligible_at_ms,
    });

    // An earlier unrecovered epoch pins everything before it and blocks
    // trimming from reaching this mark.
    if let Some(earlier) = shard
        .unresolved()
        .find(|ep| epoch_before(view, ep.key, mark.through.generation, mark.through.epoch))
    {
        return TrimHoldInfo {
            reason: "unrecovered_epoch".to_owned(),
            retention_ms,
            trim_after_ms,
            oldest_mark,
            blocking_epoch: Some(blocking_epoch_info(earlier)),
        };
    }

    let old_enough = eligible_at_ms.is_some_and(|at| view.time_ms >= at);
    if !old_enough {
        return TrimHoldInfo {
            reason: "not_old_enough".to_owned(),
            retention_ms,
            trim_after_ms,
            oldest_mark,
            blocking_epoch: None,
        };
    }

    // A superseded epoch's own marks only count up to repair_from() until the
    // epoch is recovered, and the epoch itself cannot be dropped until then.
    if let Some(containing) = shard.unresolved().find(|ep| {
        ep.key.generation == mark.through.generation
            && ep.key.epoch == mark.through.epoch
            && (mark.through.offset > ep.repair_from() || mark.through.offset <= ep.floor)
    }) {
        return TrimHoldInfo {
            reason: "unrecovered_epoch".to_owned(),
            retention_ms,
            trim_after_ms,
            oldest_mark,
            blocking_epoch: Some(blocking_epoch_info(containing)),
        };
    }

    TrimHoldInfo {
        reason: "ready".to_owned(),
        retention_ms,
        trim_after_ms,
        oldest_mark,
        blocking_epoch: None,
    }
}

fn is_shard_id_ready(shard: &ShardView) -> bool {
    shard.current.is_some()
        && shard.store_gate.is_some()
        && shard.id_hold.is_none()
        && shard.unresolved().next().is_none()
}

fn is_shard_stalled(shard: &ShardView) -> bool {
    shard.current.is_none()
        || shard.store_gate.is_none()
        || shard.write_cap.is_some()
        || shard.id_hold.is_some()
        || shard.unresolved().next().is_some()
}

fn build_shard_summary(view: &RegistryView, shard: &ShardView) -> ShardSummary {
    let current = shard.current();
    let unresolved: Vec<&EpochView> = shard.unresolved().collect();
    let oldest_unresolved_age_ms = unresolved
        .iter()
        .map(|e| view.time_ms.saturating_sub(e.last_transition_ms))
        .max();

    let mut blocked_on = Vec::new();
    if shard.current.is_none() {
        blocked_on.push("unassigned".to_owned());
    } else if shard.store_gate.is_none() {
        blocked_on.push("store_gate_closed".to_owned());
    }
    if shard.write_cap.is_some() {
        blocked_on.push("write_cap".to_owned());
    }
    if shard.id_hold.is_some() {
        blocked_on.push("id_hold".to_owned());
    }
    for ep in &unresolved {
        for reason in epoch_blocked_on(ep) {
            let entry = format!("epoch-{}:{reason}", ep.key.epoch.get());
            if !blocked_on.contains(&entry) {
                blocked_on.push(entry);
            }
        }
    }

    let mut loss_ranges_count: usize = 0;
    let mut forced_loss_count: usize = 0;
    let mut abandoned_epochs: usize = 0;
    let mut receipt_count: usize = 0;
    let mut retained_bytes: u64 = 0;
    let mut retained_bytes_lower_bound = false;
    let mut reported_bytes_sum: u64 = 0;
    let mut any_reported_bytes = false;
    for ep in &shard.epochs {
        if let Some(dec) = ep.decision.as_ref() {
            loss_ranges_count += dec.losses.len();
            match dec.retained_bytes {
                Some(bytes) => retained_bytes = retained_bytes.saturating_add(bytes),
                None => retained_bytes_lower_bound = true,
            }
        }
        forced_loss_count += ep.evidence.forced.len();
        if ep.evidence.abandoned.is_some() {
            abandoned_epochs += 1;
        }
        receipt_count += ep.evidence.receipts.len();
        if let Some(bytes) = ep.evidence.reported_bytes {
            reported_bytes_sum = reported_bytes_sum.saturating_add(bytes);
            any_reported_bytes = true;
        }
    }
    let oldest_unresolved = unresolved.first().copied();
    let oldest_unresolved_stop_kind = oldest_unresolved
        .and_then(|e| e.evidence.stop.as_ref())
        .map(stop_evidence_kind)
        .map(str::to_owned);
    let oldest_unresolved_final_commit = oldest_unresolved
        .and_then(|e| e.evidence.final_commit)
        .map(|o| o.get());
    let oldest_unresolved_tails_reported = oldest_unresolved.map(|e| {
        e.replicas
            .iter()
            .filter(|inc| e.evidence_of(inc.node).is_some_and(|m| m.tail.is_some()))
            .count()
    });

    let has_to_move = view.has_to_move(shard);

    ShardSummary {
        shard: shard.shard.0,
        current_generation: shard.current.map(|k| k.generation.to_string()),
        current_epoch: shard.current.map(|k| k.epoch.get()),
        phase: current.map(|e| phase_str(e.phase).to_owned()),
        sequencer: current.map(|e| e.sequencer.to_string()),
        replicas: current
            .map(|e| e.replicas.iter().map(ToString::to_string).collect())
            .unwrap_or_default(),
        retained_epochs: shard.epochs.len(),
        unresolved_count: unresolved.len(),
        highest_epoch: shard.high_water.map(|e| e.get()),
        trim: shard.trim.map(|p| p.to_string()),
        store_gate: shard.store_gate.map(|s| s.0),
        write_cap: shard.write_cap.map(WriteCapInfo::from),
        id_hold: shard.id_hold.map(IdHoldInfo::from),
        id_ready: is_shard_id_ready(shard),
        stalled: is_shard_stalled(shard),
        has_to_move,
        move_waiting_for: shard_move_waiting_for(view, has_to_move),
        oldest_unresolved_age_ms,
        blocked_on,
        loss_ranges_count,
        forced_loss_count,
        abandoned_epochs,
        receipt_count,
        retained_bytes,
        retained_bytes_lower_bound,
        reported_bytes: any_reported_bytes.then_some(reported_bytes_sum),
        oldest_unresolved_stop_kind,
        oldest_unresolved_final_commit,
        oldest_unresolved_tails_reported,
    }
}

fn build_epoch_info(
    view: &RegistryView,
    epoch: &EpochView,
    include_operator_details: bool,
) -> EpochInfo {
    let repair_ranges = epoch_repair_ranges(epoch);
    let unheld_repair_ranges = epoch_unheld_repair_ranges(epoch);
    let unheld_search_remaining_ms = if unheld_repair_ranges.is_empty() {
        None
    } else {
        let searchable_count = view
            .nodes
            .iter()
            .filter(|(id, n)| node_can_keep_data(view, epoch, **id, n))
            .count();
        let could_search = searchable_count >= 2
            || view.nodes.iter().any(|(id, n)| {
                node_can_keep_data(view, epoch, *id, n)
                    && epoch.evidence_of(*id).is_none_or(|e| e.tail.is_none())
            });
        let wait_ms = view.cluster.settings.recovery_takeover_timeout_ms;
        let elapsed_ms = view.time_ms.saturating_sub(epoch.last_transition_ms);
        if could_search && elapsed_ms < wait_ms {
            Some(wait_ms - elapsed_ms)
        } else {
            None
        }
    };
    let unheld_down_nodes: Vec<u64> = if unheld_repair_ranges.is_empty() {
        Vec::new()
    } else {
        down_candidate_nodes(view, epoch, None)
    };
    let blocked_on = epoch_blocked_on(epoch);
    let durable = epoch
        .replicas
        .iter()
        .enumerate()
        .map(|(i, inc)| MemberDurableInfo {
            node_id: inc.node.0,
            incarnation: inc.to_string(),
            offset: epoch.durable.get(i).map_or(0, |o| o.get()),
        })
        .collect();
    let member_evidence = epoch
        .replicas
        .iter()
        .filter_map(|inc| {
            let me = epoch.evidence_of(inc.node)?;
            if me.fence.is_none() && me.tail.is_none() && me.reported_by.is_none() {
                return None;
            }
            Some(MemberEvidenceInfo {
                node_id: inc.node.0,
                incarnation: inc.to_string(),
                fence: me.fence.as_ref().map(FenceReceiptInfo::from),
                tail: me.tail.as_ref().map(TailReportInfo::from),
                reported_by: me.reported_by.map(|s| s.0),
            })
        })
        .collect();
    let evidence = epoch.evidence.as_ref();
    EpochInfo {
        generation: epoch.key.generation.to_string(),
        shard: epoch.key.shard.0,
        epoch: epoch.key.epoch.get(),
        phase: phase_str(epoch.phase).to_owned(),
        sequencer: epoch.sequencer.to_string(),
        replicas: epoch.replicas.iter().map(ToString::to_string).collect(),
        dedup_window_ms: epoch.dedup_window_ms,
        created_slot: epoch.created.0,
        floor: epoch.floor.get(),
        superseded_slot: epoch.superseded.map(|s| s.0),
        last_transition_ms: epoch.last_transition_ms,
        fenced: epoch.fenced.iter().map(|n| n.0).collect(),
        committed_prefix: epoch.committed_prefix.get(),
        durable,
        durable_prefix: epoch.durable_prefix().get(),
        repair_from: epoch.repair_from().get(),
        repair_ranges: repair_ranges
            .into_iter()
            .map(OffsetRangeInfo::from)
            .collect(),
        unheld_repair_ranges: unheld_repair_ranges
            .into_iter()
            .map(OffsetRangeInfo::from)
            .collect(),
        unheld_search_remaining_ms,
        unheld_down_nodes,
        stopped: epoch.stopped,
        recovered_slot: epoch.recovered.map(|s| s.0),
        decision: epoch.decision.as_ref().map(DecisionInfo::from),
        locations: epoch
            .locations
            .iter()
            .copied()
            .map(LocationInfo::from)
            .collect(),
        lacking: epoch
            .lacking
            .iter()
            .filter(|l| !l.ranges.is_empty())
            .map(LackingInfo::from)
            .collect(),
        blocked_on,
        member_evidence,
        reported_bytes: evidence.reported_bytes,
        stop_evidence: evidence
            .stop
            .as_ref()
            .map(|s| StopEvidenceInfo::from_evidence(s, include_operator_details)),
        final_commit: evidence.final_commit.map(|o| o.get()),
        receipts: evidence
            .receipts
            .iter()
            .map(RepairReceiptInfo::from)
            .collect(),
        forced_losses: evidence
            .forced
            .iter()
            .map(|f| ForcedLossInfo::from_forced(f, include_operator_details))
            .collect(),
        abandoned: evidence
            .abandoned
            .as_ref()
            .map(|a| AbandonedInfo::from_abandoned(a, include_operator_details)),
    }
}

fn epoch_repair_ranges(epoch: &EpochView) -> Vec<OffsetRange> {
    if epoch.phase != Phase::Decided {
        return Vec::new();
    }
    let Some(decision) = epoch.decision.as_ref() else {
        return Vec::new();
    };
    retained(epoch.repair_from(), decision.end, &decision.losses)
}

/// Repair stretches of a decided epoch that have no copy on record under
/// [`EpochView::copies`] (for example after every source withdrew a range via
/// a later tail report).
fn epoch_unheld_repair_ranges(epoch: &EpochView) -> Vec<OffsetRange> {
    if epoch.phase != Phase::Decided {
        return Vec::new();
    }
    let Some(decision) = epoch.decision.as_ref() else {
        return Vec::new();
    };
    let stretches = retained(epoch.repair_from(), decision.end, &decision.losses);
    if stretches.is_empty() {
        return Vec::new();
    }
    let held = union(epoch.copies().into_iter().map(|copy| copy.range).collect());
    without(&stretches, &held)
}

fn epoch_blocked_on(epoch: &EpochView) -> Vec<String> {
    match epoch.phase {
        Phase::Open | Phase::Recovered => Vec::new(),
        Phase::Closing => {
            let mut out = Vec::new();
            for inc in &epoch.replicas {
                if !epoch.fenced.contains(&inc.node) {
                    out.push(format!("fence:node-{}", inc.node.0));
                }
            }
            if out.is_empty() {
                out.push("fence".to_owned());
            }
            out
        }
        Phase::Fenced => vec!["decision".to_owned()],
        Phase::Decided => {
            let mut out = Vec::new();
            if let Some(decision) = epoch.decision.as_ref() {
                if !epoch.stopped && !decision.losses.is_empty() {
                    out.push("sequencer_stop".to_owned());
                }
                for stretch in retained(epoch.repair_from(), decision.end, &decision.losses) {
                    out.push(format!("repair:{stretch}"));
                }
            }
            if out.is_empty() {
                out.push("recovery".to_owned());
            }
            out
        }
    }
}

/// Parses an optional JSON request payload: an empty or whitespace-only payload
/// produces `T::default()`.
pub fn parse_optional_json_request<T: Default + DeserializeOwned>(
    payload: &[u8],
) -> Result<T, String> {
    if payload.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(payload).map_err(|e| format!("invalid JSON request: {e}"))
}

/// Parses an empty or empty-object (`{}`) JSON payload.
pub fn parse_empty_json_request(payload: &[u8]) -> Result<(), String> {
    #[derive(Default, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Empty {}

    let _: Empty = parse_optional_json_request(payload)?;
    Ok(())
}

/// Parses role names (`"storage"`, `"sequencer"`) into a [`Roles`] bit set.
pub fn parse_roles(names: &[String]) -> Result<Roles, String> {
    if names.is_empty() {
        return Err("at least one role (storage, sequencer) is required".into());
    }
    let mut roles = Roles::NONE;
    for raw in names {
        match raw.trim() {
            "storage" => roles = roles.union(Roles::STORAGE),
            "sequencer" => roles = roles.union(Roles::SEQUENCER),
            other => return Err(format!("unknown node role {other:?}")),
        }
    }
    if roles == Roles::NONE {
        return Err("at least one role (storage, sequencer) is required".into());
    }
    Ok(roles)
}

/// Formats a [`Roles`] bit set into canonical sorted role strings.
pub fn roles_to_strings(roles: Roles) -> Vec<String> {
    let mut out = Vec::new();
    if roles.contains(Roles::STORAGE) {
        out.push("storage".to_owned());
    }
    if roles.contains(Roles::SEQUENCER) {
        out.push("sequencer".to_owned());
    }
    out
}

/// Parses permission names (`"publish"`, `"read"`, `"admin"`) into a non-empty
/// [`Permissions`] bit set.
pub fn parse_permissions(names: &[String]) -> Result<Permissions, String> {
    if names.is_empty() {
        return Err("at least one permission (publish, read, admin) is required".into());
    }
    let mut perms = Permissions::NONE;
    for raw in names {
        match raw.trim() {
            "publish" => perms = perms.union(Permissions::PUBLISH),
            "read" => perms = perms.union(Permissions::READ),
            "admin" => perms = perms.union(Permissions::ADMIN),
            other => return Err(format!("unknown permission {other:?}")),
        }
    }
    if perms == Permissions::NONE {
        return Err("at least one permission (publish, read, admin) is required".into());
    }
    Ok(perms)
}

/// Formats a [`Permissions`] bit set into canonical permission strings.
pub fn permissions_to_strings(perms: Permissions) -> Vec<String> {
    let mut out = Vec::new();
    if perms.contains(Permissions::PUBLISH) {
        out.push("publish".to_owned());
    }
    if perms.contains(Permissions::READ) {
        out.push("read".to_owned());
    }
    if perms.contains(Permissions::ADMIN) {
        out.push("admin".to_owned());
    }
    out
}

/// Formats a [`Paths`] bit set into canonical path strings.
pub fn paths_to_strings(paths: Paths) -> Vec<String> {
    let mut out = Vec::new();
    if paths.contains(Paths::HEARTBEAT) {
        out.push("heartbeat".to_owned());
    }
    if paths.contains(Paths::PROBE) {
        out.push("probe".to_owned());
    }
    if paths.contains(Paths::FRESH_DIAL) {
        out.push("fresh_dial".to_owned());
    }
    out
}

/// Formats a [`NodeState`] as its canonical lowercase wire token.
pub fn node_state_str(state: NodeState) -> &'static str {
    match state {
        NodeState::Active => "active",
        NodeState::Draining => "draining",
        NodeState::Blocked => "blocked",
        NodeState::Removed => "removed",
    }
}

/// Formats a [`Phase`] as its canonical lowercase wire token.
pub fn phase_str(phase: Phase) -> &'static str {
    match phase {
        Phase::Open => "open",
        Phase::Closing => "closing",
        Phase::Fenced => "fenced",
        Phase::Decided => "decided",
        Phase::Recovered => "recovered",
    }
}

/// Parses a canonical decimal `u64` (no sign, whitespace, or leading zeros
/// except `"0"`).
pub fn parse_canonical_u64(text: &str) -> Option<u64> {
    let digits = text.as_bytes();
    let canonical = match digits {
        [] => false,
        [b'0'] => true,
        [b'0', ..] => false,
        _ => digits.iter().all(u8::is_ascii_digit),
    };
    if canonical { text.parse().ok() } else { None }
}

/// Parses a canonical decimal `u32` (no sign, whitespace, or leading zeros
/// except `"0"`).
pub fn parse_canonical_u32(text: &str) -> Option<u32> {
    parse_canonical_u64(text).and_then(|v| u32::try_from(v).ok())
}

/// Encodes `bytes` as lowercase hexadecimal text.
pub fn encode_lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Default page size for `$AB.API.QUEUE.LIST` when `limit` is omitted.
pub const DEFAULT_QUEUE_LIST_LIMIT: u32 = 1_000;

/// Maximum `limit` accepted for a single `$AB.API.QUEUE.LIST` page (and the
/// page size requested by `autobus queue list`).
pub const MAX_QUEUE_LIST_LIMIT: u32 = 4_096;

/// JSON request payload for `$AB.API.QUEUE.INFO.<queue>`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueInfoRequest {
    /// Optional exclusive starting cursor; when set, `records` counts only
    /// released records strictly after this cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

impl QueueInfoRequest {
    /// Validates the optional `after` cursor and returns the parsed [`Cursor`].
    pub fn parse_and_validate(&self) -> Result<Option<Cursor>, ReadError> {
        match &self.after {
            Some(raw) => raw
                .parse::<Cursor>()
                .map(Some)
                .map_err(|_| ReadError::InvalidCursor),
            None => Ok(None),
        }
    }
}

/// JSON reply payload for `$AB.API.QUEUE.INFO.<queue>`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueInfoResponse {
    /// Queue name.
    pub queue: String,
    /// Position of the first released record (`generation:epoch:offset`),
    /// omitted when the queue has no released records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first: Option<String>,
    /// Position of the last released record (`generation:epoch:offset`),
    /// omitted when the queue has no released records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<String>,
    /// Number of released records (after `after` when supplied, or all
    /// released records otherwise).
    pub records: u64,
    /// Offsets on the queue's shard that could not be counted because no
    /// holder answered.
    pub uncounted: u64,
    /// Echo of the `after` cursor as sent in the request, omitted when none
    /// was supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

impl QueueInfoResponse {
    /// Builds a [`QueueInfoResponse`] from a backend [`QueueInfo`].
    pub fn from_queue_info(queue: &QueueName, info: QueueInfo, after: Option<String>) -> Self {
        Self {
            queue: queue.as_str().to_owned(),
            first: info.first.map(|pos| pos.to_string()),
            last: info.last.map(|pos| pos.to_string()),
            records: info.records,
            uncounted: info.uncounted,
            after,
        }
    }
}

/// JSON request payload for `$AB.API.QUEUE.LIST`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueListRequest {
    /// Resume strictly after this queue name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Maximum number of queues to return in this page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

impl QueueListRequest {
    /// Validates `after` and `limit`, applying the default and maximum page
    /// sizes.
    pub fn parse_and_validate(&self) -> Result<(Option<QueueName>, u32), ReadError> {
        let after = match &self.after {
            Some(raw) => Some(QueueName::new(raw).map_err(|_| ReadError::InvalidRequest)?),
            None => None,
        };
        let limit = match self.limit {
            Some(0) => return Err(ReadError::InvalidRequest),
            Some(n) => n.min(MAX_QUEUE_LIST_LIMIT),
            None => DEFAULT_QUEUE_LIST_LIMIT,
        };
        Ok((after, limit))
    }
}

/// One queue summary in a [`QueueListResponse`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueEntryInfo {
    /// Queue name.
    pub queue: String,
    /// Position of the first released record (`generation:epoch:offset`).
    pub first: String,
    /// Position of the last released record (`generation:epoch:offset`).
    pub last: String,
    /// Number of released records in this queue.
    pub records: u64,
}

impl From<QueueEntry> for QueueEntryInfo {
    fn from(entry: QueueEntry) -> Self {
        Self {
            queue: entry.queue.as_str().to_owned(),
            first: entry.first.to_string(),
            last: entry.last.to_string(),
            records: entry.records,
        }
    }
}

/// JSON reply payload for `$AB.API.QUEUE.LIST`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueListResponse {
    /// Queues in ascending name order. A page may contain fewer queues than
    /// requested, or none, and still have more pages when `next_cursor` is set.
    pub queues: Vec<QueueEntryInfo>,
    /// Queue name after which the next page begins, omitted on the final page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Offsets across all shards that could not be counted because no holder
    /// answered.
    pub uncounted: u64,
}

/// Encodes a backend [`QueuePage`] as JSON fitting within `max_payload` bytes.
///
/// If the full page exceeds `max_payload`, trailing queues are cut and
/// `next_cursor` is set to the last kept queue name (even if the backend's
/// `next_after` was `None`). Returns [`ReadError::TooLarge`] if even a single
/// queue (or an empty envelope) cannot fit.
pub fn encode_queue_list_page(page: QueuePage, max_payload: usize) -> Result<Vec<u8>, ReadError> {
    let entries: Vec<QueueEntryInfo> = page.queues.into_iter().map(QueueEntryInfo::from).collect();
    let original_next = page.next_after.map(|q| q.as_str().to_owned());
    let uncounted = page.uncounted;

    let full = QueueListResponse {
        queues: entries,
        next_cursor: original_next,
        uncounted,
    };
    let full_bytes =
        serde_json::to_vec(&full).expect("QueueListResponse serialization cannot fail");
    if full_bytes.len() <= max_payload {
        return Ok(full_bytes);
    }

    let entries = full.queues;
    if entries.is_empty() {
        return Err(ReadError::TooLarge {
            required: full_bytes.len() as u64,
        });
    }

    // Measure the static wrapper with an empty `queues` array and empty
    // `next_cursor` string (`""`), then accumulate exact serialized entry sizes
    // so alternating long and short queue names cannot mislead a binary search.
    let wrapper_overhead = serde_json::to_vec(&QueueListResponse {
        queues: Vec::new(),
        next_cursor: Some(String::new()),
        uncounted,
    })
    .expect("QueueListResponse serialization cannot fail")
    .len();

    let mut entries_bytes = 0usize;
    let mut best_keep: Option<usize> = None;
    let mut min_required = usize::MAX;
    for (idx, entry) in entries.iter().enumerate() {
        let entry_len = serde_json::to_vec(entry)
            .expect("QueueEntryInfo serialization cannot fail")
            .len();
        entries_bytes += usize::from(idx > 0) + entry_len;
        let next_len = serde_json::to_vec(&entry.queue)
            .expect("queue string serialization cannot fail")
            .len();
        let total = wrapper_overhead + entries_bytes + next_len - 2;
        min_required = min_required.min(total);
        if total <= max_payload {
            best_keep = Some(idx + 1);
        }
    }

    let Some(keep) = best_keep else {
        return Err(ReadError::TooLarge {
            required: min_required as u64,
        });
    };
    let last_name = entries[keep - 1].queue.clone();
    let cut = QueueListResponse {
        queues: entries.into_iter().take(keep).collect(),
        next_cursor: Some(last_name),
        uncounted,
    };
    let bytes = serde_json::to_vec(&cut).expect("QueueListResponse serialization cannot fail");
    debug_assert!(bytes.len() <= max_payload);
    Ok(bytes)
}

/// Decodes exactly `2 * N` lowercase hexadecimal digits into `[u8; N]`.
pub fn parse_lower_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let mut out = [0u8; N];
    let (pairs, _) = digits.as_chunks::<2>();
    for (byte, &[hi, lo]) in out.iter_mut().zip(pairs) {
        let hi = hex_nibble(hi)?;
        let lo = hex_nibble(lo)?;
        *byte = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod json_words;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use autobus_core::id::{
        ClusterId, Epoch, EpochKey, GenerationId, Incarnation, Offset, ReplicaId, Slot,
    };
    use autobus_core::position::Cursor;
    use autobus_core::registry::{ClusterView, Suspicion, TokenView};

    use super::*;
    use crate::test_views::{plain_epoch, plain_node};

    fn sample_view() -> RegistryView {
        let cluster_id = ClusterId([0x11; 16]);
        let gen1 = GenerationId([0x22; 16]);
        let gen2 = GenerationId([0x33; 16]);

        let mut nodes = BTreeMap::new();
        for id in 1u64..=5 {
            let mut suspected_by = BTreeMap::new();
            if id == 3 {
                suspected_by.insert(
                    NodeId(1),
                    Suspicion {
                        reporter: Incarnation {
                            generation: gen2,
                            node: NodeId(1),
                            boot_slot: Slot(5),
                        },
                        seq: 9,
                        failed: Paths::HEARTBEAT.union(Paths::PROBE),
                    },
                );
            }
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("wss://n{id}.example.com:7422"),
                    zone: Some(format!("z{}", (id % 3) + 1)),
                    roles: if id == 5 { Roles::STORAGE } else { Roles::ALL },
                    weight: 10,
                    state: if id == 4 {
                        NodeState::Draining
                    } else {
                        NodeState::Active
                    },
                    changed: Slot(4 + id),
                    full: id == 2,
                    up: id != 3,
                    boot: if id == 5 { None } else { Some(Slot(5 + id)) },
                    suspected_by,
                    ..plain_node(id)
                },
            );
        }

        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");

        // Shard 0: healthy steady-state open epoch.
        let s0_key = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let s0_ep1 = Arc::new(EpochView {
            created: Slot(10),
            floor: off(5),
            last_transition_ms: 1000,
            committed_prefix: off(40),
            durable: vec![off(40), off(40), off(40)],
            ..plain_epoch(s0_key, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(4, 9)])
        });
        let shard0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: Some(s0_key),
            epochs: vec![s0_ep1],
            high_water: Some(Epoch::FIRST),
            trim: Some(Cursor::At {
                generation: gen2,
                epoch: Epoch::FIRST,
                offset: off(5),
            }),
            earlier_trims: Vec::new(),
            trim_ms: 8_000,
            marks: Vec::new(),
            store_gate: Some(Slot(10)),
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: stalled with decided epoch 1 needing sequencer stop + repair
        // and open epoch 2 under write cap.
        let s1_k1 = EpochKey {
            generation: gen2,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let s1_k2 = EpochKey {
            generation: gen2,
            shard: ShardId(1),
            epoch: Epoch::new(2).expect("epoch 2"),
        };
        let s1_ep1 = Arc::new(EpochView {
            created: Slot(10),
            superseded: Some(Slot(20)),
            phase: Phase::Decided,
            last_transition_ms: 5_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(100),
            durable: vec![off(100), off(50), off(50)],
            decision: Some(Decision {
                decided_at: Slot(22),
                version: 1,
                end: off(100),
                losses: vec![LossRange::unknown_tail(off(101)).expect("tail")],
                sources: vec![Location {
                    node: NodeId(1),
                    range: OffsetRange::new(off(1), off(100)).expect("range"),
                }],
                retained_bytes: Some(8_192),
            }),
            ..plain_epoch(s1_k1, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
        });
        let s1_ep2 = Arc::new(EpochView {
            created: Slot(20),
            last_transition_ms: 5_000,
            committed_prefix: off(12),
            durable: vec![off(12), off(12), off(12)],
            ..plain_epoch(s1_k2, inc(2, 7), vec![inc(1, 6), inc(2, 7), inc(4, 9)])
        });
        let shard1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: Some(s1_k2),
            epochs: vec![s1_ep1, s1_ep2],
            high_water: Epoch::new(2),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(22)),
            write_cap: Some(WriteCap {
                since_ms: 5_000,
                used_bytes: Some(2_048),
            }),
            id_hold: Some(IdHold {
                since: Slot(22),
                base_ms: Some(6_000),
                window_ms: 120_000,
            }),
        });

        // Shard 2: unassigned shard.
        let shard2 = Arc::new(ShardView {
            shard: ShardId(2),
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
        });

        let mut tokens = BTreeMap::new();
        let token_creator = ClientKey([0x11; 32]);
        for (idx, uses_left, roles) in [
            (0x10u8, 2, Roles::ALL),
            (0x20u8, 0, Roles::STORAGE),
            (0x30u8, 5, Roles::SEQUENCER),
            (0x40u8, 1, Roles::ALL),
            (0xaa_u8, 2, Roles::ALL),
        ] {
            tokens.insert(
                TokenId([idx; 16]),
                TokenView {
                    by: token_creator,
                    secret_sha256: [idx.wrapping_add(0x11); 32],
                    expires_ms: 999_000 + u64::from(idx),
                    uses_left,
                    roles,
                },
            );
        }

        let mut keys = BTreeMap::new();
        keys.insert(
            ClientKey([0x11; 32]),
            KeyView {
                permissions: Permissions::ALL,
                name: Some("bootstrap".into()),
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            ClientKey([0x22; 32]),
            KeyView {
                permissions: Permissions::PUBLISH,
                name: Some("writer".into()),
                by: Some(KeyAuthor::Admin(ClientKey([0x11; 32]))),
                changed: Slot(10),
            },
        );
        keys.insert(
            ClientKey([0x33; 32]),
            KeyView {
                permissions: Permissions::READ,
                name: None,
                by: Some(KeyAuthor::Admin(ClientKey([0x11; 32]))),
                changed: Slot(11),
            },
        );
        keys.insert(
            ClientKey([0x44; 32]),
            KeyView {
                permissions: Permissions::PUBLISH.union(Permissions::READ),
                name: Some("worker".into()),
                by: Some(KeyAuthor::Admin(ClientKey([0x11; 32]))),
                changed: Slot(12),
            },
        );
        keys.insert(
            ClientKey([0x55; 32]),
            KeyView {
                permissions: Permissions::ADMIN,
                name: Some("ops".into()),
                by: Some(KeyAuthor::Admin(ClientKey([0x11; 32]))),
                changed: Slot(13),
            },
        );

        RegistryView {
            applied: Slot(30),
            time_ms: 70_000,
            tick_seq: 42,
            cluster: Arc::new(ClusterView {
                cluster_id,
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(1)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 3,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(25),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(20),
                change: Some(VoterChange {
                    requested: Slot(28),
                    voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(4)],
                    effective: Some(Slot(35)),
                    cancelled: false,
                }),
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(keys),
            tokens: Arc::new(tokens),
            shards: vec![shard0, shard1, shard2],
        }
    }

    #[test]
    fn token_hash_matches_canonical_domain_separated_sha256() {
        let token = JoinToken {
            cluster: ClusterId([0x22; 16]),
            token: TokenId([0x77; 16]),
            secret: [0xcd; 32],
        };
        let digest = token_hash(&token);

        // Independently assemble the exact 81-byte input specified in Command::TokenCreate.
        let mut expected_input = Vec::new();
        expected_input.extend_from_slice(b"autobus-token-v1");
        expected_input.push(0);
        expected_input.extend_from_slice(&[0x22; 16]);
        expected_input.extend_from_slice(&[0x77; 16]);
        expected_input.extend_from_slice(&[0xcd; 32]);
        assert_eq!(expected_input.len(), 81);
        let expected: [u8; 32] = Sha256::digest(&expected_input).into();
        assert_eq!(digest, expected);

        // Request constructed from JoinToken omits the plaintext secret.
        let req = TokenCreateRequest::from_join_token(&token, 3_600_000, 2, Roles::ALL);
        let json = serde_json::to_string(&req).expect("json");
        assert!(!json.contains(&"cd".repeat(32)));
        let parsed = req.parse_and_validate().expect("valid");
        assert_eq!(parsed.token, token.token);
        assert_eq!(parsed.secret_sha256, digest);
        assert_eq!(parsed.expires_ms, 3_600_000);
        assert_eq!(parsed.uses, 2);
        assert_eq!(parsed.roles, Roles::ALL);
    }

    #[test]
    fn node_promote_request_validates_and_sorts_ascending() {
        let req = NodePromoteRequest {
            nodes: vec![3, 2],
            expect: None,
            dry_run: false,
        };
        let parsed = req.parse_and_validate().expect("valid");
        assert_eq!(parsed.nodes, vec![NodeId(2), NodeId(3)]);
        assert_eq!(parsed.expect, None);
        assert!(!parsed.dry_run);

        let with_expect = NodePromoteRequest {
            nodes: vec![4],
            expect: Some(20),
            dry_run: true,
        };
        let parsed_expect = with_expect.parse_and_validate().expect("valid");
        assert_eq!(parsed_expect.nodes, vec![NodeId(4)]);
        assert_eq!(parsed_expect.expect, Some(Slot(20)));
        assert!(parsed_expect.dry_run);

        let empty = NodePromoteRequest {
            nodes: Vec::new(),
            expect: None,
            dry_run: false,
        };
        assert!(empty.parse_and_validate().is_err());

        let dup = NodePromoteRequest {
            nodes: vec![2, 3, 2],
            expect: None,
            dry_run: false,
        };
        assert!(dup.parse_and_validate().is_err());
    }

    #[test]
    fn token_create_request_rejects_bad_fields() {
        let valid = TokenCreateRequest {
            token_id: "11".repeat(16),
            secret_sha256: "22".repeat(32),
            expires_ms: 1_000,
            uses: 1,
            roles: vec!["storage".into()],
        };
        assert!(valid.parse_and_validate().is_ok());

        let mut bad_expiry = valid.clone();
        bad_expiry.expires_ms = 0;
        assert!(bad_expiry.parse_and_validate().is_err());

        let mut bad_uses = valid.clone();
        bad_uses.uses = 0;
        assert!(bad_uses.parse_and_validate().is_err());

        let mut bad_role = valid.clone();
        bad_role.roles = vec!["bogus".into()];
        assert!(bad_role.parse_and_validate().is_err());

        let mut bad_hex = valid;
        bad_hex.token_id = "ZZ".repeat(16);
        assert!(bad_hex.parse_and_validate().is_err());
    }

    #[test]
    fn cluster_info_builder_populates_generations_voters_change_and_settings() {
        let view = sample_view();
        let info = build_cluster_info(&view);
        assert_eq!(info.cluster_id, ClusterId([0x11; 16]).to_string());
        assert_eq!(info.cluster_version, 1);
        assert_eq!(
            info.active_generation.as_deref(),
            Some(GenerationId([0x33; 16]).to_string().as_str())
        );
        assert_eq!(info.generations.len(), 2);
        assert_eq!(info.applied_slot, 30);
        assert_eq!(info.registry_time_ms, 70_000);
        assert_eq!(info.tick_seq, 42);
        assert_eq!(info.shard_count, 3);
        assert_eq!(info.configured_slot, 25);
        assert_eq!(info.elected_slot, 20);
        assert_eq!(info.voter_replicas, vec![1, 2, 3]);
        assert_eq!(info.voter_nodes, vec![1, 2, 3]);
        assert_eq!(
            info.voter_change,
            Some(VoterChangeInfo {
                requested_slot: 28,
                voter_replicas: vec![1, 2, 4],
                effective_slot: Some(35),
                cancelled: false,
            })
        );
        assert_eq!(info.node_count, 5);
        assert_eq!(info.active_tokens, 5);
        assert_eq!(info.settings.replication, 3);
    }

    #[test]
    fn node_list_paginates_by_limit_and_max_payload_without_skipping_or_duplicating() {
        let view = sample_view();

        // Limit-based pagination across all 5 nodes (pages of 2, 2, 1).
        let p1 = build_node_list(
            &view,
            &NodeListRequest {
                after: None,
                limit: Some(2),
            },
            1 << 20,
        )
        .expect("page 1");
        assert_eq!(
            p1.nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(p1.next_cursor.as_deref(), Some("2"));

        let p2 = build_node_list(
            &view,
            &NodeListRequest {
                after: p1.next_cursor.clone(),
                limit: Some(2),
            },
            1 << 20,
        )
        .expect("page 2");
        assert_eq!(
            p2.nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(),
            vec![3, 4]
        );
        assert_eq!(p2.nodes[0].suspected_by.len(), 1);
        assert_eq!(
            p2.nodes[0].suspected_by[0].failed_paths,
            vec!["heartbeat", "probe"]
        );
        assert_eq!(p2.nodes[1].state, "draining");
        assert!(!p2.nodes[1].voter);
        assert_eq!(p2.next_cursor.as_deref(), Some("4"));

        let p3 = build_node_list(
            &view,
            &NodeListRequest {
                after: p2.next_cursor.clone(),
                limit: Some(2),
            },
            1 << 20,
        )
        .expect("page 3");
        assert_eq!(
            p3.nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(),
            vec![5]
        );
        assert_eq!(p3.nodes[0].boot_slot, None);
        assert_eq!(p3.next_cursor, None);

        // Byte-budget pagination: cap max_payload so at most 1-2 nodes fit per page.
        let mut collected = Vec::new();
        let mut cursor = None;
        let tiny_limit = 700;
        for _ in 0..10 {
            let page = build_node_list(
                &view,
                &NodeListRequest {
                    after: cursor,
                    limit: None,
                },
                tiny_limit,
            )
            .expect("tiny page");
            let wire = serde_json::to_vec(&page).expect("json");
            assert!(
                wire.len() <= tiny_limit,
                "wire {} > {tiny_limit}",
                wire.len()
            );
            assert!(!page.nodes.is_empty());
            collected.extend(page.nodes.into_iter().map(|n| n.node_id));
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(collected, vec![1, 2, 3, 4, 5]);

        // Reject zero limit, non-canonical cursor, and impossible max_payload.
        assert!(matches!(
            build_node_list(
                &view,
                &NodeListRequest {
                    after: None,
                    limit: Some(0),
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_node_list(
                &view,
                &NodeListRequest {
                    after: Some("01".into()),
                    limit: None,
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_node_list(&view, &NodeListRequest::default(), 64),
            Err(AdminBuildError::TooLarge { .. })
        ));
    }

    #[test]
    fn token_list_paginates_by_limit_and_max_payload_and_never_exposes_secret_hash() {
        let view = sample_view();
        let expected_ids: Vec<String> = [0x10u8, 0x20, 0x30, 0x40, 0xaa]
            .into_iter()
            .map(|b| TokenId([b; 16]).to_string())
            .collect();

        // Limit-based pagination across all 5 tokens (2, 2, 1).
        let p1 = build_token_list(
            &view,
            &TokenListRequest {
                after: None,
                limit: Some(2),
            },
            1 << 20,
        )
        .expect("page 1");
        assert_eq!(p1.applied_slot, 30);
        assert_eq!(p1.registry_time_ms, 70_000);
        assert_eq!(
            p1.tokens
                .iter()
                .map(|t| t.token_id.clone())
                .collect::<Vec<_>>(),
            expected_ids[0..2]
        );
        assert_eq!(p1.tokens[1].uses_left, 0);
        assert_eq!(p1.tokens[1].roles, vec!["storage"]);
        assert_eq!(p1.next_cursor.as_deref(), Some(expected_ids[1].as_str()));

        // Wire JSON must never expose any secret or secret_sha256 hash.
        let wire_all = serde_json::to_string(
            &build_token_list(&view, &TokenListRequest::default(), 1 << 20).expect("all"),
        )
        .expect("json");
        assert!(!wire_all.contains("secret"));
        for idx in [0x10u8, 0x20, 0x30, 0x40, 0xaa] {
            let hash_hex = encode_lower_hex(&[idx.wrapping_add(0x11); 32]);
            assert!(!wire_all.contains(&hash_hex));
        }

        let p2 = build_token_list(
            &view,
            &TokenListRequest {
                after: p1.next_cursor.clone(),
                limit: Some(2),
            },
            1 << 20,
        )
        .expect("page 2");
        assert_eq!(
            p2.tokens
                .iter()
                .map(|t| t.token_id.clone())
                .collect::<Vec<_>>(),
            expected_ids[2..4]
        );
        assert_eq!(p2.next_cursor.as_deref(), Some(expected_ids[3].as_str()));

        let p3 = build_token_list(
            &view,
            &TokenListRequest {
                after: p2.next_cursor.clone(),
                limit: Some(2),
            },
            1 << 20,
        )
        .expect("page 3");
        assert_eq!(
            p3.tokens
                .iter()
                .map(|t| t.token_id.clone())
                .collect::<Vec<_>>(),
            expected_ids[4..5]
        );
        assert_eq!(p3.next_cursor, None);

        // Byte-budget pagination under a tight cap.
        let mut collected = Vec::new();
        let mut cursor = None;
        let tiny_limit = 340;
        let mut pages = 0;
        for _ in 0..10 {
            let page = build_token_list(
                &view,
                &TokenListRequest {
                    after: cursor,
                    limit: None,
                },
                tiny_limit,
            )
            .expect("tiny page");
            pages += 1;
            let wire = serde_json::to_vec(&page).expect("json");
            assert!(
                wire.len() <= tiny_limit,
                "wire {} > {tiny_limit}",
                wire.len()
            );
            assert!(!page.tokens.is_empty());
            collected.extend(page.tokens.into_iter().map(|t| t.token_id));
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        assert!(pages >= 2);
        assert_eq!(collected, expected_ids);

        // Reject zero limit, non-canonical/invalid cursor, and impossible max_payload.
        assert!(matches!(
            build_token_list(
                &view,
                &TokenListRequest {
                    after: None,
                    limit: Some(0),
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_token_list(
                &view,
                &TokenListRequest {
                    after: Some("AA".repeat(16)),
                    limit: None,
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_token_list(&view, &TokenListRequest::default(), 64),
            Err(AdminBuildError::TooLarge { .. })
        ));
    }

    #[test]
    fn key_list_paginates_by_limit_and_max_payload_using_canonical_nkeys() {
        let view = sample_view();
        let expected_keys: Vec<String> = [0x11u8, 0x22, 0x33, 0x44, 0x55]
            .into_iter()
            .map(|b| encode_user_public_key(ClientKey([b; 32])))
            .collect();

        // Limit-based pagination across all 5 keys (2, 2, 1).
        let p1 = build_key_list(
            &view,
            &KeyListRequest {
                after: None,
                limit: Some(2),
                include_revoked: false,
            },
            1 << 20,
        )
        .expect("page 1");
        assert_eq!(p1.applied_slot, 30);
        assert_eq!(
            p1.keys.iter().map(|k| k.key.clone()).collect::<Vec<_>>(),
            expected_keys[0..2]
        );
        assert_eq!(p1.keys[0].permissions, vec!["publish", "read", "admin"]);
        assert_eq!(p1.keys[0].name.as_deref(), Some("bootstrap"));
        assert_eq!(p1.keys[0].by, None);
        assert_eq!(p1.keys[0].changed_slot, 1);
        assert_eq!(p1.keys[1].permissions, vec!["publish"]);
        assert_eq!(p1.keys[1].name.as_deref(), Some("writer"));
        assert_eq!(p1.keys[1].by.as_deref(), Some(expected_keys[0].as_str()));
        assert_eq!(p1.keys[1].changed_slot, 10);
        assert_eq!(p1.next_cursor.as_deref(), Some(expected_keys[1].as_str()));

        let p2 = build_key_list(
            &view,
            &KeyListRequest {
                after: p1.next_cursor.clone(),
                limit: Some(2),
                include_revoked: false,
            },
            1 << 20,
        )
        .expect("page 2");
        assert_eq!(
            p2.keys.iter().map(|k| k.key.clone()).collect::<Vec<_>>(),
            expected_keys[2..4]
        );
        assert_eq!(p2.keys[0].permissions, vec!["read"]);
        assert_eq!(p2.keys[1].permissions, vec!["publish", "read"]);
        assert_eq!(p2.next_cursor.as_deref(), Some(expected_keys[3].as_str()));

        let p3 = build_key_list(
            &view,
            &KeyListRequest {
                after: p2.next_cursor.clone(),
                limit: Some(2),
                include_revoked: false,
            },
            1 << 20,
        )
        .expect("page 3");
        assert_eq!(
            p3.keys.iter().map(|k| k.key.clone()).collect::<Vec<_>>(),
            expected_keys[4..5]
        );
        assert_eq!(p3.keys[0].permissions, vec!["admin"]);
        assert_eq!(p3.next_cursor, None);

        // Byte-budget pagination under a tight cap.
        let mut collected = Vec::new();
        let mut cursor = None;
        let tiny_limit = 460;
        let mut pages = 0;
        for _ in 0..10 {
            let page = build_key_list(
                &view,
                &KeyListRequest {
                    after: cursor,
                    limit: None,
                    include_revoked: false,
                },
                tiny_limit,
            )
            .expect("tiny page");
            pages += 1;
            let wire = serde_json::to_vec(&page).expect("json");
            assert!(
                wire.len() <= tiny_limit,
                "wire {} > {tiny_limit}",
                wire.len()
            );
            assert!(!page.keys.is_empty());
            collected.extend(page.keys.into_iter().map(|k| k.key));
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        assert!(pages >= 2);
        assert_eq!(collected, expected_keys);

        // Reject zero limit, invalid cursor, lowercase cursor, and impossible max_payload.
        assert!(matches!(
            build_key_list(
                &view,
                &KeyListRequest {
                    after: None,
                    limit: Some(0),
                    include_revoked: false,
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_key_list(
                &view,
                &KeyListRequest {
                    after: Some("not-an-nkey".into()),
                    limit: None,
                    include_revoked: false,
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_key_list(
                &view,
                &KeyListRequest {
                    after: Some(expected_keys[0].to_ascii_lowercase()),
                    limit: None,
                    include_revoked: false,
                },
                1 << 20
            ),
            Err(AdminBuildError::InvalidRequest(_))
        ));
        assert!(matches!(
            build_key_list(&view, &KeyListRequest::default(), 64),
            Err(AdminBuildError::TooLarge { .. })
        ));
    }

    #[test]
    fn shard_list_and_shard_info_report_stalled_filter_repair_ranges_and_blocked_on() {
        let view = sample_view();

        let all = build_shard_list(&view, &ShardListRequest::default(), 1 << 20).expect("all");
        assert_eq!(all.shards.len(), 3);
        assert!(!all.shards[0].stalled);
        assert!(all.shards[0].id_ready);
        assert!(all.shards[1].stalled);
        assert!(!all.shards[1].id_ready);
        assert_eq!(all.shards[1].oldest_unresolved_age_ms, Some(65_000));
        assert!(all.shards[2].stalled);
        assert_eq!(all.shards[2].blocked_on, vec!["unassigned"]);
        assert_eq!(all.next_cursor, None);

        // --stalled skips healthy shard 0 and paginates shard 1 -> shard 2 cleanly.
        let st1 = build_shard_list(
            &view,
            &ShardListRequest {
                after: None,
                limit: Some(1),
                stalled: true,
            },
            1 << 20,
        )
        .expect("stalled 1");
        assert_eq!(st1.shards.len(), 1);
        assert_eq!(st1.shards[0].shard, 1);
        assert_eq!(st1.next_cursor.as_deref(), Some("1"));

        let st2 = build_shard_list(
            &view,
            &ShardListRequest {
                after: st1.next_cursor.clone(),
                limit: Some(1),
                stalled: true,
            },
            1 << 20,
        )
        .expect("stalled 2");
        assert_eq!(st2.shards.len(), 1);
        assert_eq!(st2.shards[0].shard, 2);
        assert_eq!(st2.next_cursor, None);

        // Detailed shard info for shard 1 surfaces decision, repair_ranges, and blocked_on.
        let info = build_shard_info(&view, ShardId(1), false).expect("shard 1 info");
        assert_eq!(info.shard, 1);
        assert_eq!(info.current_epoch, Some(2));
        assert_eq!(info.epochs.len(), 2);
        let ep1 = &info.epochs[0];
        assert_eq!(ep1.phase, "decided");
        assert_eq!(ep1.committed_prefix, 100);
        assert_eq!(ep1.durable_prefix, 50);
        assert_eq!(ep1.repair_from, 50);
        assert_eq!(
            ep1.repair_ranges,
            vec![OffsetRangeInfo {
                first: 51,
                last: 100
            }]
        );
        assert_eq!(ep1.blocked_on, vec!["sequencer_stop", "repair:51:100"]);
        let dec = ep1.decision.as_ref().expect("decision");
        assert_eq!(dec.version, 1);
        assert_eq!(dec.end, 100);
        assert_eq!(dec.retained_bytes, Some(8_192));
        assert_eq!(
            dec.losses,
            vec![LossRangeInfo {
                first: 101,
                last: None
            }]
        );

        assert!(matches!(
            build_shard_info(&view, ShardId(99), false),
            Err(AdminBuildError::NotFound(_))
        ));
    }

    #[test]
    fn shard_confirm_stop_request_validates_fields_and_bounds() {
        let gen_hex = "7d91aa3f8e6d4920b65a741ac5500cef";
        let other_gen_hex = "11111111111111111111111111111111";
        let valid = ShardConfirmStopRequest {
            shard: 17,
            generation: gen_hex.into(),
            epoch: 7,
            sequencer: format!("{gen_hex}:3:42"),
            confirm_fenced: true,
            reason: "host powered off and disk wiped".into(),
        };
        let parsed = valid.parse_and_validate().expect("valid request");
        assert_eq!(parsed.key.shard, ShardId(17));
        assert_eq!(parsed.key.epoch.get(), 7);
        assert_eq!(parsed.sequencer.node, NodeId(3));
        assert_eq!(parsed.sequencer.boot_slot.0, 42);
        assert_eq!(parsed.reason, "host powered off and disk wiped");

        // Exact MAX_OPERATOR_REASON_BYTES boundary passes; +1 fails.
        let mut at_max = valid.clone();
        at_max.reason = "a".repeat(MAX_OPERATOR_REASON_BYTES);
        assert!(at_max.parse_and_validate().is_ok());

        let mut over_max = valid.clone();
        over_max.reason = "a".repeat(MAX_OPERATOR_REASON_BYTES + 1);
        assert!(over_max.parse_and_validate().is_err());

        // confirm_fenced must be true.
        let mut unfenced = valid.clone();
        unfenced.confirm_fenced = false;
        assert!(unfenced.parse_and_validate().is_err());

        // Epoch 0 and above Epoch::MAX fail.
        for bad_epoch in [0, Epoch::MAX.get() + 1] {
            let mut bad = valid.clone();
            bad.epoch = bad_epoch;
            assert!(bad.parse_and_validate().is_err(), "epoch {bad_epoch}");
        }

        // Bad generation, bad sequencer, mismatched generation, empty/blank reason fail.
        let mut bad_gen = valid.clone();
        bad_gen.generation = "NOTHEX".into();
        assert!(bad_gen.parse_and_validate().is_err());

        let mut bad_seq = valid.clone();
        bad_seq.sequencer = format!("{gen_hex}:03:42");
        assert!(bad_seq.parse_and_validate().is_err());

        let mut mismatch_gen = valid.clone();
        mismatch_gen.sequencer = format!("{other_gen_hex}:3:42");
        assert!(mismatch_gen.parse_and_validate().is_err());

        for blank in ["", "   \t\n"] {
            let mut bad_reason = valid.clone();
            bad_reason.reason = blank.into();
            assert!(bad_reason.parse_and_validate().is_err());
        }

        // Unknown fields (such as a spoofed caller key) are rejected by serde.
        let spoofed = format!(
            r#"{{"shard":17,"generation":"{gen_hex}","epoch":7,"sequencer":"{gen_hex}:3:42","confirm_fenced":true,"reason":"ok","key":"deadbeef"}}"#
        );
        assert!(serde_json::from_str::<ShardConfirmStopRequest>(&spoofed).is_err());
    }

    #[test]
    fn shard_info_and_list_surface_epoch_evidence_and_redact_operator_fields_for_read() {
        use autobus_core::registry::{EpochEvidence, MemberEvidence};

        let mut view = sample_view();
        let gen2 = view.active_generation().expect("gen2");
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");
        let op_key = ClientKey([0xA5; 32]);
        let op_key_nkey = encode_user_public_key(op_key);
        let stop_reason = "SECRET-STOP-REASON-123";
        let forced_reason = "SECRET-FORCED-REASON-456";
        let abandon_reason = "SECRET-ABANDON-REASON-789";

        // Add a banned incarnation on node 3 to confirm NODE.LIST surfaces it.
        Arc::make_mut(&mut view.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .banned
            .push(inc(3, 8));

        // Populate rich EpochEvidence on shard 1 epoch 1 (decided) and add an
        // abandoned epoch on shard 0 epoch 2.
        let s1_k1 = view.shards[1].epochs[0].key;
        let rich_evidence = Arc::new(EpochEvidence {
            members: vec![
                MemberEvidence {
                    fence: Some(FenceReceipt {
                        key: s1_k1,
                        member: inc(1, 6),
                        answered_by: inc(1, 6),
                        applied: Slot(21),
                    }),
                    tail: Some(TailReport {
                        clean: true,
                        floor: Offset::ZERO,
                        tail: off(100),
                        beyond: vec![OffsetRange::new(off(105), off(110)).expect("beyond")],
                        unavailable: vec![OffsetRange::new(off(101), off(104)).expect("unavail")],
                        committed: off(100),
                        retained_bytes: 8_192,
                        newest_ms: 0,
                    }),
                    reported_by: Some(Slot(19)),
                },
                MemberEvidence {
                    fence: Some(FenceReceipt {
                        key: s1_k1,
                        member: inc(2, 7),
                        answered_by: inc(2, 19),
                        applied: Slot(21),
                    }),
                    tail: None,
                    ..MemberEvidence::default()
                },
                MemberEvidence::default(),
            ],
            reported_bytes: Some(12_345),
            stop: Some(StopEvidence::Operator {
                key: op_key,
                reason: stop_reason.into(),
            }),
            final_commit: Some(off(100)),
            receipts: vec![RepairReceipt {
                key: s1_k1,
                decided_at: Slot(22),
                holder: inc(4, 9),
                ranges: vec![OffsetRange::new(off(51), off(100)).expect("receipt")],
            }],
            forced: vec![ForcedLoss {
                slot: Slot(22),
                by: op_key,
                range: Some(OffsetRange::new(off(101), off(104)).expect("forced")),
                gone: vec![inc(3, 8)],
                reason: forced_reason.into(),
            }],
            abandoned: Some(Abandoned {
                slot: Slot(25),
                by: op_key,
                banned: vec![inc(1, 6), inc(2, 7), inc(3, 8)],
                reason: abandon_reason.into(),
            }),
        });
        let s1_mut = Arc::make_mut(&mut view.shards[1]);
        let ep1_mut = Arc::make_mut(&mut s1_mut.epochs[0]);
        ep1_mut.stopped = true;
        ep1_mut.evidence = rich_evidence;

        // 1. Read-only SHARD.INFO includes all non-admin evidence and strips
        //    operator keys and reasons completely.
        let read_info = build_shard_info(&view, ShardId(1), false).expect("read shard info");
        let read_json = serde_json::to_string(&read_info).expect("read json");
        assert!(!read_json.contains(&op_key_nkey));
        assert!(!read_json.contains(stop_reason));
        assert!(!read_json.contains(forced_reason));
        assert!(!read_json.contains(abandon_reason));

        let read_ep = &read_info.epochs[0];
        assert_eq!(read_ep.reported_bytes, Some(12_345));
        assert_eq!(read_ep.final_commit, Some(100));
        assert_eq!(read_ep.member_evidence.len(), 2);
        assert_eq!(read_ep.member_evidence[0].node_id, 1);
        let f0 = read_ep.member_evidence[0].fence.as_ref().expect("fence 1");
        assert_eq!(f0.fenced_by, inc(1, 6).to_string());
        assert_eq!(f0.applied_slot, 21);
        let t0 = read_ep.member_evidence[0].tail.as_ref().expect("tail 1");
        assert!(t0.clean);
        assert_eq!(t0.tail, 100);
        assert_eq!(
            t0.beyond,
            vec![OffsetRangeInfo {
                first: 105,
                last: 110
            }]
        );
        assert_eq!(
            t0.unavailable,
            vec![OffsetRangeInfo {
                first: 101,
                last: 104
            }]
        );
        assert_eq!(t0.retained_bytes, 8_192);
        let tail_json = serde_json::to_string(t0).expect("tail json");
        assert!(!tail_json.contains("fenced_by"));
        assert!(!tail_json.contains("answered_by"));
        assert_eq!(read_ep.member_evidence[0].reported_by, Some(19));
        let me0_json = serde_json::to_string(&read_ep.member_evidence[0]).expect("me0 json");
        assert!(me0_json.contains(r#""reported_by":19"#));
        assert_eq!(read_ep.member_evidence[1].node_id, 2);
        let f1 = read_ep.member_evidence[1].fence.as_ref().expect("fence 2");
        assert_eq!(f1.fenced_by, inc(2, 19).to_string());
        assert!(read_ep.member_evidence[1].tail.is_none());
        assert_eq!(read_ep.member_evidence[1].reported_by, None);
        let me1_json = serde_json::to_string(&read_ep.member_evidence[1]).expect("me1 json");
        assert!(!me1_json.contains("reported_by"));

        let read_stop = read_ep.stop_evidence.as_ref().expect("stop");
        assert_eq!(read_stop.kind, "operator");
        assert_eq!(read_stop.operator_key, None);
        assert_eq!(read_stop.reason, None);

        assert_eq!(read_ep.receipts.len(), 1);
        assert_eq!(read_ep.receipts[0].holder, inc(4, 9).to_string());
        assert_eq!(read_ep.receipts[0].decided_at_slot, 22);

        assert_eq!(read_ep.forced_losses.len(), 1);
        assert_eq!(read_ep.forced_losses[0].slot, 22);
        assert_eq!(
            read_ep.forced_losses[0].range,
            Some(OffsetRangeInfo {
                first: 101,
                last: 104
            })
        );
        assert_eq!(read_ep.forced_losses[0].gone, vec![inc(3, 8).to_string()]);
        assert_eq!(read_ep.forced_losses[0].operator_key, None);
        assert_eq!(read_ep.forced_losses[0].reason, None);

        let read_ab = read_ep.abandoned.as_ref().expect("abandoned");
        assert_eq!(read_ab.slot, 25);
        assert_eq!(read_ab.banned.len(), 3);
        assert_eq!(read_ab.operator_key, None);
        assert_eq!(read_ab.reason, None);

        // 2. Admin SHARD.INFO includes operator keys (canonical U... NKey) and reasons.
        let admin_info = build_shard_info(&view, ShardId(1), true).expect("admin shard info");
        let admin_ep = &admin_info.epochs[0];
        let admin_stop = admin_ep.stop_evidence.as_ref().expect("admin stop");
        assert_eq!(admin_stop.kind, "operator");
        assert_eq!(
            admin_stop.operator_key.as_deref(),
            Some(op_key_nkey.as_str())
        );
        assert_eq!(admin_stop.reason.as_deref(), Some(stop_reason));
        assert_eq!(
            admin_ep.forced_losses[0].operator_key.as_deref(),
            Some(op_key_nkey.as_str())
        );
        assert_eq!(
            admin_ep.forced_losses[0].reason.as_deref(),
            Some(forced_reason)
        );
        let admin_ab = admin_ep.abandoned.as_ref().expect("admin abandoned");
        assert_eq!(admin_ab.operator_key.as_deref(), Some(op_key_nkey.as_str()));
        assert_eq!(admin_ab.reason.as_deref(), Some(abandon_reason));

        // 3. SHARD.LIST summarizes evidence without leaking operator keys or reasons.
        let list = build_shard_list(&view, &ShardListRequest::default(), 1 << 20).expect("list");
        let list_json = serde_json::to_string(&list).expect("list json");
        assert!(!list_json.contains(&op_key_nkey));
        assert!(!list_json.contains(stop_reason));
        assert!(!list_json.contains(forced_reason));
        assert!(!list_json.contains(abandon_reason));
        let sum1 = &list.shards[1];
        assert_eq!(sum1.loss_ranges_count, 1);
        assert_eq!(sum1.forced_loss_count, 1);
        assert_eq!(sum1.abandoned_epochs, 1);
        assert_eq!(sum1.receipt_count, 1);
        assert_eq!(sum1.retained_bytes, 8_192);
        assert_eq!(sum1.reported_bytes, Some(12_345));
        assert_eq!(
            sum1.oldest_unresolved_stop_kind.as_deref(),
            Some("operator")
        );
        assert_eq!(sum1.oldest_unresolved_final_commit, Some(100));
        assert_eq!(sum1.oldest_unresolved_tails_reported, Some(1));

        // 4. NODE.LIST surfaces banned incarnations on node 3.
        let nodes = build_node_list(&view, &NodeListRequest::default(), 1 << 20).expect("nodes");
        assert_eq!(nodes.nodes[2].node_id, 3);
        assert_eq!(nodes.nodes[2].banned, vec![inc(3, 8).to_string()]);
        assert!(nodes.nodes[0].banned.is_empty());

        // 5. Stopped and ProcessExited stop evidence variants serialize cleanly.
        let stopped_ev = StopEvidenceInfo::from_evidence(
            &StopEvidence::Stopped {
                key: s1_k1,
                sequencer: inc(1, 6),
                committed: off(77),
            },
            false,
        );
        assert_eq!(stopped_ev.kind, "stopped");
        assert_eq!(
            stopped_ev.sequencer.as_deref(),
            Some(inc(1, 6).to_string().as_str())
        );
        assert_eq!(stopped_ev.committed, Some(77));

        let exited_ev = StopEvidenceInfo::from_evidence(
            &StopEvidence::ProcessExited {
                attested_by: inc(1, 15),
            },
            false,
        );
        assert_eq!(exited_ev.kind, "process_exited");
        assert_eq!(
            exited_ev.attested_by.as_deref(),
            Some(inc(1, 15).to_string().as_str())
        );
    }

    #[test]
    fn shard_abandon_epoch_request_validates_fields_flags_and_canonicalizes_members() {
        let gen_hex = "7d91aa3f8e6d4920b65a741ac5500cef";
        let other_gen_hex = "11111111111111111111111111111111";
        let req_id_hex = "0123456789abcdef0123456789abcdef";
        let valid = ShardAbandonEpochRequest {
            request_id: Some(req_id_hex.into()),
            shard: 4,
            generation: gen_hex.into(),
            epoch: 2,
            sequencer: format!("{gen_hex}:1:11"),
            members: vec![
                format!("{gen_hex}:3:13"),
                format!("{gen_hex}:1:11"),
                format!("{gen_hex}:2:12"),
            ],
            waive_linearizability: true,
            accept_loss: true,
            reason: "entire rack lost permanently".into(),
        };
        let parsed = valid.parse_and_validate().expect("valid abandon request");
        assert_eq!(
            parsed.request_id,
            Some([
                0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
                0xcd, 0xef
            ])
        );
        assert_eq!(parsed.key.shard, ShardId(4));
        assert_eq!(parsed.key.epoch.get(), 2);
        assert_eq!(parsed.sequencer.node, NodeId(1));
        assert_eq!(
            parsed.members.iter().map(|m| m.node.0).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        // Omitted request_id is allowed (server generates a fresh ID).
        let mut no_id = valid.clone();
        no_id.request_id = None;
        assert_eq!(no_id.parse_and_validate().expect("no id").request_id, None);

        // Both safety flags are mandatory.
        let mut no_waive = valid.clone();
        no_waive.waive_linearizability = false;
        assert!(no_waive.parse_and_validate().is_err());

        let mut no_loss = valid.clone();
        no_loss.accept_loss = false;
        assert!(no_loss.parse_and_validate().is_err());

        // Bad request_id, generation, epoch, sequencer, members, duplicates, reason.
        let mut bad_req_id = valid.clone();
        bad_req_id.request_id = Some("ABCD".into());
        assert!(bad_req_id.parse_and_validate().is_err());

        let mut bad_gen = valid.clone();
        bad_gen.generation = "bad".into();
        assert!(bad_gen.parse_and_validate().is_err());

        let mut bad_epoch = valid.clone();
        bad_epoch.epoch = 0;
        assert!(bad_epoch.parse_and_validate().is_err());

        let mut wrong_seq_gen = valid.clone();
        wrong_seq_gen.sequencer = format!("{other_gen_hex}:1:11");
        assert!(wrong_seq_gen.parse_and_validate().is_err());

        let mut empty_members = valid.clone();
        empty_members.members.clear();
        assert!(empty_members.parse_and_validate().is_err());

        let mut wrong_member_gen = valid.clone();
        wrong_member_gen.members[0] = format!("{other_gen_hex}:3:13");
        assert!(wrong_member_gen.parse_and_validate().is_err());

        let mut dup_inc = valid.clone();
        dup_inc.members.push(format!("{gen_hex}:1:11"));
        assert!(dup_inc.parse_and_validate().is_err());

        let mut dup_node = valid.clone();
        dup_node.members.push(format!("{gen_hex}:1:99"));
        assert!(dup_node.parse_and_validate().is_err());

        // Empty or omitted reason is accepted (reason is optional for abandonment),
        // while a reason over MAX_OPERATOR_REASON_BYTES is still refused.
        let mut empty_reason = valid.clone();
        empty_reason.reason = String::new();
        assert_eq!(
            empty_reason
                .parse_and_validate()
                .expect("empty reason allowed")
                .reason,
            ""
        );
        let no_reason_json = format!(
            r#"{{"shard":4,"generation":"{gen_hex}","epoch":2,"sequencer":"{gen_hex}:1:11","members":["{gen_hex}:1:11"],"waive_linearizability":true,"accept_loss":true}}"#
        );
        let parsed_no_reason: ShardAbandonEpochRequest =
            serde_json::from_str(&no_reason_json).expect("omitted reason deserializes");
        assert_eq!(parsed_no_reason.reason, "");
        assert!(parsed_no_reason.parse_and_validate().is_ok());

        let mut over_max = valid.clone();
        over_max.reason = "r".repeat(MAX_OPERATOR_REASON_BYTES + 1);
        assert!(over_max.parse_and_validate().is_err());

        // Empty recorded reason on Abandoned / ForcedLoss / StopEvidence::Operator
        // is omitted from JSON even for admin callers, while operator_key stays.
        let op_key = ClientKey([0x77; 32]);
        let ab_empty = AbandonedInfo::from_abandoned(
            &Abandoned {
                slot: Slot(9),
                by: op_key,
                banned: Vec::new(),
                reason: String::new(),
            },
            true,
        );
        assert_eq!(
            ab_empty.operator_key.as_deref(),
            Some(encode_user_public_key(op_key).as_str())
        );
        assert_eq!(ab_empty.reason, None);
        assert!(
            !serde_json::to_string(&ab_empty)
                .expect("ab json")
                .contains("\"reason\"")
        );

        // Unknown fields (such as spoofed author `by` or `key`) fail deserialization.
        let spoofed = format!(
            r#"{{"shard":4,"generation":"{gen_hex}","epoch":2,"sequencer":"{gen_hex}:1:11","members":["{gen_hex}:1:11"],"waive_linearizability":true,"accept_loss":true,"reason":"ok","by":"deadbeef"}}"#
        );
        assert!(serde_json::from_str::<ShardAbandonEpochRequest>(&spoofed).is_err());
    }

    #[test]
    fn shard_force_end_request_validates_both_forms_and_reviewed_bounds() {
        let gen_hex = "7d91aa3f8e6d4920b65a741ac5500cef";
        let req_id_hex = "0123456789abcdef0123456789abcdef";

        // Fenced dry-run: reviewed omitted, empty reason allowed, gone sorted by node.
        let fenced_dry = ShardForceEndRequest {
            request_id: None,
            shard: 2,
            generation: gen_hex.into(),
            epoch: 3,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: vec![format!("{gen_hex}:3:13"), format!("{gen_hex}:1:11")],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        };
        let parsed = fenced_dry.parse_and_validate().expect("fenced dry_run ok");
        assert!(parsed.dry_run);
        assert_eq!(parsed.expect.phase, Phase::Fenced);
        assert_eq!(parsed.expect.version, None);
        assert_eq!(parsed.range, None);
        assert_eq!(parsed.reviewed, None);
        assert_eq!(
            parsed.gone.iter().map(|g| g.node.0).collect::<Vec<_>>(),
            vec![1, 3]
        );

        // Fenced apply requires reviewed; dry_run forbids reviewed.
        let mut fenced_apply_no_review = fenced_dry.clone();
        fenced_apply_no_review.dry_run = false;
        assert!(fenced_apply_no_review.parse_and_validate().is_err());

        let mut fenced_apply = fenced_apply_no_review;
        fenced_apply.request_id = Some(req_id_hex.into());
        fenced_apply.reviewed = Some(ReviewedEndInfo {
            end: 100,
            losses: vec![LossRangeInfo {
                first: 101,
                last: None,
            }],
        });
        let p_apply = fenced_apply.parse_and_validate().expect("fenced apply ok");
        assert!(!p_apply.dry_run);
        assert_eq!(p_apply.reviewed.as_ref().expect("reviewed").end.get(), 100);

        // Fenced apply with bounded loss(es) and an unknown tail (e.g. lost 1:1 and 5:end,
        // kept 2:4) parses cleanly and retains the exact surviving stretch.
        let mut fenced_multi_loss = fenced_apply.clone();
        fenced_multi_loss.reviewed = Some(ReviewedEndInfo {
            end: 4,
            losses: vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(1),
                },
                LossRangeInfo {
                    first: 5,
                    last: None,
                },
            ],
        });
        let p_multi = fenced_multi_loss
            .parse_and_validate()
            .expect("fenced multi-loss apply ok");
        let reviewed_multi = p_multi.reviewed.expect("reviewed");
        assert_eq!(reviewed_multi.end.get(), 4);
        assert_eq!(reviewed_multi.losses.len(), 2);
        let kept: Vec<OffsetRangeInfo> =
            retained(Offset::ZERO, reviewed_multi.end, &reviewed_multi.losses)
                .into_iter()
                .map(OffsetRangeInfo::from)
                .collect();
        assert_eq!(kept, vec![OffsetRangeInfo { first: 2, last: 4 }]);

        // Unknown tail before a bounded loss is rejected.
        let mut bad_tail_order = fenced_apply.clone();
        bad_tail_order.reviewed = Some(ReviewedEndInfo {
            end: 4,
            losses: vec![
                LossRangeInfo {
                    first: 1,
                    last: None,
                },
                LossRangeInfo {
                    first: 5,
                    last: Some(6),
                },
            ],
        });
        assert!(bad_tail_order.parse_and_validate().is_err());

        let mut fenced_dry_with_review = fenced_apply.clone();
        fenced_dry_with_review.dry_run = true;
        assert!(fenced_dry_with_review.parse_and_validate().is_err());

        // Fenced rejects decision_version or loss_range.
        let mut fenced_with_v = fenced_dry.clone();
        fenced_with_v.decision_version = Some(0);
        assert!(fenced_with_v.parse_and_validate().is_err());

        let mut fenced_with_range = fenced_dry.clone();
        fenced_with_range.loss_range = Some(OffsetRangeInfo { first: 1, last: 2 });
        assert!(fenced_with_range.parse_and_validate().is_err());

        // Decided/recovered requires both decision_version and loss_range and forbids reviewed.
        let decided_req = ShardForceEndRequest {
            request_id: Some(req_id_hex.into()),
            shard: 2,
            generation: gen_hex.into(),
            epoch: 3,
            expected_state: "recovered".into(),
            decision_version: Some(1),
            loss_range: Some(OffsetRangeInfo {
                first: 10,
                last: 20,
            }),
            reviewed: None,
            gone: vec![format!("{gen_hex}:2:12")],
            accept_loss: true,
            reason: String::new(),
            dry_run: false,
        };
        let p_dec = decided_req.parse_and_validate().expect("recovered ok");
        assert_eq!(p_dec.expect.phase, Phase::Recovered);
        assert_eq!(p_dec.expect.version, Some(1));
        assert_eq!(p_dec.range.expect("range").first().get(), 10);
        assert_eq!(p_dec.range.expect("range").last().get(), 20);

        let mut dec_no_v = decided_req.clone();
        dec_no_v.decision_version = None;
        assert!(dec_no_v.parse_and_validate().is_err());

        let mut dec_no_range = decided_req.clone();
        dec_no_range.loss_range = None;
        assert!(dec_no_range.parse_and_validate().is_err());

        let mut dec_bad_range = decided_req.clone();
        dec_bad_range.loss_range = Some(OffsetRangeInfo {
            first: 20,
            last: 10,
        });
        assert!(dec_bad_range.parse_and_validate().is_err());

        let mut dec_zero_range = decided_req.clone();
        dec_zero_range.loss_range = Some(OffsetRangeInfo { first: 0, last: 10 });
        assert!(dec_zero_range.parse_and_validate().is_err());

        let mut dec_with_review = decided_req.clone();
        dec_with_review.reviewed = Some(ReviewedEndInfo {
            end: 50,
            losses: Vec::new(),
        });
        assert!(dec_with_review.parse_and_validate().is_err());

        // Common rejections: accept_loss=false, bad state, duplicate gone node, over-max reason, spoofed field.
        let mut no_accept = decided_req.clone();
        no_accept.accept_loss = false;
        assert!(no_accept.parse_and_validate().is_err());

        for bad_state in ["open", "closing", "Fenced", "unknown"] {
            let mut bad = fenced_dry.clone();
            bad.expected_state = bad_state.into();
            assert!(bad.parse_and_validate().is_err(), "{bad_state}");
        }

        let mut dup_node = decided_req.clone();
        dup_node.gone.push(format!("{gen_hex}:2:99"));
        assert!(dup_node.parse_and_validate().is_err());

        let mut over_reason = decided_req.clone();
        over_reason.reason = "x".repeat(MAX_OPERATOR_REASON_BYTES + 1);
        assert!(over_reason.parse_and_validate().is_err());

        let spoofed = format!(
            r#"{{"shard":2,"generation":"{gen_hex}","epoch":3,"expected_state":"fenced","accept_loss":true,"dry_run":true,"by":"deadbeef"}}"#
        );
        assert!(serde_json::from_str::<ShardForceEndRequest>(&spoofed).is_err());
    }

    #[test]
    fn build_force_end_review_uses_seam_review_and_may_hold() {
        use autobus_core::registry::{EpochEvidence, MemberEvidence};

        let mut view = sample_view();
        let gen2 = view.active_generation().expect("gen2");
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");

        // Move node 3's current boot from 8 to 20 (while epoch 1's replica is
        // still 3:8) so we verify gone takes NodeView::boot (3:20), not 3:8.
        Arc::make_mut(&mut view.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .boot = Some(Slot(20));

        // Turn shard 1 epoch 1 into Phase::Fenced with member 1 clean (tail 100),
        // member 2 dirty (tail 80), member 3 silent.
        let s1_k1 = view.shards[1].epochs[0].key;
        {
            let s1 = Arc::make_mut(&mut view.shards[1]);
            let ep1 = Arc::make_mut(&mut s1.epochs[0]);
            ep1.phase = Phase::Fenced;
            ep1.decision = None;
            ep1.evidence = Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s1_k1,
                            member: inc(1, 6),
                            answered_by: inc(1, 6),
                            applied: Slot(21),
                        }),
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: off(100),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(100),
                            retained_bytes: 4_096,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(6)),
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s1_k1,
                            member: inc(2, 7),
                            answered_by: inc(2, 7),
                            applied: Slot(21),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(80),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(80),
                            retained_bytes: 2_048,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence::default(),
                ],
                ..EpochEvidence::default()
            });
        }

        // 1. Fenced without naming silent down node 3 -> MissingGone offers 3:20;
        //    when node 3 is UP -> MissingGone says up without offering 3:20.
        let parsed_no_gone = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        let down_missing = vec![MissingGoneNode {
            node: NodeId(3),
            up: false,
            down_boot: Some(inc(3, 20).to_string()),
        }];
        assert_eq!(
            build_force_end_review(&view, &parsed_no_gone),
            Err(ForceEndReviewError::MissingGone {
                range_form: false,
                missing: down_missing.clone(),
            })
        );
        let down_desc = format_missing_gone_description(false, &down_missing);
        assert!(down_desc.contains("node 3 is down"), "desc={down_desc}");
        assert!(
            down_desc.contains(&inc(3, 20).to_string()),
            "desc={down_desc}"
        );

        let mut up_view = view.clone();
        Arc::make_mut(&mut up_view.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = true;
        let up_missing = vec![MissingGoneNode {
            node: NodeId(3),
            up: true,
            down_boot: None,
        }];
        assert_eq!(
            build_force_end_review(&up_view, &parsed_no_gone),
            Err(ForceEndReviewError::MissingGone {
                range_form: false,
                missing: up_missing.clone(),
            })
        );
        let up_desc = format_missing_gone_description(false, &up_missing);
        assert!(up_desc.contains("node 3 is up"), "desc={up_desc}");
        assert!(up_desc.contains("may still answer"), "desc={up_desc}");
        assert!(!up_desc.contains(&inc(3, 20).to_string()), "desc={up_desc}");

        // 2. Naming the old epoch member boot 3:8 instead of current last boot 3:20 -> StaleIncarnation.
        let parsed_stale_gone = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: vec![inc(3, 8).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        assert_eq!(
            build_force_end_review(&view, &parsed_stale_gone),
            Err(ForceEndReviewError::Rejected(Rejected::StaleIncarnation {
                current: Some(Slot(20)),
            }))
        );

        // 3. Naming current last boot 3:20 -> clean member 1 yields end=100, losses=[].
        let parsed_clean = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: vec![inc(3, 20).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        let clean_rev = build_force_end_review(&view, &parsed_clean).expect("clean review");
        assert!(clean_rev.dry_run);
        assert_eq!(clean_rev.end, Some(100));
        assert!(clean_rev.losses.is_empty());

        // 4. Naming both clean member 1 (1:6) and silent member 3 (3:20) leaves
        //    only dirty member 2 -> end=80, losses=[81..end].
        let parsed_dirty = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: vec![inc(1, 6).to_string(), inc(3, 20).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        let dirty_rev = build_force_end_review(&view, &parsed_dirty).expect("dirty review");
        assert_eq!(dirty_rev.end, Some(80));
        assert_eq!(
            dirty_rev.losses,
            vec![LossRangeInfo {
                first: 81,
                last: None
            }]
        );

        // 5. Decided/Recovered form: may_hold requires both listed source node 1
        //    and silent durable node 3 (durable 50 >= range.first 30).
        {
            let s1 = Arc::make_mut(&mut view.shards[1]);
            let ep1 = Arc::make_mut(&mut s1.epochs[0]);
            ep1.phase = Phase::Recovered;
            ep1.stopped = false;
            ep1.decision = Some(Decision {
                decided_at: Slot(22),
                version: 1,
                end: off(100),
                losses: vec![LossRange::bounded(
                    OffsetRange::new(off(10), off(19)).expect("r"),
                )],
                sources: Vec::new(),
                retained_bytes: Some(4_096),
            });
            ep1.locations = vec![Location {
                node: NodeId(1),
                range: OffsetRange::new(off(1), off(100)).expect("r"),
            }];
            ep1.durable[1] = off(20);
            let ev = Arc::make_mut(&mut ep1.evidence);
            if let Some(tail2) = ev.members[1].tail.as_mut() {
                tail2.tail = off(20);
                tail2.committed = off(20);
            }
        }
        let rec_req = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "recovered".into(),
            decision_version: Some(1),
            loss_range: Some(OffsetRangeInfo {
                first: 30,
                last: 40,
            }),
            reviewed: None,
            gone: vec![inc(1, 6).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        // Unstopped recovered epoch preview does not stop at StopRequired:
        // missing node 3 still reports MissingGone, and a complete gone list
        // returns a review naming the old sequencer in stop_required_sequencer.
        assert_eq!(
            build_force_end_review(&view, &rec_req),
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: vec![MissingGoneNode {
                    node: NodeId(3),
                    up: false,
                    down_boot: Some(inc(3, 20).to_string()),
                }],
            })
        );
        let unstopped_full_req = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "recovered".into(),
            decision_version: Some(1),
            loss_range: Some(OffsetRangeInfo {
                first: 30,
                last: 40,
            }),
            reviewed: None,
            gone: vec![inc(1, 6).to_string(), inc(3, 20).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        let unstopped_rev =
            build_force_end_review(&view, &unstopped_full_req).expect("unstopped review ok");
        assert_eq!(
            unstopped_rev.stop_required_sequencer.as_deref(),
            Some(inc(1, 6).to_string().as_str())
        );

        let unstopped_range_rev = build_force_end_range_review(
            &view,
            &unstopped_full_req,
            &[
                Holding {
                    node: NodeId(1),
                    has: Some(Vec::new()),
                },
                Holding {
                    node: NodeId(3),
                    has: None,
                },
            ],
        )
        .expect("unstopped range review ok");
        assert_eq!(
            unstopped_range_rev.stop_required_sequencer.as_deref(),
            Some(inc(1, 6).to_string().as_str())
        );
        assert_eq!(unstopped_range_rev.holders.len(), 2);
        assert_eq!(unstopped_range_rev.warnings.len(), 1);
        let stop_desc = format_stop_required_description(
            EpochKey {
                generation: gen2,
                shard: ShardId(1),
                epoch: Epoch::FIRST,
            },
            inc(1, 6),
        );
        assert!(!stop_desc.contains("has loss"), "desc={stop_desc}");
        assert!(
            stop_desc.contains("could still acknowledge records")
                && stop_desc.contains("no longer runs")
                && stop_desc.contains(&format!(
                    "autobus shard confirm-stop 1 --generation {gen2} --epoch 1 --sequencer {} --confirm-fenced --reason \"...\"",
                    inc(1, 6)
                )),
            "desc={stop_desc}"
        );

        Arc::make_mut(&mut Arc::make_mut(&mut view.shards[1]).epochs[0]).stopped = true;
        assert_eq!(
            build_force_end_review(&view, &rec_req),
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: vec![MissingGoneNode {
                    node: NodeId(3),
                    up: false,
                    down_boot: Some(inc(3, 20).to_string()),
                }],
            })
        );

        // Omitting both live node 1 and down node 3 in the range form reports
        // each node's liveness and offers a boot ONLY for down node 3.
        let rec_no_gone = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "recovered".into(),
            decision_version: Some(1),
            loss_range: Some(OffsetRangeInfo {
                first: 30,
                last: 40,
            }),
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        let mixed_missing = vec![
            MissingGoneNode {
                node: NodeId(1),
                up: true,
                down_boot: None,
            },
            MissingGoneNode {
                node: NodeId(3),
                up: false,
                down_boot: Some(inc(3, 20).to_string()),
            },
        ];
        assert_eq!(
            build_force_end_review(&view, &rec_no_gone),
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: mixed_missing.clone(),
            })
        );
        let mixed_desc = format_missing_gone_description(true, &mixed_missing);
        assert!(mixed_desc.contains("node 1 is up"), "desc={mixed_desc}");
        assert!(mixed_desc.contains("surviving copy"), "desc={mixed_desc}");
        assert!(
            !mixed_desc.contains(&inc(1, 6).to_string()),
            "live node boot must not be offered: {mixed_desc}"
        );
        assert!(mixed_desc.contains("node 3 is down"), "desc={mixed_desc}");
        assert!(
            mixed_desc.contains(&inc(3, 20).to_string()),
            "desc={mixed_desc}"
        );

        let overlap_req = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "recovered".into(),
            decision_version: Some(1),
            loss_range: Some(OffsetRangeInfo {
                first: 15,
                last: 25,
            }),
            reviewed: None,
            gone: vec![inc(1, 6).to_string(), inc(3, 20).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        assert!(matches!(
            build_force_end_review(&view, &overlap_req),
            Err(ForceEndReviewError::InvalidRange(_))
        ));

        let full_rec_req = ShardForceEndRequest {
            request_id: None,
            shard: 1,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "recovered".into(),
            decision_version: Some(1),
            loss_range: Some(OffsetRangeInfo {
                first: 30,
                last: 40,
            }),
            reviewed: None,
            gone: vec![inc(1, 6).to_string(), inc(3, 20).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse");
        let rec_rev = build_force_end_review(&view, &full_rec_req).expect("rec review ok");
        assert_eq!(rec_rev.decision_version, Some(1));
        assert_eq!(rec_rev.end, Some(100));
        assert_eq!(
            rec_rev.losses,
            vec![
                LossRangeInfo {
                    first: 10,
                    last: Some(19)
                },
                LossRangeInfo {
                    first: 30,
                    last: Some(40)
                },
            ]
        );
    }

    #[test]
    fn build_force_end_plan_filters_ordinary_paths_unfenced_epochs_and_paginates() {
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};

        let gen2 = GenerationId([0x33; 16]);
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let mk_tail = |clean: bool, tail: u64| TailReport {
            clean,
            floor: Offset::ZERO,
            tail: off(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: off(tail),
            retained_bytes: tail * 100,
            newest_ms: 0,
        };
        let mk_fence = |key: EpochKey, member: Incarnation| FenceReceipt {
            key,
            member,
            answered_by: member,
            applied: Slot(21),
        };

        let mut nodes = BTreeMap::new();
        for id in 1u64..=4 {
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("ws://127.0.0.1:{}", 17_000 + id),
                    weight: 10,
                    up: id != 3,
                    boot: Some(Slot(10 + id)),
                    ..plain_node(id)
                },
            );
        }

        let mk_key = |shard: u32, epoch: u32| EpochKey {
            generation: gen2,
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).expect("epoch"),
        };
        let reps = vec![inc(1, 11), inc(2, 12), inc(3, 13)];

        // Shard 0: Closing (unfenced) -> excluded with `no_fence`.
        let k0 = mk_key(0, 1);
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Closing,
                last_transition_ms: 10_000,
                committed_prefix: off(50),
                durable: vec![off(50), off(50), off(50)],
                ..plain_epoch(k0, inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: Fenced with surviving own clean member 1 -> excluded (`has_ordinary_path`).
        let k1 = mk_key(1, 1);
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(90),
                durable: vec![off(90), off(80), off(80)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k1, inc(1, 11))),
                            tail: Some(mk_tail(true, 90)),
                            reported_by: Some(Slot(11)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k1, inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 2: Fenced with dirty member 1 and silent live member 2 -> excluded (`needs_other_members`,
        //          and refusal detail must NOT offer live node 2's boot).
        let k2 = mk_key(2, 1);
        let s2 = Arc::new(ShardView {
            shard: ShardId(2),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(40),
                durable: vec![off(40), off(40), off(40)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k2, inc(1, 11))),
                            tail: Some(mk_tail(false, 40)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence::default(),
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k2, inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 3: Fenced with both surviving members dirty and D silent -> INCLUDED (end=80, loss=81:end).
        let k3 = mk_key(3, 1);
        let s3 = Arc::new(ShardView {
            shard: ShardId(3),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2)],
                committed_prefix: off(60),
                durable: vec![off(80), off(60), off(50)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k3, inc(1, 11))),
                            tail: Some(mk_tail(false, 80)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k3, inc(2, 12))),
                            tail: Some(mk_tail(false, 60)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k3, inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 4: Decided where surviving members 1 & 2 cover 1..=100 and spare node 4 exists
        //          -> excluded (`has_ordinary_path`).
        let k4 = mk_key(4, 1);
        let s4 = Arc::new(ShardView {
            shard: ShardId(4),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2)],
                committed_prefix: off(50),
                durable: vec![off(100), off(100), off(50)],
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(100),
                    losses: Vec::new(),
                    sources: vec![
                        Location {
                            node: NodeId(1),
                            range: range(1, 100),
                        },
                        Location {
                            node: NodeId(2),
                            range: range(1, 100),
                        },
                        Location {
                            node: NodeId(3),
                            range: range(1, 100),
                        },
                    ],
                    retained_bytes: Some(10_000),
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k4, inc(1, 11))),
                            tail: Some(mk_tail(true, 100)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k4, inc(2, 12))),
                            tail: Some(mk_tail(true, 100)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k4, inc(3, 13))),
                            tail: Some(mk_tail(false, 100)),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k4, inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 5: Decided where D is the sole holder of two disjoint stretches (21..=30 and 51..=60)
        //          while surviving members hold 1..=20 and 31..=50 -> INCLUDED as 2 chained entries (v0, v1).
        let k5 = mk_key(5, 1);
        let s5 = Arc::new(ShardView {
            shard: ShardId(5),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                committed_prefix: off(20),
                durable: vec![off(20), off(20), off(60)],
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(60),
                    losses: Vec::new(),
                    sources: vec![
                        Location {
                            node: NodeId(1),
                            range: range(1, 20),
                        },
                        Location {
                            node: NodeId(2),
                            range: range(1, 20),
                        },
                        Location {
                            node: NodeId(2),
                            range: range(31, 50),
                        },
                        Location {
                            node: NodeId(3),
                            range: range(1, 60),
                        },
                    ],
                    retained_bytes: Some(6_000),
                }),
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k5, inc(1, 11))),
                            tail: Some(mk_tail(false, 20)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k5, inc(2, 12))),
                            tail: Some(TailReport {
                                beyond: vec![range(31, 50)],
                                ..mk_tail(false, 20)
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k5, inc(3, 13))),
                            tail: Some(mk_tail(false, 60)),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k5, inc(1, 11), reps)
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(30),
            time_ms: 20_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x11; 16]),
                cluster_version: 1,
                generations: vec![gen2],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 6,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            shards: vec![s0, s1, s2, s3, s4, s5],
            tokens: Arc::default(),
            keys: Arc::default(),
        };

        // Live node 1 is refused with NodeIsUp.
        let live_req = ShardForceEndPlanRequest {
            destroyed_node: inc(1, 11).to_string(),
            dry_run: true,
            after_shard: None,
        }
        .parse_and_validate()
        .expect("parse");
        assert_eq!(
            build_force_end_plan(&view, &live_req, 1 << 20),
            Err(ForceEndPlanError::NodeIsUp { node: NodeId(1) })
        );

        // Stale boot for node 3 is refused with StaleIncarnation.
        let stale_req = ShardForceEndPlanRequest {
            destroyed_node: inc(3, 9).to_string(),
            dry_run: true,
            after_shard: None,
        }
        .parse_and_validate()
        .expect("parse");
        assert_eq!(
            build_force_end_plan(&view, &stale_req, 1 << 20),
            Err(ForceEndPlanError::Rejected(Rejected::StaleIncarnation {
                current: Some(Slot(13)),
            }))
        );

        // At time_ms = 20_000 (10 s since last_transition_ms = 10_000, less than
        // recovery_takeover_timeout_ms = 15_000), shard 5 is held out with
        // `recovery_searching` and remaining seconds (5 s) because other nodes
        // could hold an unrecorded copy; only fenced shard 3 enters the plan.
        let req3 = ShardForceEndPlanRequest {
            destroyed_node: inc(3, 13).to_string(),
            dry_run: true,
            after_shard: None,
        }
        .parse_and_validate()
        .expect("parse");
        let early_plan = build_force_end_plan(&view, &req3, 1 << 20).expect("early plan ok");
        assert_eq!(early_plan.entries.len(), 1);
        assert_eq!(early_plan.entries[0].shard, 3);
        assert_eq!(early_plan.excluded.len(), 5);
        assert_eq!(
            (
                early_plan.excluded[4].shard,
                early_plan.excluded[4].reason.as_str()
            ),
            (5, "recovery_searching")
        );
        assert_eq!(
            early_plan.excluded[4].detail,
            "recovery is still looking for a copy, try again after 5 s"
        );

        // One millisecond before the timeout expires still rounds up to 1 s.
        let mut almost_ready_view = view.clone();
        almost_ready_view.time_ms = 24_999;
        let almost_plan =
            build_force_end_plan(&almost_ready_view, &req3, 1 << 20).expect("almost ready ok");
        assert_eq!(almost_plan.entries.len(), 1);
        assert_eq!(
            almost_plan.excluded[4].detail,
            "recovery is still looking for a copy, try again after 1 s"
        );

        // Once recovery_takeover_timeout_ms has elapsed (time_ms = 25_000),
        // shard 5 enters the plan as 2 chained entries (v0, v1) with its notes.
        let mut ready_view = view.clone();
        ready_view.time_ms = 25_000;
        let plan = build_force_end_plan(&ready_view, &req3, 1 << 20).expect("plan ok");
        assert_eq!(plan.entries.len(), 3);
        assert_eq!(plan.entries[0].shard, 3);
        assert_eq!(plan.entries[0].expected_state, "fenced");
        assert_eq!(
            plan.entries[0].reviewed,
            Some(ReviewedEndInfo {
                end: 80,
                losses: vec![LossRangeInfo {
                    first: 81,
                    last: None
                }],
            })
        );
        assert_eq!(
            plan.entries[0].surviving_ranges,
            vec![OffsetRangeInfo { first: 1, last: 80 }]
        );

        assert_eq!(plan.entries[1].shard, 5);
        assert_eq!(plan.entries[1].expected_state, "decided");
        assert_eq!(plan.entries[1].decision_version, Some(0));
        assert_eq!(
            plan.entries[1].loss_range,
            Some(OffsetRangeInfo {
                first: 21,
                last: 30
            })
        );
        assert_eq!(
            plan.entries[1].surviving_ranges,
            vec![
                OffsetRangeInfo { first: 1, last: 20 },
                OffsetRangeInfo {
                    first: 31,
                    last: 60
                },
            ]
        );
        assert!(
            plan.entries[1]
                .notes
                .iter()
                .any(|n| n.contains("unrecorded copy")),
            "notes={:?}",
            plan.entries[1].notes
        );
        assert!(
            plan.entries[1]
                .notes
                .iter()
                .any(|n| n.contains("confirm-stop")),
            "notes={:?}",
            plan.entries[1].notes
        );

        assert_eq!(plan.entries[2].shard, 5);
        assert_eq!(plan.entries[2].decision_version, Some(1));
        assert_eq!(
            plan.entries[2].loss_range,
            Some(OffsetRangeInfo {
                first: 51,
                last: 60
            })
        );
        assert_eq!(
            plan.entries[2].surviving_ranges,
            vec![
                OffsetRangeInfo { first: 1, last: 20 },
                OffsetRangeInfo {
                    first: 31,
                    last: 50
                },
            ]
        );

        assert_eq!(plan.excluded.len(), 4);
        assert_eq!(
            (plan.excluded[0].shard, plan.excluded[0].reason.as_str()),
            (0, "no_fence")
        );
        assert_eq!(
            (plan.excluded[1].shard, plan.excluded[1].reason.as_str()),
            (1, "has_ordinary_path")
        );
        assert_eq!(
            (plan.excluded[2].shard, plan.excluded[2].reason.as_str()),
            (2, "needs_other_members")
        );
        assert!(plan.excluded[2].detail.contains("node 2 is up"));
        assert!(!plan.excluded[2].detail.contains(&inc(2, 12).to_string()));
        assert_eq!(
            (plan.excluded[3].shard, plan.excluded[3].reason.as_str()),
            (4, "has_ordinary_path")
        );

        // Removing spare node 4 changes shard 4's exclusion to `needs_replacement_storage`
        // (still excluded because surviving members hold 1..=100).
        let mut no_spare_view = ready_view.clone();
        Arc::make_mut(&mut no_spare_view.nodes).remove(&NodeId(4));
        let plan_no_spare =
            build_force_end_plan(&no_spare_view, &req3, 1 << 20).expect("no-spare plan ok");
        assert_eq!(plan_no_spare.entries.len(), 3);
        assert_eq!(
            (
                plan_no_spare.excluded[3].shard,
                plan_no_spare.excluded[3].reason.as_str()
            ),
            (4, "needs_replacement_storage")
        );

        // Pagination with tight max_payload gathers identical entries & exclusions across pages.
        let mut paged_entries = Vec::new();
        let mut paged_excluded = Vec::new();
        let mut cursor = None;
        let mut pages = 0;
        loop {
            let page_req = ParsedShardForceEndPlan {
                destroyed_node: inc(3, 13),
                after_shard: cursor,
            };
            let page = build_force_end_plan(&ready_view, &page_req, 1400).expect("page ok");
            pages += 1;
            paged_entries.extend(page.entries);
            paged_excluded.extend(page.excluded);
            if page.next_after_shard.is_none() {
                break;
            }
            cursor = page.next_after_shard;
        }
        assert!(pages >= 2, "expected multiple pages, got {pages}");
        assert_eq!(paged_entries, plan.entries);
        assert_eq!(paged_excluded, plan.excluded);
    }

    #[test]
    fn build_force_end_plan_skips_wait_without_other_storage_and_reports_unheld_and_missing_decision()
     {
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};

        let gen2 = GenerationId([0x44; 16]);
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let mk_tail = |clean: bool, tail: u64| TailReport {
            clean,
            floor: Offset::ZERO,
            tail: off(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: off(tail),
            retained_bytes: tail * 100,
            newest_ms: 0,
        };
        let mk_key = |shard: u32| EpochKey {
            generation: gen2,
            shard: ShardId(shard),
            epoch: Epoch::FIRST,
        };

        // Node 3 is destroyed (sole storage node that can keep data); node 1 is
        // sequencer-only (no STORAGE role), node 2 is Blocked, node 4 is Removed.
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            NodeView {
                url: "ws://127.0.0.1:17101".into(),
                roles: Roles::SEQUENCER,
                weight: 0,
                boot: Some(Slot(11)),
                ..plain_node(1)
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                url: "ws://127.0.0.1:17102".into(),
                weight: 10,
                state: NodeState::Blocked,
                up: false,
                boot: Some(Slot(12)),
                ..plain_node(2)
            },
        );
        nodes.insert(
            NodeId(3),
            NodeView {
                url: "ws://127.0.0.1:17103".into(),
                weight: 10,
                up: false,
                boot: Some(Slot(13)),
                ..plain_node(3)
            },
        );
        nodes.insert(
            NodeId(4),
            NodeView {
                url: "ws://127.0.0.1:17104".into(),
                weight: 10,
                state: NodeState::Removed,
                up: false,
                boot: Some(Slot(14)),
                ..plain_node(4)
            },
        );

        // Shard 0: R=1 Decided with node 3 holding 1..=50 at elapsed_ms = 0
        //          (no other node can keep data -> included immediately with no wait or note).
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Decided,
                last_transition_ms: 20_000,
                fenced: vec![NodeId(3)],
                durable: vec![off(50)],
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(50),
                    losses: Vec::new(),
                    sources: vec![Location {
                        node: NodeId(3),
                        range: range(1, 50),
                    }],
                    retained_bytes: Some(5_000),
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![MemberEvidence {
                        fence: None,
                        tail: Some(mk_tail(false, 50)),
                        ..MemberEvidence::default()
                    }],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(0), inc(3, 13), vec![inc(3, 13)])
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: Decided where 21..=60 has NO holder on record (neither surviving
        //          nor destroyed) -> excluded with `no_holder_on_record`, never
        //          claiming surviving holders.
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Decided,
                last_transition_ms: 20_000,
                fenced: vec![NodeId(2), NodeId(3)],
                durable: vec![off(20), off(20)],
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(60),
                    losses: Vec::new(),
                    sources: vec![
                        Location {
                            node: NodeId(2),
                            range: range(1, 20),
                        },
                        Location {
                            node: NodeId(3),
                            range: range(1, 20),
                        },
                    ],
                    retained_bytes: Some(6_000),
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(false, 20)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(false, 20)),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(1), inc(2, 12), vec![inc(2, 12), inc(3, 13)])
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 2: Decided where node 3 solely holds 21..=40 AND nobody is on
        //          record for 41..=60 -> only 21..=40 enters the plan and notes
        //          explicitly state that nobody is on record for 41:60.
        let s2 = Arc::new(ShardView {
            shard: ShardId(2),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Decided,
                last_transition_ms: 20_000,
                fenced: vec![NodeId(2), NodeId(3)],
                durable: vec![off(20), off(40)],
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(60),
                    losses: Vec::new(),
                    sources: vec![
                        Location {
                            node: NodeId(2),
                            range: range(1, 20),
                        },
                        Location {
                            node: NodeId(3),
                            range: range(1, 40),
                        },
                    ],
                    retained_bytes: Some(6_000),
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(false, 20)),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(false, 40)),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(2), inc(2, 12), vec![inc(2, 12), inc(3, 13)])
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 3: Decided with decision=None (malformed view) -> excluded with
        //          `missing_decision` rather than silently dropped.
        let s3 = Arc::new(ShardView {
            shard: ShardId(3),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Decided,
                last_transition_ms: 20_000,
                fenced: vec![NodeId(3)],
                durable: vec![off(10)],
                stopped: true,
                ..plain_epoch(mk_key(3), inc(3, 13), vec![inc(3, 13)])
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(30),
            time_ms: 20_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x22; 16]),
                cluster_version: 1,
                generations: vec![gen2],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 4,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(1),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            shards: vec![s0, s1, s2, s3],
            tokens: Arc::default(),
            keys: Arc::default(),
        };

        let req3 = ShardForceEndPlanRequest {
            destroyed_node: inc(3, 13).to_string(),
            dry_run: true,
            after_shard: None,
        }
        .parse_and_validate()
        .expect("parse");

        let plan = build_force_end_plan(&view, &req3, 1 << 20).expect("plan ok");
        assert_eq!(plan.entries.len(), 2);
        // Shard 0 included immediately at elapsed_ms = 0 with no notes.
        assert_eq!(plan.entries[0].shard, 0);
        assert_eq!(
            plan.entries[0].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 50 })
        );
        assert!(plan.entries[0].notes.is_empty());

        // Shard 2 includes only D-held 21..=40 and notes unheld 41:60.
        assert_eq!(plan.entries[1].shard, 2);
        assert_eq!(
            plan.entries[1].loss_range,
            Some(OffsetRangeInfo {
                first: 21,
                last: 40
            })
        );
        assert!(
            plan.entries[1]
                .notes
                .iter()
                .any(|n| n.contains("nobody is on record") && n.contains("41:60")),
            "notes={:?}",
            plan.entries[1].notes
        );

        // Shards 1 and 3 are explicitly excluded with exact reasons.
        assert_eq!(plan.excluded.len(), 2);
        assert_eq!(
            (plan.excluded[0].shard, plan.excluded[0].reason.as_str()),
            (1, "no_holder_on_record")
        );
        assert!(plan.excluded[0].detail.contains("nobody is on record"));
        assert!(plan.excluded[0].detail.contains("21:60"));
        assert!(!plan.excluded[0].detail.contains("surviving holder"));

        assert_eq!(
            (plan.excluded[1].shard, plan.excluded[1].reason.as_str()),
            (3, "missing_decision")
        );
        assert!(
            plan.excluded[0]
                .detail
                .contains("autobus shard force-end 1 --generation"),
            "detail={}",
            plan.excluded[0].detail
        );
        assert!(
            plan.excluded[0]
                .detail
                .contains("--loss-range 21:60 --accept-loss"),
            "detail={}",
            plan.excluded[0].detail
        );
    }

    #[test]
    fn withdrawn_source_range_and_unknown_retained_bytes_surface_in_info_list_review_and_plan() {
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};

        let gen2 = GenerationId([0x55; 16]);
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");

        let mut nodes = BTreeMap::new();
        for id in 1u64..=3 {
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("ws://127.0.0.1:{}", 17_200 + id),
                    weight: 10,
                    up: id != 3,
                    boot: Some(Slot(10 + id)),
                    ..plain_node(id)
                },
            );
        }

        // Shard 0 has two decided epochs:
        // - epoch 1: known retained_bytes = Some(4_000)
        // - epoch 2: unknown retained_bytes = None, decided from node 1's 1..=7
        //   before node 1 later withdrew 5:5 (tail=4, beyond=[6:7], unavailable=[5:5]).
        let k1 = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let k2 = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::new(2).expect("epoch 2"),
        };
        let ep1 = Arc::new(EpochView {
            created: Slot(10),
            superseded: Some(Slot(15)),
            phase: Phase::Recovered,
            last_transition_ms: 5_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            committed_prefix: off(10),
            durable: vec![off(10), off(10), off(10)],
            decision: Some(Decision {
                decided_at: Slot(16),
                version: 0,
                end: off(10),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(1),
                    range: range(1, 10),
                }],
                retained_bytes: Some(4_000),
            }),
            stopped: true,
            recovered: Some(Slot(17)),
            locations: vec![Location {
                node: NodeId(1),
                range: range(1, 10),
            }],
            ..plain_epoch(k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        });
        let ep2 = Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(25)),
            phase: Phase::Decided,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            durable: vec![off(4), off(4), off(4)],
            decision: Some(Decision {
                decided_at: Slot(26),
                version: 0,
                end: off(7),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(1),
                    range: range(1, 7),
                }],
                retained_bytes: None,
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(4),
                            beyond: vec![range(6, 7)],
                            unavailable: vec![range(5, 5)],
                            committed: off(4),
                            retained_bytes: 400,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(4),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(4),
                            retained_bytes: 400,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(4),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(4),
                            retained_bytes: 400,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(k2, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        });
        let view = RegistryView {
            applied: Slot(30),
            time_ms: 30_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x55; 16]),
                cluster_version: 1,
                generations: vec![gen2],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            shards: vec![Arc::new(ShardView {
                shard: ShardId(0),
                current: None,
                epochs: vec![ep1, ep2],
                high_water: Epoch::new(2),
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })],
            tokens: Arc::default(),
            keys: Arc::default(),
        };

        // 0. While recovery_takeover_timeout_ms has NOT elapsed (time_ms = 20_000,
        //    elapsed = 10 s < 15 s), BOTH SHARD.INFO and the destroyed-node plan hold
        //    back the force-end advice and report recovery is still searching (5 s left).
        let mut early_view = view.clone();
        early_view.time_ms = 20_000;
        let early_info = build_shard_info(&early_view, ShardId(0), true).expect("early info ok");
        assert_eq!(
            early_info.epochs[1].unheld_repair_ranges,
            vec![OffsetRangeInfo { first: 5, last: 5 }]
        );
        assert_eq!(early_info.epochs[1].unheld_search_remaining_ms, Some(5_000));
        assert_eq!(early_info.epochs[1].unheld_down_nodes, vec![3]);
        let plan_req = ShardForceEndPlanRequest {
            destroyed_node: inc(3, 13).to_string(),
            dry_run: true,
            after_shard: None,
        }
        .parse_and_validate()
        .expect("plan parse");
        let early_plan = build_force_end_plan(&early_view, &plan_req, 1 << 20).expect("early plan");
        assert!(early_plan.entries.is_empty());
        assert_eq!(early_plan.excluded.len(), 1);
        assert_eq!(early_plan.excluded[0].reason, "recovery_searching");
        assert_eq!(
            early_plan.excluded[0].detail,
            "recovery is still looking for a copy, try again after 5 s"
        );

        // 1. After the wait (time_ms = 30_000), SHARD.INFO omits unknown retained_bytes
        //    from JSON, surfaces unheld 5:5 with search wait cleared, and names down member 3.
        let info = build_shard_info(&view, ShardId(0), true).expect("info ok");
        let dec1 = info.epochs[0].decision.as_ref().expect("dec1");
        assert_eq!(dec1.retained_bytes, Some(4_000));
        let dec2 = info.epochs[1].decision.as_ref().expect("dec2");
        assert_eq!(dec2.retained_bytes, None);
        let dec2_json = serde_json::to_string(dec2).expect("json");
        assert!(!dec2_json.contains("retained_bytes"), "json={dec2_json}");
        assert_eq!(
            info.epochs[1].unheld_repair_ranges,
            vec![OffsetRangeInfo { first: 5, last: 5 }]
        );
        assert_eq!(info.epochs[1].unheld_search_remaining_ms, None);
        assert_eq!(info.epochs[1].unheld_down_nodes, vec![3]);

        // 2. SHARD.LIST sums known epochs and marks retained_bytes_lower_bound = true.
        let list = build_shard_list(&view, &ShardListRequest::default(), 1 << 20).expect("list ok");
        assert_eq!(list.shards[0].retained_bytes, 4_000);
        assert!(list.shards[0].retained_bytes_lower_bound);
        let list_json = serde_json::to_string(&list.shards[0]).expect("list json");
        assert!(list_json.contains(r#""retained_bytes_lower_bound":true"#));

        // 3. Single-shard ForceEnd review accepts 5:5 with empty gone ([]).
        let review_req = ShardForceEndRequest {
            request_id: None,
            shard: 0,
            generation: gen2.to_string(),
            epoch: 2,
            expected_state: "decided".into(),
            decision_version: Some(0),
            loss_range: Some(OffsetRangeInfo { first: 5, last: 5 }),
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse empty-gone review");
        let review = build_force_end_review(&view, &review_req).expect("empty-gone review ok");
        assert!(review.gone.is_empty());
        assert_eq!(review.unheld_down_nodes, vec![3]);
        assert_eq!(
            review.loss_range,
            Some(OffsetRangeInfo { first: 5, last: 5 })
        );
        assert_eq!(
            review.losses,
            vec![LossRangeInfo {
                first: 5,
                last: Some(5),
            }]
        );

        // 4. After the wait, destroyed-node plan excludes epoch 2 with no_holder_on_record
        //    naming the command; if another member (node 2) is also down, it names node 2 too.
        let plan = build_force_end_plan(&view, &plan_req, 1 << 20).expect("plan ok");
        assert!(plan.entries.is_empty());
        assert_eq!(plan.excluded.len(), 1);
        assert_eq!(plan.excluded[0].reason, "no_holder_on_record");
        assert!(plan.excluded[0].detail.contains("5:5"));
        assert!(
            plan.excluded[0].detail.contains(&format!(
                "autobus shard force-end 0 --generation {gen2} --epoch 2 --expected-state decided --decision-version 0 --loss-range 5:5 --accept-loss"
            )),
            "detail={}",
            plan.excluded[0].detail
        );
        let mut node2_down_view = view;
        Arc::make_mut(&mut node2_down_view.nodes)
            .get_mut(&NodeId(2))
            .expect("node 2")
            .up = false;
        let plan_down2 = build_force_end_plan(&node2_down_view, &plan_req, 1 << 20).expect("ok");
        assert_eq!(plan_down2.excluded[0].reason, "no_holder_on_record");
        assert!(
            plan_down2.excluded[0]
                .detail
                .contains("node 2 is down and may still have it"),
            "detail={}",
            plan_down2.excluded[0].detail
        );
    }

    #[test]
    fn unheld_down_nodes_names_every_down_copy_holder_across_info_review_and_plan() {
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};

        assert_eq!(format_unheld_down_nodes_warning(&[]), None);
        assert_eq!(
            format_unheld_down_nodes_warning(&[4]),
            Some("node 4 is down and may still have it".to_owned())
        );
        let many = format_unheld_down_nodes_warning(&[2, 4, 5, 12]).expect("many");
        assert_eq!(many, "nodes 2, 4, 5, 12 are down and may still have it");
        assert!(!many.contains('\n'));

        let gen2 = GenerationId([0x56; 16]);
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let mk_node = |id: u64,
                       roles: Roles,
                       state: NodeState,
                       up: bool,
                       boot: Option<Slot>,
                       banned: Vec<Incarnation>| NodeView {
            url: format!("ws://127.0.0.1:{}", 17_300 + id),
            roles,
            weight: 10,
            state,
            up,
            boot,
            banned,
            ..plain_node(id)
        };

        let mut nodes = BTreeMap::new();
        // Original members of shards 0..=2: nodes 1, 2, 3.
        nodes.insert(
            NodeId(1),
            mk_node(
                1,
                Roles::ALL,
                NodeState::Active,
                true,
                Some(Slot(11)),
                vec![],
            ),
        );
        // Member without STORAGE role, down -> still eligible as an epoch member.
        nodes.insert(
            NodeId(2),
            mk_node(
                2,
                Roles::SEQUENCER,
                NodeState::Active,
                false,
                Some(Slot(12)),
                vec![],
            ),
        );
        // Destroyed member, down.
        nodes.insert(
            NodeId(3),
            mk_node(
                3,
                Roles::ALL,
                NodeState::Active,
                false,
                Some(Slot(13)),
                vec![],
            ),
        );
        // Non-member Active STORAGE, down -> eligible!
        nodes.insert(
            NodeId(4),
            mk_node(
                4,
                Roles::STORAGE,
                NodeState::Active,
                false,
                Some(Slot(14)),
                vec![],
            ),
        );
        // Non-member Draining STORAGE, down -> eligible!
        nodes.insert(
            NodeId(5),
            mk_node(
                5,
                Roles::STORAGE,
                NodeState::Draining,
                false,
                Some(Slot(15)),
                vec![],
            ),
        );
        // Non-member Active STORAGE, UP -> excluded (up).
        nodes.insert(
            NodeId(6),
            mk_node(
                6,
                Roles::STORAGE,
                NodeState::Active,
                true,
                Some(Slot(16)),
                vec![],
            ),
        );
        // Non-member Active sequencer-only (no STORAGE), down -> excluded.
        nodes.insert(
            NodeId(7),
            mk_node(
                7,
                Roles::SEQUENCER,
                NodeState::Active,
                false,
                Some(Slot(17)),
                vec![],
            ),
        );
        // Non-member Blocked STORAGE, down -> excluded.
        nodes.insert(
            NodeId(8),
            mk_node(
                8,
                Roles::STORAGE,
                NodeState::Blocked,
                false,
                Some(Slot(18)),
                vec![],
            ),
        );
        // Non-member Removed STORAGE, down -> excluded.
        nodes.insert(
            NodeId(9),
            mk_node(
                9,
                Roles::STORAGE,
                NodeState::Removed,
                false,
                Some(Slot(19)),
                vec![],
            ),
        );
        // Non-member Active STORAGE, never booted -> excluded.
        nodes.insert(
            NodeId(10),
            mk_node(10, Roles::STORAGE, NodeState::Active, false, None, vec![]),
        );
        // Non-member Active STORAGE, current boot banned -> excluded.
        nodes.insert(
            NodeId(11),
            mk_node(
                11,
                Roles::STORAGE,
                NodeState::Active,
                false,
                Some(Slot(21)),
                vec![inc(11, 21)],
            ),
        );

        let reps = vec![inc(1, 11), inc(2, 12), inc(3, 13)];
        let mk_key = |shard: u32, epoch: u32| EpochKey {
            generation: gen2,
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).expect("epoch"),
        };

        // Shard 0: Decided, 5:5 unheld (withdrawn by node 1), no sole-D range.
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(25)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                durable: vec![off(4), off(4), off(4)],
                decision: Some(Decision {
                    decided_at: Slot(26),
                    version: 0,
                    end: off(7),
                    losses: Vec::new(),
                    sources: vec![Location {
                        node: NodeId(1),
                        range: range(1, 7),
                    }],
                    retained_bytes: None,
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(4),
                                beyond: vec![range(6, 7)],
                                unavailable: vec![range(5, 5)],
                                committed: off(4),
                                retained_bytes: 400,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(4),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(4),
                                retained_bytes: 400,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(4),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(4),
                                retained_bytes: 400,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(0, 1), inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: Decided, node 3 solely holds 11:20 AND 21:30 is unheld.
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(25)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                durable: vec![off(10), off(10), off(20)],
                decision: Some(Decision {
                    decided_at: Slot(26),
                    version: 0,
                    end: off(30),
                    losses: Vec::new(),
                    sources: vec![Location {
                        node: NodeId(3),
                        range: range(1, 30),
                    }],
                    retained_bytes: None,
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(20),
                                beyond: Vec::new(),
                                unavailable: vec![range(21, 30)],
                                committed: off(10),
                                retained_bytes: 2_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(1, 1), inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 2: Decided, node 3 solely holds 11:20 (no unheld stretch).
        let s2 = Arc::new(ShardView {
            shard: ShardId(2),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(25)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                durable: vec![off(10), off(10), off(20)],
                decision: Some(Decision {
                    decided_at: Slot(26),
                    version: 0,
                    end: off(20),
                    losses: Vec::new(),
                    sources: vec![Location {
                        node: NodeId(3),
                        range: range(1, 20),
                    }],
                    retained_bytes: Some(2_000),
                }),
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(20),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 2_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(2, 1), inc(1, 11), reps.clone())
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 3: Fenced with all 3 dirty tails reported -> empty-gone review succeeds
        // and must NOT populate unheld_down_nodes (recovery has not copied anything yet).
        let s3 = Arc::new(ShardView {
            shard: ShardId(3),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(25)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                committed_prefix: off(10),
                durable: vec![off(10), off(10), off(10)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(10),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(10),
                                retained_bytes: 1_000,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(mk_key(3, 1), inc(1, 11), reps)
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(30),
            time_ms: 30_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x56; 16]),
                cluster_version: 1,
                generations: vec![gen2],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 4,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            shards: vec![s0, s1, s2, s3],
            tokens: Arc::default(),
            keys: Arc::default(),
        };

        // 1. SHARD.INFO names every down member and active/draining storage node (2, 3, 4, 5)
        //    and omits up, non-storage, blocked, removed, unbooted, and banned nodes.
        let info0 = build_shard_info(&view, ShardId(0), true).expect("info0");
        assert_eq!(info0.epochs[0].unheld_down_nodes, vec![2, 3, 4, 5]);

        // 2. Single-form review with empty gone names the exact same set [2, 3, 4, 5].
        let empty_gone_req = ShardForceEndRequest {
            request_id: None,
            shard: 0,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "decided".into(),
            decision_version: Some(0),
            loss_range: Some(OffsetRangeInfo { first: 5, last: 5 }),
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse empty-gone review");
        let empty_gone_rev =
            build_force_end_review(&view, &empty_gone_req).expect("empty-gone review ok");
        assert_eq!(empty_gone_rev.unheld_down_nodes, vec![2, 3, 4, 5]);

        // Single-form review with non-empty gone (shard 2, 11:20 held by node 3) omits unheld_down_nodes.
        let with_gone_req = ShardForceEndRequest {
            request_id: None,
            shard: 2,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "decided".into(),
            decision_version: Some(0),
            loss_range: Some(OffsetRangeInfo {
                first: 11,
                last: 20,
            }),
            reviewed: None,
            gone: vec![inc(3, 13).to_string()],
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse with-gone review");
        let with_gone_rev =
            build_force_end_review(&view, &with_gone_req).expect("with-gone review ok");
        assert!(with_gone_rev.unheld_down_nodes.is_empty());
        let with_gone_json = serde_json::to_string(&with_gone_rev).expect("json");
        assert!(!with_gone_json.contains("unheld_down_nodes"));

        // Fenced review with empty gone omits unheld_down_nodes.
        let fenced_req = ShardForceEndRequest {
            request_id: None,
            shard: 3,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse fenced review");
        let fenced_rev = build_force_end_review(&view, &fenced_req).expect("fenced review ok");
        assert!(fenced_rev.unheld_down_nodes.is_empty());

        // 3. Destroyed-node plan for node 3 excludes node 3 itself and names [2, 4, 5] on ONE line
        //    in no_holder_on_record (shard 0), in the unheld note (shard 1), and in the notes of
        //    a sole-D entry with no unheld range (shard 2).
        let plan_req = ShardForceEndPlanRequest {
            destroyed_node: inc(3, 13).to_string(),
            dry_run: true,
            after_shard: None,
        }
        .parse_and_validate()
        .expect("parse plan");
        let plan = build_force_end_plan(&view, &plan_req, 1 << 20).expect("plan ok");
        let expected_phrase = "nodes 2, 4, 5 are down and may still have it";

        assert_eq!(plan.excluded.len(), 2); // shard 0 no_holder_on_record, shard 3 already_reported
        assert_eq!(plan.excluded[0].shard, 0);
        assert_eq!(plan.excluded[0].reason, "no_holder_on_record");
        assert!(
            plan.excluded[0].detail.contains(expected_phrase),
            "detail={}",
            plan.excluded[0].detail
        );
        for omitted in [
            "node 3", "node 6", "node 7", "node 8", "node 9", "node 10", "node 11",
        ] {
            assert!(
                !plan.excluded[0].detail.contains(omitted),
                "unexpected {omitted} in detail={}",
                plan.excluded[0].detail
            );
        }

        assert_eq!(plan.entries.len(), 2); // shard 1 and shard 2
        assert_eq!(plan.entries[0].shard, 1);
        let s1_matches: Vec<&String> = plan.entries[0]
            .notes
            .iter()
            .filter(|n| n.contains(expected_phrase))
            .collect();
        assert_eq!(s1_matches.len(), 1, "notes={:?}", plan.entries[0].notes);
        assert!(
            s1_matches[0].contains("nobody is on record"),
            "note={}",
            s1_matches[0]
        );

        assert_eq!(plan.entries[1].shard, 2);
        assert!(
            plan.entries[1].notes.iter().any(|n| n == expected_phrase),
            "notes={:?}",
            plan.entries[1].notes
        );
    }

    #[test]
    fn trimmed_cursor_formats_in_info_and_list_and_force_end_review_reports_trimmed() {
        use autobus_core::position::LogPoint;

        let mut view = sample_view();
        let gen2 = GenerationId([0x33; 16]);
        let shard0 = Arc::make_mut(&mut view.shards[0]);
        let ep2_key = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::new(2).expect("epoch 2"),
        };
        let mut ep2 = (*shard0.epochs[0]).clone();
        ep2.key = ep2_key;
        ep2.floor = Offset::ZERO;
        shard0.current = Some(ep2_key);
        shard0.high_water = Some(ep2_key.epoch);
        shard0.epochs = vec![Arc::new(ep2)];
        shard0.trim = Some(Cursor::EpochEnd {
            generation: gen2,
            epoch: Epoch::FIRST,
        });

        let info = build_shard_info(&view, ShardId(0), true).expect("shard 0 info");
        assert_eq!(info.trim.as_deref(), Some(format!("{gen2}:1:end").as_str()));

        let list = build_shard_list(&view, &ShardListRequest::default(), 1 << 20).expect("list");
        assert_eq!(
            list.shards[0].trim.as_deref(),
            Some(format!("{gen2}:1:end").as_str())
        );
        assert_eq!(list.shards[1].trim, None);
        assert_eq!(list.shards[2].trim, None);

        // Dry-run force-end on trimmed epoch 1 returns Rejected::Trimmed (not UnknownEpoch).
        let trimmed_req = ShardForceEndRequest {
            request_id: None,
            shard: 0,
            generation: gen2.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse trimmed review");
        assert_eq!(
            build_force_end_review(&view, &trimmed_req),
            Err(ForceEndReviewError::Rejected(Rejected::Trimmed {
                floor: LogPoint {
                    generation: gen2,
                    epoch: Epoch::new(2).expect("epoch 2"),
                    offset: Offset::ZERO,
                },
            }))
        );

        // An unknown future epoch still returns UnknownEpoch.
        let future_req = ShardForceEndRequest {
            request_id: None,
            shard: 0,
            generation: gen2.to_string(),
            epoch: 9,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("parse future review");
        assert_eq!(
            build_force_end_review(&view, &future_req),
            Err(ForceEndReviewError::Rejected(Rejected::UnknownEpoch))
        );
    }

    #[test]
    fn shard_info_reports_trim_hold_oldest_mark_age_eligibility_and_blocker() {
        use autobus_core::position::LogPoint;
        use autobus_core::registry::Mark;

        let mut view = sample_view();
        let gen1 = GenerationId([0x22; 16]);
        let gen2 = GenerationId([0x33; 16]);
        let retention = view.cluster.settings.retention_ms;
        let off = |v: u64| Offset::new(v).expect("offset");

        // 1. Healthy shard 0 with no marks -> "no_mark", and epoch floor + trim_ms surface.
        let s0_no_mark = build_shard_info(&view, ShardId(0), true).expect("shard 0");
        assert_eq!(s0_no_mark.epochs[0].floor, 5);
        assert_eq!(s0_no_mark.trim_ms, Some(8_000));
        let s0_json = serde_json::to_string(&s0_no_mark).expect("s0 json");
        assert!(s0_json.contains(r#""trim_ms":8000"#), "json={s0_json}");
        assert_eq!(
            s0_no_mark.trim_hold,
            Some(TrimHoldInfo {
                reason: "no_mark".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: None,
                blocking_epoch: None,
            })
        );

        // Unassigned shard 2 also reports "no_mark", and omits trim_ms while nothing is trimmed.
        let s2 = build_shard_info(&view, ShardId(2), true).expect("shard 2");
        assert_eq!(s2.trim, None);
        assert_eq!(s2.trim_ms, None);
        let s2_json = serde_json::to_string(&s2).expect("s2 json");
        assert!(!s2_json.contains("trim_ms"), "json={s2_json}");
        assert_eq!(
            s2.trim_hold,
            Some(TrimHoldInfo {
                reason: "no_mark".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: None,
                blocking_epoch: None,
            })
        );

        // 2. Shard 1 has unrecovered decided epoch 1 and no marks -> "unrecovered_epoch" naming gen2/1.
        let s1_empty = build_shard_info(&view, ShardId(1), true).expect("shard 1");
        assert_eq!(
            s1_empty.trim_hold,
            Some(TrimHoldInfo {
                reason: "unrecovered_epoch".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: None,
                blocking_epoch: Some(TrimBlockingEpochInfo {
                    generation: gen2.to_string(),
                    epoch: 1,
                    phase: "decided".to_owned(),
                }),
            })
        );

        // 3. Shard 0 with a mark before its first tick (`since_ms: None`) -> "not_old_enough"
        //    with age_ms and eligible_at_ms absent.
        let pt0 = LogPoint {
            generation: gen2,
            epoch: Epoch::FIRST,
            offset: off(40),
        };
        Arc::make_mut(&mut view.shards[0]).marks = vec![Mark {
            through: pt0,
            since_ms: None,
            newest_ms: 0,
        }];
        let s0_unticked = build_shard_info(&view, ShardId(0), true).expect("shard 0 unticked");
        assert_eq!(
            s0_unticked.trim_hold,
            Some(TrimHoldInfo {
                reason: "not_old_enough".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: Some(OldestMarkInfo {
                    through: pt0.to_string(),
                    since_ms: None,
                    age_ms: None,
                    eligible_at_ms: None,
                }),
                blocking_epoch: None,
            })
        );

        // 4. Shard 0 with two marks once ticked -> reports the OLDEST mark, its age
        //    (time_ms - since_ms), and eligible_at_ms (since_ms + retention_ms).
        let pt0_newer = LogPoint {
            generation: gen2,
            epoch: Epoch::FIRST,
            offset: off(45),
        };
        view.time_ms = 50_000;
        Arc::make_mut(&mut view.shards[0]).marks = vec![
            Mark {
                through: pt0,
                since_ms: Some(12_000),
                newest_ms: 0,
            },
            Mark {
                through: pt0_newer,
                since_ms: Some(40_000),
                newest_ms: 0,
            },
        ];
        let s0_young = build_shard_info(&view, ShardId(0), true).expect("shard 0 young");
        assert_eq!(
            s0_young.trim_hold,
            Some(TrimHoldInfo {
                reason: "not_old_enough".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: Some(OldestMarkInfo {
                    through: pt0.to_string(),
                    since_ms: Some(12_000),
                    age_ms: Some(38_000),
                    eligible_at_ms: Some(12_000 + retention),
                }),
                blocking_epoch: None,
            })
        );

        // 5. Superseded unrecovered epoch 1 (repair_from=50) holding a mark at offset 100:
        //    - Before retention elapses: "not_old_enough".
        //    - Once retention elapses: "unrecovered_epoch" naming epoch 1 because 100 > repair_from(50).
        //    - A mark at offset 40 (<= repair_from 50, > floor 0) once retention elapses: "ready".
        let pt1_100 = LogPoint {
            generation: gen2,
            epoch: Epoch::FIRST,
            offset: off(100),
        };
        Arc::make_mut(&mut view.shards[1]).marks = vec![Mark {
            through: pt1_100,
            since_ms: Some(10_000),
            newest_ms: 0,
        }];
        let s1_young = build_shard_info(&view, ShardId(1), true).expect("shard 1 young");
        assert_eq!(
            s1_young.trim_hold.as_ref().map(|h| h.reason.as_str()),
            Some("not_old_enough")
        );
        assert!(
            s1_young
                .trim_hold
                .as_ref()
                .expect("trim_hold")
                .blocking_epoch
                .is_none()
        );

        view.time_ms = 10_000 + retention;
        let s1_held = build_shard_info(&view, ShardId(1), true).expect("shard 1 held");
        assert_eq!(
            s1_held.trim_hold,
            Some(TrimHoldInfo {
                reason: "unrecovered_epoch".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: Some(OldestMarkInfo {
                    through: pt1_100.to_string(),
                    since_ms: Some(10_000),
                    age_ms: Some(retention),
                    eligible_at_ms: Some(10_000 + retention),
                }),
                blocking_epoch: Some(TrimBlockingEpochInfo {
                    generation: gen2.to_string(),
                    epoch: 1,
                    phase: "decided".to_owned(),
                }),
            })
        );

        let pt1_40 = LogPoint {
            generation: gen2,
            epoch: Epoch::FIRST,
            offset: off(40),
        };
        Arc::make_mut(&mut view.shards[1]).marks = vec![Mark {
            through: pt1_40,
            since_ms: Some(10_000),
            newest_ms: 0,
        }];
        let s1_ready = build_shard_info(&view, ShardId(1), true).expect("shard 1 ready");
        assert_eq!(
            s1_ready.trim_hold.as_ref().map(|h| h.reason.as_str()),
            Some("ready")
        );

        // 6. Earlier unrecovered epoch strictly before the oldest mark blocks even if the mark
        //    is young (tested across generations: unrecovered gen1/1 before mark in gen2/1).
        let mut earlier_ep = (*view.shards[1].epochs[0]).clone();
        earlier_ep.key.generation = gen1;
        earlier_ep.phase = Phase::Fenced;
        earlier_ep.decision = None;
        let mut recovered_ep = (*view.shards[1].epochs[0]).clone();
        recovered_ep.phase = Phase::Recovered;
        recovered_ep.recovered = Some(Slot(25));
        let later_ep = Arc::clone(&view.shards[1].epochs[1]);
        let shard1 = Arc::make_mut(&mut view.shards[1]);
        shard1.epochs = vec![Arc::new(earlier_ep), Arc::new(recovered_ep), later_ep];
        let pt2_5 = LogPoint {
            generation: gen2,
            epoch: Epoch::new(2).expect("epoch 2"),
            offset: off(5),
        };
        shard1.marks = vec![Mark {
            through: pt2_5,
            since_ms: Some(view.time_ms.saturating_sub(1_000)),
            newest_ms: 0,
        }];
        let s1_cross_gen = build_shard_info(&view, ShardId(1), true).expect("cross gen");
        assert_eq!(
            s1_cross_gen.trim_hold,
            Some(TrimHoldInfo {
                reason: "unrecovered_epoch".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: Some(OldestMarkInfo {
                    through: pt2_5.to_string(),
                    since_ms: Some(view.time_ms - 1_000),
                    age_ms: Some(1_000),
                    eligible_at_ms: Some((view.time_ms - 1_000) + retention),
                }),
                blocking_epoch: Some(TrimBlockingEpochInfo {
                    generation: gen1.to_string(),
                    epoch: 1,
                    phase: "fenced".to_owned(),
                }),
            })
        );

        // 7. A LATER unrecovered epoch does NOT block a mark in an earlier recovered epoch.
        let shard1 = Arc::make_mut(&mut view.shards[1]);
        Arc::make_mut(&mut shard1.epochs[0]).phase = Phase::Recovered;
        Arc::make_mut(&mut shard1.epochs[1]).phase = Phase::Decided;
        let pt_gen1 = LogPoint {
            generation: gen1,
            epoch: Epoch::FIRST,
            offset: off(10),
        };
        shard1.marks = vec![Mark {
            through: pt_gen1,
            since_ms: Some(view.time_ms - 5_000),
            newest_ms: 0,
        }];
        let s1_later_unres = build_shard_info(&view, ShardId(1), true).expect("later unresolved");
        assert_eq!(
            s1_later_unres.trim_hold,
            Some(TrimHoldInfo {
                reason: "not_old_enough".to_owned(),
                retention_ms: retention,
                trim_after_ms: None,
                oldest_mark: Some(OldestMarkInfo {
                    through: pt_gen1.to_string(),
                    since_ms: Some(view.time_ms - 5_000),
                    age_ms: Some(5_000),
                    eligible_at_ms: Some((view.time_ms - 5_000) + retention),
                }),
                blocking_epoch: None,
            })
        );

        // 8. When retention is shorter than window_over_ms(max_dedup_window_ms),
        //    eligible_at_ms and not_old_enough follow trim_after_ms and surface it
        //    beside retention_ms (whereas it is omitted when both match).
        let default_json = serde_json::to_string(&s0_young).expect("default json");
        assert!(
            !default_json.contains("trim_after_ms"),
            "json={default_json}"
        );

        let cluster = Arc::make_mut(&mut view.cluster);
        cluster.settings.retention_ms = 60_000;
        cluster.max_dedup_window_ms = 120_000;
        let expected_after = cluster.settings.trim_after_ms(cluster.max_dedup_window_ms);
        assert_eq!(expected_after, 121_875);

        // Past retention_ms (60_000), still below trim_after_ms (121_875) -> not_old_enough.
        view.time_ms = 12_000 + 60_000;
        let s0_dedup_held = build_shard_info(&view, ShardId(0), true).expect("dedup held");
        assert_eq!(
            s0_dedup_held.trim_hold,
            Some(TrimHoldInfo {
                reason: "not_old_enough".to_owned(),
                retention_ms: 60_000,
                trim_after_ms: Some(121_875),
                oldest_mark: Some(OldestMarkInfo {
                    through: pt0.to_string(),
                    since_ms: Some(12_000),
                    age_ms: Some(60_000),
                    eligible_at_ms: Some(12_000 + 121_875),
                }),
                blocking_epoch: None,
            })
        );
        let dedup_json = serde_json::to_string(&s0_dedup_held).expect("dedup json");
        assert!(
            dedup_json.contains(r#""retention_ms":60000,"trim_after_ms":121875"#),
            "json={dedup_json}"
        );

        // Once time reaches since_ms + trim_after_ms, it becomes ready.
        view.time_ms = 12_000 + 121_875;
        let s0_dedup_ready = build_shard_info(&view, ShardId(0), true).expect("dedup ready");
        assert_eq!(
            s0_dedup_ready.trim_hold,
            Some(TrimHoldInfo {
                reason: "ready".to_owned(),
                retention_ms: 60_000,
                trim_after_ms: Some(121_875),
                oldest_mark: Some(OldestMarkInfo {
                    through: pt0.to_string(),
                    since_ms: Some(12_000),
                    age_ms: Some(121_875),
                    eligible_at_ms: Some(12_000 + 121_875),
                }),
                blocking_epoch: None,
            })
        );
    }

    #[test]
    fn config_set_request_matches_cluster_settings_info_names_and_maps_all_fields() {
        let all_set = ConfigSetRequest {
            expect: Some(12),
            force: true,
            dry_run: true,
            replication: Some(1),
            retention_ms: Some(1_000_000),
            dedup_window_ms: Some(60_000),
            liveness_interval_ms: Some(1_500),
            tick_interval_ms: Some(2_000),
            node_timeout_ms: Some(6_000),
            store_timeout_ms: Some(2_500),
            reseat_cooldown_ms: Some(45_000),
            follow_interval_ms: Some(500),
            max_tick_delta_ms: Some(30_000),
            placement_holddown_ms: Some(15_000),
            trickle_rebalance_rate: Some(4),
            recovery_takeover_timeout_ms: Some(20_000),
            fresh_dial_interval_ms: Some(90_000),
            lag_reply_budget_ms: Some(8_000),
            seal_clean_wait_ms: Some(750),
            max_planned_moves: Some(16),
            max_stalled_moves: Some(12),
            unrecovered_write_cap_bytes: Some(128 << 20),
            unrecovered_write_cap_age_ms: Some(900_000),
        };
        let change = all_set.to_settings_change();
        let applied = Settings::default().with(&change);
        let info = ClusterSettingsInfo::from(&applied);

        // Every setting key in INFO must exist with the exact same name in CONFIG.SET.
        let info_val = serde_json::to_value(&info).expect("info json");
        let req_val = serde_json::to_value(&all_set).expect("req json");
        let info_keys: BTreeSet<&str> = info_val
            .as_object()
            .expect("info obj")
            .keys()
            .map(String::as_str)
            .collect();
        let req_setting_keys: BTreeSet<&str> = req_val
            .as_object()
            .expect("req obj")
            .keys()
            .map(String::as_str)
            .filter(|k| !matches!(*k, "expect" | "force" | "dry_run"))
            .collect();
        assert_eq!(info_keys, req_setting_keys);
        assert_eq!(info_keys.len(), 20);
        for key in &info_keys {
            assert_eq!(info_val[*key], req_val[*key], "setting {key}");
        }

        // Only named fields change; omitted fields stay None.
        let partial: ConfigSetRequest =
            serde_json::from_str(r#"{"follow_interval_ms":350}"#).expect("partial");
        let partial_change = partial.to_settings_change();
        assert_eq!(partial_change.follow_interval_ms, Some(350));
        assert_eq!(partial_change.replication, None);
        assert_eq!(partial_change.retention_ms, None);

        // Unknown fields are refused on decode.
        assert!(serde_json::from_str::<ConfigSetRequest>(r#"{"bogus_setting":1}"#).is_err());
    }

    #[test]
    fn views_expose_ops_slots_moves_draining_seats_and_move_wait_reason() {
        let mut view = sample_view();
        // Configure view at time_ms = 100_000 with:
        // - shard 0: open on nodes 1, 2, 4 (node 4 is Draining!) -> waiting to move
        // - shard 1: unresolved epoch 1 with last_transition_ms = 20_000 (80 s >= 60 s -> blocked/stalled)
        // - shard 2: unassigned -> neither waiting nor unresolved
        // Add shard 3: unresolved epoch 1 with last_transition_ms = 90_000 (10 s < 60 s -> running)
        // Add shard 4: open with node 4 as BOTH sequencer and replica -> counts once for node 4's shards_to_give_up,
        //   plus an already-superseded epoch on shard 1 with node 4 -> must NOT count toward shards_to_give_up.
        view.time_ms = 100_000;
        let gen2 = GenerationId([0x33; 16]);
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen2,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let off = |v: u64| Offset::new(v).expect("offset");

        // Put node 4 (Draining) on shard 0's open epoch, and make nodes 1, 2, 5 active & up
        // with node 2 full so has_place() can be toggled cleanly.
        {
            let nodes = Arc::make_mut(&mut view.nodes);
            for (id, n) in nodes.iter_mut() {
                n.up = true;
                n.boot = Some(Slot(5 + id.0));
                n.full = id.0 == 2;
                n.changed = Slot(10 + id.0);
                n.roles = if id.0 == 5 {
                    Roles::STORAGE
                } else {
                    Roles::ALL
                };
            }
            // Nodes taking STORAGE: 1 (ALL), 3 (ALL), 5 (STORAGE) -> 3 storage nodes >= R=3,
            // and 1 & 3 take SEQUENCER -> has_place() == true.
        }
        {
            let s0 = Arc::make_mut(&mut view.shards[0]);
            let ep0 = Arc::make_mut(&mut s0.epochs[0]);
            ep0.replicas = vec![inc(1, 6), inc(2, 7), inc(4, 9)];
        }
        // Shard 1 has node 4 ONLY in superseded epoch 1 (not open epoch 2),
        // confirming superseded epochs do not count toward shards_to_give_up.
        {
            let s1 = Arc::make_mut(&mut view.shards[1]);
            let ep1 = Arc::make_mut(&mut s1.epochs[0]);
            ep1.replicas = vec![inc(1, 6), inc(2, 7), inc(4, 9)];
            let ep2 = Arc::make_mut(&mut s1.epochs[1]);
            ep2.replicas = vec![inc(1, 6), inc(2, 7), inc(3, 8)];
        }
        // Shard 1 has unresolved epoch 1 (last_transition_ms = 15_000 -> age 85_000 >= 60_000 -> blocked/stalled).
        // Add shard 3 (running handoff: age 10_000 < 60_000) and shard 4 (node 4 is both sequencer and replica).
        let k3_1 = EpochKey {
            generation: gen2,
            shard: ShardId(3),
            epoch: Epoch::FIRST,
        };
        let k3_2 = EpochKey {
            generation: gen2,
            shard: ShardId(3),
            epoch: Epoch::new(2).expect("epoch 2"),
        };
        view.shards.push(Arc::new(ShardView {
            shard: ShardId(3),
            current: Some(k3_2),
            epochs: vec![
                Arc::new(EpochView {
                    created: Slot(10),
                    superseded: Some(Slot(20)),
                    phase: Phase::Fenced,
                    last_transition_ms: 90_000,
                    fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                    committed_prefix: off(5),
                    durable: vec![off(5), off(5), off(5)],
                    ..plain_epoch(k3_1, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
                }),
                Arc::new(EpochView {
                    created: Slot(20),
                    last_transition_ms: 90_000,
                    ..plain_epoch(k3_2, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
                }),
            ],
            high_water: Epoch::new(2),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        }));
        let k4_1 = EpochKey {
            generation: gen2,
            shard: ShardId(4),
            epoch: Epoch::FIRST,
        };
        view.shards.push(Arc::new(ShardView {
            shard: ShardId(4),
            current: Some(k4_1),
            epochs: vec![Arc::new(EpochView {
                created: Slot(12),
                last_transition_ms: 10_000,
                committed_prefix: off(1),
                durable: vec![off(1); 3],
                ..plain_epoch(k4_1, inc(4, 9), vec![inc(1, 6), inc(3, 8), inc(4, 9)])
            })],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(12)),
            write_cap: None,
            id_hold: None,
        }));

        // Mark pending voter change cancelled to verify VoterChangeInfo::cancelled.
        {
            let cluster = Arc::make_mut(&mut view.cluster);
            cluster.configured = Slot(25);
            cluster.elected = Slot(20);
            cluster.change.as_mut().expect("change").cancelled = true;
        }

        let info = build_cluster_info(&view);
        assert_eq!(info.configured_slot, 25);
        assert_eq!(info.elected_slot, 20);
        assert!(info.voter_change.as_ref().expect("change").cancelled);
        assert_eq!(
            info.moves,
            MovesInfo {
                waiting: 2,    // shards 0 and 4
                running: 1,    // shard 3
                stalled: 1,    // shard 1
                unresolved: 2, // shards 1 and 3
                blocked: 1,    // shard 1
                may_start: 7,  // max_planned_moves (8) - running (1)
                has_place: true,
            }
        );

        let nodes = build_node_list(&view, &NodeListRequest::default(), 1 << 20).expect("nodes");
        let n2 = nodes.nodes.iter().find(|n| n.node_id == 2).expect("n2");
        assert_eq!(n2.changed_slot, 12);
        assert!(n2.full);
        assert!(!n2.draining);
        assert_eq!(n2.shards_to_give_up, 0);

        let n4 = nodes.nodes.iter().find(|n| n.node_id == 4).expect("n4");
        assert_eq!(n4.changed_slot, 14);
        assert!(!n4.full);
        assert!(n4.draining);
        // Node 4 holds open seats on shards 0 and 4 (counted once each).
        assert_eq!(n4.shards_to_give_up, 2);

        // With has_place() == true, shard 0 waits for a free "slot", shard 2 does not move.
        let s0_info = build_shard_info(&view, ShardId(0), true).expect("s0");
        assert!(s0_info.has_to_move);
        assert_eq!(s0_info.move_waiting_for.as_deref(), Some("slot"));
        let s2_info = build_shard_info(&view, ShardId(2), true).expect("s2");
        assert!(!s2_info.has_to_move);
        assert_eq!(s2_info.move_waiting_for, None);

        // Take node 5 down -> only 2 eligible storage nodes left (< R=3) -> has_place() == false -> waits for "node".
        {
            let nodes = Arc::make_mut(&mut view.nodes);
            nodes.get_mut(&NodeId(5)).expect("n5").up = false;
        }
        let info_no_place = build_cluster_info(&view);
        assert!(!info_no_place.moves.has_place);
        let s0_no_place = build_shard_info(&view, ShardId(0), true).expect("s0 no place");
        assert!(s0_no_place.has_to_move);
        assert_eq!(s0_no_place.move_waiting_for.as_deref(), Some("node"));

        let list = build_shard_list(&view, &ShardListRequest::default(), 1 << 20).expect("list");
        assert!(list.shards[0].has_to_move);
        assert_eq!(list.shards[0].move_waiting_for.as_deref(), Some("node"));
        assert!(!list.shards[2].has_to_move);
        assert_eq!(list.shards[2].move_waiting_for, None);
    }

    #[test]
    fn node_update_zone_tri_state_and_new_request_validators() {
        // 1. NODE.UPDATE distinguishes missing "zone", "zone": null, and "zone": "az-a".
        let omitted: NodeUpdateRequest =
            serde_json::from_str(r#"{"node":2,"weight":10}"#).expect("omitted zone");
        assert_eq!(omitted.zone, None);
        assert_eq!(omitted.weight, Some(10));
        let omitted_json = serde_json::to_string(&omitted).expect("ser");
        assert!(!omitted_json.contains("zone"), "json={omitted_json}");

        let cleared: NodeUpdateRequest =
            serde_json::from_str(r#"{"node":2,"zone":null}"#).expect("null zone");
        assert_eq!(cleared.zone, Some(None));
        let cleared_json = serde_json::to_string(&cleared).expect("ser");
        assert!(
            cleared_json.contains(r#""zone":null"#),
            "json={cleared_json}"
        );
        let cleared_rt: NodeUpdateRequest = serde_json::from_str(&cleared_json).expect("rt");
        assert_eq!(cleared_rt.zone, Some(None));

        let set_zone: NodeUpdateRequest =
            serde_json::from_str(r#"{"node":2,"zone":"us-east-1a"}"#).expect("set zone");
        assert_eq!(set_zone.zone, Some(Some("us-east-1a".to_owned())));
        assert_eq!(
            set_zone.to_node_change(),
            NodeChange {
                url: None,
                zone: Some(Some("us-east-1a".to_owned())),
                weight: None,
                roles: None,
            }
        );

        // Unknown field "roles" is rejected on NODE.UPDATE.
        assert!(
            serde_json::from_str::<NodeUpdateRequest>(r#"{"node":2,"roles":["storage"]}"#).is_err()
        );

        // 2. NODE.ROLES accepts valid roles and rejects empty/unknown roles.
        let roles_ok = NodeRolesRequest {
            node: 2,
            roles: vec!["storage".into()],
            expect: Some(7),
            force: true,
            dry_run: false,
        }
        .parse_and_validate()
        .expect("roles ok");
        assert_eq!(roles_ok.roles, Roles::STORAGE);
        assert!(
            NodeRolesRequest {
                node: 2,
                roles: Vec::new(),
                expect: None,
                force: false,
                dry_run: false,
            }
            .parse_and_validate()
            .is_err()
        );

        // 3. KEY.ADD validates NKey, non-empty permissions, and 1..=64 byte name.
        let sample_key = encode_user_public_key(ClientKey([0x42; 32]));
        let ka = KeyAddRequest {
            key: sample_key.clone(),
            permissions: vec!["publish".into(), "read".into()],
            name: Some("ingester".into()),
            expect: Some(9),
            dry_run: false,
        }
        .parse_and_validate()
        .expect("key add ok");
        assert_eq!(
            ka.permissions,
            Permissions::PUBLISH.union(Permissions::READ)
        );
        assert_eq!(ka.name.as_deref(), Some("ingester"));
        assert!(
            KeyAddRequest {
                key: sample_key.clone(),
                permissions: Vec::new(),
                name: None,
                expect: None,
                dry_run: false,
            }
            .parse_and_validate()
            .is_err()
        );
        assert!(
            KeyAddRequest {
                key: sample_key.clone(),
                permissions: vec!["read".into()],
                name: Some(String::new()),
                expect: None,
                dry_run: false,
            }
            .parse_and_validate()
            .is_err()
        );
        assert!(
            KeyAddRequest {
                key: sample_key.clone(),
                permissions: vec!["read".into()],
                name: Some("x".repeat(MAX_KEY_NAME + 1)),
                expect: None,
                dry_run: false,
            }
            .parse_and_validate()
            .is_err()
        );

        // 4. KEY.REVOKE never accepts "force".
        assert!(
            serde_json::from_str::<KeyRevokeRequest>(&format!(
                r#"{{"key":"{sample_key}","force":true}}"#
            ))
            .is_err()
        );

        // 5. TOKEN.REVOKE requires 32 lowercase hex chars.
        assert!(
            TokenRevokeRequest {
                token_id: "aa".repeat(16),
                dry_run: false,
            }
            .parse_and_validate()
            .is_ok()
        );
        assert!(
            TokenRevokeRequest {
                token_id: "AA".repeat(16),
                dry_run: false,
            }
            .parse_and_validate()
            .is_err()
        );

        // 6. SHARD.REBALANCE accepts empty payload and explicit expect.
        let rb: ShardRebalanceRequest = parse_optional_json_request(b"").expect("empty rebalance");
        assert_eq!(rb, ShardRebalanceRequest::default());

        // 7. Concern::FewerZones maps to forceable fewer_zones with counts.
        let fz = ConcernInfo::from(Concern::FewerZones { left: 2, need: 3 });
        assert_eq!(fz.kind, "fewer_zones");
        assert!(fz.forceable);
        assert_eq!(fz.left, Some(2));
        assert_eq!(fz.need, Some(3));
        assert!(fz.description.contains("2"));
        assert!(fz.description.contains("3"));
    }

    #[test]
    fn key_list_filters_revoked_by_default_and_info_reports_rebalance_progress() {
        let mut view = sample_view();
        let admin_key = ClientKey([0x11; 32]);
        let revoked_mid = ClientKey([0x38; 32]);
        let revoked_last = ClientKey([0x99; 32]);
        {
            let keys = Arc::make_mut(&mut view.keys);
            keys.insert(
                revoked_mid,
                KeyView {
                    permissions: Permissions::NONE,
                    name: Some("retired-mid".into()),
                    by: Some(KeyAuthor::Admin(admin_key)),
                    changed: Slot(22),
                },
            );
            keys.insert(
                revoked_last,
                KeyView {
                    permissions: Permissions::NONE,
                    name: Some("retired-last".into()),
                    by: Some(KeyAuthor::Admin(admin_key)),
                    changed: Slot(29),
                },
            );
        }

        // Default list excludes both revoked keys and emits no spurious trailing cursor.
        let active_page =
            build_key_list(&view, &KeyListRequest::default(), 1 << 20).expect("active keys");
        assert_eq!(active_page.keys.len(), 5);
        assert_eq!(active_page.next_cursor, None);
        assert!(active_page.keys.iter().all(|k| !k.permissions.is_empty()));

        // Paginated active list ends cleanly on the 5th active key even though revoked_last follows.
        let last_active_page = build_key_list(
            &view,
            &KeyListRequest {
                after: Some(encode_user_public_key(ClientKey([0x44; 32]))),
                limit: Some(1),
                include_revoked: false,
            },
            1 << 20,
        )
        .expect("last active");
        assert_eq!(last_active_page.keys.len(), 1);
        assert_eq!(
            last_active_page.keys[0].key,
            encode_user_public_key(ClientKey([0x55; 32]))
        );
        assert_eq!(last_active_page.next_cursor, None);

        // include_revoked: true lists all 7 keys including revoked metadata and changed_slot.
        let all_page = build_key_list(
            &view,
            &KeyListRequest {
                after: None,
                limit: None,
                include_revoked: true,
            },
            1 << 20,
        )
        .expect("all keys");
        assert_eq!(all_page.keys.len(), 7);
        let mid_info = all_page
            .keys
            .iter()
            .find(|k| k.key == encode_user_public_key(revoked_mid))
            .expect("revoked mid");
        assert!(mid_info.permissions.is_empty());
        assert_eq!(mid_info.name.as_deref(), Some("retired-mid"));
        assert_eq!(
            mid_info.by.as_deref(),
            Some(encode_user_public_key(admin_key).as_str())
        );
        assert_eq!(mid_info.changed_slot, 22);

        // TOKEN.LIST carries `by`.
        let tok_page =
            build_token_list(&view, &TokenListRequest::default(), 1 << 20).expect("tokens");
        assert!(
            tok_page
                .tokens
                .iter()
                .all(|t| t.by == encode_user_public_key(admin_key))
        );

        // INFO reports rebalance progress: None -> running -> finished.
        assert_eq!(build_cluster_info(&view).rebalance, None);
        Arc::make_mut(&mut view.cluster).rebalance = Some(Rebalance {
            by: admin_key,
            expected: Slot(0),
            started: Slot(31),
            next: Some(ShardId(2)),
        });
        let running = build_cluster_info(&view).rebalance.expect("running");
        assert_eq!(
            running,
            RebalanceInfo {
                running: true,
                started_slot: 31,
                next_shard: Some(2),
                checked_shards: 2,
                total_shards: 3,
            }
        );
        Arc::make_mut(&mut view.cluster).rebalance = Some(Rebalance {
            by: admin_key,
            expected: Slot(0),
            started: Slot(31),
            next: None,
        });
        let done = build_cluster_info(&view).rebalance.expect("finished");
        assert_eq!(
            done,
            RebalanceInfo {
                running: false,
                started_slot: 31,
                next_shard: None,
                checked_shards: 3,
                total_shards: 3,
            }
        );
    }

    #[test]
    fn queue_info_and_list_validation_page_cutting_and_1000_queue_wire_size() {
        use autobus_core::position::Position;

        let generation = GenerationId([0xab; 16]);
        let pos = |ep: u32, off: u64| {
            Position::new(
                generation,
                Epoch::new(ep).expect("ep"),
                Offset::new(off).expect("off"),
            )
            .expect("pos")
        };

        // QueueInfoRequest validation.
        assert_eq!(QueueInfoRequest::default().parse_and_validate(), Ok(None));
        let cur = format!("{generation}:2:42");
        assert_eq!(
            QueueInfoRequest {
                after: Some(cur.clone())
            }
            .parse_and_validate(),
            Ok(Some(cur.parse::<Cursor>().expect("cursor")))
        );
        assert_eq!(
            QueueInfoRequest {
                after: Some("not-a-cursor".into())
            }
            .parse_and_validate(),
            Err(ReadError::InvalidCursor)
        );

        // QueueInfoResponse omits first/last/after when None and echoes after verbatim.
        let q_empty = QueueName::new("empty.q").expect("q");
        let empty_resp = QueueInfoResponse::from_queue_info(
            &q_empty,
            QueueInfo {
                first: None,
                last: None,
                records: 0,
                uncounted: 5,
            },
            None,
        );
        let empty_json = serde_json::to_string(&empty_resp).expect("json");
        assert!(!empty_json.contains("\"first\""));
        assert!(!empty_json.contains("\"last\""));
        assert!(!empty_json.contains("\"after\""));
        assert!(empty_json.contains("\"uncounted\":5"));

        let populated_resp = QueueInfoResponse::from_queue_info(
            &q_empty,
            QueueInfo {
                first: Some(pos(1, 3)),
                last: Some(pos(2, 99)),
                records: 17,
                uncounted: 0,
            },
            Some(cur.clone()),
        );
        assert_eq!(
            populated_resp.first.as_deref(),
            Some(format!("{generation}:1:3").as_str())
        );
        assert_eq!(
            populated_resp.last.as_deref(),
            Some(format!("{generation}:2:99").as_str())
        );
        assert_eq!(populated_resp.after.as_deref(), Some(cur.as_str()));

        // QueueListRequest validation & limit clamping.
        assert_eq!(
            QueueListRequest::default().parse_and_validate(),
            Ok((None, DEFAULT_QUEUE_LIST_LIMIT))
        );
        assert_eq!(
            QueueListRequest {
                after: None,
                limit: Some(0),
            }
            .parse_and_validate(),
            Err(ReadError::InvalidRequest)
        );
        assert_eq!(
            QueueListRequest {
                after: Some("bad.*".into()),
                limit: Some(10),
            }
            .parse_and_validate(),
            Err(ReadError::InvalidRequest)
        );
        assert_eq!(
            QueueListRequest {
                after: Some("orders.a".into()),
                limit: Some(99_999),
            }
            .parse_and_validate(),
            Ok((
                Some(QueueName::new("orders.a").expect("q")),
                MAX_QUEUE_LIST_LIMIT
            ))
        );

        // Empty middle page preserves next_cursor untouched.
        let empty_mid = encode_queue_list_page(
            QueuePage {
                queues: Vec::new(),
                next_after: Some(QueueName::new("mid.marker").expect("q")),
                uncounted: 3,
            },
            1024,
        )
        .expect("empty mid fits");
        let empty_mid_resp: QueueListResponse =
            serde_json::from_slice(&empty_mid).expect("parse empty mid");
        assert!(empty_mid_resp.queues.is_empty());
        assert_eq!(empty_mid_resp.next_cursor.as_deref(), Some("mid.marker"));
        assert_eq!(empty_mid_resp.uncounted, 3);

        // Page cutting under tight max_payload sets next_cursor to last kept entry
        // even when the backend's next_after was None.
        let entries: Vec<QueueEntry> = (0..5)
            .map(|i| QueueEntry {
                queue: QueueName::new(&format!("q-{i:02}.{}", "a".repeat(40))).expect("q"),
                first: pos(1, 1),
                last: pos(1, 10 + i),
                records: 10 + i,
            })
            .collect();
        let cut_bytes = encode_queue_list_page(
            QueuePage {
                queues: entries.clone(),
                next_after: None,
                uncounted: 2,
            },
            500,
        )
        .expect("cut fits");
        assert!(cut_bytes.len() <= 500, "len={}", cut_bytes.len());
        let cut_resp: QueueListResponse = serde_json::from_slice(&cut_bytes).expect("parse cut");
        assert!(!cut_resp.queues.is_empty() && cut_resp.queues.len() < 5);
        assert_eq!(
            cut_resp.next_cursor.as_deref(),
            Some(cut_resp.queues.last().expect("last").queue.as_str())
        );
        assert_eq!(cut_resp.uncounted, 2);

        // Alternating long/short queue names: a 2-entry prefix ending on a short
        // name can be smaller than a 1-entry prefix whose next_cursor repeats a
        // 250-byte name; linear prefix scanning still finds the fitting prefix.
        let long_first = QueueEntry {
            queue: QueueName::new(&format!("a.{}", "x".repeat(248))).expect("q"),
            first: pos(1, 1),
            last: pos(1, 2),
            records: 2,
        };
        let short_second = QueueEntry {
            queue: QueueName::new("b").expect("q"),
            first: pos(1, 1),
            last: pos(1, 3),
            records: 3,
        };
        let long_third = QueueEntry {
            queue: QueueName::new(&format!("c.{}", "z".repeat(248))).expect("q"),
            first: pos(1, 1),
            last: pos(1, 4),
            records: 4,
        };
        let one_prefix_len = serde_json::to_vec(&QueueListResponse {
            queues: vec![QueueEntryInfo::from(long_first.clone())],
            next_cursor: Some(long_first.queue.as_str().to_owned()),
            uncounted: 0,
        })
        .expect("ser")
        .len();
        let two_prefix_len = serde_json::to_vec(&QueueListResponse {
            queues: vec![
                QueueEntryInfo::from(long_first.clone()),
                QueueEntryInfo::from(short_second.clone()),
            ],
            next_cursor: Some(short_second.queue.as_str().to_owned()),
            uncounted: 0,
        })
        .expect("ser")
        .len();
        assert!(
            two_prefix_len < one_prefix_len,
            "expected two-entry prefix ({two_prefix_len}) < one-entry prefix ({one_prefix_len})"
        );
        let alt_cut = encode_queue_list_page(
            QueuePage {
                queues: vec![long_first, short_second, long_third],
                next_after: None,
                uncounted: 0,
            },
            two_prefix_len,
        )
        .expect("two-entry prefix fits exact cap");
        let alt_resp: QueueListResponse = serde_json::from_slice(&alt_cut).expect("parse alt");
        assert_eq!(alt_resp.queues.len(), 2);
        assert_eq!(alt_resp.next_cursor.as_deref(), Some("b"));

        // Single oversized entry returns ReadError::TooLarge.
        let too_big = encode_queue_list_page(
            QueuePage {
                queues: vec![entries[0].clone()],
                next_after: None,
                uncounted: 0,
            },
            80,
        )
        .expect_err("must be too large");
        assert!(matches!(too_big, ReadError::TooLarge { required } if required > 80));

        // 1000 and 4096 queues with ordinary names (23 bytes each) fit comfortably in 1 MiB.
        let make_ordinary_page = |count: u64| -> Vec<u8> {
            let items: Vec<QueueEntry> = (0..count)
                .map(|i| QueueEntry {
                    queue: QueueName::new(&format!("orders.svc-{i:04}.events")).expect("q"),
                    first: pos(1, 1),
                    last: pos(1, 100 + i),
                    records: 100 + i,
                })
                .collect();
            let next_name = format!("orders.svc-{:04}.events", count - 1);
            encode_queue_list_page(
                QueuePage {
                    queues: items,
                    next_after: Some(QueueName::new(&next_name).expect("q")),
                    uncounted: 0,
                },
                1 << 20,
            )
            .expect("ordinary queue page fits in 1 MiB")
        };
        let bytes_1000 = make_ordinary_page(1_000);
        let bytes_4096 = make_ordinary_page(MAX_QUEUE_LIST_LIMIT as u64);
        assert_eq!(bytes_1000.len(), 144_265);
        assert_eq!(bytes_4096.len(), 596_281);
    }

    #[test]
    fn key_list_reports_by_node_and_node_list_reports_previous_replica() {
        use crate::envelope::ErrorEnvelope;
        use autobus_core::registry::Rebind;

        let mut view = sample_view();
        let disk_key = ClientKey([0x99; 32]);
        Arc::make_mut(&mut view.keys).insert(
            disk_key,
            KeyView {
                permissions: Permissions::ALL,
                name: None,
                by: Some(KeyAuthor::Node {
                    node: NodeId(3),
                    grant: [0xab; 16],
                }),
                changed: Slot(42),
            },
        );
        let rebound_node = Arc::make_mut(&mut view.nodes)
            .get_mut(&NodeId(4))
            .expect("node 4");
        rebound_node.replica = ReplicaId(9);
        rebound_node.rebind = Some(Rebind {
            operation: [0xcd; 16],
            previous: ReplicaId(4),
        });

        let key_resp = build_key_list(&view, &KeyListRequest::default(), 1 << 20).expect("keys");
        let disk_encoded = encode_user_public_key(disk_key);
        let disk_entry = key_resp
            .keys
            .iter()
            .find(|k| k.key == disk_encoded)
            .expect("disk key");
        assert_eq!(disk_entry.by, None);
        assert_eq!(disk_entry.by_node, Some(3));
        let disk_json = serde_json::to_string(disk_entry).expect("json");
        assert!(disk_json.contains("\"by_node\":3"), "{disk_json}");
        assert!(!disk_json.contains("\"by\":"), "{disk_json}");

        let admin_entry = key_resp
            .keys
            .iter()
            .find(|k| k.name.as_deref() == Some("writer"))
            .expect("writer key");
        assert!(admin_entry.by.is_some());
        assert_eq!(admin_entry.by_node, None);
        let admin_json = serde_json::to_string(admin_entry).expect("json");
        assert!(!admin_json.contains("\"by_node\""), "{admin_json}");

        let node_resp =
            build_node_list(&view, &NodeListRequest::default(), 1 << 20).expect("nodes");
        let n4 = node_resp
            .nodes
            .iter()
            .find(|n| n.node_id == 4)
            .expect("node 4");
        assert_eq!(n4.replica_id, 9);
        assert_eq!(n4.previous_replica, Some(4));
        let n4_json = serde_json::to_string(n4).expect("json");
        assert!(n4_json.contains("\"previous_replica\":4"), "{n4_json}");

        let n1 = node_resp
            .nodes
            .iter()
            .find(|n| n.node_id == 1)
            .expect("node 1");
        assert_eq!(n1.previous_replica, None);
        let n1_json = serde_json::to_string(n1).expect("json");
        assert!(!n1_json.contains("previous_replica"), "{n1_json}");

        // The four new node/seed refusals map to distinct 409 envelopes.
        for (rejected, expected_reason) in [
            (
                Rejected::Rebound {
                    replica: ReplicaId(9),
                    operation: Some([0x11; 16]),
                },
                "rebound",
            ),
            (Rejected::StillRuns, "still_runs"),
            (Rejected::GrantUsed, "grant_used"),
            (Rejected::NotVoter, "not_voter"),
        ] {
            let env = ErrorEnvelope::from_rejected(rejected);
            assert_eq!(env.error.code, 409);
            assert_eq!(env.error.reason, expected_reason);
            assert!(!env.error.description.is_empty());
        }
    }

    #[test]
    fn force_end_plan_and_review_use_prior_generation_incarnations() {
        use autobus_core::registry::{EpochEvidence, MemberEvidence};

        let gen1 = GenerationId([0x22; 16]);
        let gen2 = GenerationId([0x33; 16]);
        let off = |v: u64| Offset::new(v).expect("offset");
        let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
            generation,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_tail = |clean: bool, tail: u64| TailReport {
            clean,
            floor: Offset::ZERO,
            tail: off(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: off(tail),
            retained_bytes: tail * 100,
            newest_ms: 0,
        };
        let mk_fence =
            |key: EpochKey, member: Incarnation, answered_by: Incarnation| FenceReceipt {
                key,
                member,
                answered_by,
                applied: Slot(58),
            };

        // Cluster recovered into gen2 at slot 50. Nodes 1 and 4 booted in gen2;
        // nodes 2 and 3 last booted in gen1 (slots 12 and 14) and have not run
        // since the recovery.
        let mut nodes = BTreeMap::new();
        for (id, boot_slot, up) in [
            (1u64, 55u64, true),
            (2, 12, false),
            (3, 14, false),
            (4, 56, true),
        ] {
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("wss://n{id}.example.com:7422"),
                    weight: 10,
                    up,
                    boot: Some(Slot(boot_slot)),
                    stopped: !up,
                    ..plain_node(id)
                },
            );
        }

        // Shard 0: gen1 epoch 1 on [1, 2, 3], fenced by node 1 (in gen2),
        // missing both node 2 (gen1:2:12) and node 3 (gen1:3:14).
        let k0 = EpochKey {
            generation: gen1,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(40),
                durable: vec![off(40), Offset::ZERO, Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k0, inc(gen1, 1, 10), inc(gen2, 1, 55))),
                            tail: Some(mk_tail(false, 40)),
                            reported_by: Some(Slot(55)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(
                    k0,
                    inc(gen1, 1, 10),
                    vec![inc(gen1, 1, 10), inc(gen1, 2, 12), inc(gen1, 3, 14)],
                )
            })],
            high_water: None,
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: gen1 epoch 1 on [1, 2, 4], fenced by nodes 1 and 4 (in gen2),
        // missing only node 2 (gen1:2:12).
        let k1 = EpochKey {
            generation: gen1,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(16),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1), NodeId(4)],
                committed_prefix: off(50),
                durable: vec![off(50), Offset::ZERO, off(50)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k1, inc(gen1, 1, 10), inc(gen2, 1, 55))),
                            tail: Some(mk_tail(false, 50)),
                            reported_by: Some(Slot(55)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence {
                            fence: Some(mk_fence(k1, inc(gen1, 4, 16), inc(gen2, 4, 56))),
                            tail: Some(mk_tail(false, 50)),
                            reported_by: Some(Slot(56)),
                        },
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(
                    k1,
                    inc(gen1, 1, 10),
                    vec![inc(gen1, 1, 10), inc(gen1, 2, 12), inc(gen1, 4, 16)],
                )
            })],
            high_water: None,
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 20_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x44; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 2,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(4)],
                elected: Slot(50),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1],
        };

        let n2_gen1 = inc(gen1, 2, 12);
        let n2_gen2_wrong = inc(gen2, 2, 12);
        let n3_gen1 = inc(gen1, 3, 14);
        assert_eq!(view.incarnation(NodeId(2)), Some(n2_gen1));
        assert_eq!(view.incarnation(NodeId(3)), Some(n3_gen1));

        // 1. build_force_end_plan rejects node 2 under the active generation gen2.
        let wrong_plan_req = ParsedShardForceEndPlan {
            destroyed_node: n2_gen2_wrong,
            after_shard: None,
        };
        assert_eq!(
            build_force_end_plan(&view, &wrong_plan_req, 1 << 20),
            Err(ForceEndPlanError::Rejected(Rejected::StaleIncarnation {
                current: Some(Slot(12)),
            }))
        );

        // 2. build_force_end_plan accepts node 2 under its actual gen1 boot:
        //    - shard 0 is excluded with needs_other_members naming node 3's gen1 boot;
        //    - shard 1 produces a fenced entry with gone = [gen1:2:12].
        let ok_plan_req = ParsedShardForceEndPlan {
            destroyed_node: n2_gen1,
            after_shard: None,
        };
        let plan = build_force_end_plan(&view, &ok_plan_req, 1 << 20).expect("plan");
        assert_eq!(plan.destroyed_node, n2_gen1.to_string());
        assert_eq!(plan.excluded.len(), 1);
        assert_eq!(plan.excluded[0].shard, 0);
        assert_eq!(plan.excluded[0].reason, "needs_other_members");
        assert!(
            plan.excluded[0].detail.contains(&n3_gen1.to_string()),
            "detail should cite gen1 boot of node 3: {}",
            plan.excluded[0].detail
        );
        assert!(
            !plan.excluded[0]
                .detail
                .contains(&inc(gen2, 3, 14).to_string()),
            "detail must not fabricate a gen2 boot for node 3: {}",
            plan.excluded[0].detail
        );
        assert_eq!(plan.entries.len(), 1);
        assert_eq!(plan.entries[0].shard, 1);
        assert_eq!(plan.entries[0].generation, gen1.to_string());
        assert_eq!(plan.entries[0].gone, vec![n2_gen1.to_string()]);

        // 3. build_force_end_review rejects node 2 under gen2.
        let mk_review_req = |key: EpochKey, gone: Vec<Incarnation>| ParsedShardForceEnd {
            request_id: Some([0xaa; 16]),
            key,
            expect: ExpectedState {
                phase: Phase::Fenced,
                version: None,
            },
            range: None,
            reviewed: None,
            gone,
            reason: "recovered disaster".to_owned(),
            dry_run: true,
        };
        assert_eq!(
            build_force_end_review(&view, &mk_review_req(k0, vec![n2_gen2_wrong])),
            Err(ForceEndReviewError::Rejected(Rejected::StaleIncarnation {
                current: Some(Slot(12)),
            }))
        );

        // 4. build_force_end_review on shard 0 with only node 2 (gen1:2:12) returns
        //    MissingGone citing node 3's true gen1 boot (gen1:3:14).
        assert_eq!(
            build_force_end_review(&view, &mk_review_req(k0, vec![n2_gen1])),
            Err(ForceEndReviewError::MissingGone {
                range_form: false,
                missing: vec![MissingGoneNode {
                    node: NodeId(3),
                    up: false,
                    down_boot: Some(n3_gen1.to_string()),
                }],
            })
        );

        // 5. build_force_end_review on shard 0 with both gen1 boots succeeds.
        let review = build_force_end_review(&view, &mk_review_req(k0, vec![n2_gen1, n3_gen1]))
            .expect("review");
        assert!(review.dry_run);
        assert_eq!(review.gone, vec![n2_gen1.to_string(), n3_gen1.to_string()]);
        assert_eq!(review.end, Some(40));
        assert_eq!(
            review.losses,
            vec![LossRangeInfo {
                first: 41,
                last: None,
            }]
        );
    }

    #[test]
    fn shard_info_includes_earlier_trims_only_when_non_empty() {
        let mut view = sample_view();
        let gen1 = GenerationId([0x22; 16]);
        let off = |v: u64| Offset::new(v).expect("offset");

        let empty = build_shard_info(&view, ShardId(0), true).expect("shard 0");
        assert!(empty.earlier_trims.is_empty());
        let empty_json = serde_json::to_string(&empty).expect("json");
        assert!(!empty_json.contains("earlier_trims"), "{empty_json}");

        let c1 = Cursor::EpochEnd {
            generation: gen1,
            epoch: Epoch::FIRST,
        };
        let c2 = Cursor::At {
            generation: gen1,
            epoch: Epoch::new(2).expect("epoch 2"),
            offset: off(9),
        };
        Arc::make_mut(&mut view.shards[0]).earlier_trims = vec![c1, c2];
        let filled = build_shard_info(&view, ShardId(0), true).expect("shard 0");
        assert_eq!(filled.earlier_trims, vec![c1.to_string(), c2.to_string()]);
        let filled_json = serde_json::to_string(&filled).expect("json");
        assert!(
            filled_json.contains(&format!(r#""earlier_trims":["{c1}","{c2}"]"#)),
            "{filled_json}"
        );
    }

    #[test]
    fn cut_off_epochs_use_proved_end_for_clean_survivor_and_empty_in_review_and_plan() {
        use autobus_core::registry::{EpochEvidence, MemberEvidence};

        let gen1 = GenerationId([0x61; 16]);
        let gen2 = GenerationId([0x62; 16]);
        let off = |v: u64| Offset::new(v).expect("offset");
        let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
            generation,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_fence =
            |key: EpochKey, member: Incarnation, answered_by: Incarnation| FenceReceipt {
                key,
                member,
                answered_by,
                applied: Slot(58),
            };

        let mut nodes = BTreeMap::new();
        for (id, boot_slot, up, state) in [
            (1u64, 55u64, true, NodeState::Active),
            (2, 12, false, NodeState::Blocked),
            (3, 56, true, NodeState::Active),
        ] {
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("wss://n{id}.example.com:7422"),
                    weight: 10,
                    state,
                    changed: Slot(50),
                    up,
                    boot: Some(Slot(boot_slot)),
                    stopped: !up,
                    ..plain_node(id)
                },
            );
        }

        // Shard 0: cut-off gen1 epoch with a clean survivor (tail=100, committed=60)
        // and Recovery stop evidence; destroyed node 2 is silent.
        let k0 = EpochKey {
            generation: gen1,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1), NodeId(3)],
                committed_prefix: off(50),
                durable: vec![off(100), Offset::ZERO, off(80)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k0, inc(gen1, 1, 10), inc(gen2, 1, 55))),
                            tail: Some(TailReport {
                                clean: true,
                                floor: Offset::ZERO,
                                tail: off(100),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(60),
                                retained_bytes: 10_000,
                                newest_ms: 0,
                            }),
                            reported_by: Some(Slot(55)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence {
                            fence: Some(mk_fence(k0, inc(gen1, 3, 14), inc(gen2, 3, 56))),
                            tail: Some(TailReport {
                                clean: false,
                                floor: Offset::ZERO,
                                tail: off(80),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(50),
                                retained_bytes: 8_000,
                                newest_ms: 0,
                            }),
                            reported_by: Some(Slot(56)),
                        },
                    ],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: false,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(
                    k0,
                    inc(gen1, 2, 12),
                    vec![inc(gen1, 1, 10), inc(gen1, 2, 12), inc(gen1, 3, 14)],
                )
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: cut-off empty gen1 epoch (clean tails at 0, committed 0)
        // with destroyed node 2 silent.
        let k1 = EpochKey {
            generation: gen1,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1), NodeId(3)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k1, inc(gen1, 1, 10), inc(gen2, 1, 55))),
                            tail: Some(TailReport {
                                clean: true,
                                floor: Offset::ZERO,
                                tail: Offset::ZERO,
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: Offset::ZERO,
                                retained_bytes: 0,
                                newest_ms: 0,
                            }),
                            reported_by: Some(Slot(55)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence {
                            fence: Some(mk_fence(k1, inc(gen1, 3, 14), inc(gen2, 3, 56))),
                            tail: Some(TailReport {
                                clean: true,
                                floor: Offset::ZERO,
                                tail: Offset::ZERO,
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: Offset::ZERO,
                                retained_bytes: 0,
                                newest_ms: 0,
                            }),
                            reported_by: Some(Slot(56)),
                        },
                    ],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: false,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(
                    k1,
                    inc(gen1, 2, 12),
                    vec![inc(gen1, 1, 10), inc(gen1, 2, 12), inc(gen1, 3, 14)],
                )
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 20_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x63; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 2,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(3)],
                elected: Slot(50),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1],
        };

        // Recovery stop evidence surfaces as kind="recovery" in SHARD.INFO and SHARD.LIST.
        let info0 = build_shard_info(&view, ShardId(0), true).expect("info0");
        assert_eq!(
            info0.epochs[0]
                .stop_evidence
                .as_ref()
                .map(|s| s.kind.as_str()),
            Some("recovery")
        );
        let list = build_shard_list(&view, &ShardListRequest::default(), 1 << 20).expect("list");
        assert_eq!(
            list.shards[0].oldest_unresolved_stop_kind.as_deref(),
            Some("recovery")
        );

        let n2_gen1 = inc(gen1, 2, 12);
        let mk_review = |key: EpochKey| ParsedShardForceEnd {
            request_id: Some([0xbb; 16]),
            key,
            expect: ExpectedState {
                phase: Phase::Fenced,
                version: None,
            },
            range: None,
            reviewed: None,
            gone: vec![n2_gen1],
            reason: String::new(),
            dry_run: true,
        };

        // Path 1 (single-shard review): clean survivor caps at proved committed=60 with 61:end;
        // empty cut-off epoch ends at 0 with 1:end.
        let rev0 = build_force_end_review(&view, &mk_review(k0)).expect("clean cut-off review");
        assert_eq!(rev0.end, Some(60));
        assert_eq!(
            rev0.losses,
            vec![LossRangeInfo {
                first: 61,
                last: None,
            }]
        );

        let rev1 = build_force_end_review(&view, &mk_review(k1)).expect("empty cut-off review");
        assert_eq!(rev1.end, Some(0));
        assert_eq!(
            rev1.losses,
            vec![LossRangeInfo {
                first: 1,
                last: None,
            }]
        );

        // Path 2 (destroyed-node plan): neither cut-off epoch is excluded as has_ordinary_path;
        // both produce plan entries matching proved_end_of, with no confirm-stop note.
        let plan_req = ParsedShardForceEndPlan {
            destroyed_node: n2_gen1,
            after_shard: None,
        };
        let plan = build_force_end_plan(&view, &plan_req, 1 << 20).expect("plan");
        assert!(plan.excluded.is_empty(), "excluded={:?}", plan.excluded);
        assert_eq!(plan.entries.len(), 2);

        assert_eq!(plan.entries[0].shard, 0);
        assert_eq!(plan.entries[0].generation, gen1.to_string());
        assert_eq!(
            plan.entries[0].reviewed,
            Some(ReviewedEndInfo {
                end: 60,
                losses: vec![LossRangeInfo {
                    first: 61,
                    last: None,
                }],
            })
        );
        assert_eq!(
            plan.entries[0].surviving_ranges,
            vec![OffsetRangeInfo { first: 1, last: 60 }]
        );
        assert!(plan.entries[0].notes.is_empty());

        assert_eq!(plan.entries[1].shard, 1);
        assert_eq!(plan.entries[1].generation, gen1.to_string());
        assert_eq!(
            plan.entries[1].reviewed,
            Some(ReviewedEndInfo {
                end: 0,
                losses: vec![LossRangeInfo {
                    first: 1,
                    last: None,
                }],
            })
        );
        assert!(plan.entries[1].surviving_ranges.is_empty());
        assert!(plan.entries[1].notes.is_empty());
    }

    #[test]
    fn declared_loss_plan_and_refusals_cover_non_member_holders_across_generations() {
        use autobus_core::registry::{EpochEvidence, MemberEvidence};

        let gen1 = GenerationId([0x71; 16]);
        let gen2 = GenerationId([0x72; 16]);
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
            generation,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_tail = |tail: u64| TailReport {
            clean: false,
            floor: Offset::ZERO,
            tail: off(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: off(tail),
            retained_bytes: tail * 100,
            newest_ms: 0,
        };

        // Cluster recovered into gen2 at slot 50.
        // - Node 1: Active, up, booted in gen2 (51)
        // - Node 2: Blocked, down, last booted in gen1 (12)
        // - Node 3: Active, up, booted in gen2 (53)
        // - Node 4: Active, down, booted in gen2 (54) (member of gen1 epoch who rebooted in gen2)
        // - Node 5: Active, down, booted in gen2 (55) (non-member repair holder of gen1 epochs)
        let mut nodes = BTreeMap::new();
        for (id, boot_slot, up, state) in [
            (1u64, 51u64, true, NodeState::Active),
            (2, 12, false, NodeState::Blocked),
            (3, 53, true, NodeState::Active),
            (4, 54, false, NodeState::Active),
            (5, 55, false, NodeState::Active),
        ] {
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("wss://n{id}.example.com:7422"),
                    weight: 10,
                    state,
                    changed: Slot(50),
                    up,
                    boot: Some(Slot(boot_slot)),
                    stopped: !up,
                    ..plain_node(id)
                },
            );
        }

        // Shard 0: gen1 Decided epoch on members [1, 2, 3], end=60, floor=10:
        // - node 1 (up) holds 1..=20
        // - node 2 (down, gen1:2:12) holds 1..=40
        // - node 5 (non-member, down, gen2:5:55) holds repair copies 21..=60 in locations
        // So:
        // - 21..=40 is held by BOTH down member 2 and down non-member 5
        // - 41..=60 is SOLELY held by down non-member 5
        let k0 = EpochKey {
            generation: gen1,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                floor: off(10),
                superseded: Some(Slot(30)),
                phase: Phase::Decided,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
                committed_prefix: off(20),
                durable: vec![off(20), off(40), off(20)],
                stopped: true,
                decision: Some(Decision {
                    decided_at: Slot(32),
                    version: 0,
                    end: off(60),
                    losses: Vec::new(),
                    sources: vec![
                        Location {
                            node: NodeId(1),
                            range: range(11, 20),
                        },
                        Location {
                            node: NodeId(2),
                            range: range(11, 40),
                        },
                    ],
                    retained_bytes: Some(5_000),
                }),
                locations: vec![Location {
                    node: NodeId(5),
                    range: range(21, 60),
                }],
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(20)),
                            reported_by: Some(Slot(31)),
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(40)),
                            reported_by: Some(Slot(31)),
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(20)),
                            reported_by: Some(Slot(31)),
                        },
                    ],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: false,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(
                    k0,
                    inc(gen1, 1, 11),
                    vec![inc(gen1, 1, 11), inc(gen1, 2, 12), inc(gen1, 3, 13)],
                )
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: gen1 Fenced epoch on members [1, 3, 4], where member 4 rebooted
        // in gen2 (gen2:4:54) and is now down and silent.
        let k1 = EpochKey {
            generation: gen1,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1), NodeId(3)],
                committed_prefix: off(30),
                durable: vec![off(30), off(30), Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(30)),
                            reported_by: Some(Slot(51)),
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_tail(30)),
                            reported_by: Some(Slot(53)),
                        },
                        MemberEvidence::default(),
                    ],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: false,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(
                    k1,
                    inc(gen1, 4, 14),
                    vec![inc(gen1, 1, 11), inc(gen1, 3, 13), inc(gen1, 4, 14)],
                )
            })],
            high_water: Epoch::new(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 30_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x73; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 2,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(3)],
                elected: Slot(50),
                change: None,
                rebalance: None,
                settings: Settings::default(),
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1],
        };

        let n2_gen1 = inc(gen1, 2, 12);
        let n4_gen2 = inc(gen2, 4, 54);
        let n5_gen2 = inc(gen2, 5, 55);

        // 1. Single-shard declared-loss review naming only member 2 for 21..=40 refuses
        //    with MissingGone citing non-member holder 5 (gen2:5:55).
        let mk_decided_review = |r: OffsetRange, gone: Vec<Incarnation>| ParsedShardForceEnd {
            request_id: Some([0xcc; 16]),
            key: k0,
            expect: ExpectedState {
                phase: Phase::Decided,
                version: Some(0),
            },
            range: Some(r),
            reviewed: None,
            gone,
            reason: String::new(),
            dry_run: true,
        };
        assert_eq!(
            build_force_end_review(&view, &mk_decided_review(range(21, 40), vec![n2_gen1])),
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: vec![MissingGoneNode {
                    node: NodeId(5),
                    up: false,
                    down_boot: Some(n5_gen2.to_string()),
                }],
            })
        );
        // When non-member holder 5 is UP, refusal names node 5 as up without offering a boot.
        let mut up5_view = view.clone();
        Arc::make_mut(&mut up5_view.nodes)
            .get_mut(&NodeId(5))
            .expect("node 5")
            .up = true;
        assert_eq!(
            build_force_end_review(&up5_view, &mk_decided_review(range(21, 40), vec![n2_gen1])),
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: vec![MissingGoneNode {
                    node: NodeId(5),
                    up: true,
                    down_boot: None,
                }],
            })
        );
        // Naming both member 2 (gen1) and non-member 5 (gen2) succeeds.
        let rev_both = build_force_end_review(
            &view,
            &mk_decided_review(range(21, 40), vec![n2_gen1, n5_gen2]),
        )
        .expect("review with both member and non-member");
        assert_eq!(
            rev_both.gone,
            vec![n2_gen1.to_string(), n5_gen2.to_string()]
        );
        // Range touching floor (<= 10) is refused with Trimmed.
        assert_eq!(
            build_force_end_review(&view, &mk_decided_review(range(5, 15), vec![n2_gen1])),
            Err(ForceEndReviewError::Rejected(Rejected::Trimmed {
                floor: LogPoint {
                    generation: gen1,
                    epoch: Epoch::FIRST,
                    offset: off(10),
                },
            }))
        );

        // 2. Plan for destroyed non-member node 5 (booted in gen2) includes the gen1 epoch's
        //    solely held 41:60 stretch and notes that 21:40 also requires down member 2.
        let plan5 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n5_gen2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan for non-member 5");
        assert!(plan5.excluded.is_empty(), "excluded={:?}", plan5.excluded);
        assert_eq!(plan5.entries.len(), 1);
        assert_eq!(plan5.entries[0].shard, 0);
        assert_eq!(plan5.entries[0].generation, gen1.to_string());
        assert_eq!(
            plan5.entries[0].loss_range,
            Some(OffsetRangeInfo {
                first: 41,
                last: 60,
            })
        );
        assert_eq!(plan5.entries[0].gone, vec![n5_gen2.to_string()]);
        assert!(
            plan5.entries[0]
                .notes
                .iter()
                .any(|n| n.contains("21:40") && n.contains(&n2_gen1.to_string())),
            "notes={:?}",
            plan5.entries[0].notes
        );

        // 3. Plan for destroyed member 2 (gen1:2:12) does NOT lie and claim has_ordinary_path
        //    when the only other holder of 21..=60 is down non-member 5; it excludes with
        //    needs_other_holders citing non-member 5's gen2 boot.
        let plan2 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2_gen1,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan for member 2");
        assert!(plan2.entries.is_empty(), "entries={:?}", plan2.entries);
        assert_eq!(plan2.excluded.len(), 1);
        assert_eq!(plan2.excluded[0].shard, 0);
        assert_eq!(plan2.excluded[0].reason, "needs_other_holders");
        assert!(
            plan2.excluded[0].detail.contains("21:60")
                && plan2.excluded[0].detail.contains(&n5_gen2.to_string()),
            "detail={}",
            plan2.excluded[0].detail
        );

        // 4. Plan for member 4 (booted in gen2, destroyed in gen2) still includes the
        //    earlier-generation gen1 fenced epoch on shard 1.
        let plan4 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n4_gen2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan for member 4");
        assert!(plan4.excluded.is_empty(), "excluded={:?}", plan4.excluded);
        assert_eq!(plan4.entries.len(), 1);
        assert_eq!(plan4.entries[0].shard, 1);
        assert_eq!(plan4.entries[0].generation, gen1.to_string());
        assert_eq!(plan4.entries[0].gone, vec![n4_gen2.to_string()]);
        assert_eq!(
            plan4.entries[0].reviewed,
            Some(ReviewedEndInfo {
                end: 30,
                losses: vec![LossRangeInfo {
                    first: 31,
                    last: None,
                }],
            })
        );
    }

    #[test]
    fn force_end_plan_recovered_epochs_cover_sole_shared_stop_and_prior_generation() {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let gen1 = GenerationId([0x61; 16]);
        let gen2 = GenerationId([0x62; 16]);
        let off = |n: u64| Offset::new(n).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |g: GenerationId, node: u64, slot: u64| Incarnation {
            generation: g,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_node = |id: u64, boot_slot: u64, up: bool, state: NodeState| NodeView {
            url: format!("https://n{id}.example:7001"),
            weight: 100,
            state,
            changed: Slot(50),
            up,
            boot: Some(Slot(boot_slot)),
            stopped: !up,
            ..plain_node(id)
        };

        // gen2 begins at slot 50: boot slot 12 belongs to gen1; slots >= 50 belong to gen2.
        let n1_gen2 = inc(gen2, 1, 51);
        let n2_gen1 = inc(gen1, 2, 12);
        let n3_gen2 = inc(gen2, 3, 53);
        let n5_gen2 = inc(gen2, 5, 55);
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 51, true, NodeState::Active));
        nodes.insert(NodeId(2), mk_node(2, 12, false, NodeState::Blocked));
        nodes.insert(NodeId(3), mk_node(3, 53, true, NodeState::Active));
        nodes.insert(NodeId(5), mk_node(5, 55, false, NodeState::Active));

        let mk_recovered_epoch = |key: EpochKey,
                                  sequencer: Incarnation,
                                  replicas: Vec<Incarnation>,
                                  durable: Vec<Offset>,
                                  floor: u64,
                                  end: u64,
                                  version: u32,
                                  losses: Vec<LossRange>,
                                  locations: Vec<Location>,
                                  stopped: bool,
                                  stop: Option<StopEvidence>| {
            let member_ev: Vec<MemberEvidence> =
                replicas.iter().map(|_| MemberEvidence::default()).collect();
            Arc::new(EpochView {
                phase: Phase::Recovered,
                dedup_window_ms: 1_000,
                created: Slot(10),
                superseded: Some(Slot(20)),
                last_transition_ms: 99_500,
                committed_prefix: off(end),
                durable,
                floor: off(floor),
                stopped,
                recovered: Some(Slot(25)),
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version,
                    end: off(end),
                    losses,
                    sources: locations.clone(),
                    retained_bytes: Some(4096),
                }),
                locations,
                evidence: Arc::new(EpochEvidence {
                    members: member_ev,
                    stop,
                    final_commit: Some(off(end)),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(key, sequencer, replicas)
            })
        };

        // Shard 0: pre-disaster recovered epoch (stopped=true, floor=10, end=60, v2)
        // where destroyed node 2 holds 11..=60 and live node 1 covers only 26..=40 ->
        // two chained entries: 11:25 (v2) and 41:60 (v3), no confirm-stop note.
        let s0_ep = mk_recovered_epoch(
            EpochKey {
                generation: gen1,
                shard: ShardId(0),
                epoch: Epoch::FIRST,
            },
            inc(gen1, 1, 5),
            vec![inc(gen1, 1, 5), n2_gen1],
            vec![off(10), off(10)],
            10,
            60,
            2,
            Vec::new(),
            vec![
                Location {
                    node: NodeId(1),
                    range: range(26, 40),
                },
                Location {
                    node: NodeId(2),
                    range: range(11, 60),
                },
            ],
            true,
            Some(StopEvidence::Recovery {
                generation: gen2,
                was_open: false,
            }),
        );

        // Shard 1: running-generation recovered epoch with stopped=false ->
        // entry with expected_state="recovered" AND confirm-stop note naming sequencer.
        let s1_ep = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(1),
                epoch: Epoch::FIRST,
            },
            n3_gen2,
            vec![n2_gen1, n3_gen2],
            vec![off(20), Offset::ZERO],
            0,
            20,
            0,
            Vec::new(),
            vec![Location {
                node: NodeId(2),
                range: range(1, 20),
            }],
            false,
            None,
        );

        // Shard 2: pre-disaster recovered epoch where node 2 is sole holder of 1..=20
        // and shares 21..=40 with down non-member node 5 -> entry for 1:20 + note naming node 5.
        let s2_ep = mk_recovered_epoch(
            EpochKey {
                generation: gen1,
                shard: ShardId(2),
                epoch: Epoch::FIRST,
            },
            inc(gen1, 1, 5),
            vec![n2_gen1],
            vec![Offset::ZERO],
            0,
            40,
            1,
            Vec::new(),
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 40),
                },
                Location {
                    node: NodeId(5),
                    range: range(21, 40),
                },
            ],
            true,
            Some(StopEvidence::Recovery {
                generation: gen2,
                was_open: false,
            }),
        );

        // Shard 3: running-generation recovered epoch (stopped=false) where node 2 and
        // down non-member node 5 both hold 1..=20 -> excluded with needs_other_holders
        // naming node 5 and noting confirm-stop first.
        let s3_ep = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(3),
                epoch: Epoch::FIRST,
            },
            n3_gen2,
            vec![n2_gen1],
            vec![Offset::ZERO],
            0,
            20,
            0,
            Vec::new(),
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 20),
                },
                Location {
                    node: NodeId(5),
                    range: range(1, 20),
                },
            ],
            false,
            None,
        );

        // Shard 4: locations has only node 2, but live member node 1 still appears in
        // replicas/durable -> may_hold includes node 1, so plan excludes with
        // needs_other_holders warning that node 1 is up (never emits an un-applicable entry).
        let s4_ep = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(4),
                epoch: Epoch::FIRST,
            },
            n1_gen2,
            vec![n1_gen2, n2_gen1],
            vec![off(20), off(20)],
            0,
            20,
            0,
            Vec::new(),
            vec![Location {
                node: NodeId(2),
                range: range(1, 20),
            }],
            true,
            Some(StopEvidence::Recovery {
                generation: gen2,
                was_open: false,
            }),
        );

        // Shard 5: five healthy/out-of-scope recovered epochs that must emit ZERO
        // entries and ZERO exclusions.
        let s5_healthy_full = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(5),
                epoch: Epoch::new(1).expect("e1"),
            },
            n1_gen2,
            vec![n1_gen2, n2_gen1],
            vec![off(20), off(20)],
            0,
            20,
            0,
            Vec::new(),
            vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 20),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 20),
                },
            ],
            false,
            None,
        );
        let s5_healthy_split = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(5),
                epoch: Epoch::new(2).expect("e2"),
            },
            n1_gen2,
            vec![n1_gen2, n2_gen1, n3_gen2],
            vec![off(10), off(20), Offset::ZERO],
            0,
            20,
            0,
            Vec::new(),
            vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 10),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 20),
                },
                Location {
                    node: NodeId(3),
                    range: range(11, 20),
                },
            ],
            false,
            None,
        );
        let s5_healthy_after_loss = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(5),
                epoch: Epoch::new(3).expect("e3"),
            },
            n1_gen2,
            vec![n1_gen2, n2_gen1],
            vec![Offset::ZERO, Offset::ZERO],
            0,
            20,
            1,
            vec![LossRange::bounded(range(1, 5))],
            vec![
                Location {
                    node: NodeId(1),
                    range: range(6, 20),
                },
                Location {
                    node: NodeId(2),
                    range: range(6, 20),
                },
            ],
            true,
            Some(StopEvidence::Recovery {
                generation: gen2,
                was_open: false,
            }),
        );
        let s5_unrelated_unviable = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(5),
                epoch: Epoch::new(4).expect("e4"),
            },
            n1_gen2,
            vec![n1_gen2, n2_gen1],
            vec![Offset::ZERO, Offset::ZERO],
            0,
            20,
            0,
            Vec::new(),
            vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 10),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 10),
                },
                Location {
                    node: NodeId(5),
                    range: range(11, 20),
                },
            ],
            true,
            Some(StopEvidence::Recovery {
                generation: gen2,
                was_open: false,
            }),
        );
        let s5_trimmed = mk_recovered_epoch(
            EpochKey {
                generation: gen2,
                shard: ShardId(5),
                epoch: Epoch::new(5).expect("e5"),
            },
            n1_gen2,
            vec![n2_gen1],
            vec![off(20)],
            20,
            20,
            0,
            Vec::new(),
            Vec::new(),
            false,
            None,
        );

        let mk_shard = |id: u32, epochs: Vec<Arc<EpochView>>| {
            Arc::new(ShardView {
                shard: ShardId(id),
                current: None,
                high_water: epochs.last().map(|e| e.key.epoch),
                epochs,
                trim: None,
                trim_ms: 0,
                earlier_trims: Vec::new(),
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })
        };

        let view = RegistryView {
            applied: Slot(200),
            time_ms: 100_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xaa; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 6,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(3)],
                elected: Slot(50),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![
                mk_shard(0, vec![s0_ep]),
                mk_shard(1, vec![s1_ep]),
                mk_shard(2, vec![s2_ep]),
                mk_shard(3, vec![s3_ep]),
                mk_shard(4, vec![s4_ep]),
                mk_shard(
                    5,
                    vec![
                        s5_healthy_full,
                        s5_healthy_split,
                        s5_healthy_after_loss,
                        s5_unrelated_unviable,
                        s5_trimmed,
                    ],
                ),
            ],
        };

        let plan = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2_gen1,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("recovered plan");

        // Entries: shard 0 (2 chained), shard 1 (1), shard 2 (1) = 4 total.
        assert_eq!(plan.entries.len(), 4, "entries={:?}", plan.entries);

        // Shard 0 chained entries (floor=10 respected in surviving_ranges, no confirm-stop note).
        assert_eq!(plan.entries[0].shard, 0);
        assert_eq!(plan.entries[0].generation, gen1.to_string());
        assert_eq!(plan.entries[0].expected_state, "recovered");
        assert_eq!(plan.entries[0].decision_version, Some(2));
        assert_eq!(plan.entries[0].decided_end, Some(60));
        assert_eq!(
            plan.entries[0].loss_range,
            Some(OffsetRangeInfo {
                first: 11,
                last: 25,
            })
        );
        assert_eq!(
            plan.entries[0].surviving_ranges,
            vec![OffsetRangeInfo {
                first: 26,
                last: 60,
            }]
        );
        assert!(
            plan.entries[0].notes.is_empty(),
            "notes={:?}",
            plan.entries[0].notes
        );

        assert_eq!(plan.entries[1].shard, 0);
        assert_eq!(plan.entries[1].expected_state, "recovered");
        assert_eq!(plan.entries[1].decision_version, Some(3));
        assert_eq!(
            plan.entries[1].loss_range,
            Some(OffsetRangeInfo {
                first: 41,
                last: 60,
            })
        );
        assert_eq!(
            plan.entries[1].surviving_ranges,
            vec![OffsetRangeInfo {
                first: 26,
                last: 40,
            }]
        );
        assert!(plan.entries[1].notes.is_empty());

        // Shard 1 running-gen unstopped recovered epoch: confirm-stop note required.
        assert_eq!(plan.entries[2].shard, 1);
        assert_eq!(plan.entries[2].generation, gen2.to_string());
        assert_eq!(plan.entries[2].expected_state, "recovered");
        assert_eq!(plan.entries[2].decision_version, Some(0));
        assert_eq!(
            plan.entries[2].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 20 })
        );
        assert!(plan.entries[2].surviving_ranges.is_empty());
        assert!(
            plan.entries[2]
                .notes
                .iter()
                .any(|n| n.contains("confirm-stop") && n.contains(&n3_gen2.to_string())),
            "notes={:?}",
            plan.entries[2].notes
        );

        // Shard 2 sole 1:20 + shared 21:40 note naming down non-member node 5.
        assert_eq!(plan.entries[3].shard, 2);
        assert_eq!(plan.entries[3].expected_state, "recovered");
        assert_eq!(plan.entries[3].decision_version, Some(1));
        assert_eq!(
            plan.entries[3].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 20 })
        );
        assert!(
            plan.entries[3]
                .notes
                .iter()
                .any(|n| n.contains("21:40") && n.contains(&n5_gen2.to_string())),
            "notes={:?}",
            plan.entries[3].notes
        );
        assert!(
            !plan.entries[3]
                .notes
                .iter()
                .any(|n| n.contains("confirm-stop")),
            "stopped epoch must not ask for confirm-stop"
        );

        // Excluded: shard 3 (needs_other_holders + confirm-stop note) and shard 4 (live member 1).
        // Shard 5 emits zero exclusions.
        assert_eq!(plan.excluded.len(), 2, "excluded={:?}", plan.excluded);
        assert_eq!(plan.excluded[0].shard, 3);
        assert_eq!(plan.excluded[0].phase, "recovered");
        assert_eq!(plan.excluded[0].reason, "needs_other_holders");
        assert!(
            plan.excluded[0].detail.contains(&n5_gen2.to_string())
                && plan.excluded[0].detail.contains("confirm-stop"),
            "detail={}",
            plan.excluded[0].detail
        );
        assert_eq!(plan.excluded[1].shard, 4);
        assert_eq!(plan.excluded[1].phase, "recovered");
        assert_eq!(plan.excluded[1].reason, "needs_other_holders");
        assert!(
            plan.excluded[1].detail.contains("node 1 is up"),
            "detail={}",
            plan.excluded[1].detail
        );
    }

    #[test]
    fn force_end_plan_ten_thousand_recovered_epochs_performance_and_pagination() {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use std::time::Instant;

        let gen_id = GenerationId([0x71; 16]);
        let off = |n: u64| Offset::new(n).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen_id,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let n1 = inc(1, 10);
        let n2 = inc(2, 12);
        let n3 = inc(3, 14);
        let mk_node = |id: u64, slot: u64, up: bool| NodeView {
            url: format!("https://n{id}.example:7001"),
            weight: 100,
            up,
            boot: Some(Slot(slot)),
            stopped: !up,
            ..plain_node(id)
        };
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 10, true));
        nodes.insert(NodeId(2), mk_node(2, 12, false));
        nodes.insert(NodeId(3), mk_node(3, 14, true));

        let healthy_ev = Arc::new(EpochEvidence {
            members: vec![MemberEvidence::default(); 3],
            stop: Some(StopEvidence::Recovery {
                generation: gen_id,
                was_open: false,
            }),
            final_commit: Some(off(100)),
            ..EpochEvidence::default()
        });
        let sole_ev = Arc::new(EpochEvidence {
            members: vec![MemberEvidence::default()],
            stop: Some(StopEvidence::Recovery {
                generation: gen_id,
                was_open: false,
            }),
            final_commit: Some(off(50)),
            ..EpochEvidence::default()
        });

        let mut shard0_epochs = Vec::with_capacity(10_001);
        for e in 1..=10_000u32 {
            let locs = vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 100),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 100),
                },
                Location {
                    node: NodeId(3),
                    range: range(1, 100),
                },
            ];
            shard0_epochs.push(Arc::new(EpochView {
                phase: Phase::Recovered,
                dedup_window_ms: 1_000,
                created: Slot(10),
                superseded: Some(Slot(20)),
                last_transition_ms: 1_000,
                committed_prefix: off(100),
                durable: vec![off(100), off(100), off(100)],
                stopped: true,
                recovered: Some(Slot(25)),
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(100),
                    losses: Vec::new(),
                    sources: locs.clone(),
                    retained_bytes: Some(1024),
                }),
                locations: locs,
                evidence: Arc::clone(&healthy_ev),
                ..plain_epoch(
                    EpochKey {
                        generation: gen_id,
                        shard: ShardId(0),
                        epoch: Epoch::new(e).expect("epoch"),
                    },
                    n1,
                    vec![n1, n2, n3],
                )
            }));
        }
        // Add one unheld recovered epoch solely on node 2 at the end of shard 0.
        let sole_locs = vec![Location {
            node: NodeId(2),
            range: range(1, 50),
        }];
        shard0_epochs.push(Arc::new(EpochView {
            phase: Phase::Recovered,
            dedup_window_ms: 1_000,
            created: Slot(10),
            superseded: Some(Slot(20)),
            last_transition_ms: 1_000,
            committed_prefix: off(50),
            durable: vec![off(50)],
            stopped: true,
            recovered: Some(Slot(25)),
            decision: Some(Decision {
                decided_at: Slot(22),
                version: 0,
                end: off(50),
                losses: Vec::new(),
                sources: sole_locs.clone(),
                retained_bytes: Some(512),
            }),
            locations: sole_locs.clone(),
            evidence: Arc::clone(&sole_ev),
            ..plain_epoch(
                EpochKey {
                    generation: gen_id,
                    shard: ShardId(0),
                    epoch: Epoch::new(10_001).expect("epoch"),
                },
                n2,
                vec![n2],
            )
        }));

        let shard1_epoch = Arc::new(EpochView {
            phase: Phase::Recovered,
            dedup_window_ms: 1_000,
            created: Slot(10),
            superseded: Some(Slot(20)),
            last_transition_ms: 1_000,
            committed_prefix: off(50),
            durable: vec![off(50)],
            stopped: true,
            recovered: Some(Slot(25)),
            decision: Some(Decision {
                decided_at: Slot(22),
                version: 0,
                end: off(50),
                losses: Vec::new(),
                sources: sole_locs.clone(),
                retained_bytes: Some(512),
            }),
            locations: sole_locs.clone(),
            evidence: Arc::clone(&sole_ev),
            ..plain_epoch(
                EpochKey {
                    generation: gen_id,
                    shard: ShardId(1),
                    epoch: Epoch::FIRST,
                },
                n2,
                vec![n2],
            )
        });

        let mk_view = |shards: Vec<Arc<ShardView>>| RegistryView {
            applied: Slot(500),
            time_ms: 100_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xbb; 16]),
                cluster_version: 1,
                generations: vec![gen_id],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: shards.len() as u32,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes.clone()),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards,
        };

        let view = mk_view(vec![
            Arc::new(ShardView {
                shard: ShardId(0),
                current: None,
                high_water: Some(Epoch::new(10_001).expect("hw")),
                epochs: shard0_epochs,
                trim: None,
                trim_ms: 0,
                earlier_trims: Vec::new(),
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            }),
            Arc::new(ShardView {
                shard: ShardId(1),
                current: None,
                high_water: Some(Epoch::FIRST),
                epochs: vec![shard1_epoch],
                trim: None,
                trim_ms: 0,
                earlier_trims: Vec::new(),
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            }),
        ]);

        let started = Instant::now();
        let full = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan with 10,000 healthy recovered epochs");
        let elapsed = started.elapsed();
        assert_eq!(full.entries.len(), 2);
        assert!(full.excluded.is_empty());
        assert_eq!(full.next_after_shard, None);
        assert_eq!(full.entries[0].shard, 0);
        assert_eq!(full.entries[0].epoch, 10_001);
        assert_eq!(full.entries[1].shard, 1);
        let full_bytes = serde_json::to_vec(&full).expect("json").len();
        assert!(
            full_bytes < 2048,
            "10,000 healthy recovered epochs must not bloat reply ({full_bytes} bytes, {elapsed:?})"
        );

        // Tight max_payload keeps shard pagination working across shards.
        let one_shard_cap = full_bytes - 100;
        let page1 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2,
                after_shard: None,
            },
            one_shard_cap,
        )
        .expect("page 1");
        assert_eq!(page1.entries.len(), 1);
        assert_eq!(page1.entries[0].shard, 0);
        assert_eq!(page1.next_after_shard, Some(0));

        let page2 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2,
                after_shard: page1.next_after_shard,
            },
            one_shard_cap,
        )
        .expect("page 2");
        assert_eq!(page2.entries.len(), 1);
        assert_eq!(page2.entries[0].shard, 1);
        assert_eq!(page2.next_after_shard, None);

        // Worst case: 10,000 unheld recovered epochs on a single shard exceeds 1 MiB
        // max_payload cleanly with TooLarge rather than overflowing or panicking.
        let all_unheld: Vec<Arc<EpochView>> = (1..=10_000u32)
            .map(|e| {
                Arc::new(EpochView {
                    phase: Phase::Recovered,
                    dedup_window_ms: 1_000,
                    created: Slot(10),
                    superseded: Some(Slot(20)),
                    last_transition_ms: 1_000,
                    committed_prefix: off(50),
                    durable: vec![off(50)],
                    stopped: true,
                    recovered: Some(Slot(25)),
                    decision: Some(Decision {
                        decided_at: Slot(22),
                        version: 0,
                        end: off(50),
                        losses: Vec::new(),
                        sources: sole_locs.clone(),
                        retained_bytes: Some(512),
                    }),
                    locations: sole_locs.clone(),
                    evidence: Arc::clone(&sole_ev),
                    ..plain_epoch(
                        EpochKey {
                            generation: gen_id,
                            shard: ShardId(0),
                            epoch: Epoch::new(e).expect("epoch"),
                        },
                        n2,
                        vec![n2],
                    )
                })
            })
            .collect();
        let all_unheld_view = mk_view(vec![Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            high_water: Some(Epoch::new(10_000).expect("hw")),
            epochs: all_unheld,
            trim: None,
            trim_ms: 0,
            earlier_trims: Vec::new(),
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        })]);
        let err = build_force_end_plan(
            &all_unheld_view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect_err("10,000 unheld entries on one shard exceeds 1 MiB");
        match err {
            ForceEndPlanError::TooLarge { required_bytes } => {
                assert!(
                    required_bytes > (1 << 20),
                    "required_bytes={required_bytes}"
                );
            }
            other => panic!("expected TooLarge, got {other:?}"),
        }
    }

    #[test]
    fn destroyed_nodes_cut_off_was_open_admit_clients_and_info_flags() {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        // 1. ClusterAdmitClientsRequest validation.
        let gen1 = GenerationId([0x81; 16]);
        let gen2 = GenerationId([0x82; 16]);
        let ok_none = ClusterAdmitClientsRequest::default()
            .parse_and_validate()
            .expect("empty admit-clients request");
        assert_eq!(ok_none.generation, None);
        assert!(!ok_none.dry_run);
        let ok_some = ClusterAdmitClientsRequest {
            generation: Some(gen2.to_string()),
            dry_run: true,
        }
        .parse_and_validate()
        .expect("valid generation");
        assert_eq!(ok_some.generation, Some(gen2));
        assert!(ok_some.dry_run);
        let bad = ClusterAdmitClientsRequest {
            generation: Some("not-hex".into()),
            dry_run: false,
        }
        .parse_and_validate()
        .expect_err("bad hex must fail");
        assert!(bad.contains("32 lowercase hex"), "err={bad}");

        let off = |n: u64| Offset::new(n).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |g: GenerationId, node: u64, slot: u64| Incarnation {
            generation: g,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_clean_tail = |tail: u64| TailReport {
            clean: true,
            floor: Offset::ZERO,
            tail: off(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: off(tail / 2),
            retained_bytes: tail * 100,
            newest_ms: 0,
        };
        let mk_node = |id: u64, boot_slot: u64, up: bool, state: NodeState| NodeView {
            url: format!("wss://n{id}.example:7422"),
            weight: 10,
            state,
            changed: Slot(50),
            up,
            boot: Some(Slot(boot_slot)),
            stopped: !up,
            ..plain_node(id)
        };

        // Node 2 is destroyed in cluster recovery (Blocked + in cluster.destroyed);
        // Node 4 is merely Blocked (not in cluster.destroyed); Nodes 1 and 3 are live.
        let n1_g1 = inc(gen1, 1, 11);
        let n2_g1 = inc(gen1, 2, 12);
        let n3_g1 = inc(gen1, 3, 13);
        let n4_g2 = inc(gen2, 4, 54);
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 51, true, NodeState::Active));
        nodes.insert(NodeId(2), mk_node(2, 12, false, NodeState::Blocked));
        nodes.insert(NodeId(3), mk_node(3, 53, true, NodeState::Active));
        nodes.insert(NodeId(4), mk_node(4, 54, false, NodeState::Blocked));

        // Shard 0: cut-off Fenced epoch (was_open=true) where all members [1, 3] reported
        // clean from later boots (100 and 80) -> review keeps the lowest-but-one (100) with NO loss.
        let k0 = EpochKey {
            generation: gen1,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1), NodeId(3)],
                committed_prefix: off(40),
                durable: vec![off(40), off(40)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_clean_tail(100)),
                            reported_by: Some(Slot(51)),
                        },
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_clean_tail(80)),
                            reported_by: Some(Slot(53)),
                        },
                    ],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: true,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k0, n1_g1, vec![n1_g1, n3_g1])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: cut-off Fenced epoch (was_open=false) where all members [1, 3] are clean ->
        // review ends at 80 with unknown tail loss 81:end.
        let k1 = EpochKey {
            generation: gen1,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let mut s1_ep = (*s0.epochs[0]).clone();
        s1_ep.key = k1;
        Arc::make_mut(&mut s1_ep.evidence).stop = Some(StopEvidence::Recovery {
            generation: gen2,
            was_open: false,
        });
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            epochs: vec![Arc::new(s1_ep)],
            ..(*s0).clone()
        });

        // Shard 2: cut-off Fenced epoch with members [1 (clean 60), 2 (in cluster.destroyed, silent),
        // 4 (blocked, NOT in cluster.destroyed, silent)].
        // - Plan for destroyed node 2 excludes with already_destroyed.
        // - Plan for node 4 succeeds with gone=[node 4] WITHOUT needing node 2.
        let k2 = EpochKey {
            generation: gen1,
            shard: ShardId(2),
            epoch: Epoch::FIRST,
        };
        let s2 = Arc::new(ShardView {
            shard: ShardId(2),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Fenced,
                last_transition_ms: 1_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(30),
                durable: vec![off(60), Offset::ZERO, Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: None,
                            tail: Some(mk_clean_tail(60)),
                            reported_by: Some(Slot(51)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence::default(),
                    ],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: true,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k2, n1_g1, vec![n1_g1, n2_g1, inc(gen1, 4, 14)])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 3: Closing epoch with destroyed node 2 -> plan for node 2 excludes with already_destroyed.
        let k3 = EpochKey {
            generation: gen1,
            shard: ShardId(3),
            epoch: Epoch::FIRST,
        };
        let s3 = Arc::new(ShardView {
            shard: ShardId(3),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(50)),
                phase: Phase::Closing,
                last_transition_ms: 1_000,
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![MemberEvidence::default()],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: true,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k3, n2_g1, vec![n2_g1])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 4: Recovered epoch whose sole copy of 1..=25 is on destroyed node 2 ->
        // declared loss of a range STILL names destroyed node 2 (both in plan and in review).
        let k4 = EpochKey {
            generation: gen1,
            shard: ShardId(4),
            epoch: Epoch::FIRST,
        };
        let s4 = Arc::new(ShardView {
            shard: ShardId(4),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(30)),
                phase: Phase::Recovered,
                last_transition_ms: 1_000,
                committed_prefix: off(25),
                durable: vec![off(25)],
                stopped: true,
                decision: Some(Decision {
                    decided_at: Slot(32),
                    version: 0,
                    end: off(25),
                    losses: Vec::new(),
                    sources: vec![Location {
                        node: NodeId(2),
                        range: range(1, 25),
                    }],
                    retained_bytes: Some(2_500),
                }),
                recovered: Some(Slot(35)),
                locations: vec![Location {
                    node: NodeId(2),
                    range: range(1, 25),
                }],
                evidence: Arc::new(EpochEvidence {
                    members: vec![MemberEvidence::default()],
                    stop: Some(StopEvidence::Recovery {
                        generation: gen2,
                        was_open: false,
                    }),
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k4, n2_g1, vec![n2_g1])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 100_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xcc; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: [NodeId(2)].into_iter().collect(),
                admins_only: true,
                shard_count: 5,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(3)],
                elected: Slot(50),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1, s2, s3, s4],
        };

        // 2. ClusterInfoResponse::admins_only and NodeInfo::destroyed.
        let info = build_cluster_info(&view);
        assert!(info.admins_only);
        let info_json = serde_json::to_string(&info).expect("info json");
        assert!(info_json.contains("\"admins_only\":true"), "{info_json}");

        let node_list =
            build_node_list(&view, &NodeListRequest::default(), 1 << 20).expect("nodes");
        let n2_info = node_list
            .nodes
            .iter()
            .find(|n| n.node_id == 2)
            .expect("node 2");
        let n4_info = node_list
            .nodes
            .iter()
            .find(|n| n.node_id == 4)
            .expect("node 4");
        assert_eq!(n2_info.state, "blocked");
        assert!(n2_info.destroyed);
        assert_eq!(n4_info.state, "blocked");
        assert!(!n4_info.destroyed);

        // 3. Cut-off all-clean was_open=true vs was_open=false.
        let rev0 = build_force_end_review(
            &view,
            &ParsedShardForceEnd {
                request_id: None,
                key: k0,
                expect: ExpectedState {
                    phase: Phase::Fenced,
                    version: None,
                },
                range: None,
                reviewed: None,
                gone: Vec::new(),
                reason: String::new(),
                dry_run: true,
            },
        )
        .expect("was_open=true review");
        assert_eq!(rev0.end, Some(100));
        assert!(rev0.losses.is_empty(), "losses={:?}", rev0.losses);

        let rev1 = build_force_end_review(
            &view,
            &ParsedShardForceEnd {
                request_id: None,
                key: k1,
                expect: ExpectedState {
                    phase: Phase::Fenced,
                    version: None,
                },
                range: None,
                reviewed: None,
                gone: Vec::new(),
                reason: String::new(),
                dry_run: true,
            },
        )
        .expect("was_open=false review");
        assert_eq!(rev1.end, Some(80));
        assert_eq!(
            rev1.losses,
            vec![LossRangeInfo {
                first: 81,
                last: None,
            }]
        );

        // 4. Destroyed-node plan scoping:
        //    - For destroyed node 2: shard 2 (Fenced) and shard 3 (Closing) are excluded
        //      as already_destroyed; shard 4 (Recovered range) STILL enters the plan.
        let plan2 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n2_g1,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan2");
        assert_eq!(plan2.entries.len(), 1, "entries={:?}", plan2.entries);
        assert_eq!(plan2.entries[0].shard, 4);
        assert_eq!(plan2.entries[0].expected_state, "recovered");
        assert_eq!(
            plan2.entries[0].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 25 })
        );
        assert_eq!(plan2.entries[0].gone, vec![n2_g1.to_string()]);
        assert_eq!(plan2.excluded.len(), 2, "excluded={:?}", plan2.excluded);
        assert_eq!(plan2.excluded[0].shard, 2);
        assert_eq!(plan2.excluded[0].reason, "already_destroyed");
        assert_eq!(plan2.excluded[1].shard, 3);
        assert_eq!(plan2.excluded[1].reason, "already_destroyed");

        //    - For non-destroyed blocked node 4: shard 2 Fenced succeeds with ONLY node 4
        //      in gone (view.review automatically gives up destroyed node 2).
        let plan4 = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n4_g2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan4");
        assert!(plan4.excluded.is_empty(), "excluded={:?}", plan4.excluded);
        assert_eq!(plan4.entries.len(), 1);
        assert_eq!(plan4.entries[0].shard, 2);
        assert_eq!(plan4.entries[0].gone, vec![n4_g2.to_string()]);
        assert_eq!(
            plan4.entries[0].reviewed,
            Some(ReviewedEndInfo {
                end: 30,
                losses: vec![LossRangeInfo {
                    first: 31,
                    last: None,
                }],
            })
        );

        // 5. Declared loss of a range on shard 4 accepts empty --gone when only
        //    earlier cluster-destroyed node 2 holds it (matching State::force_end).
        let range_ok = build_force_end_review(
            &view,
            &ParsedShardForceEnd {
                request_id: None,
                key: k4,
                expect: ExpectedState {
                    phase: Phase::Recovered,
                    version: Some(0),
                },
                range: Some(range(1, 25)),
                reviewed: None,
                gone: Vec::new(),
                reason: String::new(),
                dry_run: true,
            },
        )
        .expect("destroyed node 2 counts as gone without being named");
        assert_eq!(range_ok.gone, Vec::<String>::new());
        assert_eq!(
            range_ok.losses,
            vec![LossRangeInfo {
                first: 1,
                last: Some(25),
            }]
        );
    }

    #[test]
    fn build_force_end_plan_recovered_ignores_earlier_cluster_destroyed_but_keeps_down_and_removed()
    {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::registry::{ClusterView, Decision, EpochEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let gen1 = GenerationId([0xd1; 16]);
        let gen2 = GenerationId([0xd2; 16]);
        let off = |n: u64| Offset::new(n).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
            generation,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_node = |id: u64, boot_slot: u64, up: bool, state: NodeState| NodeView {
            url: format!("wss://n{id}.example:7422"),
            weight: 10,
            state,
            changed: Slot(50),
            up,
            boot: Some(Slot(boot_slot)),
            stopped: !up,
            ..plain_node(id)
        };

        // Node 2 was declared destroyed in an earlier cluster recovery (in cluster.destroyed).
        // Node 4 is newly destroyed (Blocked, target of --destroyed-node).
        // Node 5 is only down (Active, up=false); node 6 was only removed (Removed).
        let n1_g1 = inc(gen1, 1, 11);
        let n2_g1 = inc(gen1, 2, 12);
        let n4_g1 = inc(gen1, 4, 14);
        let n4_g2 = inc(gen2, 4, 54);
        let n5_g2 = inc(gen2, 5, 55);
        let n6_g1 = inc(gen1, 6, 16);
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 51, true, NodeState::Active));
        nodes.insert(NodeId(2), mk_node(2, 12, false, NodeState::Blocked));
        nodes.insert(NodeId(4), mk_node(4, 54, false, NodeState::Blocked));
        nodes.insert(NodeId(5), mk_node(5, 55, false, NodeState::Active));
        nodes.insert(NodeId(6), mk_node(6, 16, false, NodeState::Removed));

        let mk_recovered_shard = |shard: u32, locations: Vec<Location>| {
            let key = EpochKey {
                generation: gen1,
                shard: ShardId(shard),
                epoch: Epoch::FIRST,
            };
            Arc::new(ShardView {
                shard: ShardId(shard),
                current: None,
                high_water: Some(Epoch::FIRST),
                epochs: vec![Arc::new(EpochView {
                    created: Slot(15),
                    superseded: Some(Slot(40)),
                    phase: Phase::Recovered,
                    last_transition_ms: 1_000,
                    decision: Some(Decision {
                        decided_at: Slot(45),
                        version: 0,
                        end: off(50),
                        losses: Vec::new(),
                        sources: Vec::new(),
                        retained_bytes: Some(5_000),
                    }),
                    recovered: Some(Slot(46)),
                    locations,
                    stopped: true,
                    evidence: Arc::new(EpochEvidence::default()),
                    ..plain_epoch(key, n1_g1, vec![n1_g1, n2_g1, n4_g1])
                })],
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })
        };

        // Shard 0: 1..=50 on {2 (earlier destroyed), 4 (target)} -> sole target range.
        let s0 = mk_recovered_shard(
            0,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
            ],
        );
        // Shard 1: 1..=50 on {2 (earlier destroyed), 4 (target), 5 (only down)} -> needs node 5 only.
        let s1 = mk_recovered_shard(
            1,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(5),
                    range: range(1, 50),
                },
            ],
        );
        // Shard 2: 1..=50 on {2 (earlier destroyed), 4 (target), 6 (removed)} -> needs node 6 only.
        let s2 = mk_recovered_shard(
            2,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(6),
                    range: range(1, 50),
                },
            ],
        );
        // Shard 3: 1..=30 on {2 (earlier destroyed), 4 (target)}, 31..=50 also on 5 (only down).
        let s3 = mk_recovered_shard(
            3,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(5),
                    range: range(31, 50),
                },
            ],
        );

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 100_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xd3; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: [NodeId(2)].into_iter().collect(),
                admins_only: false,
                shard_count: 4,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(50),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1, s2, s3],
        };

        let plan = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n4_g2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan ok");

        assert_eq!(plan.entries.len(), 2, "entries={:?}", plan.entries);
        assert_eq!(plan.entries[0].shard, 0);
        assert_eq!(plan.entries[0].expected_state, "recovered");
        assert_eq!(
            plan.entries[0].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 50 })
        );
        assert_eq!(plan.entries[0].gone, vec![n4_g2.to_string()]);
        assert!(
            plan.entries[0].notes.is_empty(),
            "{:?}",
            plan.entries[0].notes
        );

        assert_eq!(plan.entries[1].shard, 3);
        assert_eq!(
            plan.entries[1].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 30 })
        );
        assert_eq!(plan.entries[1].gone, vec![n4_g2.to_string()]);
        assert_eq!(
            plan.entries[1].notes.len(),
            1,
            "{:?}",
            plan.entries[1].notes
        );
        assert!(
            plan.entries[1].notes[0].contains(&n5_g2.to_string())
                && !plan.entries[1].notes[0].contains(&n2_g1.to_string()),
            "note={}",
            plan.entries[1].notes[0]
        );

        assert_eq!(plan.excluded.len(), 2, "excluded={:?}", plan.excluded);
        assert_eq!(plan.excluded[0].shard, 1);
        assert_eq!(plan.excluded[0].reason, "needs_other_holders");
        assert!(
            plan.excluded[0].detail.contains(&n5_g2.to_string())
                && !plan.excluded[0].detail.contains(&n2_g1.to_string()),
            "detail={}",
            plan.excluded[0].detail
        );
        assert_eq!(plan.excluded[1].shard, 2);
        assert_eq!(plan.excluded[1].reason, "needs_other_holders");
        assert!(
            plan.excluded[1].detail.contains(&n6_g1.to_string())
                && !plan.excluded[1].detail.contains(&n2_g1.to_string()),
            "detail={}",
            plan.excluded[1].detail
        );
    }

    #[test]
    fn build_force_end_plan_decided_ignores_earlier_cluster_destroyed_but_keeps_down_and_removed() {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::registry::{ClusterView, Decision, EpochEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let gen1 = GenerationId([0xd4; 16]);
        let gen2 = GenerationId([0xd5; 16]);
        let off = |n: u64| Offset::new(n).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
            generation,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_node = |id: u64, boot_slot: u64, up: bool, state: NodeState| NodeView {
            url: format!("wss://n{id}.example:7422"),
            weight: 10,
            state,
            changed: Slot(50),
            up,
            boot: Some(Slot(boot_slot)),
            stopped: !up,
            ..plain_node(id)
        };

        let n1_g1 = inc(gen1, 1, 11);
        let n2_g1 = inc(gen1, 2, 12);
        let n4_g1 = inc(gen1, 4, 14);
        let n4_g2 = inc(gen2, 4, 54);
        let n5_g2 = inc(gen2, 5, 55);
        let n6_g1 = inc(gen1, 6, 16);
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 51, true, NodeState::Active));
        nodes.insert(NodeId(2), mk_node(2, 12, false, NodeState::Blocked));
        nodes.insert(NodeId(4), mk_node(4, 54, false, NodeState::Blocked));
        nodes.insert(NodeId(5), mk_node(5, 55, false, NodeState::Active));
        nodes.insert(NodeId(6), mk_node(6, 16, false, NodeState::Removed));

        let mk_decided_shard = |shard: u32, locations: Vec<Location>| {
            let key = EpochKey {
                generation: gen1,
                shard: ShardId(shard),
                epoch: Epoch::FIRST,
            };
            Arc::new(ShardView {
                shard: ShardId(shard),
                current: None,
                high_water: Some(Epoch::FIRST),
                epochs: vec![Arc::new(EpochView {
                    created: Slot(15),
                    superseded: Some(Slot(40)),
                    phase: Phase::Decided,
                    last_transition_ms: 1_000,
                    decision: Some(Decision {
                        decided_at: Slot(45),
                        version: 0,
                        end: off(50),
                        losses: Vec::new(),
                        sources: Vec::new(),
                        retained_bytes: Some(5_000),
                    }),
                    recovered: None,
                    locations,
                    stopped: true,
                    evidence: Arc::new(EpochEvidence::default()),
                    ..plain_epoch(key, n1_g1, vec![n1_g1, n2_g1, n4_g1])
                })],
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks: Vec::new(),
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })
        };

        let s0 = mk_decided_shard(
            0,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
            ],
        );
        let s1 = mk_decided_shard(
            1,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(5),
                    range: range(1, 50),
                },
            ],
        );
        let s2 = mk_decided_shard(
            2,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(6),
                    range: range(1, 50),
                },
            ],
        );
        let s3 = mk_decided_shard(
            3,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(5),
                    range: range(31, 50),
                },
            ],
        );

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 100_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xd6; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: [NodeId(2)].into_iter().collect(),
                admins_only: false,
                shard_count: 4,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(50),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1, s2, s3],
        };

        let plan = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: n4_g2,
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan ok");

        assert_eq!(plan.entries.len(), 2, "entries={:?}", plan.entries);
        assert_eq!(plan.entries[0].shard, 0);
        assert_eq!(plan.entries[0].expected_state, "decided");
        assert_eq!(
            plan.entries[0].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 50 })
        );
        assert_eq!(plan.entries[0].gone, vec![n4_g2.to_string()]);

        assert_eq!(plan.entries[1].shard, 3);
        assert_eq!(
            plan.entries[1].loss_range,
            Some(OffsetRangeInfo { first: 1, last: 30 })
        );
        assert_eq!(plan.entries[1].gone, vec![n4_g2.to_string()]);
        assert!(
            plan.entries[1]
                .notes
                .iter()
                .any(|n| n.contains(&n5_g2.to_string()) && !n.contains(&n2_g1.to_string())),
            "notes={:?}",
            plan.entries[1].notes
        );

        assert_eq!(plan.excluded.len(), 2, "excluded={:?}", plan.excluded);
        assert_eq!(plan.excluded[0].shard, 1);
        assert_eq!(plan.excluded[0].reason, "needs_other_holders");
        assert!(
            plan.excluded[0].detail.contains(&n5_g2.to_string())
                && !plan.excluded[0].detail.contains(&n2_g1.to_string()),
            "detail={}",
            plan.excluded[0].detail
        );
        assert_eq!(plan.excluded[1].shard, 2);
        assert_eq!(plan.excluded[1].reason, "needs_other_holders");
        assert!(
            plan.excluded[1].detail.contains(&n6_g1.to_string())
                && !plan.excluded[1].detail.contains(&n2_g1.to_string()),
            "detail={}",
            plan.excluded[1].detail
        );
    }

    #[test]
    fn build_force_end_range_review_ignores_earlier_cluster_destroyed_but_keeps_down_and_removed() {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::ingress::Holding;
        use autobus_core::registry::{ClusterView, Decision, EpochEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let gen1 = GenerationId([0xd7; 16]);
        let gen2 = GenerationId([0xd8; 16]);
        let off = |n: u64| Offset::new(n).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
            generation,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_node = |id: u64, boot_slot: u64, up: bool, state: NodeState| NodeView {
            url: format!("wss://n{id}.example:7422"),
            weight: 10,
            state,
            changed: Slot(50),
            up,
            boot: Some(Slot(boot_slot)),
            stopped: !up,
            ..plain_node(id)
        };

        let n1_g1 = inc(gen1, 1, 11);
        let n2_g1 = inc(gen1, 2, 12);
        let n4_g1 = inc(gen1, 4, 14);
        let n4_g2 = inc(gen2, 4, 54);
        let n5_g2 = inc(gen2, 5, 55);
        let n6_g1 = inc(gen1, 6, 16);
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 51, true, NodeState::Active));
        nodes.insert(NodeId(2), mk_node(2, 12, false, NodeState::Blocked));
        nodes.insert(NodeId(4), mk_node(4, 54, false, NodeState::Blocked));
        nodes.insert(NodeId(5), mk_node(5, 55, false, NodeState::Active));
        nodes.insert(NodeId(6), mk_node(6, 16, false, NodeState::Removed));

        let mk_shard = |shard: u32, phase: Phase, locations: Vec<Location>| {
            let key = EpochKey {
                generation: gen1,
                shard: ShardId(shard),
                epoch: Epoch::FIRST,
            };
            (
                key,
                Arc::new(ShardView {
                    shard: ShardId(shard),
                    current: None,
                    high_water: Some(Epoch::FIRST),
                    epochs: vec![Arc::new(EpochView {
                        created: Slot(15),
                        superseded: Some(Slot(40)),
                        phase,
                        last_transition_ms: 1_000,
                        decision: Some(Decision {
                            decided_at: Slot(45),
                            version: 0,
                            end: off(50),
                            losses: Vec::new(),
                            sources: Vec::new(),
                            retained_bytes: Some(5_000),
                        }),
                        recovered: (phase == Phase::Recovered).then_some(Slot(46)),
                        locations,
                        stopped: true,
                        evidence: Arc::new(EpochEvidence::default()),
                        ..plain_epoch(key, n1_g1, vec![n1_g1, n2_g1, n4_g1])
                    })],
                    trim: None,
                    earlier_trims: Vec::new(),
                    trim_ms: 0,
                    marks: Vec::new(),
                    store_gate: None,
                    write_cap: None,
                    id_hold: None,
                }),
            )
        };

        let (k0, s0) = mk_shard(
            0,
            Phase::Recovered,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
            ],
        );
        let (k1, s1) = mk_shard(
            1,
            Phase::Decided,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
            ],
        );
        let (k2, s2) = mk_shard(
            2,
            Phase::Recovered,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(5),
                    range: range(1, 50),
                },
            ],
        );
        let (k3, s3) = mk_shard(
            3,
            Phase::Recovered,
            vec![
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(4),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(6),
                    range: range(1, 50),
                },
            ],
        );

        let view = RegistryView {
            applied: Slot(60),
            time_ms: 100_000,
            tick_seq: 10,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xd9; 16]),
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(50)],
                destroyed: [NodeId(2)].into_iter().collect(),
                admins_only: false,
                shard_count: 4,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(50),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0, s1, s2, s3],
        };

        let mk_req = |key: EpochKey, phase: Phase, gone: Vec<Incarnation>| ParsedShardForceEnd {
            request_id: None,
            key,
            expect: ExpectedState {
                phase,
                version: Some(0),
            },
            range: Some(range(1, 50)),
            reviewed: None,
            gone,
            reason: String::new(),
            dry_run: true,
        };
        let silent = |ids: &[u64]| -> Vec<Holding> {
            ids.iter()
                .map(|id| Holding {
                    node: NodeId(*id),
                    has: None,
                })
                .collect()
        };

        // Recovered & Decided: empty --gone suggests only node 4 (omits earlier destroyed node 2),
        // warnings mention only node 4, and explicit --gone [node 4] succeeds.
        for (key, phase) in [(k0, Phase::Recovered), (k1, Phase::Decided)] {
            let suggested = build_force_end_range_review(
                &view,
                &mk_req(key, phase, Vec::new()),
                &silent(&[2, 4]),
            )
            .expect("empty gone preview ok");
            assert_eq!(suggested.gone, vec![n4_g2.to_string()]);
            assert_eq!(suggested.warnings.len(), 1, "{:?}", suggested.warnings);
            assert!(
                suggested.warnings[0].contains(&n4_g2.to_string())
                    && !suggested.warnings[0].contains(&n2_g1.to_string()),
                "warning={}",
                suggested.warnings[0]
            );

            let explicit = build_force_end_range_review(
                &view,
                &mk_req(key, phase, vec![n4_g2]),
                &silent(&[2, 4]),
            )
            .expect("explicit gone without destroyed node 2 ok");
            assert_eq!(explicit.gone, vec![n4_g2.to_string()]);
        }

        // Only-down node 5 STILL must be named (and destroyed node 2 is omitted from missing).
        let down_missing = build_force_end_range_review(
            &view,
            &mk_req(k2, Phase::Recovered, vec![n4_g2]),
            &silent(&[2, 4, 5]),
        );
        assert_eq!(
            down_missing,
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: vec![MissingGoneNode {
                    node: NodeId(5),
                    up: false,
                    down_boot: Some(n5_g2.to_string()),
                }],
            })
        );

        // Removed node 6 STILL must be named (and destroyed node 2 is omitted from missing).
        let removed_missing = build_force_end_range_review(
            &view,
            &mk_req(k3, Phase::Recovered, vec![n4_g2]),
            &silent(&[2, 4, 6]),
        );
        assert_eq!(
            removed_missing,
            Err(ForceEndReviewError::MissingGone {
                range_form: true,
                missing: vec![MissingGoneNode {
                    node: NodeId(6),
                    up: false,
                    down_boot: Some(n6_g1.to_string()),
                }],
            })
        );
    }

    #[test]
    fn build_force_end_plan_distinguishes_own_single_later_and_two_later_clean_tails() {
        use autobus_core::id::{ClusterId, ReplicaId};
        use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let gen_id = GenerationId([0x66; 16]);
        let off = |n: u64| Offset::new(n).expect("offset");
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen_id,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mk_key = |shard: u32| EpochKey {
            generation: gen_id,
            shard: ShardId(shard),
            epoch: Epoch::FIRST,
        };
        let mk_fence =
            |key: EpochKey, member: Incarnation, answered_by: Incarnation| FenceReceipt {
                key,
                member,
                answered_by,
                applied: Slot(20),
            };
        let mk_tail = |clean: bool, tail: u64| TailReport {
            clean,
            floor: Offset::ZERO,
            tail: off(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: off(tail),
            retained_bytes: tail * 32,
            newest_ms: 0,
        };
        let mk_node = |id: u64, boot: u64, up: bool| NodeView {
            url: format!("ws://127.0.0.1:{}", 18000 + id),
            up,
            boot: Some(Slot(boot)),
            ..plain_node(id)
        };

        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), mk_node(1, 31, true));
        nodes.insert(NodeId(2), mk_node(2, 32, true));
        nodes.insert(NodeId(3), mk_node(3, 13, false));

        // Shard 0: two members [1, 3], node 3 gone, node 1 clean by itself (boot 11)
        // -> excluded (`has_ordinary_path`).
        let k0 = mk_key(0);
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(90),
                durable: vec![off(90), Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k0, inc(1, 11), inc(1, 11))),
                            tail: Some(mk_tail(true, 90)),
                            reported_by: Some(Slot(11)),
                        },
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k0, inc(1, 11), vec![inc(1, 11), inc(3, 13)])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 1: two members [1, 3], node 3 gone, node 1 clean by a later process (boot 31 > 11)
        // -> INCLUDED in the plan with end=90 and loss 91:end.
        let k1 = mk_key(1);
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(90),
                durable: vec![off(90), Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k1, inc(1, 11), inc(1, 31))),
                            tail: Some(mk_tail(true, 90)),
                            reported_by: Some(Slot(31)),
                        },
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k1, inc(1, 11), vec![inc(1, 11), inc(3, 13)])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 2: three members [1, 2, 3], node 3 gone, nodes 1 and 2 BOTH clean by later
        // processes (boot 31 > 11 and boot 32 > 12) -> excluded (`has_ordinary_path`).
        let k2 = mk_key(2);
        let s2 = Arc::new(ShardView {
            shard: ShardId(2),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2)],
                committed_prefix: off(90),
                durable: vec![off(90), off(90), Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k2, inc(1, 11), inc(1, 31))),
                            tail: Some(mk_tail(true, 90)),
                            reported_by: Some(Slot(31)),
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k2, inc(2, 12), inc(2, 32))),
                            tail: Some(mk_tail(true, 90)),
                            reported_by: Some(Slot(32)),
                        },
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k2, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        // Shard 3: three members [1, 2, 3], node 3 gone, node 1 clean by a later process and
        // node 2 dirty -> INCLUDED in the plan with end=90 and loss 91:end.
        let k3 = mk_key(3);
        let s3 = Arc::new(ShardView {
            shard: ShardId(3),
            current: None,
            high_water: Some(Epoch::FIRST),
            epochs: vec![Arc::new(EpochView {
                created: Slot(15),
                superseded: Some(Slot(20)),
                phase: Phase::Fenced,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2)],
                committed_prefix: off(80),
                durable: vec![off(90), off(80), Offset::ZERO],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(mk_fence(k3, inc(1, 11), inc(1, 31))),
                            tail: Some(mk_tail(true, 90)),
                            reported_by: Some(Slot(31)),
                        },
                        MemberEvidence {
                            fence: Some(mk_fence(k3, inc(2, 12), inc(2, 32))),
                            tail: Some(mk_tail(false, 80)),
                            reported_by: Some(Slot(32)),
                        },
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..plain_epoch(k3, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            })],
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });

        let view = RegistryView {
            applied: Slot(40),
            time_ms: 20_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x66; 16]),
                cluster_version: 1,
                generations: vec![gen_id],
                begins: vec![Slot(1)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 4,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: vec![s0, s1, s2, s3],
        };

        let plan = build_force_end_plan(
            &view,
            &ParsedShardForceEndPlan {
                destroyed_node: inc(3, 13),
                after_shard: None,
            },
            1 << 20,
        )
        .expect("plan ok");

        assert_eq!(plan.entries.len(), 2, "entries={:?}", plan.entries);
        assert_eq!(plan.entries[0].shard, 1);
        assert_eq!(
            plan.entries[0].reviewed,
            Some(ReviewedEndInfo {
                end: 90,
                losses: vec![LossRangeInfo {
                    first: 91,
                    last: None,
                }],
            })
        );
        assert_eq!(plan.entries[1].shard, 3);
        assert_eq!(
            plan.entries[1].reviewed,
            Some(ReviewedEndInfo {
                end: 90,
                losses: vec![LossRangeInfo {
                    first: 91,
                    last: None,
                }],
            })
        );

        assert_eq!(plan.excluded.len(), 2, "excluded={:?}", plan.excluded);
        assert_eq!(
            (plan.excluded[0].shard, plan.excluded[0].reason.as_str()),
            (0, "has_ordinary_path")
        );
        assert_eq!(
            (plan.excluded[1].shard, plan.excluded[1].reason.as_str()),
            (2, "has_ordinary_path")
        );
        assert!(
            !plan.excluded[0]
                .detail
                .contains("a surviving member has a clean tail"),
            "detail={}",
            plan.excluded[0].detail
        );
    }

    #[test]
    fn plan_upgrade_finalize_and_node_list_binary_versions() {
        use autobus_core::registry::BinaryVersion;

        type NodeSpec<'a> = (u64, NodeState, bool, Option<(&'a str, u32)>);

        let mk_view = |cluster_version: u32, specs: &[NodeSpec<'_>]| -> RegistryView {
            let mut nodes = BTreeMap::new();
            for &(id, state, up, bin) in specs {
                nodes.insert(
                    NodeId(id),
                    NodeView {
                        url: format!("ws://127.0.0.1:{}", 17_400 + id),
                        weight: 10,
                        state,
                        up,
                        boot: bin.map(|_| Slot(10 + id)),
                        binary: bin.map(|(name, max_cluster)| BinaryVersion {
                            name: name.to_owned(),
                            max_cluster,
                        }),
                        ..plain_node(id)
                    },
                );
            }
            RegistryView {
                applied: Slot(20),
                time_ms: 5_000,
                tick_seq: 1,
                cluster: Arc::new(ClusterView {
                    cluster_id: ClusterId([0x77; 16]),
                    cluster_version,
                    generations: vec![GenerationId([0x88; 16])],
                    begins: vec![Slot(1)],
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
                nodes: Arc::new(nodes),
                keys: Arc::default(),
                tokens: Arc::default(),
                shards: Vec::new(),
            }
        };

        // 1. All counting nodes can follow 2 (highest common across 2 and 3 is 2).
        let v_ready = mk_view(
            1,
            &[
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Draining, false, Some(("0.3.0", 3))),
            ],
        );
        let p_ready = plan_upgrade_finalize(&v_ready);
        assert_eq!(p_ready.current_version, 1);
        assert_eq!(p_ready.target_version, 2);
        assert!(p_ready.nodes.iter().all(|n| n.counts && !n.blocking));

        // 2. One active node cannot follow 2.
        let v_one_old = mk_view(
            1,
            &[
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Active, true, Some(("0.1.0", 1))),
            ],
        );
        let p_one_old = plan_upgrade_finalize(&v_one_old);
        assert_eq!(p_one_old.target_version, 1);
        assert!(!p_one_old.nodes[0].blocking);
        assert!(p_one_old.nodes[1].counts && p_one_old.nodes[1].blocking);

        // 3. Blocked and removed old/unbooted nodes do not count and do not block.
        let v_excluded = mk_view(
            1,
            &[
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Blocked, false, Some(("0.1.0", 1))),
                (3, NodeState::Removed, false, None),
            ],
        );
        let p_excluded = plan_upgrade_finalize(&v_excluded);
        assert_eq!(p_excluded.target_version, 2);
        assert!(p_excluded.nodes[0].counts && !p_excluded.nodes[0].blocking);
        assert!(!p_excluded.nodes[1].counts && !p_excluded.nodes[1].blocking);
        assert!(!p_excluded.nodes[2].counts && !p_excluded.nodes[2].blocking);

        // 4. Down active or draining old node still counts and blocks.
        let v_down = mk_view(
            1,
            &[
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Active, false, Some(("0.1.0", 1))),
                (3, NodeState::Draining, false, Some(("0.1.0", 1))),
            ],
        );
        let p_down = plan_upgrade_finalize(&v_down);
        assert_eq!(p_down.target_version, 1);
        assert!(!p_down.nodes[0].blocking);
        assert!(p_down.nodes[1].counts && p_down.nodes[1].blocking);
        assert!(p_down.nodes[2].counts && p_down.nodes[2].blocking);

        // 5. Never-booted counting node is always in the way.
        let v_unbooted = mk_view(
            1,
            &[
                (1, NodeState::Active, true, Some(("0.1.0", 1))),
                (2, NodeState::Active, false, None),
            ],
        );
        let p_unbooted = plan_upgrade_finalize(&v_unbooted);
        assert_eq!(p_unbooted.target_version, 1);
        assert!(!p_unbooted.nodes[0].blocking);
        assert!(p_unbooted.nodes[1].counts && p_unbooted.nodes[1].blocking);
        assert_eq!(p_unbooted.nodes[1].binary_version, None);
        assert_eq!(p_unbooted.nodes[1].max_cluster_version, None);

        // 6. Nothing to do: all booted and only support current version.
        let v_noop = mk_view(
            1,
            &[
                (1, NodeState::Active, true, Some(("0.1.0", 1))),
                (2, NodeState::Active, true, Some(("0.1.0", 1))),
            ],
        );
        let p_noop = plan_upgrade_finalize(&v_noop);
        assert_eq!(p_noop.target_version, 1);
        assert!(p_noop.nodes.iter().all(|n| !n.blocking));

        // 7. NODE.LIST surfaces binary_version and max_cluster_version (omitting when None).
        let list =
            build_node_list(&v_unbooted, &NodeListRequest::default(), 1 << 20).expect("node list");
        assert_eq!(list.nodes[0].binary_version.as_deref(), Some("0.1.0"));
        assert_eq!(list.nodes[0].max_cluster_version, Some(1));
        assert_eq!(list.nodes[1].binary_version, None);
        assert_eq!(list.nodes[1].max_cluster_version, None);
        let n1_json = serde_json::to_string(&list.nodes[0]).expect("n1 json");
        let n2_json = serde_json::to_string(&list.nodes[1]).expect("n2 json");
        assert!(n1_json.contains("\"binary_version\":\"0.1.0\""));
        assert!(n1_json.contains("\"max_cluster_version\":1"));
        assert!(!n2_json.contains("binary_version"));
        assert!(!n2_json.contains("max_cluster_version"));
    }

    #[test]
    fn node_info_and_shard_info_surface_compared_and_lacking() {
        let gen_id = GenerationId([0x91; 16]);
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen_id,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            NodeView {
                compared: true,
                ..plain_node(1)
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                compared: false,
                ..plain_node(2)
            },
        );
        nodes.insert(
            NodeId(3),
            NodeView {
                compared: true,
                ..plain_node(3)
            },
        );

        let k0_1 = EpochKey {
            generation: gen_id,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let k0_2 = EpochKey {
            generation: gen_id,
            shard: ShardId(0),
            epoch: Epoch::new(2).expect("epoch 2"),
        };
        let k1_1 = EpochKey {
            generation: gen_id,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let reps = vec![inc(1, 1), inc(2, 1), inc(3, 1)];
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: Some(k0_2),
            epochs: vec![
                Arc::new(EpochView {
                    phase: Phase::Recovered,
                    superseded: Some(Slot(5)),
                    recovered: Some(Slot(8)),
                    stopped: true,
                    committed_prefix: off(50),
                    durable: vec![off(50); 3],
                    decision: Some(Decision {
                        decided_at: Slot(6),
                        version: 0,
                        end: off(50),
                        losses: Vec::new(),
                        sources: vec![Location {
                            node: NodeId(1),
                            range: range(1, 50),
                        }],
                        retained_bytes: Some(500),
                    }),
                    locations: vec![
                        Location {
                            node: NodeId(1),
                            range: range(1, 50),
                        },
                        Location {
                            node: NodeId(2),
                            range: range(1, 50),
                        },
                        Location {
                            node: NodeId(3),
                            range: range(1, 50),
                        },
                    ],
                    lacking: vec![
                        // Cleared entry (empty ranges): must not count or show up.
                        Lacking {
                            node: NodeId(1),
                            ranges: Vec::new(),
                            at: Slot(12),
                        },
                        // Two disjoint stretches in one epoch: counts as 1 epoch for node 2.
                        Lacking {
                            node: NodeId(2),
                            ranges: vec![range(10, 20), range(35, 40)],
                            at: Slot(13),
                        },
                        Lacking {
                            node: NodeId(3),
                            ranges: vec![range(5, 8)],
                            at: Slot(14),
                        },
                    ],
                    ..plain_epoch(k0_1, inc(1, 1), reps.clone())
                }),
                Arc::new(EpochView {
                    ..plain_epoch(k0_2, inc(1, 1), reps.clone())
                }),
            ],
            high_water: Epoch::new(2),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(8)),
            write_cap: None,
            id_hold: None,
        });
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: Some(k1_1),
            epochs: vec![Arc::new(EpochView {
                lacking: vec![Lacking {
                    node: NodeId(2),
                    ranges: vec![range(1, 5)],
                    at: Slot(15),
                }],
                ..plain_epoch(k1_1, inc(1, 1), reps)
            })],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(1)),
            write_cap: None,
            id_hold: None,
        });
        let view = RegistryView {
            applied: Slot(20),
            time_ms: 5_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x92; 16]),
                cluster_version: 1,
                generations: vec![gen_id],
                begins: vec![Slot(1)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 2,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: vec![s0, s1],
        };

        let list = build_node_list(&view, &NodeListRequest::default(), 1 << 20).expect("node list");
        assert_eq!(list.nodes.len(), 3);
        assert!(list.nodes[0].compared);
        assert_eq!(list.nodes[0].lacking_epochs, 0);
        assert!(!list.nodes[1].compared);
        assert_eq!(list.nodes[1].lacking_epochs, 2);
        assert!(list.nodes[2].compared);
        assert_eq!(list.nodes[2].lacking_epochs, 1);

        let n1_json = serde_json::to_string(&list.nodes[0]).expect("n1 json");
        let n2_json = serde_json::to_string(&list.nodes[1]).expect("n2 json");
        assert!(n1_json.contains("\"compared\":true"), "{n1_json}");
        assert!(n1_json.contains("\"lacking_epochs\":0"), "{n1_json}");
        assert!(n2_json.contains("\"compared\":false"), "{n2_json}");
        assert!(n2_json.contains("\"lacking_epochs\":2"), "{n2_json}");

        let info0 = build_shard_info(&view, ShardId(0), true).expect("shard 0");
        assert_eq!(
            info0.epochs[0].lacking,
            vec![
                LackingInfo {
                    node_id: 2,
                    ranges: vec![
                        OffsetRangeInfo {
                            first: 10,
                            last: 20,
                        },
                        OffsetRangeInfo {
                            first: 35,
                            last: 40,
                        },
                    ],
                    at_slot: 13,
                },
                LackingInfo {
                    node_id: 3,
                    ranges: vec![OffsetRangeInfo { first: 5, last: 8 }],
                    at_slot: 14,
                },
            ]
        );
        assert!(info0.epochs[1].lacking.is_empty());
        let ep2_json = serde_json::to_string(&info0.epochs[1]).expect("ep2 json");
        assert!(!ep2_json.contains("\"lacking\""), "{ep2_json}");
    }

    #[test]
    fn enrich_node_unsafe_concerns_appends_uncompared_peers_note() {
        use crate::envelope::ErrorEnvelope;

        let gen_id = GenerationId([0x93; 16]);
        let inc = |node: u64| Incarnation {
            generation: gen_id,
            node: NodeId(node),
            boot_slot: Slot(1),
        };
        let mk_shard = |shard: u32, members: &[u64]| {
            let key = EpochKey {
                generation: gen_id,
                shard: ShardId(shard),
                epoch: Epoch::FIRST,
            };
            let replicas: Vec<Incarnation> = members.iter().map(|&n| inc(n)).collect();
            Arc::new(ShardView {
                shard: ShardId(shard),
                current: Some(key),
                epochs: vec![Arc::new(plain_epoch(key, inc(members[0]), replicas))],
                high_water: Some(Epoch::FIRST),
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks: Vec::new(),
                store_gate: Some(Slot(1)),
                write_cap: None,
                id_hold: None,
            })
        };
        let mk_view =
            |nodes: BTreeMap<NodeId, NodeView>, shards: Vec<Arc<ShardView>>| RegistryView {
                applied: Slot(20),
                time_ms: 5_000,
                tick_seq: 1,
                cluster: Arc::new(ClusterView {
                    cluster_id: ClusterId([0x94; 16]),
                    cluster_version: 1,
                    generations: vec![gen_id],
                    begins: vec![Slot(1)],
                    destroyed: BTreeSet::new(),
                    admins_only: false,
                    shard_count: shards.len() as u32,
                    max_payload: 1 << 20,
                    max_dedup_window_ms: 120_000,
                    settings: Settings::default(),
                    configured: Slot(1),
                    voters: vec![ReplicaId(1)],
                    elected: Slot(1),
                    change: None,
                    rebalance: None,
                }),
                nodes: Arc::new(nodes),
                keys: Arc::default(),
                tokens: Arc::default(),
                shards,
            };

        // 1. Named when up, member, has not compared, and shares an epoch with target.
        //    Registry text stays intact, note is appended, and has_copies stays untouched.
        let mut nodes = BTreeMap::new();
        nodes.insert(NodeId(1), plain_node(1));
        nodes.insert(
            NodeId(2),
            NodeView {
                up: true,
                compared: false,
                ..plain_node(2)
            },
        );
        nodes.insert(
            NodeId(3),
            NodeView {
                up: true,
                compared: false,
                ..plain_node(3)
            },
        );
        let view = mk_view(nodes.clone(), vec![mk_shard(0, &[1, 2, 3])]);
        let mut env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![
                Concern::TakesLastCopy { shards: 1 },
                Concern::HasCopies {
                    shards: 1,
                    left: 0,
                    for_ms: Some(60_000),
                },
            ],
        });
        let orig_has_copies = env.error.concerns.as_ref().expect("concerns")[1]
            .description
            .clone();
        enrich_node_unsafe_concerns(&view, NodeId(1), &mut env);
        let concerns = env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns[0].uncompared_nodes, vec![2, 3]);
        assert!(concerns[0].description.contains("only copy"));
        assert!(concerns[0].description.contains(
            "nodes 2, 3 have not compared what they hold since they started, which takes a few seconds; what they have counts after that, so try again then"
        ));
        assert!(concerns[1].uncompared_nodes.is_empty());
        assert_eq!(concerns[1].description, orig_has_copies);

        // Also works for hides_last_copy with a single uncompared peer.
        let mut single_nodes = BTreeMap::new();
        single_nodes.insert(NodeId(1), plain_node(1));
        single_nodes.insert(
            NodeId(2),
            NodeView {
                up: true,
                compared: false,
                ..plain_node(2)
            },
        );
        let single_view = mk_view(single_nodes, vec![mk_shard(0, &[1, 2])]);
        let mut block_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::HidesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&single_view, NodeId(1), &mut block_env);
        let bc = block_env.error.concerns.as_ref().expect("concerns");
        assert_eq!(bc[0].uncompared_nodes, vec![2]);
        assert!(bc[0].description.contains("only copy"));
        assert!(bc[0].description.contains(
            "node 2 has not compared what it holds since it started, which takes a few seconds; what it has counts after that, so try again then"
        ));

        // 2. Not named if down.
        let mut down_nodes = nodes.clone();
        down_nodes.get_mut(&NodeId(2)).expect("n2").up = false;
        down_nodes.get_mut(&NodeId(3)).expect("n3").up = false;
        let down_view = mk_view(down_nodes, vec![mk_shard(0, &[1, 2, 3])]);
        let mut down_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&down_view, NodeId(1), &mut down_env);
        let dc = down_env.error.concerns.as_ref().expect("concerns");
        assert!(dc[0].uncompared_nodes.is_empty());
        assert!(!dc[0].description.contains("not compared"));

        // 3. Not named if it has compared.
        let mut compared_nodes = nodes.clone();
        compared_nodes.get_mut(&NodeId(2)).expect("n2").compared = true;
        compared_nodes.get_mut(&NodeId(3)).expect("n3").compared = true;
        let compared_view = mk_view(compared_nodes, vec![mk_shard(0, &[1, 2, 3])]);
        let mut compared_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&compared_view, NodeId(1), &mut compared_env);
        let cc = compared_env.error.concerns.as_ref().expect("concerns");
        assert!(cc[0].uncompared_nodes.is_empty());
        assert!(!cc[0].description.contains("not compared"));

        // 4. Not named if it shares no epoch with target.
        let disjoint_view = mk_view(nodes, vec![mk_shard(0, &[1]), mk_shard(1, &[2, 3])]);
        let mut disjoint_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&disjoint_view, NodeId(1), &mut disjoint_env);
        let jc = disjoint_env.error.concerns.as_ref().expect("concerns");
        assert!(jc[0].uncompared_nodes.is_empty());
        assert!(jc[0].lacking_nodes.is_empty());
        assert!(!jc[0].description.contains("not compared"));

        // 5. Lacking up member on record in a recovered epoch where up,
        //    compared, active/draining target surely holds what the peer lacks
        //    is named in lacking_nodes; down, non-member, and unrelated nodes
        //    are omitted.
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let mut l_nodes = BTreeMap::new();
        l_nodes.insert(NodeId(1), plain_node(1));
        l_nodes.insert(NodeId(2), plain_node(2)); // up, member, compared, lacks 5..=8 in shard 0
        l_nodes.insert(
            NodeId(3),
            NodeView {
                up: false,
                ..plain_node(3)
            },
        ); // down -> omitted
        l_nodes.insert(
            NodeId(4),
            NodeView {
                state: NodeState::Blocked,
                ..plain_node(4)
            },
        ); // non-member -> omitted
        l_nodes.insert(NodeId(5), plain_node(5)); // up, member, lacks only in shard 1 without node 1
        let k0 = EpochKey {
            generation: gen_id,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let k1 = EpochKey {
            generation: gen_id,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };
        let locs0 = vec![
            Location {
                node: NodeId(1),
                range: range(1, 20),
            },
            Location {
                node: NodeId(2),
                range: range(1, 20),
            },
            Location {
                node: NodeId(3),
                range: range(1, 20),
            },
            Location {
                node: NodeId(4),
                range: range(1, 20),
            },
        ];
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                phase: Phase::Recovered,
                superseded: Some(Slot(8)),
                recovered: Some(Slot(10)),
                committed_prefix: off(20),
                durable: vec![off(20); 4],
                decision: Some(Decision {
                    decided_at: Slot(9),
                    version: 0,
                    end: off(20),
                    losses: Vec::new(),
                    sources: locs0.clone(),
                    retained_bytes: Some(200),
                }),
                locations: locs0,
                lacking: vec![
                    Lacking {
                        node: NodeId(2),
                        ranges: vec![range(5, 8)],
                        at: Slot(12),
                    },
                    Lacking {
                        node: NodeId(3),
                        ranges: vec![range(5, 8)],
                        at: Slot(12),
                    },
                    Lacking {
                        node: NodeId(4),
                        ranges: vec![range(5, 8)],
                        at: Slot(12),
                    },
                ],
                ..plain_epoch(k0, inc(1), vec![inc(1), inc(2), inc(3), inc(4)])
            })],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });
        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: None,
            epochs: vec![Arc::new(EpochView {
                phase: Phase::Recovered,
                superseded: Some(Slot(8)),
                recovered: Some(Slot(10)),
                committed_prefix: off(10),
                durable: vec![off(10)],
                decision: Some(Decision {
                    decided_at: Slot(9),
                    version: 0,
                    end: off(10),
                    losses: Vec::new(),
                    sources: vec![Location {
                        node: NodeId(5),
                        range: range(1, 10),
                    }],
                    retained_bytes: Some(100),
                }),
                locations: vec![Location {
                    node: NodeId(5),
                    range: range(1, 10),
                }],
                lacking: vec![Lacking {
                    node: NodeId(5),
                    ranges: vec![range(1, 3)],
                    at: Slot(12),
                }],
                ..plain_epoch(k1, inc(5), vec![inc(5)])
            })],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });
        let lack_view = mk_view(l_nodes.clone(), vec![s0.clone(), s1.clone()]);
        let mut lack_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&lack_view, NodeId(1), &mut lack_env);
        let lc = lack_env.error.concerns.as_ref().expect("concerns");
        assert!(lc[0].uncompared_nodes.is_empty());
        assert_eq!(lc[0].lacking_nodes, vec![2]);
        assert!(
            lc[0]
                .description
                .contains("node 2 lacks some of it and is getting it again from others")
        );

        // 6. Target cannot supply the missing range when blocked, down, or uncompared ->
        //    lacking_nodes stays empty so force-end is not hidden.
        for mutate in [
            Box::new(|n: &mut NodeView| n.state = NodeState::Blocked) as Box<dyn Fn(&mut NodeView)>,
            Box::new(|n: &mut NodeView| n.up = false),
            Box::new(|n: &mut NodeView| n.compared = false),
        ] {
            let mut m_nodes = l_nodes.clone();
            mutate(m_nodes.get_mut(&NodeId(1)).expect("n1"));
            let m_view = mk_view(m_nodes, vec![s0.clone(), s1.clone()]);
            let mut m_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
                concerns: vec![Concern::TakesLastCopy { shards: 1 }],
            });
            enrich_node_unsafe_concerns(&m_view, NodeId(1), &mut m_env);
            let mc = m_env.error.concerns.as_ref().expect("concerns");
            assert!(mc[0].lacking_nodes.is_empty());
            assert!(!mc[0].description.contains("getting it again"));
        }

        // 7. Target lacks the same range (nobody has it anymore) -> lacking_nodes stays empty.
        let mut s0_both_lack = (*s0).clone();
        Arc::make_mut(&mut s0_both_lack.epochs[0])
            .lacking
            .push(Lacking {
                node: NodeId(1),
                ranges: vec![range(5, 8)],
                at: Slot(13),
            });
        let both_lack_view = mk_view(l_nodes.clone(), vec![Arc::new(s0_both_lack), s1.clone()]);
        let mut both_lack_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&both_lack_view, NodeId(1), &mut both_lack_env);
        let blc = both_lack_env.error.concerns.as_ref().expect("concerns");
        assert!(blc[0].lacking_nodes.is_empty());
        assert!(!blc[0].description.contains("getting it again"));

        // 8. Peer lacks a range target does not hold on record -> lacking_nodes stays empty.
        let mut s0_disjoint_hole = (*s0).clone();
        {
            let ep = Arc::make_mut(&mut s0_disjoint_hole.epochs[0]);
            ep.durable = vec![off(10), off(20), off(20), off(20)];
            ep.locations = vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 10),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 20),
                },
            ];
            ep.lacking = vec![Lacking {
                node: NodeId(2),
                ranges: vec![range(15, 18)],
                at: Slot(12),
            }];
        }
        let disjoint_hole_view = mk_view(
            l_nodes.clone(),
            vec![Arc::new(s0_disjoint_hole), s1.clone()],
        );
        let mut dh_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&disjoint_hole_view, NodeId(1), &mut dh_env);
        let dhc = dh_env.error.concerns.as_ref().expect("concerns");
        assert!(dhc[0].lacking_nodes.is_empty());
        assert!(!dhc[0].description.contains("getting it again"));

        // 9. Open epoch: peer does not repair until the epoch ends, so lacking_nodes
        //    stays empty and description adds the drain-ends-epoch note.
        let mut s0_open = (*s0).clone();
        {
            s0_open.current = Some(k0);
            let ep = Arc::make_mut(&mut s0_open.epochs[0]);
            ep.phase = Phase::Open;
            ep.superseded = None;
            ep.recovered = None;
            ep.decision = None;
            ep.locations.clear();
        }
        let open_view = mk_view(l_nodes.clone(), vec![Arc::new(s0_open), s1.clone()]);
        let mut open_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::HidesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&open_view, NodeId(1), &mut open_env);
        let oc = open_env.error.concerns.as_ref().expect("concerns");
        assert!(oc[0].lacking_nodes.is_empty());
        assert!(!oc[0].description.contains("getting it again"));
        assert!(
            oc[0]
                .description
                .contains("draining node 1 ends the epoch so node 2 can get those records back"),
            "desc={}",
            oc[0].description
        );

        // When both uncompared and lacking peers exist, both lists are populated
        // and the uncompared note takes precedence.
        l_nodes.get_mut(&NodeId(2)).expect("n2").compared = false;
        let both_view = mk_view(l_nodes, vec![s0, s1]);
        let mut both_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: vec![Concern::HidesLastCopy { shards: 1 }],
        });
        enrich_node_unsafe_concerns(&both_view, NodeId(1), &mut both_env);
        let both_c = both_env.error.concerns.as_ref().expect("concerns");
        assert_eq!(both_c[0].uncompared_nodes, vec![2]);
        assert_eq!(both_c[0].lacking_nodes, vec![2]);
        assert!(both_c[0].description.contains("has not compared"));
    }

    #[test]
    fn range_force_end_who_has_rules_one_through_three() {
        let gen_id = GenerationId([0x96; 16]);
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |node: u64, slot: u64| Incarnation {
            generation: gen_id,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };

        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            NodeView {
                up: true,
                boot: Some(Slot(11)),
                ..plain_node(1)
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                up: true,
                boot: Some(Slot(12)),
                ..plain_node(2)
            },
        );
        nodes.insert(
            NodeId(3),
            NodeView {
                up: false,
                boot: Some(Slot(13)),
                ..plain_node(3)
            },
        );

        let key = EpochKey {
            generation: gen_id,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let locs = vec![
            Location {
                node: NodeId(1),
                range: range(1, 50),
            },
            Location {
                node: NodeId(2),
                range: range(1, 50),
            },
            Location {
                node: NodeId(3),
                range: range(1, 50),
            },
        ];
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![Arc::new(EpochView {
                phase: Phase::Recovered,
                superseded: Some(Slot(20)),
                recovered: Some(Slot(25)),
                stopped: true,
                committed_prefix: off(50),
                durable: vec![off(50), off(50), off(50)],
                decision: Some(Decision {
                    decided_at: Slot(22),
                    version: 0,
                    end: off(50),
                    losses: Vec::new(),
                    sources: locs.clone(),
                    retained_bytes: Some(500),
                }),
                locations: locs,
                ..plain_epoch(key, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            })],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        });
        let view = RegistryView {
            applied: Slot(30),
            time_ms: 10_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x97; 16]),
                cluster_version: 1,
                generations: vec![gen_id],
                begins: vec![Slot(1)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: vec![s0],
        };

        let mk_req = |gone: Vec<Incarnation>| ParsedShardForceEnd {
            request_id: None,
            key,
            expect: ExpectedState {
                phase: Phase::Recovered,
                version: Some(0),
            },
            range: Some(range(20, 30)),
            reviewed: None,
            gone,
            reason: String::new(),
            dry_run: true,
        };

        // 1. Preview without gone succeeds when up nodes answered empty and down node is silent,
        //    naming all three incarnations and emitting a plain down-holder warning.
        let holdings_ok = vec![
            Holding {
                node: NodeId(1),
                has: Some(Vec::new()),
            },
            Holding {
                node: NodeId(2),
                has: Some(vec![range(1, 10)]), // outside 20..=30 -> clipped to none
            },
            Holding {
                node: NodeId(3),
                has: None,
            },
        ];
        let review =
            build_force_end_range_review(&view, &mk_req(Vec::new()), &holdings_ok).expect("ok");
        assert_eq!(
            review.gone,
            vec![
                inc(1, 11).to_string(),
                inc(2, 12).to_string(),
                inc(3, 13).to_string(),
            ]
        );
        assert_eq!(review.holders.len(), 3);
        assert_eq!(
            (
                review.holders[0].node_id,
                review.holders[0].up,
                review.holders[0].status.as_str()
            ),
            (1, true, "none")
        );
        assert_eq!(
            (
                review.holders[1].node_id,
                review.holders[1].up,
                review.holders[1].status.as_str()
            ),
            (2, true, "none")
        );
        assert_eq!(
            (
                review.holders[2].node_id,
                review.holders[2].up,
                review.holders[2].status.as_str()
            ),
            (3, false, "no_answer")
        );
        assert_eq!(review.warnings.len(), 1);
        assert!(review.warnings[0].contains("nobody knows what it has"));
        assert!(review.warnings[0].contains("given up with the rest if it comes back"));

        // Missing-gone formatting after check uses clean wording when an up node answered none.
        let missing_desc = format_missing_gone_after_check(
            range(20, 30),
            &describe_missing_gone(&view, &[NodeId(1), NodeId(3)]),
            &view,
            &review.holders,
        );
        assert!(
            missing_desc.starts_with("holders on record missing from --gone [1,3]:"),
            "{missing_desc}"
        );
        assert!(missing_desc.contains(&format!("--gone {}", inc(1, 11))));
        assert!(missing_desc.contains(&format!("--gone {}", inc(3, 13))));

        // 2. Partial holdings refuse and compute unheld sub-ranges (clipped to requested range).
        let holdings_partial = vec![
            Holding {
                node: NodeId(1),
                has: Some(vec![range(15, 22), range(26, 27)]),
            },
            Holding {
                node: NodeId(2),
                has: Some(Vec::new()),
            },
            Holding {
                node: NodeId(3),
                has: None,
            },
        ];
        let err = build_force_end_range_review(&view, &mk_req(Vec::new()), &holdings_partial)
            .expect_err("still held");
        let ForceEndReviewError::StillHeld {
            range: r,
            holders,
            unheld_ranges,
        } = err
        else {
            panic!("expected StillHeld, got {err:?}");
        };
        assert_eq!(r, range(20, 30));
        assert_eq!(holders[0].status, "parts");
        assert_eq!(
            holders[0].has_ranges,
            vec![
                OffsetRangeInfo {
                    first: 20,
                    last: 22,
                },
                OffsetRangeInfo {
                    first: 26,
                    last: 27,
                },
            ]
        );
        assert_eq!(
            unheld_ranges,
            vec![
                OffsetRangeInfo {
                    first: 23,
                    last: 25,
                },
                OffsetRangeInfo {
                    first: 28,
                    last: 30,
                },
            ]
        );
        let env = format_still_held_envelope(r, holders, unheld_ranges);
        assert_eq!(env.error.code, 409);
        assert_eq!(env.error.reason, "still_held");
        assert!(
            env.error
                .description
                .contains("node 1 still has 20:22, 26:27")
        );
        assert!(env.error.description.contains("23:25, 28:30"));
        assert!(env.error.description.contains("requests of their own"));
        assert!(env.error.description.contains("node 3 is down"));

        // 3. Partial holding + up silent node must NOT suggest unheld sub-ranges.
        let holdings_partial_and_up_silent = vec![
            Holding {
                node: NodeId(1),
                has: Some(vec![range(20, 24)]),
            },
            Holding {
                node: NodeId(2),
                has: None,
            },
            Holding {
                node: NodeId(3),
                has: None,
            },
        ];
        let err2 = build_force_end_range_review(
            &view,
            &mk_req(Vec::new()),
            &holdings_partial_and_up_silent,
        )
        .expect_err("still held + up silent");
        let ForceEndReviewError::StillHeld {
            range: r2,
            holders: h2,
            unheld_ranges: u2,
        } = err2
        else {
            panic!("expected StillHeld, got {err2:?}");
        };
        assert!(
            u2.is_empty(),
            "must not suggest unheld while up node 2 is silent"
        );
        let env2 = format_still_held_envelope(r2, h2, u2);
        assert_eq!(env2.error.unheld_ranges, None);
        assert!(
            env2.error
                .description
                .contains("node 2 is up and did not say")
        );

        // 4. Up holder omitted from holdings fails closed as HolderNoAnswer.
        let holdings_omitted_n2 = vec![
            Holding {
                node: NodeId(1),
                has: Some(Vec::new()),
            },
            Holding {
                node: NodeId(3),
                has: None,
            },
        ];
        let err3 = build_force_end_range_review(&view, &mk_req(Vec::new()), &holdings_omitted_n2)
            .expect_err("omitted up node 2 must fail closed");
        let ForceEndReviewError::HolderNoAnswer {
            range: r3,
            holders: h3,
        } = err3
        else {
            panic!("expected HolderNoAnswer, got {err3:?}");
        };
        let env3 = format_holder_no_answer_envelope(r3, h3);
        assert_eq!(env3.error.code, 503);
        assert!(!env3.error.retryable);
        assert_eq!(env3.error.reason, "holder_no_answer");
        assert!(
            env3.error
                .description
                .contains("node 2 is up and did not say")
        );
        assert!(env3.error.description.contains("ask again later"));
    }

    #[test]
    fn force_end_plan_excluded_ignores_unknown_fields_while_reviewed_end_refuses_them() {
        let excluded_json = r#"{
            "generation": "11111111111111111111111111111111",
            "shard": 0,
            "epoch": 1,
            "phase": "future_phase",
            "reason": "future_reason",
            "detail": "left out by newer server",
            "future_field": { "nested": 42 }
        }"#;
        let excluded: ForceEndPlanExcluded =
            serde_json::from_str(excluded_json).expect("excluded must ignore unknown fields");
        assert_eq!(excluded.phase, "future_phase");
        assert_eq!(excluded.reason, "future_reason");

        let plan_json = format!(
            r#"{{
                "dry_run": true,
                "cluster_id": "22222222222222222222222222222222",
                "applied_slot": 10,
                "destroyed_node": "11111111111111111111111111111111:3:1",
                "entries": [],
                "excluded": [{excluded_json}]
            }}"#
        );
        let plan: ShardForceEndPlanResponse =
            serde_json::from_str(&plan_json).expect("plan response must ignore unknown fields");
        assert_eq!(plan.excluded, vec![excluded]);

        let reviewed_err = serde_json::from_str::<ReviewedEndInfo>(
            r#"{"end": 5, "losses": [], "extra_field": true}"#,
        )
        .expect_err("ReviewedEndInfo must reject unknown fields");
        assert!(
            reviewed_err.to_string().contains("unknown field"),
            "err={reviewed_err}"
        );
    }

    #[test]
    fn admin_json_answers_match_pinned_v1_schema() {
        use autobus_core::id::{NodeKey, TokenId};
        use autobus_core::position::{LogPoint, Position};
        use autobus_core::queue::QueueName;
        use autobus_core::registry::{
            Abandoned, BinaryVersion, Decision, EpochEvidence, FenceReceipt, ForcedLoss, IdHold,
            Lacking, Location, Mark, MemberEvidence, Rebalance, Rebind, RepairReceipt,
            StopEvidence, Suspicion, TailReport, TokenView, VoterChange, WriteCap,
        };
        use serde_json::Value;

        fn check_json_superset(actual: &Value, expected: &Value, path: &str) -> Result<(), String> {
            match (actual, expected) {
                (Value::Object(act), Value::Object(exp)) => {
                    for (key, exp_val) in exp {
                        let child_path = format!("{path}.{key}");
                        let Some(act_val) = act.get(key) else {
                            return Err(format!(
                                "missing or renamed JSON field {child_path}: keep v1 field names or bump version"
                            ));
                        };
                        check_json_superset(act_val, exp_val, &child_path)?;
                    }
                    Ok(())
                }
                (Value::Array(act), Value::Array(exp)) => {
                    if act.len() != exp.len() {
                        return Err(format!(
                            "JSON array length changed at {path}: got {}, pinned {}",
                            act.len(),
                            exp.len()
                        ));
                    }
                    for (idx, (a, e)) in act.iter().zip(exp.iter()).enumerate() {
                        check_json_superset(a, e, &format!("{path}[{idx}]"))?;
                    }
                    Ok(())
                }
                (a, e) if a == e => Ok(()),
                (a, e) => Err(format!("JSON value changed at {path}: got {a}, pinned {e}")),
            }
        }

        // Self-check: a new optional field is allowed, while a renamed or missing
        // field fails immediately.
        let sample_pinned: Value = serde_json::from_str(r#"{"a":1,"nested":{"b":"ok"}}"#).unwrap();
        let with_extra: Value =
            serde_json::from_str(r#"{"a":1,"extra":true,"nested":{"b":"ok","c":2}}"#).unwrap();
        let with_renamed: Value =
            serde_json::from_str(r#"{"a":1,"nested":{"b_renamed":"ok"}}"#).unwrap();
        check_json_superset(&with_extra, &sample_pinned, "self")
            .expect("new optional fields must be allowed");
        assert!(
            check_json_superset(&with_renamed, &sample_pinned, "self")
                .expect_err("renamed field must fail")
                .contains("self.nested.b")
        );

        let cluster = ClusterId([0xaa; 16]);
        let gen1 = GenerationId([0x11; 16]);
        let gen2 = GenerationId([0x22; 16]);
        let admin_key = ClientKey([0x77; 32]);
        let off = |v: u64| Offset::new(v).expect("offset");
        let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
        let inc = |g: GenerationId, node: u64, slot: u64| Incarnation {
            generation: g,
            node: NodeId(node),
            boot_slot: Slot(slot),
        };

        let mut nodes = BTreeMap::new();
        let mut suspected_by = BTreeMap::new();
        suspected_by.insert(
            NodeId(2),
            Suspicion {
                reporter: inc(gen2, 2, 16),
                seq: 7,
                failed: Paths::HEARTBEAT.union(Paths::FRESH_DIAL),
            },
        );
        nodes.insert(
            NodeId(1),
            NodeView {
                replica: ReplicaId(11),
                rebind: Some(Rebind {
                    operation: [0x44; 16],
                    previous: ReplicaId(1),
                }),
                key: NodeKey([0x01; 32]),
                url: "wss://n1.example.com:7422".into(),
                zone: Some("zone-a".into()),
                roles: Roles::ALL,
                weight: 2,
                state: NodeState::Draining,
                changed: Slot(40),
                full: true,
                up: true,
                boot: Some(Slot(15)),
                stopped: true,
                compared: true,
                binary: Some(BinaryVersion {
                    name: "0.1.0".into(),
                    max_cluster: 2,
                }),
                suspected_by,
                banned: vec![inc(gen1, 1, 5)],
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                replica: ReplicaId(2),
                key: NodeKey([0x02; 32]),
                url: "wss://n2.example.com:7422".into(),
                zone: Some("zone-b".into()),
                roles: Roles::ALL,
                weight: 1,
                state: NodeState::Active,
                changed: Slot(12),
                up: false,
                boot: Some(Slot(16)),
                stopped: false,
                compared: false,
                binary: Some(BinaryVersion {
                    name: "0.1.0".into(),
                    max_cluster: 1,
                }),
                ..plain_node(2)
            },
        );
        nodes.insert(
            NodeId(3),
            NodeView {
                replica: ReplicaId(3),
                key: NodeKey([0x03; 32]),
                url: "wss://n3.example.com:7422".into(),
                zone: Some("zone-c".into()),
                roles: Roles::STORAGE,
                weight: 1,
                state: NodeState::Blocked,
                changed: Slot(18),
                up: false,
                boot: Some(Slot(9)),
                stopped: false,
                compared: false,
                binary: Some(BinaryVersion {
                    name: "0.1.0".into(),
                    max_cluster: 1,
                }),
                ..plain_node(3)
            },
        );

        let k_s0_e1 = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let k_s0_e2 = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::new(2).expect("e2"),
        };
        let k_s0_e3 = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::new(3).expect("e3"),
        };
        let k_s0_e4 = EpochKey {
            generation: gen2,
            shard: ShardId(0),
            epoch: Epoch::new(4).expect("e4"),
        };
        let k_s1_e1 = EpochKey {
            generation: gen2,
            shard: ShardId(1),
            epoch: Epoch::FIRST,
        };

        let ep1_locs = vec![
            Location {
                node: NodeId(1),
                range: range(1, 50),
            },
            Location {
                node: NodeId(2),
                range: range(1, 50),
            },
        ];
        let ep1 = Arc::new(EpochView {
            created: Slot(10),
            superseded: Some(Slot(20)),
            phase: Phase::Recovered,
            last_transition_ms: 100_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(50),
            durable: vec![off(50), off(40)],
            decision: Some(Decision {
                decided_at: Slot(25),
                version: 1,
                end: off(50),
                losses: vec![LossRange::bounded(range(20, 22))],
                sources: ep1_locs.clone(),
                retained_bytes: Some(4096),
            }),
            stopped: true,
            recovered: Some(Slot(30)),
            locations: ep1_locs,
            lacking: vec![Lacking {
                node: NodeId(1),
                ranges: vec![range(30, 32)],
                at: Slot(35),
            }],
            floor: off(5),
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: k_s0_e1,
                            member: inc(gen2, 1, 15),
                            answered_by: inc(gen2, 1, 15),
                            applied: Slot(21),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: off(5),
                            tail: off(40),
                            beyond: vec![range(45, 50)],
                            unavailable: vec![range(41, 44)],
                            committed: off(50),
                            retained_bytes: 3000,
                            newest_ms: 99_000,
                        }),
                        reported_by: Some(Slot(15)),
                    },
                    MemberEvidence::default(),
                ],
                reported_bytes: Some(4500),
                stop: Some(StopEvidence::Operator {
                    key: admin_key,
                    reason: "fenced off".into(),
                }),
                final_commit: Some(off(50)),
                receipts: vec![RepairReceipt {
                    key: k_s0_e1,
                    decided_at: Slot(25),
                    holder: inc(gen2, 1, 15),
                    ranges: vec![range(41, 50)],
                }],
                forced: vec![ForcedLoss {
                    slot: Slot(28),
                    by: admin_key,
                    range: Some(range(20, 22)),
                    gone: vec![inc(gen2, 2, 16)],
                    reason: "disk bad".into(),
                }],
                abandoned: None,
            }),
            ..plain_epoch(
                k_s0_e1,
                inc(gen2, 1, 15),
                vec![inc(gen2, 1, 15), inc(gen2, 2, 16)],
            )
        });

        let ep2 = Arc::new(EpochView {
            created: Slot(31),
            superseded: Some(Slot(35)),
            phase: Phase::Decided,
            last_transition_ms: 190_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(10),
            durable: vec![off(4), off(4)],
            decision: Some(Decision {
                decided_at: Slot(36),
                version: 0,
                end: off(10),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(1),
                    range: range(1, 10),
                }],
                retained_bytes: None,
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(4),
                            beyond: vec![range(7, 10)],
                            unavailable: vec![range(5, 6)],
                            committed: off(4),
                            retained_bytes: 500,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(15)),
                    },
                    MemberEvidence::default(),
                ],
                reported_bytes: None,
                stop: Some(StopEvidence::Stopped {
                    key: k_s0_e2,
                    sequencer: inc(gen2, 1, 15),
                    committed: off(10),
                }),
                final_commit: Some(off(10)),
                receipts: Vec::new(),
                forced: Vec::new(),
                abandoned: None,
            }),
            ..plain_epoch(
                k_s0_e2,
                inc(gen2, 1, 15),
                vec![inc(gen2, 1, 15), inc(gen2, 2, 16)],
            )
        });

        let ep3 = Arc::new(EpochView {
            created: Slot(37),
            superseded: Some(Slot(38)),
            phase: Phase::Recovered,
            last_transition_ms: 160_000,
            committed_prefix: Offset::ZERO,
            durable: vec![Offset::ZERO, Offset::ZERO],
            decision: Some(Decision {
                decided_at: Slot(39),
                version: 0,
                end: Offset::ZERO,
                losses: vec![LossRange::unknown_tail(off(1)).expect("tail")],
                sources: Vec::new(),
                retained_bytes: Some(0),
            }),
            stopped: true,
            recovered: Some(Slot(39)),
            evidence: Arc::new(EpochEvidence {
                members: vec![MemberEvidence::default(); 2],
                reported_bytes: None,
                stop: Some(StopEvidence::ProcessExited {
                    attested_by: inc(gen2, 1, 15),
                }),
                final_commit: None,
                receipts: Vec::new(),
                forced: Vec::new(),
                abandoned: Some(Abandoned {
                    slot: Slot(39),
                    by: admin_key,
                    banned: vec![inc(gen2, 2, 16)],
                    reason: "lost box".into(),
                }),
            }),
            ..plain_epoch(
                k_s0_e3,
                inc(gen2, 1, 15),
                vec![inc(gen2, 1, 15), inc(gen2, 2, 16)],
            )
        });

        let ep4 = Arc::new(EpochView {
            created: Slot(40),
            phase: Phase::Open,
            last_transition_ms: 180_000,
            committed_prefix: off(3),
            durable: vec![off(3), off(3)],
            ..plain_epoch(
                k_s0_e4,
                inc(gen2, 1, 15),
                vec![inc(gen2, 1, 15), inc(gen2, 2, 16)],
            )
        });

        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: Some(k_s0_e4),
            epochs: vec![ep1, ep2, ep3, ep4],
            high_water: Some(Epoch::new(4).expect("e4")),
            trim: Some(Cursor::At {
                generation: gen2,
                epoch: Epoch::FIRST,
                offset: off(5),
            }),
            earlier_trims: vec![Cursor::EpochEnd {
                generation: gen1,
                epoch: Epoch::FIRST,
            }],
            trim_ms: 90_000,
            marks: vec![Mark {
                through: LogPoint {
                    generation: gen2,
                    epoch: Epoch::new(4).expect("e4"),
                    offset: off(3),
                },
                newest_ms: 169_000,
                since_ms: Some(170_000),
            }],
            store_gate: Some(Slot(40)),
            write_cap: Some(WriteCap {
                since_ms: 150_000,
                used_bytes: Some(1024),
            }),
            id_hold: Some(IdHold {
                since: Slot(39),
                base_ms: Some(165_000),
                window_ms: 120_000,
            }),
        });

        let s1 = Arc::new(ShardView {
            shard: ShardId(1),
            current: Some(k_s1_e1),
            epochs: vec![Arc::new(plain_epoch(
                k_s1_e1,
                inc(gen2, 1, 15),
                vec![inc(gen2, 1, 15)],
            ))],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(10)),
            write_cap: None,
            id_hold: None,
        });

        let mut tokens = BTreeMap::new();
        tokens.insert(
            TokenId([0x99; 16]),
            TokenView {
                secret_sha256: [0x88; 32],
                roles: Roles::STORAGE,
                expires_ms: 999_000,
                uses_left: 1,
                by: admin_key,
            },
        );

        let settings = Settings {
            replication: 1,
            retention_ms: 60_000,
            dedup_window_ms: 96_000,
            liveness_interval_ms: 1_500,
            tick_interval_ms: 2_000,
            node_timeout_ms: 9_000,
            store_timeout_ms: 4_000,
            reseat_cooldown_ms: 20_000,
            follow_interval_ms: 350,
            max_tick_delta_ms: 45_000,
            placement_holddown_ms: 25_000,
            trickle_rebalance_rate: 3,
            recovery_takeover_timeout_ms: 20_000,
            fresh_dial_interval_ms: 45_000,
            lag_reply_budget_ms: 12_000,
            seal_clean_wait_ms: 750,
            max_planned_moves: 5,
            max_stalled_moves: 3,
            unrecovered_write_cap_bytes: 33_554_432,
            unrecovered_write_cap_age_ms: 300_000,
        };
        let view = RegistryView {
            applied: Slot(50),
            time_ms: 200_000,
            tick_seq: 9,
            cluster: Arc::new(ClusterView {
                cluster_id: cluster,
                cluster_version: 1,
                generations: vec![gen1, gen2],
                begins: vec![Slot(0), Slot(10)],
                destroyed: [NodeId(3)].into_iter().collect(),
                admins_only: true,
                shard_count: 2,
                max_payload: 1_048_576,
                max_dedup_window_ms: 120_000,
                settings,
                configured: Slot(8),
                voters: vec![ReplicaId(11), ReplicaId(2)],
                elected: Slot(12),
                change: Some(VoterChange {
                    requested: Slot(45),
                    voters: vec![ReplicaId(11)],
                    effective: Some(Slot(48)),
                    cancelled: false,
                }),
                rebalance: Some(Rebalance {
                    by: admin_key,
                    expected: Slot(0),
                    started: Slot(46),
                    next: Some(ShardId(1)),
                }),
            }),
            nodes: Arc::new(nodes),
            keys: Arc::default(),
            tokens: Arc::new(tokens),
            shards: vec![s0, s1],
        };

        // 1. INFO ($AB.API.INFO)
        let info_val = serde_json::to_value(build_cluster_info(&view)).expect("info json");
        let pinned_info: Value = serde_json::from_str(
            r#"{
                "cluster_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "cluster_version": 1,
                "active_generation": "22222222222222222222222222222222",
                "generations": [
                    "11111111111111111111111111111111",
                    "22222222222222222222222222222222"
                ],
                "applied_slot": 50,
                "registry_time_ms": 200000,
                "tick_seq": 9,
                "shard_count": 2,
                "max_payload": 1048576,
                "max_dedup_window_ms": 120000,
                "configured_slot": 8,
                "elected_slot": 12,
                "voter_replicas": [11, 2],
                "voter_nodes": [1, 2],
                "voter_change": {
                    "requested_slot": 45,
                    "voter_replicas": [11],
                    "effective_slot": 48,
                    "cancelled": false
                },
                "settings": {
                    "replication": 1,
                    "retention_ms": 60000,
                    "dedup_window_ms": 96000,
                    "liveness_interval_ms": 1500,
                    "tick_interval_ms": 2000,
                    "node_timeout_ms": 9000,
                    "store_timeout_ms": 4000,
                    "reseat_cooldown_ms": 20000,
                    "follow_interval_ms": 350,
                    "max_tick_delta_ms": 45000,
                    "placement_holddown_ms": 25000,
                    "trickle_rebalance_rate": 3,
                    "recovery_takeover_timeout_ms": 20000,
                    "fresh_dial_interval_ms": 45000,
                    "lag_reply_budget_ms": 12000,
                    "seal_clean_wait_ms": 750,
                    "max_planned_moves": 5,
                    "max_stalled_moves": 3,
                    "unrecovered_write_cap_bytes": 33554432,
                    "unrecovered_write_cap_age_ms": 300000
                },
                "moves": {
                    "waiting": 1,
                    "running": 1,
                    "stalled": 0,
                    "unresolved": 1,
                    "blocked": 0,
                    "may_start": 4,
                    "has_place": false
                },
                "rebalance": {
                    "running": true,
                    "started_slot": 46,
                    "next_shard": 1,
                    "checked_shards": 1,
                    "total_shards": 2
                },
                "node_count": 3,
                "active_tokens": 1,
                "admins_only": true
            }"#,
        )
        .expect("pinned info json");
        check_json_superset(&info_val, &pinned_info, "INFO").expect("INFO schema mismatch");

        // 2. NODE.LIST ($AB.API.NODE.LIST): page 1 pins node 1 (destroyed: false)
        //    and next_cursor; page after node 2 pins destroyed node 3 (destroyed: true).
        let nl_val = serde_json::to_value(
            build_node_list(
                &view,
                &NodeListRequest {
                    after: None,
                    limit: Some(1),
                },
                1 << 20,
            )
            .expect("node list"),
        )
        .expect("node list json");
        let pinned_nl: Value = serde_json::from_str(
            r#"{
                "applied_slot": 50,
                "nodes": [
                    {
                        "node_id": 1,
                        "replica_id": 11,
                        "previous_replica": 1,
                        "key": "0101010101010101010101010101010101010101010101010101010101010101",
                        "url": "wss://n1.example.com:7422",
                        "zone": "zone-a",
                        "roles": ["storage", "sequencer"],
                        "weight": 2,
                        "state": "draining",
                        "changed_slot": 40,
                        "full": true,
                        "draining": true,
                        "shards_to_give_up": 2,
                        "up": true,
                        "boot_slot": 15,
                        "binary_version": "0.1.0",
                        "max_cluster_version": 2,
                        "stopped": true,
                        "compared": true,
                        "lacking_epochs": 1,
                        "voter": true,
                        "suspected_by": [
                            {
                                "reporter_node_id": 2,
                                "reporter": "22222222222222222222222222222222:2:16",
                                "seq": 7,
                                "failed_paths": ["heartbeat", "fresh_dial"]
                            }
                        ],
                        "banned": ["11111111111111111111111111111111:1:5"],
                        "destroyed": false
                    }
                ],
                "next_cursor": "1"
            }"#,
        )
        .expect("pinned node list json");
        check_json_superset(&nl_val, &pinned_nl, "NODE.LIST").expect("NODE.LIST schema mismatch");

        let nl_destroyed_val = serde_json::to_value(
            build_node_list(
                &view,
                &NodeListRequest {
                    after: Some("2".into()),
                    limit: None,
                },
                1 << 20,
            )
            .expect("node list destroyed"),
        )
        .expect("node list destroyed json");
        let pinned_nl_destroyed: Value = serde_json::from_str(
            r#"{
                "applied_slot": 50,
                "nodes": [
                    {
                        "node_id": 3,
                        "replica_id": 3,
                        "state": "blocked",
                        "up": false,
                        "destroyed": true
                    }
                ]
            }"#,
        )
        .expect("pinned destroyed node");
        check_json_superset(
            &nl_destroyed_val,
            &pinned_nl_destroyed,
            "NODE.LIST.destroyed",
        )
        .expect("NODE.LIST destroyed schema mismatch");

        // 3. SHARD.LIST ($AB.API.SHARD.LIST)
        let sl_val = serde_json::to_value(
            build_shard_list(
                &view,
                &ShardListRequest {
                    after: None,
                    limit: Some(1),
                    stalled: false,
                },
                1 << 20,
            )
            .expect("shard list"),
        )
        .expect("shard list json");
        let pinned_sl: Value = serde_json::from_str(
            r#"{
                "applied_slot": 50,
                "registry_time_ms": 200000,
                "shards": [
                    {
                        "shard": 0,
                        "current_generation": "22222222222222222222222222222222",
                        "current_epoch": 4,
                        "phase": "open",
                        "sequencer": "22222222222222222222222222222222:1:15",
                        "replicas": [
                            "22222222222222222222222222222222:1:15",
                            "22222222222222222222222222222222:2:16"
                        ],
                        "retained_epochs": 4,
                        "unresolved_count": 1,
                        "highest_epoch": 4,
                        "trim": "22222222222222222222222222222222:1:5",
                        "store_gate": 40,
                        "write_cap": {
                            "since_ms": 150000,
                            "used_bytes": 1024
                        },
                        "id_hold": {
                            "since_slot": 39,
                            "base_ms": 165000,
                            "window_ms": 120000
                        },
                        "id_ready": false,
                        "stalled": true,
                        "has_to_move": true,
                        "move_waiting_for": "node",
                        "oldest_unresolved_age_ms": 10000,
                        "blocked_on": ["write_cap", "id_hold", "epoch-2:repair:5:10"],
                        "loss_ranges_count": 2,
                        "forced_loss_count": 1,
                        "abandoned_epochs": 1,
                        "receipt_count": 1,
                        "retained_bytes": 4096,
                        "retained_bytes_lower_bound": true,
                        "reported_bytes": 4500,
                        "oldest_unresolved_stop_kind": "stopped",
                        "oldest_unresolved_final_commit": 10,
                        "oldest_unresolved_tails_reported": 1
                    }
                ],
                "next_cursor": "0"
            }"#,
        )
        .expect("pinned shard list json");
        check_json_superset(&sl_val, &pinned_sl, "SHARD.LIST").expect("SHARD.LIST schema mismatch");

        // 4. SHARD.INFO ($AB.API.SHARD.INFO)
        let admin_nkey = encode_user_public_key(admin_key);
        let si_val =
            serde_json::to_value(build_shard_info(&view, ShardId(0), true).expect("shard info"))
                .expect("shard info json");
        let pinned_si_text = format!(
            r#"{{
                "applied_slot": 50,
                "registry_time_ms": 200000,
                "shard": 0,
                "current_generation": "22222222222222222222222222222222",
                "current_epoch": 4,
                "highest_epoch": 4,
                "trim": "22222222222222222222222222222222:1:5",
                "earlier_trims": ["11111111111111111111111111111111:1:end"],
                "trim_ms": 90000,
                "trim_hold": {{
                    "reason": "unrecovered_epoch",
                    "retention_ms": 60000,
                    "trim_after_ms": 121875,
                    "oldest_mark": {{
                        "through": "22222222222222222222222222222222:4:3",
                        "since_ms": 170000,
                        "age_ms": 30000,
                        "eligible_at_ms": 291875
                    }},
                    "blocking_epoch": {{
                        "generation": "22222222222222222222222222222222",
                        "epoch": 2,
                        "phase": "decided"
                    }}
                }},
                "store_gate": 40,
                "write_cap": {{
                    "since_ms": 150000,
                    "used_bytes": 1024
                }},
                "id_hold": {{
                    "since_slot": 39,
                    "base_ms": 165000,
                    "window_ms": 120000
                }},
                "id_ready": false,
                "stalled": true,
                "has_to_move": true,
                "move_waiting_for": "node",
                "epochs": [
                    {{
                        "generation": "22222222222222222222222222222222",
                        "shard": 0,
                        "epoch": 1,
                        "phase": "recovered",
                        "sequencer": "22222222222222222222222222222222:1:15",
                        "replicas": [
                            "22222222222222222222222222222222:1:15",
                            "22222222222222222222222222222222:2:16"
                        ],
                        "dedup_window_ms": 120000,
                        "created_slot": 10,
                        "floor": 5,
                        "superseded_slot": 20,
                        "last_transition_ms": 100000,
                        "fenced": [1, 2],
                        "committed_prefix": 50,
                        "durable": [
                            {{
                                "node_id": 1,
                                "incarnation": "22222222222222222222222222222222:1:15",
                                "offset": 50
                            }},
                            {{
                                "node_id": 2,
                                "incarnation": "22222222222222222222222222222222:2:16",
                                "offset": 40
                            }}
                        ],
                        "durable_prefix": 40,
                        "repair_from": 40,
                        "repair_ranges": [],
                        "stopped": true,
                        "recovered_slot": 30,
                        "decision": {{
                            "decided_at_slot": 25,
                            "version": 1,
                            "end": 50,
                            "losses": [{{"first": 20, "last": 22}}],
                            "sources": [
                                {{"node_id": 1, "first": 1, "last": 50}},
                                {{"node_id": 2, "first": 1, "last": 50}}
                            ],
                            "retained_bytes": 4096
                        }},
                        "locations": [
                            {{"node_id": 1, "first": 1, "last": 50}},
                            {{"node_id": 2, "first": 1, "last": 50}}
                        ],
                        "lacking": [
                            {{
                                "node_id": 1,
                                "ranges": [{{"first": 30, "last": 32}}],
                                "at_slot": 35
                            }}
                        ],
                        "blocked_on": [],
                        "member_evidence": [
                            {{
                                "node_id": 1,
                                "incarnation": "22222222222222222222222222222222:1:15",
                                "fence": {{
                                    "member": "22222222222222222222222222222222:1:15",
                                    "fenced_by": "22222222222222222222222222222222:1:15",
                                    "applied_slot": 21
                                }},
                                "tail": {{
                                    "clean": false,
                                    "floor": 5,
                                    "tail": 40,
                                    "beyond": [{{"first": 45, "last": 50}}],
                                    "unavailable": [{{"first": 41, "last": 44}}],
                                    "committed": 50,
                                    "retained_bytes": 3000
                                }},
                                "reported_by": 15
                            }}
                        ],
                        "reported_bytes": 4500,
                        "stop_evidence": {{
                            "kind": "operator",
                            "operator_key": "{admin_nkey}",
                            "reason": "fenced off"
                        }},
                        "final_commit": 50,
                        "receipts": [
                            {{
                                "decided_at_slot": 25,
                                "holder": "22222222222222222222222222222222:1:15",
                                "ranges": [{{"first": 41, "last": 50}}]
                            }}
                        ],
                        "forced_losses": [
                            {{
                                "slot": 28,
                                "range": {{"first": 20, "last": 22}},
                                "gone": ["22222222222222222222222222222222:2:16"],
                                "operator_key": "{admin_nkey}",
                                "reason": "disk bad"
                            }}
                        ]
                    }},
                    {{
                        "generation": "22222222222222222222222222222222",
                        "shard": 0,
                        "epoch": 2,
                        "phase": "decided",
                        "repair_ranges": [{{"first": 5, "last": 10}}],
                        "unheld_repair_ranges": [{{"first": 5, "last": 6}}],
                        "unheld_search_remaining_ms": 10000,
                        "unheld_down_nodes": [2],
                        "stop_evidence": {{
                            "kind": "stopped",
                            "sequencer": "22222222222222222222222222222222:1:15",
                            "committed": 10
                        }}
                    }},
                    {{
                        "generation": "22222222222222222222222222222222",
                        "shard": 0,
                        "epoch": 3,
                        "phase": "recovered",
                        "stop_evidence": {{
                            "kind": "process_exited",
                            "attested_by": "22222222222222222222222222222222:1:15"
                        }},
                        "abandoned": {{
                            "slot": 39,
                            "banned": ["22222222222222222222222222222222:2:16"],
                            "operator_key": "{admin_nkey}",
                            "reason": "lost box"
                        }}
                    }},
                    {{
                        "generation": "22222222222222222222222222222222",
                        "shard": 0,
                        "epoch": 4,
                        "phase": "open"
                    }}
                ]
            }}"#
        );
        let pinned_si: Value = serde_json::from_str(&pinned_si_text).expect("pinned shard info");
        check_json_superset(&si_val, &pinned_si, "SHARD.INFO").expect("SHARD.INFO schema mismatch");

        // 5. QUEUE.INFO ($AB.API.QUEUE.INFO.<queue>)
        let qi_val = serde_json::to_value(QueueInfoResponse::from_queue_info(
            &QueueName::new("orders").expect("q"),
            QueueInfo {
                first: Some(Position::new(gen2, Epoch::FIRST, off(10)).expect("p1")),
                last: Some(Position::new(gen2, Epoch::FIRST, off(50)).expect("p2")),
                records: 41,
                uncounted: 2,
            },
            Some(format!("{gen2}:1:9")),
        ))
        .expect("queue info json");
        let pinned_qi: Value = serde_json::from_str(
            r#"{
                "queue": "orders",
                "first": "22222222222222222222222222222222:1:10",
                "last": "22222222222222222222222222222222:1:50",
                "records": 41,
                "uncounted": 2,
                "after": "22222222222222222222222222222222:1:9"
            }"#,
        )
        .expect("pinned queue info");
        check_json_superset(&qi_val, &pinned_qi, "QUEUE.INFO").expect("QUEUE.INFO schema mismatch");
    }

    #[test]
    fn explain_invalid_promote_and_demote_cover_max_voters_and_fallbacks() {
        let mut voters = Vec::with_capacity(MAX_VOTERS);
        let mut nodes = BTreeMap::new();
        for i in 1..=u64::try_from(MAX_VOTERS).expect("fits") {
            let replica = ReplicaId(u32::try_from(i).expect("fits"));
            voters.push(replica);
            nodes.insert(
                NodeId(i),
                NodeView {
                    replica,
                    ..plain_node(i)
                },
            );
        }
        let extra_num = u64::try_from(MAX_VOTERS + 1).expect("fits");
        let extra_id = NodeId(extra_num);
        nodes.insert(
            extra_id,
            NodeView {
                replica: ReplicaId(u32::try_from(MAX_VOTERS + 1).expect("fits")),
                ..plain_node(extra_num)
            },
        );
        let full_view = RegistryView {
            applied: Slot(1),
            time_ms: 1_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0xaa; 16]),
                cluster_version: 1,
                generations: vec![GenerationId([0xbb; 16])],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 8,
                max_payload: 1024 * 1024,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(0),
                voters,
                elected: Slot(0),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            shards: Vec::new(),
            tokens: Arc::new(BTreeMap::new()),
            keys: Arc::new(BTreeMap::new()),
        };

        assert_eq!(
            explain_invalid_promote(&full_view, &[extra_id]).as_deref(),
            Some("this cluster already has 1024 voters (the maximum is 1024)")
        );

        // When the view does not explain the refusal (valid target or unknown
        // node), both helpers return None so the bare fallback text stays.
        let mut three_voter_view = full_view;
        Arc::make_mut(&mut three_voter_view.cluster)
            .voters
            .truncate(3);
        assert_eq!(
            explain_invalid_promote(&three_voter_view, &[NodeId(4)]),
            None
        );
        assert_eq!(
            explain_invalid_promote(&three_voter_view, &[NodeId(99_999)]),
            None
        );
        assert_eq!(explain_invalid_demote(&three_voter_view, NodeId(2)), None);
        assert_eq!(
            explain_invalid_demote(&three_voter_view, NodeId(99_999)),
            None
        );
    }
}
