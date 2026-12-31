//! Admin CLI subcommands (`info`, `config`, `cluster`, `node`, `shard`, `queue`, `token`, `key`).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::Instant;

use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClusterId, Epoch, GenerationId, Incarnation, JoinToken, NodeId, Offset, ShardId, TokenId,
};
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use autobus_core::range::{LossRange, OffsetRange, intersect, retained};
use autobus_core::registry::{Rejected, ReviewedEnd, Settings, SettingsChange};
use autobus_nats::{
    Client, ClientError, ClusterAdmitClientsRequest, ClusterAdmitClientsResponse,
    ClusterCancelVotersRequest, ClusterCancelVotersResponse, ClusterInfoResponse,
    ClusterSettingsInfo, ClusterUpgradeFinalizeRequest, ClusterUpgradeFinalizeResponse,
    ConcernInfo, ConfigSetRequest, ConfigSetResponse, DEFAULT_FORCE_END_RANGE_TIMEOUT,
    DEFAULT_QUEUE_LIST_TIMEOUT, ErrorEnvelope, ForceEndPlanEntry, ForceEndPlanExcluded,
    HolderCheckInfo, KeyAddRequest, KeyAddResponse, KeyInfo, KeyListRequest, KeyListResponse,
    KeyRevokeRequest, KeyRevokeResponse, LossRangeInfo, MAX_OPERATOR_REASON_BYTES,
    MAX_QUEUE_LIST_LIMIT, NKeySeed, NodeBlockRequest, NodeBlockResponse, NodeDemoteRequest,
    NodeDemoteResponse, NodeDrainRequest, NodeDrainResponse, NodeInfo, NodeListRequest,
    NodeListResponse, NodePromoteRequest, NodePromoteResponse, NodeRemoveRequest,
    NodeRemoveResponse, NodeRolesRequest, NodeRolesResponse, NodeUnblockRequest,
    NodeUnblockResponse, NodeUndrainRequest, NodeUndrainResponse, NodeUpdateRequest,
    NodeUpdateResponse, OffsetRangeInfo, QueueEntryInfo, QueueInfoRequest, QueueInfoResponse,
    QueueListRequest, QueueListResponse, ReviewedEndInfo, ShardAbandonEpochRequest,
    ShardAbandonEpochResponse, ShardConfirmStopRequest, ShardConfirmStopResponse,
    ShardForceEndPlanRequest, ShardForceEndRequest, ShardForceEndResponse, ShardInfoResponse,
    ShardListRequest, ShardListResponse, ShardRebalanceRequest, ShardRebalanceResponse,
    ShardSummary, SuspicionInfo, TokenCreateRequest, TokenInfo, TokenListRequest,
    TokenListResponse, TokenRevokeRequest, TokenRevokeResponse, decode_user_public_key,
    encode_lower_hex, explain_invalid_settings, format_unheld_down_nodes_warning,
    parse_canonical_u32, parse_canonical_u64, parse_lower_hex, parse_roles, roles_to_strings,
};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};

use crate::duration::{parse_byte_size, parse_duration};
use crate::{
    EXIT_AUTH, EXIT_ERR, EXIT_INVALID_ARG, EXIT_OK, EXIT_RETRYABLE, GlobalOpts,
    build_client_config, resolve_timeout,
};

/// Arguments for `autobus info`.
#[derive(Args, Debug)]
pub struct InfoArgs {}

/// Arguments for `autobus config`.
#[derive(Args, Debug)]
pub struct ConfigArgs {
    #[command(subcommand)]
    command: ConfigCommand,
}

#[derive(Subcommand, Debug)]
enum ConfigCommand {
    /// Show all mutable cluster settings and the slot that configured them.
    Get(ConfigGetArgs),
    /// Change one or more mutable cluster settings.
    Set(Box<ConfigSetArgs>),
}

/// Arguments for `autobus config get`.
#[derive(Args, Debug)]
pub struct ConfigGetArgs {}

/// Arguments for `autobus config set`.
#[derive(Args, Debug, Default)]
pub struct ConfigSetArgs {
    /// Replicas per new epoch (`1` or `3`).
    #[arg(long, value_name = "R")]
    pub replication: Option<u8>,

    /// Age after which released records can be trimmed (e.g. `72h`).
    #[arg(long, value_name = "DUR")]
    pub retention: Option<String>,

    /// Deduplication window of new epochs (e.g. `2m`).
    #[arg(long, value_name = "DUR")]
    pub dedup_window: Option<String>,

    /// Interval of node heartbeats, reverse probes and ingress barriers (e.g. `1s`).
    #[arg(long, value_name = "DUR")]
    pub liveness_interval: Option<String>,

    /// Local time a proposer waits after a base tick applies (e.g. `1s`).
    #[arg(long, value_name = "DUR")]
    pub tick_interval: Option<String>,

    /// Silence after which a node is suspected (e.g. `5s`).
    #[arg(long, value_name = "DUR")]
    pub node_timeout: Option<String>,

    /// Silence from a replica after which its sequencer asks for a reseat (e.g. `3s`).
    #[arg(long, value_name = "DUR")]
    pub store_timeout: Option<String>,

    /// Window in which repeated reseats of a shard move its sequencer (e.g. `30s`).
    #[arg(long, value_name = "DUR")]
    pub reseat_cooldown: Option<String>,

    /// Polling interval of nodes that follow decided slots (takes effect on next start).
    #[arg(long, value_name = "DUR")]
    pub follow_interval: Option<String>,

    /// Largest registry time advance one tick can carry (e.g. `60s`).
    #[arg(long, value_name = "DUR")]
    pub max_tick_delta: Option<String>,

    /// Delay before placing unassigned shards on a cold start (e.g. `30s`).
    #[arg(long, value_name = "DUR")]
    pub placement_holddown: Option<String>,

    /// Background rebalance pace in shards per minute (`0` disables it).
    #[arg(long, value_name = "N")]
    pub trickle_rebalance_rate: Option<u32>,

    /// Registry time without a transition before the next recovery candidate takes over.
    #[arg(long, value_name = "DUR")]
    pub recovery_takeover_timeout: Option<String>,

    /// Interval between fresh TLS dials of each node (e.g. `60s`).
    #[arg(long, value_name = "DUR")]
    pub fresh_dial_interval: Option<String>,

    /// Total time a sequencer accepts `behind` and `busy` replies before asking for a reseat.
    #[arg(long, value_name = "DUR")]
    pub lag_reply_budget: Option<String>,

    /// Wait after the first fence receipt for remaining clean answers (e.g. `500ms`).
    #[arg(long, value_name = "DUR")]
    pub seal_clean_wait: Option<String>,

    /// Planned handoffs in progress at once (`0` pauses new ones).
    #[arg(long, value_name = "N")]
    pub max_planned_moves: Option<u32>,

    /// Handoffs that may sit in the stalled set.
    #[arg(long, value_name = "N")]
    pub max_stalled_moves: Option<u32>,

    /// Encoded bytes a shard may accept while a predecessor is unrecovered (e.g. `64MiB`).
    #[arg(long, value_name = "SIZE")]
    pub unrecovered_write_cap_bytes: Option<String>,

    /// Registry time a shard may accept writes while a predecessor is unrecovered (e.g. `10m`).
    #[arg(long, value_name = "DUR")]
    pub unrecovered_write_cap_age: Option<String>,

    /// Rehearse the change against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Pass over forceable safety concerns.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `autobus cluster`.
#[derive(Args, Debug)]
pub struct ClusterArgs {
    #[command(subcommand)]
    command: ClusterCommand,
}

#[derive(Subcommand, Debug)]
enum ClusterCommand {
    /// Show cluster overview, settings, voters, and applied registry slot.
    Info(InfoArgs),
    /// Call off a recorded voter change that has not yet been decided.
    CancelVoters(ClusterCancelVotersArgs),
    /// Let non-admin clients back into the cluster after recovery.
    AdmitClients(ClusterAdmitClientsArgs),
    /// Activate the highest cluster version all active and draining nodes can follow.
    UpgradeFinalize(ClusterUpgradeFinalizeArgs),
}

/// Arguments for `autobus cluster upgrade-finalize`.
#[derive(Args, Debug)]
pub struct ClusterUpgradeFinalizeArgs {
    /// Rehearse the upgrade without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus cluster cancel-voters`.
#[derive(Args, Debug)]
pub struct ClusterCancelVotersArgs {
    /// Rehearse the cancellation against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus cluster admit-clients`.
#[derive(Args, Debug)]
pub struct ClusterAdmitClientsArgs {
    /// Active recovery generation (32 lowercase hex digits) reviewed by the
    /// operator; pins the command so a later disaster refuses it.
    #[arg(long, value_name = "G")]
    pub generation: Option<String>,

    /// Confirm that you have rechecked keys, tokens, and blocked nodes and are
    /// ready to admit non-admin clients.
    #[arg(long)]
    pub yes: bool,

    /// Rehearse the command against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus node`.
#[derive(Args, Debug)]
pub struct NodeArgs {
    #[command(subcommand)]
    command: NodeCommand,
}

#[derive(Subcommand, Debug)]
enum NodeCommand {
    /// List registered cluster nodes and their liveness state.
    List(NodeListArgs),
    /// Show details and shard counts for one node.
    Info(NodeInfoArgs),
    /// Update a node's advertised URL, placement zone, or placement weight.
    Update(NodeUpdateArgs),
    /// Change a node's roles (`storage`, `sequencer`).
    Roles(NodeRolesArgs),
    /// Drain a node so it stops receiving new seats and moves its shards away.
    Drain(NodeDrainArgs),
    /// Return a draining node to active seat-taking.
    Undrain(NodeUndrainArgs),
    /// Shut a node out of the cluster: cut its links and supersede its open epochs.
    Block(NodeBlockArgs),
    /// Let a blocked node back into the cluster as active.
    Unblock(NodeUnblockArgs),
    /// Permanently remove a node from the cluster.
    Remove(NodeRemoveArgs),
    /// Promote one or more nodes into the consensus voter set.
    Promote(NodePromoteArgs),
    /// Remove a node from the consensus voter set.
    Demote(NodeDemoteArgs),
}

/// Arguments for `autobus node update`.
#[derive(Args, Debug)]
pub struct NodeUpdateArgs {
    /// Numeric node ID to update.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// New advertised URL (verified by dial-back under the node's key before proposing).
    #[arg(long, value_name = "URL")]
    pub advertise: Option<String>,

    /// New placement zone; pass `--zone ""` to remove the node's zone.
    #[arg(long, value_name = "Z")]
    pub zone: Option<String>,

    /// New placement weight (`0..=64`; `0` stops new seats).
    #[arg(long, value_name = "N")]
    pub weight: Option<u32>,

    /// Rehearse the update against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Pass over forceable safety concerns.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `autobus node roles`.
#[derive(Args, Debug)]
pub struct NodeRolesArgs {
    /// Numeric node ID whose roles are changing.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// Complete comma-separated roles the node is to hold (`storage`, `sequencer`).
    #[arg(long, required = true, value_delimiter = ',', value_name = "ROLES")]
    pub roles: Vec<String>,

    /// Rehearse the role change against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Pass over forceable safety concerns.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `autobus node drain`.
#[derive(Args, Debug)]
pub struct NodeDrainArgs {
    /// Numeric node ID to drain.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// Rehearse the drain against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Pass over forceable safety concerns.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `autobus node undrain`.
#[derive(Args, Debug)]
pub struct NodeUndrainArgs {
    /// Numeric node ID to undrain.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// Rehearse the undrain against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus node block`.
#[derive(Args, Debug)]
pub struct NodeBlockArgs {
    /// Numeric node ID to block.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// Rehearse the block against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Pass over forceable safety concerns.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `autobus node unblock`.
#[derive(Args, Debug)]
pub struct NodeUnblockArgs {
    /// Numeric node ID to unblock.
    #[arg(value_name = "NODE")]
    pub node: u64,
}

/// Arguments for `autobus node remove`.
#[derive(Args, Debug)]
pub struct NodeRemoveArgs {
    /// Numeric node ID to remove permanently.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// Rehearse the removal against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Pass over forceable safety concerns.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `autobus node promote`.
#[derive(Args, Debug)]
pub struct NodePromoteArgs {
    /// One or more numeric node IDs to add to the voter set.
    #[arg(required = true, num_args = 1.., value_name = "NODE")]
    pub nodes: Vec<u64>,

    /// Rehearse the promotion against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus node demote`.
#[derive(Args, Debug)]
pub struct NodeDemoteArgs {
    /// Numeric node ID of the voter to demote.
    #[arg(value_name = "NODE")]
    pub node: u64,

    /// Rehearse the demotion against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus node list`.
#[derive(Args, Debug)]
pub struct NodeListArgs {
    /// Resume strictly after a pagination cursor returned by a previous call.
    #[arg(long, value_name = "CURSOR")]
    pub after: Option<String>,

    /// Maximum number of nodes to return (omit to fetch all pages).
    #[arg(long, value_name = "N")]
    pub limit: Option<u32>,
}

/// Arguments for `autobus node info`.
#[derive(Args, Debug)]
pub struct NodeInfoArgs {
    /// Numeric node ID to inspect.
    #[arg(value_name = "NODE")]
    pub node: u64,
}

/// Arguments for `autobus shard`.
#[derive(Args, Debug)]
pub struct ShardArgs {
    #[command(subcommand)]
    command: ShardCommand,
}

#[derive(Subcommand, Debug)]
enum ShardCommand {
    /// List cluster shards and their assignment/recovery summary.
    List(ShardListArgs),
    /// Show detailed epoch history and recovery state for one shard.
    Info(ShardInfoArgs),
    /// Start a paced placement rebalance across all cluster shards.
    Rebalance(ShardRebalanceArgs),
    /// Record operator confirmation that a superseded sequencer has been fenced externally.
    ConfirmStop(ShardConfirmStopArgs),
    /// Force-end a fenced epoch or declare an explicit loss range on a decided/recovered epoch.
    ForceEnd(ShardForceEndArgs),
    /// Break-glass abandonment of an unfenced superseded epoch whose incarnations are destroyed.
    AbandonEpoch(ShardAbandonEpochArgs),
}

/// Arguments for `autobus shard rebalance`.
#[derive(Args, Debug)]
pub struct ShardRebalanceArgs {
    /// Rehearse starting a rebalance against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus shard list`.
#[derive(Args, Debug)]
pub struct ShardListArgs {
    /// Show only shards with unresolved predecessors, closed gates, caps, or no assignment.
    #[arg(long)]
    pub stalled: bool,

    /// Resume strictly after a pagination cursor returned by a previous call.
    #[arg(long, value_name = "CURSOR")]
    pub after: Option<String>,

    /// Maximum number of shards to return (omit to fetch all pages).
    #[arg(long, value_name = "N")]
    pub limit: Option<u32>,
}

/// Arguments for `autobus shard info`.
#[derive(Args, Debug)]
pub struct ShardInfoArgs {
    /// Numeric shard identifier to inspect.
    #[arg(value_name = "SHARD")]
    pub shard: u32,
}

/// Arguments for `autobus shard confirm-stop`.
#[derive(Args, Debug)]
pub struct ShardConfirmStopArgs {
    /// Numeric shard identifier.
    #[arg(value_name = "SHARD")]
    pub shard: u32,

    /// Recovery generation owning the epoch (32 lowercase hex digits).
    #[arg(long, value_name = "G")]
    pub generation: String,

    /// Superseded epoch number.
    #[arg(long, value_name = "E")]
    pub epoch: u32,

    /// Sequencer incarnation (`GENERATION:NODE:SLOT`).
    #[arg(long, value_name = "GEN:NODE:SLOT")]
    pub sequencer: String,

    /// Required affirmation that the sequencer process was externally fenced or destroyed.
    #[arg(long)]
    pub confirm_fenced: bool,

    /// Audit reason explaining how the sequencer was fenced or destroyed (1..=1024 bytes).
    #[arg(long, value_name = "TEXT")]
    pub reason: String,
}

/// Arguments for `autobus shard force-end`.
#[derive(Args, Debug)]
pub struct ShardForceEndArgs {
    /// Numeric shard identifier (single-shard mode).
    #[arg(value_name = "SHARD")]
    pub shard: Option<u32>,

    /// Recovery generation owning the epoch (32 lowercase hex digits, single-shard mode).
    #[arg(long, value_name = "G")]
    pub generation: Option<String>,

    /// Epoch number (`1..=Epoch::MAX`, single-shard mode).
    #[arg(long, value_name = "E")]
    pub epoch: Option<u32>,

    /// Expected lifecycle phase (`fenced`, `decided`, or `recovered`, single-shard mode).
    #[arg(long, value_name = "STATE")]
    pub expected_state: Option<String>,

    /// Destroyed node incarnation (`GEN:NODE:SLOT`) to scope a dry-run plan to.
    #[arg(long, value_name = "GEN:NODE:SLOT")]
    pub destroyed_node: Option<String>,

    /// Generate a destroyed-node plan without proposing anything.
    #[arg(long)]
    pub dry_run: bool,

    /// Output file path for the generated destroyed-node force-end plan.
    #[arg(long, value_name = "FILE")]
    pub plan_out: Option<PathBuf>,

    /// Existing force-end plan file to execute.
    #[arg(long, value_name = "FILE")]
    pub plan: Option<PathBuf>,

    /// Required explicit acceptance of loss.
    #[arg(long)]
    pub accept_loss: bool,

    /// Optional audit reason (0..=1024 bytes; empty when omitted).
    #[arg(long, value_name = "TEXT")]
    pub reason: Option<String>,

    /// Expected decision version (required for `decided` and `recovered`).
    #[arg(long, value_name = "V")]
    pub decision_version: Option<u32>,

    /// Inclusive offset range `FIRST:LAST` to declare lost (required for `decided` and `recovered`).
    #[arg(long, value_name = "FIRST:LAST")]
    pub loss_range: Option<String>,

    /// Comma-separated last-boot incarnations declared permanently gone (`GEN:NODE:SLOT,...`).
    #[arg(long, value_delimiter = ',', value_name = "GEN:NODE:SLOT,...")]
    pub gone: Vec<String>,

    /// Confirmation token printed by the preflight review step.
    #[arg(long, value_name = "TOKEN")]
    pub confirm_force_end: Option<String>,
}

/// Arguments for `autobus shard abandon-epoch`.
#[derive(Args, Debug)]
pub struct ShardAbandonEpochArgs {
    /// Numeric shard identifier.
    #[arg(value_name = "SHARD")]
    pub shard: u32,

    /// Recovery generation owning the epoch (32 lowercase hex digits).
    #[arg(long, value_name = "G")]
    pub generation: String,

    /// Superseded unfenced epoch number.
    #[arg(long, value_name = "E")]
    pub epoch: u32,

    /// Sequencer incarnation (`GENERATION:NODE:SLOT`).
    #[arg(long, value_name = "GEN:NODE:SLOT")]
    pub sequencer: String,

    /// Comma-separated replica incarnations confirmed destroyed or fenced (`GEN:NODE:SLOT,...`).
    #[arg(
        long,
        required = true,
        value_delimiter = ',',
        value_name = "GEN:NODE:SLOT,..."
    )]
    pub confirm_destroyed_incarnations: Vec<String>,

    /// Required waiver of linearizability across the abandoned epoch.
    #[arg(long)]
    pub waive_linearizability: bool,

    /// Required acceptance of loss of the entire epoch.
    #[arg(long)]
    pub accept_loss: bool,

    /// Optional audit reason explaining why the epoch was abandoned (1..=1024 bytes).
    #[arg(long, value_name = "TEXT")]
    pub reason: Option<String>,

    /// Explicit target-bound acknowledgement token printed when named incarnations
    /// are still up, superseded by a newer boot, or include current voter boots.
    #[arg(long, value_name = "TOKEN")]
    pub confirm_abandon_risk: Option<String>,
}

/// Arguments for `autobus token`.
#[derive(Args, Debug)]
pub struct TokenArgs {
    #[command(subcommand)]
    command: TokenCommand,
}

#[derive(Subcommand, Debug)]
enum TokenCommand {
    /// Generate a join token locally and register its secret hash in the cluster.
    Create(TokenCreateArgs),
    /// List unexpired join tokens without exposing secrets or hashes.
    List(TokenListArgs),
    /// Revoke a join token so it can admit no more nodes.
    Revoke(TokenRevokeArgs),
}

/// Arguments for `autobus token revoke`.
#[derive(Args, Debug)]
pub struct TokenRevokeArgs {
    /// Public join token identifier (32 lowercase hex digits).
    #[arg(value_name = "TOKEN_ID")]
    pub token_id: String,

    /// Rehearse the revocation against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus token list`.
#[derive(Args, Debug)]
pub struct TokenListArgs {
    /// Resume strictly after a pagination cursor returned by a previous call.
    #[arg(long, value_name = "CURSOR")]
    pub after: Option<String>,

    /// Maximum number of tokens to return (omit to fetch all pages).
    #[arg(long, value_name = "N")]
    pub limit: Option<u32>,
}

/// Arguments for `autobus key`.
#[derive(Args, Debug)]
pub struct KeyArgs {
    #[command(subcommand)]
    command: KeyCommand,
}

#[derive(Subcommand, Debug)]
enum KeyCommand {
    /// Generate a fresh client NKey seed locally and write it with mode 0600.
    Gen(KeyGenArgs),
    /// Add or replace the complete permission set of a client NKey.
    Add(KeyAddArgs),
    /// List client NKeys and their permissions.
    List(KeyListArgs),
    /// Revoke all permissions from a client NKey.
    Revoke(KeyRevokeArgs),
}

/// Arguments for `autobus key gen`.
#[derive(Args, Debug)]
pub struct KeyGenArgs {
    /// Path to create the new NKey seed file (mode 0600; refuses to overwrite an existing file).
    #[arg(long, value_name = "PATH")]
    pub out: PathBuf,
}

/// Arguments for `autobus key add`.
#[derive(Args, Debug)]
pub struct KeyAddArgs {
    /// Client user public NKey (`U...`).
    #[arg(value_name = "PUBKEY")]
    pub pubkey: String,

    /// Complete comma-separated permissions the key is to hold (`publish`, `read`, `admin`).
    #[arg(long, required = true, value_delimiter = ',', value_name = "PERMS")]
    pub perms: Vec<String>,

    /// Optional human label for the key (1..=64 bytes).
    #[arg(long, value_name = "LABEL")]
    pub name: Option<String>,

    /// Rehearse the key update against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus key revoke`.
#[derive(Args, Debug)]
pub struct KeyRevokeArgs {
    /// Client user public NKey (`U...`) to revoke.
    #[arg(value_name = "PUBKEY")]
    pub pubkey: String,

    /// Rehearse the key revocation against the registry without proposing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `autobus queue`.
#[derive(Args, Debug)]
pub struct QueueArgs {
    #[command(subcommand)]
    command: QueueCommand,
}

#[derive(Subcommand, Debug)]
enum QueueCommand {
    /// List queues that have released records across all shards.
    List(QueueListArgs),
    /// Show first and last released positions and record count for one queue.
    Info(QueueInfoArgs),
}

/// Arguments for `autobus queue list`.
#[derive(Args, Debug)]
pub struct QueueListArgs {}

/// Arguments for `autobus queue info`.
#[derive(Args, Debug)]
pub struct QueueInfoArgs {
    /// Queue name to inspect.
    #[arg(value_name = "QUEUE")]
    pub queue: String,

    /// Count only released records strictly after this cursor.
    #[arg(long, value_name = "CURSOR")]
    pub after: Option<String>,
}

/// Arguments for `autobus key list`.
#[derive(Args, Debug)]
pub struct KeyListArgs {
    /// Include revoked keys kept on record.
    #[arg(long)]
    pub all: bool,

    /// Resume strictly after a pagination cursor returned by a previous call.
    #[arg(long, value_name = "CURSOR")]
    pub after: Option<String>,

    /// Maximum number of keys to return (omit to fetch all pages).
    #[arg(long, value_name = "N")]
    pub limit: Option<u32>,
}

/// Arguments for `autobus token create`.
#[derive(Args, Debug)]
pub struct TokenCreateArgs {
    /// Validity duration of the token in registry time (e.g. `1h`; at most 365d).
    #[arg(long, default_value = "1h", value_name = "DUR")]
    pub ttl: String,

    /// Number of nodes this token may admit.
    #[arg(long, default_value_t = 1, value_name = "N")]
    pub uses: u32,

    /// Comma-separated allowed roles (`storage`, `sequencer`).
    #[arg(
        long,
        default_value = "storage,sequencer",
        value_delimiter = ',',
        value_name = "ROLES"
    )]
    pub roles: Vec<String>,
}

#[derive(Serialize)]
struct KeyGenJsonOutput {
    public_key: String,
    out: String,
}

#[derive(Serialize)]
struct TokenCreateJsonOutput {
    token: String,
    token_id: String,
    expires_ms: u64,
    uses: u32,
    roles: Vec<String>,
}

#[derive(Serialize)]
struct ConfigGetJsonOutput {
    configured_slot: u64,
    settings: ClusterSettingsInfo,
}

#[derive(Serialize)]
struct NodeDrainJsonOutput {
    #[serde(flatten)]
    response: NodeDrainResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    shards_to_give_up: Option<u32>,
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Serialize)]
struct NodeBlockJsonOutput {
    #[serde(flatten)]
    response: NodeBlockResponse,
    #[serde(skip_serializing_if = "is_false")]
    voter: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Serialize)]
struct NodeInfoJsonOutput {
    applied_slot: u64,
    #[serde(flatten)]
    node: NodeInfo,
    sequencer_shards: usize,
    replica_shards: usize,
}

/// Runs `autobus info` and returns the process exit code.
pub async fn run_info(global: &GlobalOpts, _args: InfoArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "info").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let info = match fetch_cluster_info(&mut client, global, "info", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("info", |out| {
        if global.json {
            write_json_line(out, &info)
        } else {
            write_cluster_info_text(out, &info)
        }
    })
}

/// Runs `autobus config ...` and returns the process exit code.
pub async fn run_config(global: &GlobalOpts, args: ConfigArgs) -> u8 {
    match args.command {
        ConfigCommand::Get(get) => run_config_get(global, get).await,
        ConfigCommand::Set(set) => run_config_set(global, *set).await,
    }
}

async fn run_config_get(global: &GlobalOpts, _args: ConfigGetArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "config get").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let info = match fetch_cluster_info(&mut client, global, "config get", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("config get", |out| {
        if global.json {
            write_json_line(
                out,
                &ConfigGetJsonOutput {
                    configured_slot: info.configured_slot,
                    settings: info.settings,
                },
            )
        } else {
            write_config_get_text(out, info.configured_slot, &info.settings)
        }
    })
}

fn parse_opt_duration_ms(flag: &str, raw: Option<&str>) -> Result<Option<u64>, String> {
    let Some(s) = raw else {
        return Ok(None);
    };
    let dur = parse_duration(s).map_err(|err| format!("invalid {flag}: {err}"))?;
    let ms =
        u64::try_from(dur.as_millis()).map_err(|_| format!("invalid {flag}: duration overflow"))?;
    Ok(Some(ms))
}

fn parse_opt_byte_size(flag: &str, raw: Option<&str>) -> Result<Option<u64>, String> {
    let Some(s) = raw else {
        return Ok(None);
    };
    parse_byte_size(s)
        .map(Some)
        .map_err(|err| format!("invalid {flag}: {err}"))
}

fn build_config_set_request(args: &ConfigSetArgs) -> Result<ConfigSetRequest, String> {
    let req = ConfigSetRequest {
        expect: None,
        force: args.force,
        dry_run: args.dry_run,
        replication: args.replication,
        retention_ms: parse_opt_duration_ms("--retention", args.retention.as_deref())?,
        dedup_window_ms: parse_opt_duration_ms("--dedup-window", args.dedup_window.as_deref())?,
        liveness_interval_ms: parse_opt_duration_ms(
            "--liveness-interval",
            args.liveness_interval.as_deref(),
        )?,
        tick_interval_ms: parse_opt_duration_ms("--tick-interval", args.tick_interval.as_deref())?,
        node_timeout_ms: parse_opt_duration_ms("--node-timeout", args.node_timeout.as_deref())?,
        store_timeout_ms: parse_opt_duration_ms("--store-timeout", args.store_timeout.as_deref())?,
        reseat_cooldown_ms: parse_opt_duration_ms(
            "--reseat-cooldown",
            args.reseat_cooldown.as_deref(),
        )?,
        follow_interval_ms: parse_opt_duration_ms(
            "--follow-interval",
            args.follow_interval.as_deref(),
        )?,
        max_tick_delta_ms: parse_opt_duration_ms(
            "--max-tick-delta",
            args.max_tick_delta.as_deref(),
        )?,
        placement_holddown_ms: parse_opt_duration_ms(
            "--placement-holddown",
            args.placement_holddown.as_deref(),
        )?,
        trickle_rebalance_rate: args.trickle_rebalance_rate,
        recovery_takeover_timeout_ms: parse_opt_duration_ms(
            "--recovery-takeover-timeout",
            args.recovery_takeover_timeout.as_deref(),
        )?,
        fresh_dial_interval_ms: parse_opt_duration_ms(
            "--fresh-dial-interval",
            args.fresh_dial_interval.as_deref(),
        )?,
        lag_reply_budget_ms: parse_opt_duration_ms(
            "--lag-reply-budget",
            args.lag_reply_budget.as_deref(),
        )?,
        seal_clean_wait_ms: parse_opt_duration_ms(
            "--seal-clean-wait",
            args.seal_clean_wait.as_deref(),
        )?,
        max_planned_moves: args.max_planned_moves,
        max_stalled_moves: args.max_stalled_moves,
        unrecovered_write_cap_bytes: parse_opt_byte_size(
            "--unrecovered-write-cap-bytes",
            args.unrecovered_write_cap_bytes.as_deref(),
        )?,
        unrecovered_write_cap_age_ms: parse_opt_duration_ms(
            "--unrecovered-write-cap-age",
            args.unrecovered_write_cap_age.as_deref(),
        )?,
    };
    if req.to_settings_change() == SettingsChange::default() {
        return Err("at least one setting must be specified".into());
    }
    Ok(req)
}

fn explain_bare_config_set_error(
    info: &ClusterInfoResponse,
    change: &SettingsChange,
    err: ClientError,
) -> ClientError {
    let ClientError::Server(mut env) = err else {
        return err;
    };
    let bare = ErrorEnvelope::from_rejected(Rejected::Invalid).error;
    if env.error.reason != bare.reason {
        return ClientError::Server(env);
    }
    let Some(suffix) = env.error.description.strip_prefix(&bare.description) else {
        return ClientError::Server(env);
    };
    if !suffix.is_empty() && !suffix.starts_with("; ") {
        return ClientError::Server(env);
    }
    let current = Settings::from(&info.settings);
    if let Some(explained) = explain_invalid_settings(&current, info.max_dedup_window_ms, change) {
        env.error.description = format!("{explained}{suffix}");
    }
    ClientError::Server(env)
}

async fn run_config_set(global: &GlobalOpts, args: ConfigSetArgs) -> u8 {
    let mut req = match build_config_set_request(&args) {
        Ok(req) => req,
        Err(msg) => {
            eprintln!("autobus config set: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "config set").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read configured_slot once and pin it as `expect` across all retries.
    let info = match fetch_cluster_info(&mut client, global, "config set", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    req.expect = Some(info.configured_slot);

    let resp = match retry_admin_raw(
        &mut client,
        global,
        "config set",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.config_set(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(err) => {
            client.close().await;
            let err = explain_bare_config_set_error(&info, &req.to_settings_change(), err);
            return report_client_error("config set", err);
        }
    };
    client.close().await;

    write_stdout("config set", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_config_set_text(out, &resp)
        }
    })
}

/// Runs `autobus cluster ...` and returns the process exit code.
pub async fn run_cluster(global: &GlobalOpts, args: ClusterArgs) -> u8 {
    match args.command {
        ClusterCommand::Info(info) => run_info(global, info).await,
        ClusterCommand::CancelVoters(cancel) => run_cluster_cancel_voters(global, cancel).await,
        ClusterCommand::AdmitClients(admit) => run_cluster_admit_clients(global, admit).await,
        ClusterCommand::UpgradeFinalize(upgrade) => {
            run_cluster_upgrade_finalize(global, upgrade).await
        }
    }
}

async fn run_cluster_upgrade_finalize(global: &GlobalOpts, args: ClusterUpgradeFinalizeArgs) -> u8 {
    let (mut client, op_timeout) =
        match connect_admin_client(global, "cluster upgrade-finalize").await {
            Ok(pair) => pair,
            Err(code) => return code,
        };

    let req = ClusterUpgradeFinalizeRequest {
        dry_run: args.dry_run,
    };
    let resp = match retry_admin(
        &mut client,
        global,
        "cluster upgrade-finalize",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.upgrade_finalize(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    let write_code = write_stdout("cluster upgrade-finalize", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_cluster_upgrade_finalize_text(out, &resp)
        }
    });
    if write_code != EXIT_OK {
        return write_code;
    }
    if !resp.dry_run && !resp.changed && resp.nodes.iter().any(|n| n.blocking) {
        EXIT_ERR
    } else {
        EXIT_OK
    }
}

async fn run_cluster_admit_clients(global: &GlobalOpts, args: ClusterAdmitClientsArgs) -> u8 {
    let preflight_req = ClusterAdmitClientsRequest {
        generation: args.generation.clone(),
        dry_run: args.dry_run,
    };
    if let Err(msg) = preflight_req.parse_and_validate() {
        eprintln!("autobus cluster admit-clients: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "cluster admit-clients").await
    {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let info =
        match fetch_cluster_info(&mut client, global, "cluster admit-clients", op_timeout).await {
            Ok(info) => info,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
    let Some(active_generation) = info.active_generation.clone() else {
        eprintln!("autobus cluster admit-clients: cluster has no active generation");
        client.close().await;
        return EXIT_ERR;
    };

    if !args.yes && !args.dry_run {
        let keys = match fetch_all_keys(
            &mut client,
            global,
            "cluster admit-clients",
            op_timeout,
            false,
        )
        .await
        {
            Ok(keys) => keys,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
        let nodes =
            match fetch_all_nodes(&mut client, global, "cluster admit-clients", op_timeout).await {
                Ok(nodes) => nodes,
                Err(code) => {
                    client.close().await;
                    return code;
                }
            };
        client.close().await;

        let mut stderr = io::stderr().lock();
        let _ = write_cluster_admit_clients_review_text(&mut stderr, &info, &keys, &nodes);
        return EXIT_INVALID_ARG;
    }

    let pinned_generation = args.generation.unwrap_or(active_generation);
    let req = ClusterAdmitClientsRequest {
        generation: Some(pinned_generation),
        dry_run: args.dry_run,
    };
    let resp = match retry_admin(
        &mut client,
        global,
        "cluster admit-clients",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.admit_clients(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("cluster admit-clients", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_cluster_admit_clients_text(out, &resp)
        }
    })
}

async fn run_cluster_cancel_voters(global: &GlobalOpts, args: ClusterCancelVotersArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "cluster cancel-voters").await
    {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read pending voter change slot once and pin it as `requested_slot` across all retries.
    // If no voter change is pending, report that directly without asking the registry.
    let info =
        match fetch_cluster_info(&mut client, global, "cluster cancel-voters", op_timeout).await {
            Ok(info) => info,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
    let Some(change) = info.voter_change else {
        eprintln!("autobus cluster cancel-voters: no voter change is pending");
        client.close().await;
        return EXIT_ERR;
    };
    let req = ClusterCancelVotersRequest {
        requested_slot: Some(change.requested_slot),
        dry_run: args.dry_run,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "cluster cancel-voters",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.cancel_voters(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("cluster cancel-voters", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_cluster_cancel_voters_text(out, &resp)
        }
    })
}

/// Runs `autobus node ...` and returns the process exit code.
pub async fn run_node(global: &GlobalOpts, args: NodeArgs) -> u8 {
    match args.command {
        NodeCommand::List(list) => run_node_list(global, list).await,
        NodeCommand::Info(info) => run_node_info(global, info).await,
        NodeCommand::Update(update) => run_node_update(global, update).await,
        NodeCommand::Roles(roles) => run_node_roles(global, roles).await,
        NodeCommand::Drain(drain) => run_node_drain(global, drain).await,
        NodeCommand::Undrain(undrain) => run_node_undrain(global, undrain).await,
        NodeCommand::Block(block) => run_node_block(global, block).await,
        NodeCommand::Unblock(unblock) => run_node_unblock(global, unblock).await,
        NodeCommand::Remove(remove) => run_node_remove(global, remove).await,
        NodeCommand::Promote(promote) => run_node_promote(global, promote).await,
        NodeCommand::Demote(demote) => run_node_demote(global, demote).await,
    }
}

fn build_node_update_request(args: &NodeUpdateArgs) -> Result<NodeUpdateRequest, String> {
    if args.advertise.is_none() && args.zone.is_none() && args.weight.is_none() {
        return Err("at least one of --advertise, --zone, or --weight must be specified".into());
    }
    let zone = args
        .zone
        .as_ref()
        .map(|z| if z.is_empty() { None } else { Some(z.clone()) });
    Ok(NodeUpdateRequest {
        node: args.node,
        expect: None,
        force: args.force,
        dry_run: args.dry_run,
        url: args.advertise.clone(),
        zone,
        weight: args.weight,
    })
}

async fn run_node_update(global: &GlobalOpts, args: NodeUpdateArgs) -> u8 {
    let mut req = match build_node_update_request(&args) {
        Ok(req) => req,
        Err(msg) => {
            eprintln!("autobus node update: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "node update").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot once from NODE.LIST and pin it across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node update", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = nodes
        .iter()
        .find(|n| n.node_id == args.node)
        .map_or(0, |n| n.changed_slot);
    req.expect = Some(expect);

    let resp = match retry_admin(
        &mut client,
        global,
        "node update",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.update_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("node update", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_update_text(out, &resp)
        }
    })
}

async fn run_node_roles(global: &GlobalOpts, args: NodeRolesArgs) -> u8 {
    let mut req = NodeRolesRequest {
        node: args.node,
        roles: args.roles,
        expect: None,
        force: args.force,
        dry_run: args.dry_run,
    };
    if let Err(msg) = req.parse_and_validate() {
        eprintln!("autobus node roles: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "node roles").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot once from NODE.LIST and pin it across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node roles", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = nodes
        .iter()
        .find(|n| n.node_id == args.node)
        .map_or(0, |n| n.changed_slot);
    req.expect = Some(expect);

    let resp = match retry_admin(
        &mut client,
        global,
        "node roles",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.set_node_roles(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("node roles", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_roles_text(out, &resp)
        }
    })
}

async fn run_node_drain(global: &GlobalOpts, args: NodeDrainArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "node drain").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot once from NODE.LIST and pin it across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node drain", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = nodes
        .iter()
        .find(|n| n.node_id == args.node)
        .map_or(0, |n| n.changed_slot);
    let req = NodeDrainRequest {
        node: args.node,
        expect: Some(expect),
        force: args.force,
        dry_run: args.dry_run,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "node drain",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.drain_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };

    let shards_to_give_up = if !resp.dry_run {
        fetch_all_nodes(&mut client, global, "node drain", op_timeout)
            .await
            .ok()
            .and_then(|after| {
                after
                    .into_iter()
                    .find(|n| n.node_id == resp.node)
                    .map(|n| n.shards_to_give_up)
            })
    } else {
        None
    };
    client.close().await;

    write_stdout("node drain", |out| {
        if global.json {
            write_json_line(
                out,
                &NodeDrainJsonOutput {
                    response: resp,
                    shards_to_give_up,
                },
            )
        } else {
            write_node_drain_text(out, &resp, shards_to_give_up)
        }
    })
}

async fn run_node_undrain(global: &GlobalOpts, args: NodeUndrainArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "node undrain").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot once from NODE.LIST and pin it across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node undrain", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = nodes
        .iter()
        .find(|n| n.node_id == args.node)
        .map_or(0, |n| n.changed_slot);
    let req = NodeUndrainRequest {
        node: args.node,
        expect: Some(expect),
        dry_run: args.dry_run,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "node undrain",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.undrain_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("node undrain", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_undrain_text(out, &resp)
        }
    })
}

async fn run_node_block(global: &GlobalOpts, args: NodeBlockArgs) -> u8 {
    let compare_wait = match resolve_timeout(global, DEFAULT_COMPARE_WAIT) {
        Ok(t) => t,
        Err((code, msg)) => {
            eprintln!("autobus node block: {msg}");
            return code;
        }
    };
    let (mut client, op_timeout) = match connect_admin_client(global, "node block").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot (and voter status) once from NODE.LIST and pin
    // `expect` across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node block", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let target = nodes.iter().find(|n| n.node_id == args.node);
    let expect = target.map_or(0, |n| n.changed_slot);
    let is_voter = target.is_some_and(|n| n.voter);
    let req = NodeBlockRequest {
        node: args.node,
        expect: Some(expect),
        force: args.force,
        dry_run: args.dry_run,
    };

    let resp = match retry_admin_waiting_for_compare(
        &mut client,
        global,
        "node block",
        op_timeout,
        compare_wait,
        write_retry_policy(args.dry_run),
        async |c| c.block_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(err) => {
            client.close().await;
            return report_client_error("node block", err);
        }
    };
    client.close().await;

    let note = is_voter.then(|| {
        if resp.dry_run {
            format!(
                "node {} is a voter and still counts among the voters while blocked; demote it next with: autobus node demote {}",
                resp.node, resp.node
            )
        } else {
            format!(
                "node {} is still a voter and counts toward quorum while blocked; demote it next with: autobus node demote {}",
                resp.node, resp.node
            )
        }
    });

    write_stdout("node block", |out| {
        if global.json {
            write_json_line(
                out,
                &NodeBlockJsonOutput {
                    response: resp,
                    voter: is_voter,
                    note,
                },
            )
        } else {
            write_node_block_text(out, &resp, note.as_deref())
        }
    })
}

async fn run_node_unblock(global: &GlobalOpts, args: NodeUnblockArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "node unblock").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot once from NODE.LIST and pin it across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node unblock", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = nodes
        .iter()
        .find(|n| n.node_id == args.node)
        .map_or(0, |n| n.changed_slot);
    let req = NodeUnblockRequest {
        node: args.node,
        expect: Some(expect),
        dry_run: false,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "node unblock",
        op_timeout,
        RetryPolicy::PinnedSlot,
        async |c| c.unblock_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("node unblock", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_unblock_text(out, &resp)
        }
    })
}

async fn run_node_remove(global: &GlobalOpts, args: NodeRemoveArgs) -> u8 {
    let compare_wait = match resolve_timeout(global, DEFAULT_COMPARE_WAIT) {
        Ok(t) => t,
        Err((code, msg)) => {
            eprintln!("autobus node remove: {msg}");
            return code;
        }
    };
    let (mut client, op_timeout) = match connect_admin_client(global, "node remove").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read node.changed_slot once from NODE.LIST and pin it across all retries.
    let nodes = match fetch_all_nodes(&mut client, global, "node remove", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = nodes
        .iter()
        .find(|n| n.node_id == args.node)
        .map_or(0, |n| n.changed_slot);
    let req = NodeRemoveRequest {
        node: args.node,
        expect: Some(expect),
        force: args.force,
        dry_run: args.dry_run,
    };

    let resp = match retry_admin_waiting_for_compare(
        &mut client,
        global,
        "node remove",
        op_timeout,
        compare_wait,
        write_retry_policy(args.dry_run),
        async |c| c.remove_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(ClientError::Server(env)) if env.error.reason == "not_ready" => {
            eprintln!(
                "autobus node remove: node is not ready (cannot reach the registry, or voters may not yet hold all slots from before a recent voter change); nothing was proposed; try again"
            );
            client.close().await;
            return EXIT_RETRYABLE;
        }
        Err(err) => {
            client.close().await;
            return report_client_error("node remove", err);
        }
    };
    client.close().await;

    write_stdout("node remove", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_remove_text(out, &resp)
        }
    })
}

async fn run_node_promote(global: &GlobalOpts, args: NodePromoteArgs) -> u8 {
    let mut req = NodePromoteRequest {
        nodes: args.nodes,
        expect: None,
        dry_run: args.dry_run,
    };
    if let Err(msg) = req.parse_and_validate() {
        eprintln!("autobus node promote: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "node promote").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read elected_slot once from INFO and pin it as `expect` across all retries.
    let info = match fetch_cluster_info(&mut client, global, "node promote", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    req.expect = Some(info.elected_slot);

    let resp = match retry_admin(
        &mut client,
        global,
        "node promote",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.promote_nodes(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("node promote", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_promote_text(out, &resp)
        }
    })
}

async fn run_node_demote(global: &GlobalOpts, args: NodeDemoteArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "node demote").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read elected_slot once from INFO and pin it as `expect` across all retries.
    let info = match fetch_cluster_info(&mut client, global, "node demote", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let req = NodeDemoteRequest {
        node: args.node,
        expect: Some(info.elected_slot),
        dry_run: args.dry_run,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "node demote",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.demote_node(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("node demote", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_node_demote_text(out, &resp)
        }
    })
}

async fn run_node_list(global: &GlobalOpts, args: NodeListArgs) -> u8 {
    if let Some(0) = args.limit {
        eprintln!("autobus node list: --limit must be at least 1");
        return EXIT_INVALID_ARG;
    }
    if let Some(ref cursor) = args.after
        && parse_canonical_u64(cursor).is_none()
    {
        eprintln!("autobus node list: invalid --after cursor {cursor:?}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "node list").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after = args.after;
    let mut remaining = args.limit;
    let mut all_nodes: Vec<NodeInfo> = Vec::new();
    let mut applied_slot;
    let mut next_cursor;

    loop {
        let req = NodeListRequest {
            after: after.clone(),
            limit: remaining,
        };
        let page = match retry_admin(
            &mut client,
            global,
            "node list",
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.node_list(&req).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };

        applied_slot = page.applied_slot;
        let count = u32::try_from(page.nodes.len()).unwrap_or(u32::MAX);
        all_nodes.extend(page.nodes);
        next_cursor = page.next_cursor;

        if next_cursor.is_none() || next_cursor == after {
            break;
        }
        if let Some(rem) = remaining {
            let left = rem.saturating_sub(count);
            if left == 0 {
                break;
            }
            remaining = Some(left);
        }
        after = next_cursor.clone();
    }

    client.close().await;

    let combined = NodeListResponse {
        applied_slot,
        nodes: all_nodes,
        next_cursor,
    };
    write_stdout("node list", |out| {
        if global.json {
            write_json_line(out, &combined)
        } else {
            write_node_list_text(out, &combined)
        }
    })
}

async fn run_node_info(global: &GlobalOpts, args: NodeInfoArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "node info").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after: Option<String> = None;
    let mut found: Option<(u64, NodeInfo)> = None;
    loop {
        let req = NodeListRequest {
            after: after.clone(),
            limit: None,
        };
        let page = match retry_admin(
            &mut client,
            global,
            "node info",
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.node_list(&req).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
        if let Some(node) = page.nodes.into_iter().find(|n| n.node_id == args.node) {
            found = Some((page.applied_slot, node));
            break;
        }
        if page.next_cursor.is_none() || page.next_cursor == after {
            break;
        }
        after = page.next_cursor;
    }

    let Some((applied_slot, node)) = found else {
        eprintln!(
            "autobus node info: node {} was not found in the cluster",
            args.node
        );
        client.close().await;
        return EXIT_ERR;
    };

    let shards = match fetch_all_shards(&mut client, global, "node info", op_timeout).await {
        Ok(shards) => shards,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    let (sequencer_shards, replica_shards) = count_node_shards(args.node, &shards);

    write_stdout("node info", |out| {
        if global.json {
            write_json_line(
                out,
                &NodeInfoJsonOutput {
                    applied_slot,
                    node,
                    sequencer_shards,
                    replica_shards,
                },
            )
        } else {
            write_node_info_text(out, applied_slot, &node, sequencer_shards, replica_shards)
        }
    })
}

async fn fetch_all_shards(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
) -> Result<Vec<ShardSummary>, u8> {
    let mut after: Option<String> = None;
    let mut all_shards: Vec<ShardSummary> = Vec::new();
    loop {
        let req = ShardListRequest {
            after: after.clone(),
            limit: None,
            stalled: false,
        };
        let page = retry_admin(
            client,
            global,
            cmd,
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.shard_list(&req).await,
        )
        .await?;
        all_shards.extend(page.shards);
        if page.next_cursor.is_none() || page.next_cursor == after {
            break;
        }
        after = page.next_cursor;
    }
    Ok(all_shards)
}

fn count_node_shards(node_id: u64, shards: &[ShardSummary]) -> (usize, usize) {
    let mut sequencer_shards = 0usize;
    let mut replica_shards = 0usize;
    for shard in shards {
        if shard
            .sequencer
            .as_deref()
            .and_then(|s| s.parse::<Incarnation>().ok())
            .is_some_and(|inc| inc.node.0 == node_id)
        {
            sequencer_shards += 1;
        }
        if shard.replicas.iter().any(|r| {
            r.parse::<Incarnation>()
                .ok()
                .is_some_and(|inc| inc.node.0 == node_id)
        }) {
            replica_shards += 1;
        }
    }
    (sequencer_shards, replica_shards)
}

/// Runs `autobus shard ...` and returns the process exit code.
pub async fn run_shard(global: &GlobalOpts, args: ShardArgs) -> u8 {
    match args.command {
        ShardCommand::List(list) => run_shard_list(global, list).await,
        ShardCommand::Info(info) => run_shard_info(global, info).await,
        ShardCommand::Rebalance(rebalance) => run_shard_rebalance(global, rebalance).await,
        ShardCommand::ConfirmStop(confirm) => run_shard_confirm_stop(global, confirm).await,
        ShardCommand::ForceEnd(force_end) => run_shard_force_end(global, force_end).await,
        ShardCommand::AbandonEpoch(abandon) => run_shard_abandon_epoch(global, abandon).await,
    }
}

async fn run_shard_rebalance(global: &GlobalOpts, args: ShardRebalanceArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "shard rebalance").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Read the previous rebalance slot once from INFO and pin it across retries.
    let info = match fetch_cluster_info(&mut client, global, "shard rebalance", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = info.rebalance.map_or(0, |r| r.started_slot);
    let req = ShardRebalanceRequest {
        expect: Some(expect),
        dry_run: args.dry_run,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "shard rebalance",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.rebalance_shards(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("shard rebalance", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_shard_rebalance_text(out, &resp)
        }
    })
}

async fn run_shard_list(global: &GlobalOpts, args: ShardListArgs) -> u8 {
    if let Some(0) = args.limit {
        eprintln!("autobus shard list: --limit must be at least 1");
        return EXIT_INVALID_ARG;
    }
    if let Some(ref cursor) = args.after
        && parse_canonical_u32(cursor).is_none()
    {
        eprintln!("autobus shard list: invalid --after cursor {cursor:?}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "shard list").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after = args.after;
    let mut remaining = args.limit;
    let mut all_shards: Vec<ShardSummary> = Vec::new();
    let mut applied_slot;
    let mut registry_time_ms;
    let mut next_cursor;

    loop {
        let req = ShardListRequest {
            after: after.clone(),
            limit: remaining,
            stalled: args.stalled,
        };
        let page = match retry_admin(
            &mut client,
            global,
            "shard list",
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.shard_list(&req).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };

        applied_slot = page.applied_slot;
        registry_time_ms = page.registry_time_ms;
        let count = u32::try_from(page.shards.len()).unwrap_or(u32::MAX);
        all_shards.extend(page.shards);
        next_cursor = page.next_cursor;

        if next_cursor.is_none() || next_cursor == after {
            break;
        }
        if let Some(rem) = remaining {
            let left = rem.saturating_sub(count);
            if left == 0 {
                break;
            }
            remaining = Some(left);
        }
        after = next_cursor.clone();
    }

    client.close().await;

    let combined = ShardListResponse {
        applied_slot,
        registry_time_ms,
        shards: all_shards,
        next_cursor,
    };
    write_stdout("shard list", |out| {
        if global.json {
            write_json_line(out, &combined)
        } else {
            write_shard_list_text(out, &combined)
        }
    })
}

async fn run_shard_info(global: &GlobalOpts, args: ShardInfoArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "shard info").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let shard = ShardId(args.shard);
    let info = match retry_admin(
        &mut client,
        global,
        "shard info",
        op_timeout,
        RetryPolicy::Standard,
        async |c| c.shard_info(shard).await,
    )
    .await
    {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("shard info", |out| {
        if global.json {
            write_json_line(out, &info)
        } else {
            write_shard_info_text(out, &info)
        }
    })
}

async fn run_shard_confirm_stop(global: &GlobalOpts, args: ShardConfirmStopArgs) -> u8 {
    if !args.confirm_fenced {
        eprintln!(
            "autobus shard confirm-stop: --confirm-fenced is required to confirm external sequencer fencing (confirm-stop cannot stop a running process)"
        );
        return EXIT_INVALID_ARG;
    }
    let req = ShardConfirmStopRequest {
        shard: args.shard,
        generation: args.generation,
        epoch: args.epoch,
        sequencer: args.sequencer,
        confirm_fenced: args.confirm_fenced,
        reason: args.reason,
    };
    if let Err(msg) = req.parse_and_validate() {
        eprintln!("autobus shard confirm-stop: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "shard confirm-stop").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "shard confirm-stop",
        op_timeout,
        RetryPolicy::Mutate,
        async |c| c.confirm_stop(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("shard confirm-stop", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_shard_confirm_stop_text(out, &resp)
        }
    })
}

fn write_shard_confirm_stop_text(
    out: &mut impl Write,
    resp: &ShardConfirmStopResponse,
) -> io::Result<()> {
    writeln!(
        out,
        "sequencer stop recorded: shard {} epoch {}/{} sequencer {}",
        resp.shard, resp.generation, resp.epoch, resp.sequencer
    )
}

const FORCE_END_PLAN_VERSION: u32 = 1;
const PLAN_STATUS_FAILED: &str = "failed";

#[derive(Deserialize)]
struct ForceEndPlanVersion {
    plan_version: u32,
}

fn parse_force_end_plan_file(raw: &[u8]) -> Result<ForceEndPlanFile, String> {
    let header: ForceEndPlanVersion = serde_json::from_slice(raw).map_err(|err| err.to_string())?;
    if header.plan_version != FORCE_END_PLAN_VERSION {
        return Err(format!(
            "unsupported plan_version {} (expected {FORCE_END_PLAN_VERSION})",
            header.plan_version
        ));
    }
    serde_json::from_slice(raw).map_err(|err| err.to_string())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForceEndPlanFile {
    plan_version: u32,
    cluster_id: String,
    applied_slot: u64,
    destroyed_node: String,
    entries: Vec<ForceEndPlanFileEntry>,
    #[serde(default)]
    excluded: Vec<ForceEndPlanExcluded>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForceEndPlanFileEntry {
    request_id: String,
    generation: String,
    shard: u32,
    epoch: u32,
    expected_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decided_end: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reviewed: Option<ReviewedEndInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    loss_range: Option<OffsetRangeInfo>,
    #[serde(default)]
    surviving_ranges: Vec<OffsetRangeInfo>,
    #[serde(default)]
    proposed_losses: Vec<LossRangeInfo>,
    gone: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    notes: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct ForceEndPlanItemOutcome {
    request_id: String,
    generation: String,
    shard: u32,
    epoch: u32,
    expected_state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    decision_version: Option<u32>,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    resulting_phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resulting_version: Option<u32>,
    detail: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct ForceEndPlanApplyReport {
    cluster_id: String,
    destroyed_node: String,
    total: usize,
    applied: usize,
    skipped: usize,
    failed: usize,
    outcomes: Vec<ForceEndPlanItemOutcome>,
}

#[derive(Clone, Debug)]
struct ValidatedForceEndPlan {
    all_gone_nodes: BTreeSet<NodeId>,
}

enum EpochPlanTrack {
    Fenced,
    Range {
        expected_state: &'static str,
        next_version: u32,
        decided_end: u64,
        loss_ranges: Vec<OffsetRange>,
    },
}

fn fenced_reviewed_losses_valid(reviewed: &ReviewedEnd) -> bool {
    reviewed.losses.iter().all(|loss| match loss.last() {
        Some(last) => last < reviewed.end,
        None => reviewed
            .end
            .next()
            .and_then(LossRange::unknown_tail)
            .is_some_and(|expected| *loss == expected),
    })
}

fn validate_force_end_plan_file(plan: &ForceEndPlanFile) -> Result<ValidatedForceEndPlan, String> {
    if plan.plan_version != FORCE_END_PLAN_VERSION {
        return Err(format!(
            "unsupported plan_version {} (expected {FORCE_END_PLAN_VERSION})",
            plan.plan_version
        ));
    }
    if parse_lower_hex::<16>(&plan.cluster_id).is_none() {
        return Err(format!(
            "invalid cluster_id {:?} (must be 32 lowercase hex digits)",
            plan.cluster_id
        ));
    }
    let destroyed: Incarnation = plan.destroyed_node.parse().map_err(|_| {
        format!(
            "invalid destroyed_node {:?} (expected GENERATION:NODE:SLOT)",
            plan.destroyed_node
        )
    })?;

    let mut excluded_keys: HashSet<(GenerationId, u32, u32)> = HashSet::new();
    for (idx, ex) in plan.excluded.iter().enumerate() {
        let ex_gen: GenerationId = ex
            .generation
            .parse()
            .map_err(|_| format!("excluded[{idx}]: invalid generation {:?}", ex.generation))?;
        if Epoch::new(ex.epoch).is_none() {
            return Err(format!("excluded[{idx}]: invalid epoch {}", ex.epoch));
        }
        excluded_keys.insert((ex_gen, ex.shard, ex.epoch));
    }

    let mut seen_request_ids: HashSet<[u8; 16]> = HashSet::new();
    let mut all_gone_nodes: BTreeSet<NodeId> = [destroyed.node].into_iter().collect();
    let mut seen_epochs: HashMap<(GenerationId, u32, u32), EpochPlanTrack> = HashMap::new();

    for (idx, entry) in plan.entries.iter().enumerate() {
        let req_id = parse_lower_hex::<16>(&entry.request_id).ok_or_else(|| {
            format!(
                "entries[{idx}]: request_id {:?} must be 32 lowercase hex digits",
                entry.request_id
            )
        })?;
        if !seen_request_ids.insert(req_id) {
            return Err(format!(
                "entries[{idx}]: duplicate request_id {}",
                entry.request_id
            ));
        }
        let entry_gen: GenerationId = entry
            .generation
            .parse()
            .map_err(|_| format!("entries[{idx}]: invalid generation {:?}", entry.generation))?;
        if Epoch::new(entry.epoch).is_none() {
            return Err(format!("entries[{idx}]: invalid epoch {}", entry.epoch));
        }
        let ep_key = (entry_gen, entry.shard, entry.epoch);
        if excluded_keys.contains(&ep_key) {
            return Err(format!(
                "entries[{idx}]: shard {} epoch {} appears in both entries and excluded",
                entry.shard, entry.epoch
            ));
        }
        if !matches!(
            entry.expected_state.as_str(),
            "fenced" | "decided" | "recovered"
        ) {
            return Err(format!(
                "entries[{idx}]: invalid expected_state {:?} (plan entries must be \"fenced\", \"decided\", or \"recovered\"; unfenced epochs cannot be force-ended)",
                entry.expected_state
            ));
        }
        if entry.gone.is_empty() {
            return Err(format!(
                "entries[{idx}]: gone must not be empty in a destroyed-node plan"
            ));
        }
        let mut parsed_gone: Vec<Incarnation> = Vec::with_capacity(entry.gone.len());
        for raw in &entry.gone {
            let inc: Incarnation = raw
                .parse()
                .map_err(|_| format!("entries[{idx}]: invalid gone incarnation {raw:?}"))?;
            parsed_gone.push(inc);
            all_gone_nodes.insert(inc.node);
        }
        for pair in parsed_gone.windows(2) {
            if pair[0].node >= pair[1].node {
                return Err(format!(
                    "entries[{idx}]: gone incarnations must be strictly ascending by node"
                ));
            }
        }
        if !parsed_gone.contains(&destroyed) {
            return Err(format!(
                "entries[{idx}]: gone must include plan destroyed_node {destroyed}"
            ));
        }

        // Cross-check against the exact wire request validator as well.
        let wire_check = ShardForceEndRequest {
            request_id: Some(entry.request_id.clone()),
            shard: entry.shard,
            generation: entry.generation.clone(),
            epoch: entry.epoch,
            expected_state: entry.expected_state.clone(),
            decision_version: entry.decision_version,
            loss_range: entry.loss_range,
            reviewed: entry.reviewed.clone(),
            gone: entry.gone.clone(),
            accept_loss: true,
            reason: String::new(),
            dry_run: false,
        };
        wire_check
            .parse_and_validate()
            .map_err(|msg| format!("entries[{idx}]: {msg}"))?;

        if entry.expected_state == "fenced" {
            if entry.decided_end.is_some() {
                return Err(format!(
                    "entries[{idx}]: decided_end must be omitted for fenced entry"
                ));
            }
            let reviewed = entry
                .reviewed
                .as_ref()
                .ok_or_else(|| format!("entries[{idx}]: fenced entry missing reviewed"))?;
            let reviewed_core = reviewed
                .to_core()
                .map_err(|msg| format!("entries[{idx}]: {msg}"))?;
            if !fenced_reviewed_losses_valid(&reviewed_core) {
                return Err(format!(
                    "entries[{idx}]: fenced reviewed losses do not match reviewed end {}",
                    reviewed.end
                ));
            }
            if entry.proposed_losses != reviewed.losses {
                return Err(format!(
                    "entries[{idx}]: proposed_losses does not match reviewed.losses"
                ));
            }
            let expected_surviving: Vec<OffsetRangeInfo> =
                retained(Offset::ZERO, reviewed_core.end, &reviewed_core.losses)
                    .into_iter()
                    .map(OffsetRangeInfo::from)
                    .collect();
            if entry.surviving_ranges != expected_surviving {
                return Err(format!(
                    "entries[{idx}]: surviving_ranges does not match reviewed end and losses"
                ));
            }
            if seen_epochs.contains_key(&ep_key) {
                return Err(format!(
                    "entries[{idx}]: duplicate entry for shard {} epoch {}",
                    entry.shard, entry.epoch
                ));
            }
            seen_epochs.insert(ep_key, EpochPlanTrack::Fenced);
        } else {
            let phase_label = if entry.expected_state == "recovered" {
                "recovered"
            } else {
                "decided"
            };
            let version = entry.decision_version.ok_or_else(|| {
                format!("entries[{idx}]: {phase_label} entry missing decision_version")
            })?;
            let decided_end_raw = entry.decided_end.ok_or_else(|| {
                format!("entries[{idx}]: {phase_label} entry missing decided_end")
            })?;
            let decided_end = Offset::new(decided_end_raw)
                .filter(|o| *o != Offset::ZERO)
                .ok_or_else(|| format!("entries[{idx}]: invalid decided_end {decided_end_raw}"))?;
            let raw_range = entry
                .loss_range
                .ok_or_else(|| format!("entries[{idx}]: {phase_label} entry missing loss_range"))?;
            let first = Offset::new(raw_range.first)
                .filter(|o| *o != Offset::ZERO)
                .ok_or_else(|| format!("entries[{idx}]: invalid loss_range.first"))?;
            let last = Offset::new(raw_range.last)
                .ok_or_else(|| format!("entries[{idx}]: invalid loss_range.last"))?;
            let loss_range = OffsetRange::new(first, last)
                .ok_or_else(|| format!("entries[{idx}]: invalid loss_range bounds"))?;
            if loss_range.last() > decided_end {
                return Err(format!(
                    "entries[{idx}]: loss_range {}:{} exceeds decided_end {}",
                    raw_range.first, raw_range.last, decided_end_raw
                ));
            }
            let expected_loss = vec![LossRangeInfo {
                first: raw_range.first,
                last: Some(raw_range.last),
            }];
            if entry.proposed_losses != expected_loss {
                return Err(format!(
                    "entries[{idx}]: proposed_losses does not match loss_range {}:{}",
                    raw_range.first, raw_range.last
                ));
            }
            let mut prev_surviving_last: Option<u64> = None;
            for sr in &entry.surviving_ranges {
                let s_first = Offset::new(sr.first)
                    .filter(|o| *o != Offset::ZERO)
                    .ok_or_else(|| format!("entries[{idx}]: invalid surviving range start"))?;
                let s_last = Offset::new(sr.last)
                    .ok_or_else(|| format!("entries[{idx}]: invalid surviving range end"))?;
                let s_range = OffsetRange::new(s_first, s_last).ok_or_else(|| {
                    format!(
                        "entries[{idx}]: invalid surviving range {}:{}",
                        sr.first, sr.last
                    )
                })?;
                if s_range.last() > decided_end {
                    return Err(format!(
                        "entries[{idx}]: surviving range {}:{} exceeds decided_end {}",
                        sr.first, sr.last, decided_end_raw
                    ));
                }
                if let Some(prev) = prev_surviving_last
                    && sr.first <= prev
                {
                    return Err(format!(
                        "entries[{idx}]: surviving_ranges must be strictly ascending and disjoint"
                    ));
                }
                prev_surviving_last = Some(sr.last);
                if intersect(s_range, loss_range).is_some() {
                    return Err(format!(
                        "entries[{idx}]: surviving range {}:{} overlaps loss_range {}:{}",
                        sr.first, sr.last, raw_range.first, raw_range.last
                    ));
                }
            }

            match seen_epochs.get_mut(&ep_key) {
                None => {
                    seen_epochs.insert(
                        ep_key,
                        EpochPlanTrack::Range {
                            expected_state: phase_label,
                            next_version: version.saturating_add(1),
                            decided_end: decided_end_raw,
                            loss_ranges: vec![loss_range],
                        },
                    );
                }
                Some(EpochPlanTrack::Fenced) => {
                    return Err(format!(
                        "entries[{idx}]: shard {} epoch {} mixes fenced and {phase_label} entries",
                        entry.shard, entry.epoch
                    ));
                }
                Some(EpochPlanTrack::Range {
                    expected_state: prev_state,
                    next_version,
                    decided_end: prev_end,
                    loss_ranges,
                }) => {
                    if *prev_state != phase_label {
                        return Err(format!(
                            "entries[{idx}]: shard {} epoch {} mixes {prev_state} and {phase_label} entries",
                            entry.shard, entry.epoch
                        ));
                    }
                    if *prev_end != decided_end_raw {
                        return Err(format!(
                            "entries[{idx}]: shard {} epoch {} decided_end mismatch ({decided_end_raw} vs {prev_end})",
                            entry.shard, entry.epoch
                        ));
                    }
                    if version != *next_version {
                        return Err(format!(
                            "entries[{idx}]: shard {} epoch {} decision_version {version} must follow previous entry sequentially (expected {next_version})",
                            entry.shard, entry.epoch
                        ));
                    }
                    if loss_ranges
                        .iter()
                        .any(|prev| intersect(*prev, loss_range).is_some())
                    {
                        return Err(format!(
                            "entries[{idx}]: shard {} epoch {} loss_range {}:{} overlaps an earlier plan entry",
                            entry.shard, entry.epoch, raw_range.first, raw_range.last
                        ));
                    }
                    *next_version = version.saturating_add(1);
                    loss_ranges.push(loss_range);
                }
            }
        }
    }

    Ok(ValidatedForceEndPlan { all_gone_nodes })
}

fn write_plan_file_atomic(path: &Path, plan: &ForceEndPlanFile) -> Result<(), String> {
    if path.is_dir() {
        return Err(format!(
            "plan output path {} is a directory",
            path.display()
        ));
    }
    let mut bytes = serde_json::to_vec_pretty(plan)
        .map_err(|err| format!("failed to serialize force-end plan: {err}"))?;
    bytes.push(b'\n');

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce)
        .map_err(|err| format!("failed to generate temporary file suffix: {err}"))?;
    let tmp_name = format!(
        ".autobus-plan-{}-{}.tmp",
        std::process::id(),
        encode_lower_hex(&nonce)
    );
    let tmp_path = parent.join(tmp_name);
    let mut file = fs::File::create(&tmp_path).map_err(|err| {
        format!(
            "failed to create temporary plan file {}: {err}",
            tmp_path.display()
        )
    })?;
    if let Err(err) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "failed to write plan file {}: {err}",
            path.display()
        ));
    }
    drop(file);
    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "failed to move plan file into {}: {err}",
            path.display()
        ));
    }
    Ok(())
}

async fn run_shard_force_end(global: &GlobalOpts, args: ShardForceEndArgs) -> u8 {
    let is_plan_gen = args.destroyed_node.is_some() || args.dry_run || args.plan_out.is_some();
    let is_plan_apply = args.plan.is_some();
    let has_single_shard = args.shard.is_some()
        || args.generation.is_some()
        || args.epoch.is_some()
        || args.expected_state.is_some()
        || args.decision_version.is_some()
        || args.loss_range.is_some()
        || !args.gone.is_empty()
        || args.confirm_force_end.is_some();

    if is_plan_gen && is_plan_apply {
        eprintln!(
            "autobus shard force-end: cannot combine --plan with --destroyed-node / --dry-run / --plan-out"
        );
        return EXIT_INVALID_ARG;
    }
    if is_plan_gen {
        if has_single_shard || args.accept_loss || args.reason.is_some() {
            eprintln!(
                "autobus shard force-end: --destroyed-node --dry-run --plan-out cannot be combined with single-shard, --accept-loss, or --reason flags"
            );
            return EXIT_INVALID_ARG;
        }
        return run_shard_force_end_plan_generate(global, args).await;
    }
    if is_plan_apply {
        if has_single_shard {
            eprintln!("autobus shard force-end: --plan cannot be combined with single-shard flags");
            return EXIT_INVALID_ARG;
        }
        return run_shard_force_end_plan_apply(global, args).await;
    }

    let (Some(shard), Some(generation), Some(epoch), Some(expected_state)) =
        (args.shard, args.generation, args.epoch, args.expected_state)
    else {
        eprintln!(
            "autobus shard force-end: provide either SHARD --generation G --epoch E --expected-state STATE --accept-loss, or --destroyed-node GEN:NODE:SLOT --dry-run --plan-out FILE, or --plan FILE --accept-loss"
        );
        return EXIT_INVALID_ARG;
    };

    if !args.accept_loss {
        eprintln!("autobus shard force-end: --accept-loss is required to force-end an epoch");
        return EXIT_INVALID_ARG;
    }
    let loss_range = match args.loss_range.as_deref() {
        Some(raw) => match parse_loss_range_arg(raw) {
            Ok(r) => Some(r),
            Err(msg) => {
                eprintln!("autobus shard force-end: {msg}");
                return EXIT_INVALID_ARG;
            }
        },
        None => None,
    };
    let reason = args.reason.unwrap_or_default();

    // Always validate the base parameters against the dry-run contract first so
    // malformed arguments fail locally with exit 2 before connecting.
    let preview_req = ShardForceEndRequest {
        request_id: None,
        shard,
        generation: generation.clone(),
        epoch,
        expected_state: expected_state.clone(),
        decision_version: args.decision_version,
        loss_range,
        reviewed: None,
        gone: args.gone.clone(),
        accept_loss: true,
        reason: reason.clone(),
        dry_run: true,
    };
    let parsed_preview = match preview_req.parse_and_validate() {
        Ok(p) => p,
        Err(msg) => {
            eprintln!("autobus shard force-end: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let is_range = loss_range.is_some();
    let range_timeout = if is_range {
        match resolve_timeout(global, DEFAULT_FORCE_END_RANGE_TIMEOUT) {
            Ok(t) => Some(t),
            Err((code, msg)) => {
                eprintln!("autobus shard force-end: {msg}");
                return code;
            }
        }
    } else {
        None
    };

    let Some(confirm_token) = args.confirm_force_end.as_deref() else {
        // Review step: ask the edge to evaluate EpochView::review / EpochView::may_hold
        // without proposing anything, display the exact review, and exit 2.
        let (mut client, op_timeout) = match connect_admin_client(global, "shard force-end").await {
            Ok(pair) => pair,
            Err(code) => return code,
        };
        let req_timeout = range_timeout.unwrap_or(op_timeout);
        if let Some(r) = loss_range {
            eprintln!(
                "autobus shard force-end: asking nodes on record to read shard {shard} epoch {epoch} range {}:{} (may take up to 30s)...",
                r.first, r.last
            );
        }
        let review = match retry_admin_raw(
            &mut client,
            global,
            "shard force-end",
            req_timeout,
            RetryPolicy::Standard,
            async |c| c.force_end_with_timeout(&preview_req, req_timeout).await,
        )
        .await
        {
            Ok(resp) => resp,
            Err(ClientError::Server(env)) if env.error.reason == "incomplete_evidence" => {
                eprintln!("autobus shard force-end: {}", env.error.description);
                client.close().await;
                return EXIT_INVALID_ARG;
            }
            Err(err) => {
                client.close().await;
                return report_client_error("shard force-end", err);
            }
        };
        let nodes = if review.gone.is_empty() {
            Vec::new()
        } else {
            match fetch_all_nodes(&mut client, global, "shard force-end", op_timeout).await {
                Ok(nodes) => nodes,
                Err(code) => {
                    client.close().await;
                    return code;
                }
            }
        };
        client.close().await;

        let review_gone: Vec<Incarnation> = review
            .gone
            .iter()
            .filter_map(|s| s.parse::<Incarnation>().ok())
            .collect();
        let live_gone = find_live_gone_nodes(&review_gone, &nodes);
        let token = format_force_end_confirm_token(&review, &nodes);
        let mut stderr = io::stderr().lock();
        let _ = write_shard_force_end_review_text(
            &mut stderr,
            &review,
            &live_gone,
            &token,
            parsed_preview.gone.is_empty(),
        );
        return EXIT_INVALID_ARG;
    };

    // Apply step: parse and verify the operator's confirmation token against
    // the exact CLI flags (including generation), extracting the reviewed
    // end/losses for fenced epochs without re-deriving fresh values.
    let parsed_token = match parse_force_end_confirm_token(
        confirm_token,
        parsed_preview.key.generation,
        shard,
        epoch,
        &expected_state,
        args.decision_version,
        loss_range,
        &parsed_preview.gone,
    ) {
        Ok(tok) => tok,
        Err(msg) => {
            eprintln!("autobus shard force-end: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let mut req_id = [0u8; 16];
    if let Err(err) = getrandom::fill(&mut req_id) {
        eprintln!("autobus shard force-end: failed to generate request_id: {err}");
        return EXIT_ERR;
    }
    let apply_req = ShardForceEndRequest {
        request_id: Some(encode_lower_hex(&req_id)),
        shard,
        generation,
        epoch,
        expected_state,
        decision_version: args.decision_version,
        loss_range,
        reviewed: parsed_token.reviewed,
        gone: args.gone,
        accept_loss: true,
        reason,
        dry_run: false,
    };
    if let Err(msg) = apply_req.parse_and_validate() {
        eprintln!("autobus shard force-end: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "shard force-end").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Re-check node liveness before sending: a node that was down at review
    // and is now up (or whose live state changed) invalidates the confirmation
    // token so the operator must review again.
    if !parsed_preview.gone.is_empty() {
        let nodes = match fetch_all_nodes(&mut client, global, "shard force-end", op_timeout).await
        {
            Ok(nodes) => nodes,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
        let current_up: Vec<u64> = find_live_gone_nodes(&parsed_preview.gone, &nodes)
            .into_iter()
            .map(|inc| inc.node.0)
            .collect();
        if current_up != parsed_token.confirmed_up {
            let newly_up: Vec<u64> = current_up
                .iter()
                .copied()
                .filter(|id| !parsed_token.confirmed_up.contains(id))
                .collect();
            if !newly_up.is_empty() {
                eprintln!(
                    "autobus shard force-end: confirmation token no longer fits: node(s) [{}] are now UP in the registry view and may still answer; re-run without --confirm-force-end to review again",
                    join_u64(&newly_up)
                );
            } else {
                eprintln!(
                    "autobus shard force-end: confirmation token no longer fits (live status of --gone nodes changed since review); re-run without --confirm-force-end to review again"
                );
            }
            client.close().await;
            return EXIT_INVALID_ARG;
        }
    }

    // Only the exact same request (same request_id, same reviewed/expect/range)
    // is ever retried on transient transport/503 errors. ReviewChanged and
    // WrongState are non-retryable and return straight to the operator.
    let req_timeout = range_timeout.unwrap_or(op_timeout);
    if let Some(r) = loss_range {
        eprintln!(
            "autobus shard force-end: asking nodes on record to read shard {shard} epoch {epoch} range {}:{} (may take up to 30s)...",
            r.first, r.last
        );
    }
    let resp = match retry_admin_raw(
        &mut client,
        global,
        "shard force-end",
        req_timeout,
        RetryPolicy::Mutate,
        async |c| c.force_end_with_timeout(&apply_req, req_timeout).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(ClientError::Server(env)) if env.error.reason == "review_changed" => {
            eprintln!(
                "autobus shard force-end: {} (re-run without --confirm-force-end to review again)",
                env.error.description
            );
            client.close().await;
            return EXIT_ERR;
        }
        Err(err) => {
            client.close().await;
            return report_client_error("shard force-end", err);
        }
    };
    client.close().await;

    write_stdout("shard force-end", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_shard_force_end_text(out, &resp)
        }
    })
}

fn write_force_end_holders_text(
    out: &mut impl Write,
    holders: &[HolderCheckInfo],
) -> io::Result<()> {
    if holders.is_empty() {
        return Ok(());
    }
    writeln!(out, "  holders:")?;
    for h in holders {
        let liveness = if h.up { "up" } else { "down" };
        let status_desc = match h.status.as_str() {
            "all" => "has all".to_owned(),
            "parts" => format!("has parts {}", format_offset_ranges(&h.has_ranges)),
            "none" => "has nothing".to_owned(),
            "no_answer" => "did not say".to_owned(),
            other => other.to_owned(),
        };
        match h.incarnation.as_deref() {
            Some(inc) => writeln!(
                out,
                "    node {} ({inc}, {liveness}): {status_desc}",
                h.node_id
            )?,
            None => writeln!(out, "    node {} ({liveness}): {status_desc}", h.node_id)?,
        }
    }
    Ok(())
}

fn write_shard_force_end_review_text(
    out: &mut impl Write,
    review: &ShardForceEndResponse,
    live_gone: &[Incarnation],
    token: &str,
    omitted_gone: bool,
) -> io::Result<()> {
    writeln!(
        out,
        "autobus shard force-end: review required before applying (nothing was proposed):"
    )?;
    writeln!(out, "  shard: {}", review.shard)?;
    writeln!(out, "  generation: {}", review.generation)?;
    writeln!(out, "  epoch: {}", review.epoch)?;
    match review.decision_version {
        Some(v) => writeln!(
            out,
            "  expected_state: {} (decision version {v})",
            review.phase
        )?,
        None => writeln!(out, "  expected_state: {}", review.phase)?,
    }
    if let Some(end) = review.end {
        writeln!(out, "  end: {end}")?;
        if review.phase == "fenced"
            && let Ok(reviewed_core) = (ReviewedEndInfo {
                end,
                losses: review.losses.clone(),
            })
            .to_core()
        {
            let surviving: Vec<OffsetRangeInfo> =
                retained(Offset::ZERO, reviewed_core.end, &reviewed_core.losses)
                    .into_iter()
                    .map(OffsetRangeInfo::from)
                    .collect();
            writeln!(out, "  surviving: {}", format_offset_ranges(&surviving))?;
        }
    }
    if let Some(r) = review.loss_range {
        writeln!(out, "  loss_range: {}:{}", r.first, r.last)?;
    }
    if review.losses.is_empty() {
        writeln!(out, "  losses: nothing would be lost")?;
    } else {
        let formatted = format_loss_ranges(&review.losses);
        if review.loss_range.is_some() {
            writeln!(out, "  losses_after: {formatted}")?;
        } else {
            writeln!(out, "  losses: {formatted}")?;
        }
    }
    if review.gone.is_empty() {
        if let Some(r) = review.loss_range {
            writeln!(
                out,
                "  gone: [] (no node is on record for range {}:{}; no node is given up)",
                r.first, r.last
            )?;
        } else {
            writeln!(out, "  gone: []")?;
        }
    } else {
        writeln!(out, "  gone: [{}]", review.gone.join(","))?;
    }
    write_force_end_holders_text(out, &review.holders)?;
    for warning in &review.warnings {
        writeln!(out, "  WARNING: {warning}")?;
    }
    for inc in live_gone {
        if review
            .holders
            .iter()
            .any(|h| h.node_id == inc.node.0 && h.status == "none")
        {
            continue;
        }
        if review.phase == "fenced" {
            writeln!(
                out,
                "  WARNING: node {} ({inc}) in --gone is currently UP in the registry view (it may still answer; wait or inspect why it has not reported before giving up what it holds)",
                inc.node.0
            )?;
        } else {
            writeln!(
                out,
                "  WARNING: node {} ({inc}) in --gone is currently UP in the registry view (it may still hold a surviving copy and answer; wait or inspect before declaring loss)",
                inc.node.0
            )?;
        }
    }
    if review.gone.is_empty()
        && let Some(warning) = format_unheld_down_nodes_warning(&review.unheld_down_nodes)
    {
        writeln!(out, "  WARNING: {warning}")?;
    }
    if let Some(seq) = review.stop_required_sequencer.as_deref() {
        let when = if review.phase == "recovered" {
            "before applying this force-end"
        } else {
            "before recovery can finish after declaring loss"
        };
        writeln!(
            out,
            "  NOTE: the old sequencer {seq} must be known to have stopped {when} (it could still acknowledge records); first make sure that process no longer runs, then run:\n    autobus shard confirm-stop {} --generation {} --epoch {} --sequencer {seq} --confirm-fenced --reason \"...\"",
            review.shard, review.generation, review.epoch
        )?;
    }
    if omitted_gone && !review.gone.is_empty() {
        writeln!(
            out,
            "To apply this exact force-end, re-run with:\n  --gone {} --confirm-force-end {token}",
            review.gone.join(",")
        )
    } else {
        writeln!(
            out,
            "To apply this exact force-end, re-run with:\n  --confirm-force-end {token}"
        )
    }
}

fn write_shard_force_end_text(
    out: &mut impl Write,
    resp: &ShardForceEndResponse,
) -> io::Result<()> {
    let losses_str = if resp.losses.is_empty() {
        "none".to_owned()
    } else {
        format_loss_ranges(&resp.losses)
    };
    write!(
        out,
        "force-end applied: shard {} epoch {}/{} phase={}",
        resp.shard, resp.generation, resp.epoch, resp.phase
    )?;
    if let Some(v) = resp.decision_version {
        write!(out, " decision_version={v}")?;
    }
    if let Some(end) = resp.end {
        write!(out, " end={end}")?;
    }
    if let Some(r) = resp.loss_range {
        write!(out, " loss_range={}:{}", r.first, r.last)?;
    }
    writeln!(out, " losses=[{losses_str}] gone=[{}]", resp.gone.join(","))
}

async fn run_shard_force_end_plan_generate(global: &GlobalOpts, args: ShardForceEndArgs) -> u8 {
    let Some(destroyed_node) = args.destroyed_node else {
        eprintln!(
            "autobus shard force-end: --destroyed-node GEN:NODE:SLOT is required with --dry-run / --plan-out"
        );
        return EXIT_INVALID_ARG;
    };
    if !args.dry_run {
        eprintln!(
            "autobus shard force-end: --dry-run is required with --destroyed-node (generate a plan first, then apply with --plan FILE --accept-loss)"
        );
        return EXIT_INVALID_ARG;
    }
    let Some(plan_out) = args.plan_out else {
        eprintln!(
            "autobus shard force-end: --plan-out FILE is required with --destroyed-node --dry-run"
        );
        return EXIT_INVALID_ARG;
    };

    let base_req = ShardForceEndPlanRequest {
        destroyed_node: destroyed_node.clone(),
        dry_run: true,
        after_shard: None,
    };
    if let Err(msg) = base_req.parse_and_validate() {
        eprintln!("autobus shard force-end: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "shard force-end").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after_shard: Option<u32> = None;
    let mut cluster_id = String::new();
    let mut applied_slot;
    let mut raw_entries: Vec<ForceEndPlanEntry> = Vec::new();
    let mut all_excluded: Vec<ForceEndPlanExcluded> = Vec::new();

    loop {
        let req = ShardForceEndPlanRequest {
            destroyed_node: destroyed_node.clone(),
            dry_run: true,
            after_shard,
        };
        let page = match retry_admin(
            &mut client,
            global,
            "shard force-end",
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.force_end_plan(&req).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
        if cluster_id.is_empty() {
            cluster_id = page.cluster_id;
        } else if cluster_id != page.cluster_id {
            eprintln!("autobus shard force-end: server cluster_id changed while paging plan");
            client.close().await;
            return EXIT_ERR;
        }
        applied_slot = page.applied_slot;
        raw_entries.extend(page.entries);
        all_excluded.extend(page.excluded);
        if page.next_after_shard.is_none() || page.next_after_shard == after_shard {
            break;
        }
        after_shard = page.next_after_shard;
    }
    client.close().await;

    let mut seen_ids: HashSet<[u8; 16]> = HashSet::with_capacity(raw_entries.len());
    let mut file_entries: Vec<ForceEndPlanFileEntry> = Vec::with_capacity(raw_entries.len());
    for entry in raw_entries {
        let mut req_id = [0u8; 16];
        loop {
            if let Err(err) = getrandom::fill(&mut req_id) {
                eprintln!("autobus shard force-end: failed to generate request_id: {err}");
                return EXIT_ERR;
            }
            if seen_ids.insert(req_id) {
                break;
            }
        }
        file_entries.push(ForceEndPlanFileEntry {
            request_id: encode_lower_hex(&req_id),
            generation: entry.generation,
            shard: entry.shard,
            epoch: entry.epoch,
            expected_state: entry.expected_state,
            decision_version: entry.decision_version,
            decided_end: entry.decided_end,
            reviewed: entry.reviewed,
            loss_range: entry.loss_range,
            surviving_ranges: entry.surviving_ranges,
            proposed_losses: entry.proposed_losses,
            gone: entry.gone,
            notes: entry.notes,
        });
    }

    let plan = ForceEndPlanFile {
        plan_version: FORCE_END_PLAN_VERSION,
        cluster_id,
        applied_slot,
        destroyed_node,
        entries: file_entries,
        excluded: all_excluded,
    };
    if let Err(msg) = validate_force_end_plan_file(&plan) {
        eprintln!("autobus shard force-end: generated plan failed internal validation: {msg}");
        return EXIT_ERR;
    }
    if let Err(msg) = write_plan_file_atomic(&plan_out, &plan) {
        eprintln!("autobus shard force-end: {msg}");
        return EXIT_ERR;
    }

    write_stdout("shard force-end", |out| {
        if global.json {
            write_json_line(out, &plan)
        } else {
            write_force_end_plan_text(out, &plan_out, &plan)
        }
    })
}

fn format_offset_ranges(ranges: &[OffsetRangeInfo]) -> String {
    if ranges.is_empty() {
        "none".to_owned()
    } else {
        ranges
            .iter()
            .map(|r| format!("{}:{}", r.first, r.last))
            .collect::<Vec<_>>()
            .join(",")
    }
}

fn write_force_end_plan_text(
    out: &mut impl Write,
    plan_out: &Path,
    plan: &ForceEndPlanFile,
) -> io::Result<()> {
    writeln!(out, "force-end plan written: {}", plan_out.display())?;
    writeln!(out, "  cluster_id: {}", plan.cluster_id)?;
    writeln!(out, "  destroyed_node: {}", plan.destroyed_node)?;
    writeln!(out, "  applied_slot: {}", plan.applied_slot)?;
    writeln!(
        out,
        "  entries: {} (excluded: {})",
        plan.entries.len(),
        plan.excluded.len()
    )?;
    for entry in &plan.entries {
        let state = match entry.decision_version {
            Some(v) => format!("{} (v{v})", entry.expected_state),
            None => entry.expected_state.clone(),
        };
        let losses = if entry.proposed_losses.is_empty() {
            "nothing would be lost".to_owned()
        } else {
            format_loss_ranges(&entry.proposed_losses)
        };
        writeln!(
            out,
            "  plan shard {} epoch {}/{}: state={state} surviving=[{}] proposed_loss=[{losses}] gone=[{}] request_id={}",
            entry.shard,
            entry.generation,
            entry.epoch,
            format_offset_ranges(&entry.surviving_ranges),
            entry.gone.join(","),
            entry.request_id,
        )?;
        for note in &entry.notes {
            writeln!(out, "    note: {note}")?;
        }
    }
    for ex in &plan.excluded {
        writeln!(
            out,
            "  excluded shard {} epoch {}/{}: phase={} reason={} ({})",
            ex.shard, ex.generation, ex.epoch, ex.phase, ex.reason, ex.detail
        )?;
    }
    if !plan.entries.is_empty() {
        writeln!(
            out,
            "Review the plan file, then apply with:\n  autobus shard force-end --plan {} --accept-loss",
            plan_out.display()
        )?;
    }
    Ok(())
}

async fn run_shard_force_end_plan_apply(global: &GlobalOpts, args: ShardForceEndArgs) -> u8 {
    if !args.accept_loss {
        eprintln!("autobus shard force-end: --accept-loss is required to apply a force-end plan");
        return EXIT_INVALID_ARG;
    }
    let reason = args.reason.unwrap_or_default();
    if reason.len() > MAX_OPERATOR_REASON_BYTES {
        eprintln!(
            "autobus shard force-end: reason exceeds maximum length of {MAX_OPERATOR_REASON_BYTES} bytes"
        );
        return EXIT_INVALID_ARG;
    }
    let plan_path = args.plan.expect("checked is_plan_apply");
    let raw = match fs::read(&plan_path) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!(
                "autobus shard force-end: failed to read plan file {}: {err}",
                plan_path.display()
            );
            return EXIT_INVALID_ARG;
        }
    };
    let plan = match parse_force_end_plan_file(&raw) {
        Ok(plan) => plan,
        Err(err) => {
            eprintln!(
                "autobus shard force-end: invalid plan file {}: {err}",
                plan_path.display()
            );
            return EXIT_INVALID_ARG;
        }
    };
    let validated = match validate_force_end_plan_file(&plan) {
        Ok(v) => v,
        Err(msg) => {
            eprintln!(
                "autobus shard force-end: invalid plan file {}: {msg}",
                plan_path.display()
            );
            return EXIT_INVALID_ARG;
        }
    };
    let range_timeout = match resolve_timeout(global, DEFAULT_FORCE_END_RANGE_TIMEOUT) {
        Ok(t) => t,
        Err((code, msg)) => {
            eprintln!("autobus shard force-end: {msg}");
            return code;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "shard force-end").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let Some(server_cluster) = client.cluster_id() else {
        eprintln!("autobus shard force-end: server INFO omitted cluster_id");
        client.close().await;
        return EXIT_ERR;
    };
    if server_cluster != plan.cluster_id {
        eprintln!(
            "autobus shard force-end: plan is for cluster {}, but connected server belongs to cluster {server_cluster}",
            plan.cluster_id
        );
        client.close().await;
        return EXIT_INVALID_ARG;
    }

    // Refuse the plan if any node named as destroyed or in any entry's gone
    // list is currently UP in the registry view.
    let nodes = match fetch_all_nodes(&mut client, global, "shard force-end", op_timeout).await {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let live_named: Vec<u64> = nodes
        .iter()
        .filter(|n| n.up && validated.all_gone_nodes.contains(&NodeId(n.node_id)))
        .map(|n| n.node_id)
        .collect();
    if !live_named.is_empty() {
        eprintln!(
            "autobus shard force-end: refusing to apply plan: node(s) [{}] named in plan are currently UP in the registry view and may still answer",
            join_u64(&live_named)
        );
        client.close().await;
        return EXIT_INVALID_ARG;
    }

    let mut outcomes: Vec<ForceEndPlanItemOutcome> = Vec::with_capacity(plan.entries.len());
    let mut applied: usize = 0;
    let mut skipped: usize = 0;
    let mut failed: usize = 0;
    let mut saw_auth_error = false;
    let mut saw_non_retryable_failure = false;
    let mut saw_retryable_failure = false;

    for entry in &plan.entries {
        let entry_timeout = if entry.loss_range.is_some() {
            range_timeout
        } else {
            op_timeout
        };
        if let Some(r) = entry.loss_range {
            eprintln!(
                "autobus shard force-end: asking nodes on record to read shard {} epoch {} range {}:{} (may take up to 30s)...",
                entry.shard, entry.epoch, r.first, r.last
            );
        }
        let req = ShardForceEndRequest {
            request_id: Some(entry.request_id.clone()),
            shard: entry.shard,
            generation: entry.generation.clone(),
            epoch: entry.epoch,
            expected_state: entry.expected_state.clone(),
            decision_version: entry.decision_version,
            loss_range: entry.loss_range,
            reviewed: entry.reviewed.clone(),
            gone: entry.gone.clone(),
            accept_loss: true,
            reason: reason.clone(),
            dry_run: false,
        };
        let start = Instant::now();
        let mut attempt: u32 = 0;
        let outcome = loop {
            match client.force_end_with_timeout(&req, entry_timeout).await {
                Ok(resp) => {
                    applied += 1;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: "applied".to_owned(),
                        resulting_phase: Some(resp.phase),
                        resulting_version: resp.decision_version,
                        detail: "applied".to_owned(),
                    };
                }
                Err(ClientError::Server(env))
                    if matches!(
                        env.error.reason.as_str(),
                        "wrong_state" | "review_changed" | "not_found" | "trimmed"
                    ) =>
                {
                    skipped += 1;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: "skipped".to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: env.error.description,
                    };
                }
                Err(ClientError::Server(env)) if env.error.code == 403 => {
                    failed += 1;
                    saw_auth_error = true;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: PLAN_STATUS_FAILED.to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: env.error.description,
                    };
                }
                Err(ClientError::Auth(msg)) => {
                    failed += 1;
                    saw_auth_error = true;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: PLAN_STATUS_FAILED.to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: msg,
                    };
                }
                Err(ClientError::Server(env)) if env.error.retryable => {
                    if start.elapsed() < entry_timeout {
                        attempt = attempt.saturating_add(1);
                        if global.verbose {
                            eprintln!(
                                "autobus shard force-end: retrying shard {} epoch {} after {} ({})",
                                entry.shard, entry.epoch, env.error.code, env.error.description
                            );
                        }
                        if attempt >= 2 {
                            let _ = client.reconnect().await;
                        }
                        tokio::time::sleep(Duration::from_millis(
                            (50u64 << attempt.min(5)).min(1_000),
                        ))
                        .await;
                        continue;
                    }
                    failed += 1;
                    saw_retryable_failure = true;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: PLAN_STATUS_FAILED.to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: env.error.description,
                    };
                }
                Err(ClientError::Server(env)) => {
                    failed += 1;
                    saw_non_retryable_failure = true;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: PLAN_STATUS_FAILED.to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: env.error.description,
                    };
                }
                Err(
                    err @ (ClientError::Disconnected(_)
                    | ClientError::Timeout
                    | ClientError::ServiceUnavailable(_)),
                ) => {
                    if start.elapsed() < entry_timeout {
                        attempt = attempt.saturating_add(1);
                        let _ = client.reconnect().await;
                        tokio::time::sleep(Duration::from_millis(
                            (50u64 << attempt.min(5)).min(1_000),
                        ))
                        .await;
                        continue;
                    }
                    failed += 1;
                    saw_retryable_failure = true;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: PLAN_STATUS_FAILED.to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: err.to_string(),
                    };
                }
                Err(err) => {
                    failed += 1;
                    saw_non_retryable_failure = true;
                    break ForceEndPlanItemOutcome {
                        request_id: entry.request_id.clone(),
                        generation: entry.generation.clone(),
                        shard: entry.shard,
                        epoch: entry.epoch,
                        expected_state: entry.expected_state.clone(),
                        decision_version: entry.decision_version,
                        status: PLAN_STATUS_FAILED.to_owned(),
                        resulting_phase: None,
                        resulting_version: None,
                        detail: err.to_string(),
                    };
                }
            }
        };
        outcomes.push(outcome);
        if saw_auth_error {
            break;
        }
    }
    client.close().await;

    let report = ForceEndPlanApplyReport {
        cluster_id: plan.cluster_id,
        destroyed_node: plan.destroyed_node,
        total: plan.entries.len(),
        applied,
        skipped,
        failed,
        outcomes,
    };
    let write_code = write_stdout("shard force-end", |out| {
        if global.json {
            write_json_line(out, &report)
        } else {
            writeln!(
                out,
                "force-end plan result: destroyed_node={} total={} applied={} skipped={} failed={}",
                report.destroyed_node, report.total, report.applied, report.skipped, report.failed
            )?;
            for item in &report.outcomes {
                let state = match item.decision_version {
                    Some(v) => format!("{} (v{v})", item.expected_state),
                    None => item.expected_state.clone(),
                };
                writeln!(
                    out,
                    "  shard {} epoch {}/{} ({state}): {} - {}",
                    item.shard, item.generation, item.epoch, item.status, item.detail
                )?;
            }
            Ok(())
        }
    });
    if write_code != EXIT_OK {
        return write_code;
    }
    if applied == report.total && skipped == 0 && failed == 0 {
        EXIT_OK
    } else if saw_auth_error {
        EXIT_AUTH
    } else if saw_retryable_failure && !saw_non_retryable_failure && skipped == 0 {
        EXIT_RETRYABLE
    } else {
        EXIT_ERR
    }
}

fn parse_loss_range_arg(raw: &str) -> Result<OffsetRangeInfo, String> {
    let mut parts = raw.split(':');
    let (Some(first_s), Some(last_s), None) = (parts.next(), parts.next(), parts.next()) else {
        return Err(format!("invalid --loss-range {raw:?}: expected FIRST:LAST"));
    };
    let first = parse_canonical_u64(first_s)
        .filter(|v| *v >= 1)
        .ok_or_else(|| format!("invalid --loss-range start offset {first_s:?}"))?;
    let last = parse_canonical_u64(last_s)
        .ok_or_else(|| format!("invalid --loss-range end offset {last_s:?}"))?;
    if first > last {
        return Err(format!(
            "invalid --loss-range {raw:?}: first offset {first} exceeds last offset {last}"
        ));
    }
    Ok(OffsetRangeInfo { first, last })
}

fn format_loss_ranges(losses: &[LossRangeInfo]) -> String {
    losses
        .iter()
        .map(|l| match l.last {
            Some(last) => format!("{}:{last}", l.first),
            None => format!("{}:end", l.first),
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ParsedForceEndToken {
    reviewed: Option<ReviewedEndInfo>,
    confirmed_up: Vec<u64>,
}

fn find_live_gone_nodes(gone: &[Incarnation], nodes: &[NodeInfo]) -> Vec<Incarnation> {
    let up_nodes: HashMap<u64, bool> = nodes.iter().map(|n| (n.node_id, n.up)).collect();
    gone.iter()
        .copied()
        .filter(|inc| up_nodes.get(&inc.node.0).copied().unwrap_or(false))
        .collect()
}

fn format_gone_pairs_from_strings(gone: &[String], nodes: &[NodeInfo]) -> String {
    if gone.is_empty() {
        return "none".to_owned();
    }
    let mut parsed: Vec<Incarnation> = gone
        .iter()
        .filter_map(|s| s.parse::<Incarnation>().ok())
        .collect();
    parsed.sort_by_key(|inc| (inc.node, inc.boot_slot));
    format_gone_pairs(&parsed, nodes)
}

fn format_gone_pairs(gone: &[Incarnation], nodes: &[NodeInfo]) -> String {
    if gone.is_empty() {
        return "none".to_owned();
    }
    let up_nodes: HashMap<u64, bool> = nodes.iter().map(|n| (n.node_id, n.up)).collect();
    gone.iter()
        .map(|inc| {
            if up_nodes.get(&inc.node.0).copied().unwrap_or(false) {
                format!("{}:{}=up", inc.node.0, inc.boot_slot.0)
            } else {
                format!("{}:{}", inc.node.0, inc.boot_slot.0)
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn format_force_end_confirm_token(resp: &ShardForceEndResponse, nodes: &[NodeInfo]) -> String {
    let gone_part = format_gone_pairs_from_strings(&resp.gone, nodes);
    if resp.phase == "fenced" {
        let end = resp.end.unwrap_or(0);
        let losses_part = if resp.losses.is_empty() {
            "none".to_owned()
        } else {
            format_loss_ranges(&resp.losses)
        };
        format!(
            "shard-{}/{}/e{}:fenced:end={}:losses={}:gone={}",
            resp.shard, resp.generation, resp.epoch, end, losses_part, gone_part
        )
    } else {
        let version = resp.decision_version.unwrap_or(0);
        let range = resp
            .loss_range
            .expect("decided/recovered review includes loss_range");
        format!(
            "shard-{}/{}/e{}:{}:v{}:range={}:{}:gone={}",
            resp.shard,
            resp.generation,
            resp.epoch,
            resp.phase,
            version,
            range.first,
            range.last,
            gone_part
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn parse_force_end_confirm_token(
    raw: &str,
    generation: GenerationId,
    shard: u32,
    epoch: u32,
    expected_state: &str,
    decision_version: Option<u32>,
    loss_range: Option<OffsetRangeInfo>,
    gone: &[Incarnation],
) -> Result<ParsedForceEndToken, String> {
    let mismatch = || {
        "invalid or mismatched --confirm-force-end token; re-run without --confirm-force-end to review again"
            .to_owned()
    };
    let prefix = format!("shard-{shard}/{generation}/e{epoch}:{expected_state}:");
    let rest = raw.strip_prefix(&prefix).ok_or_else(mismatch)?;
    let (body, gone_part) = rest.rsplit_once(":gone=").ok_or_else(mismatch)?;

    let mut confirmed_up = Vec::new();
    if gone.is_empty() {
        if gone_part != "none" {
            return Err(mismatch());
        }
    } else {
        let items: Vec<&str> = gone_part.split(',').collect();
        if items.len() != gone.len() {
            return Err(mismatch());
        }
        for (item, inc) in items.iter().zip(gone.iter()) {
            let base = format!("{}:{}", inc.node.0, inc.boot_slot.0);
            if *item == base {
                // Confirmed as down at review time.
            } else if item.strip_suffix("=up") == Some(base.as_str()) {
                confirmed_up.push(inc.node.0);
            } else {
                return Err(mismatch());
            }
        }
    }

    if expected_state == "fenced" {
        let (end_part, losses_part) = body.split_once(":losses=").ok_or_else(mismatch)?;
        let end_str = end_part.strip_prefix("end=").ok_or_else(mismatch)?;
        let end = parse_canonical_u64(end_str).ok_or_else(mismatch)?;
        let losses = if losses_part == "none" {
            Vec::new()
        } else {
            let mut out = Vec::new();
            for item in losses_part.split(',') {
                let (first_s, last_s) = item.split_once(':').ok_or_else(mismatch)?;
                let first = parse_canonical_u64(first_s)
                    .filter(|v| *v >= 1)
                    .ok_or_else(mismatch)?;
                let last = if last_s == "end" {
                    None
                } else {
                    Some(parse_canonical_u64(last_s).ok_or_else(mismatch)?)
                };
                out.push(LossRangeInfo { first, last });
            }
            out
        };
        let reviewed = ReviewedEndInfo { end, losses };
        let reviewed_core = reviewed.to_core().map_err(|_| mismatch())?;
        if !fenced_reviewed_losses_valid(&reviewed_core) {
            return Err(mismatch());
        }
        Ok(ParsedForceEndToken {
            reviewed: Some(reviewed),
            confirmed_up,
        })
    } else {
        let expected_v = decision_version.ok_or_else(mismatch)?;
        let expected_range = loss_range.ok_or_else(mismatch)?;
        let expected_body = format!(
            "v{}:range={}:{}",
            expected_v, expected_range.first, expected_range.last
        );
        if body != expected_body {
            return Err(mismatch());
        }
        Ok(ParsedForceEndToken {
            reviewed: None,
            confirmed_up,
        })
    }
}

async fn run_shard_abandon_epoch(global: &GlobalOpts, args: ShardAbandonEpochArgs) -> u8 {
    if !args.waive_linearizability {
        eprintln!(
            "autobus shard abandon-epoch: --waive-linearizability is required to abandon an epoch"
        );
        return EXIT_INVALID_ARG;
    }
    if !args.accept_loss {
        eprintln!("autobus shard abandon-epoch: --accept-loss is required to abandon an epoch");
        return EXIT_INVALID_ARG;
    }
    let reason = args.reason.unwrap_or_default();

    let mut req_id = [0u8; 16];
    if let Err(err) = getrandom::fill(&mut req_id) {
        eprintln!("autobus shard abandon-epoch: failed to generate request_id: {err}");
        return EXIT_ERR;
    }
    let req = ShardAbandonEpochRequest {
        request_id: Some(encode_lower_hex(&req_id)),
        shard: args.shard,
        generation: args.generation,
        epoch: args.epoch,
        sequencer: args.sequencer,
        members: args.confirm_destroyed_incarnations,
        waive_linearizability: args.waive_linearizability,
        accept_loss: args.accept_loss,
        reason,
    };
    let parsed = match req.parse_and_validate() {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("autobus shard abandon-epoch: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "shard abandon-epoch").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Preflight against the registry's node view: warn and require an explicit
    // target- and state-bound confirmation token whenever a named incarnation
    // is still up, its node has booted since, or banning it cuts off current
    // voter boots.
    let nodes = match fetch_all_nodes(&mut client, global, "shard abandon-epoch", op_timeout).await
    {
        Ok(nodes) => nodes,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let mut named_incarnations = Vec::with_capacity(1 + parsed.members.len());
    named_incarnations.push(parsed.sequencer);
    named_incarnations.extend(parsed.members.iter().copied());
    if let Some(warning) = evaluate_abandon_risk(
        parsed.key.generation,
        args.shard,
        args.epoch,
        &named_incarnations,
        &nodes,
    ) && args.confirm_abandon_risk.as_deref() != Some(warning.confirm_token.as_str())
    {
        let level = if warning.loses_voter_majority {
            "CRITICAL"
        } else {
            "WARNING"
        };
        eprintln!(
            "autobus shard abandon-epoch: {level}: abandoning shard {} epoch {}/{} carries live or quorum risks in the current registry view:",
            args.shard, parsed.key.generation, args.epoch
        );
        for line in &warning.lines {
            eprintln!("  - {line}");
        }
        eprintln!(
            "To proceed anyway, re-run with:\n  --confirm-abandon-risk {}",
            warning.confirm_token
        );
        client.close().await;
        return EXIT_INVALID_ARG;
    }

    let resp = match retry_admin(
        &mut client,
        global,
        "shard abandon-epoch",
        op_timeout,
        RetryPolicy::Mutate,
        async |c| c.abandon_epoch(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("shard abandon-epoch", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_shard_abandon_epoch_text(out, &resp)
        }
    })
}

fn write_shard_abandon_epoch_text(
    out: &mut impl Write,
    resp: &ShardAbandonEpochResponse,
) -> io::Result<()> {
    writeln!(
        out,
        "epoch abandoned: shard {} epoch {}/{} sequencer {} banned=[{}]",
        resp.shard,
        resp.generation,
        resp.epoch,
        resp.sequencer,
        resp.banned.join(",")
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AbandonRiskWarning {
    lines: Vec<String>,
    confirm_token: String,
    loses_voter_majority: bool,
}

async fn fetch_all_nodes(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
) -> Result<Vec<NodeInfo>, u8> {
    let mut after: Option<String> = None;
    let mut all_nodes: Vec<NodeInfo> = Vec::new();
    loop {
        let req = NodeListRequest {
            after: after.clone(),
            limit: None,
        };
        let page = retry_admin(
            client,
            global,
            cmd,
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.node_list(&req).await,
        )
        .await?;
        all_nodes.extend(page.nodes);
        if page.next_cursor.is_none() || page.next_cursor == after {
            break;
        }
        after = page.next_cursor;
    }
    Ok(all_nodes)
}

fn evaluate_abandon_risk(
    generation: GenerationId,
    shard: u32,
    epoch: u32,
    named: &[Incarnation],
    nodes: &[NodeInfo],
) -> Option<AbandonRiskWarning> {
    let mut unique: Vec<Incarnation> = named.to_vec();
    unique.sort_by_key(|inc| (inc.node, inc.boot_slot));
    unique.dedup();

    let node_map: HashMap<u64, &NodeInfo> = nodes.iter().map(|n| (n.node_id, n)).collect();
    let mut lines: Vec<String> = Vec::new();
    let mut token_parts: Vec<String> = Vec::new();
    let mut banned_current_voters: Vec<u64> = Vec::new();

    for inc in &unique {
        let Some(node) = node_map.get(&inc.node.0) else {
            continue;
        };
        let named_slot = inc.boot_slot.0;
        match node.boot_slot {
            Some(cur_slot) if cur_slot == named_slot => {
                if node.up {
                    lines.push(format!(
                        "node {}: named incarnation {} is currently UP in the registry view (it may still fence the epoch; prefer `autobus shard force-end` if it can answer)",
                        node.node_id, inc
                    ));
                    token_parts.push(format!("{}:{}=up", node.node_id, named_slot));
                }
                if node.voter {
                    banned_current_voters.push(node.node_id);
                }
            }
            Some(cur_slot) => {
                lines.push(format!(
                    "node {}: has booted since named incarnation {} (current boot slot {}, up={}); that boot may still fence the epoch (prefer `autobus shard force-end`)",
                    node.node_id, inc, cur_slot, node.up
                ));
                token_parts.push(format!("{}:{}->{}", node.node_id, named_slot, cur_slot));
            }
            None => {}
        }
    }

    banned_current_voters.sort_unstable();
    banned_current_voters.dedup();
    let mut loses_voter_majority = false;
    if !banned_current_voters.is_empty() {
        let total_voters = nodes.iter().filter(|n| n.voter).count();
        let quorum = (total_voters / 2) + 1;
        let remaining_unbanned = total_voters.saturating_sub(banned_current_voters.len());
        let remaining_up = nodes
            .iter()
            .filter(|n| n.voter && n.up && !banned_current_voters.contains(&n.node_id))
            .count();
        let voters_left = remaining_up.min(remaining_unbanned);
        let voter_list = join_u64(&banned_current_voters);
        if voters_left < quorum {
            loses_voter_majority = true;
            lines.push(format!(
                "CRITICAL: banning current boot(s) of voter node(s) [{voter_list}] leaves {voters_left} of {total_voters} voters up ({remaining_unbanned} of {total_voters} unbanned; NO MAJORITY, need {quorum}): the cluster will decide nothing until those voter nodes are started again"
            ));
            token_parts.push(format!("voters={voters_left}/{total_voters}:no-majority"));
        } else {
            lines.push(format!(
                "voters: banning current boot(s) of voter node(s) [{voter_list}] leaves {voters_left} of {total_voters} voters up ({remaining_unbanned} of {total_voters} unbanned; quorum {quorum})"
            ));
            token_parts.push(format!("voters={voters_left}/{total_voters}"));
        }
    }

    if lines.is_empty() {
        return None;
    }
    Some(AbandonRiskWarning {
        lines,
        confirm_token: format!(
            "shard-{shard}/{generation}/e{epoch}:{}",
            token_parts.join(",")
        ),
        loses_voter_majority,
    })
}

/// Runs `autobus queue ...` and returns the process exit code.
pub async fn run_queue(global: &GlobalOpts, args: QueueArgs) -> u8 {
    match args.command {
        QueueCommand::List(list) => run_queue_list(global, list).await,
        QueueCommand::Info(info) => run_queue_info(global, info).await,
    }
}

async fn run_queue_list(global: &GlobalOpts, _args: QueueListArgs) -> u8 {
    let page_timeout = match resolve_timeout(global, DEFAULT_QUEUE_LIST_TIMEOUT) {
        Ok(t) => t,
        Err((code, msg)) => {
            eprintln!("autobus queue list: {msg}");
            return code;
        }
    };

    let (mut client, _) = match connect_admin_client(global, "queue list").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after: Option<String> = None;
    let mut all_queues: Vec<QueueEntryInfo> = Vec::new();
    let mut max_uncounted: u64 = 0;

    loop {
        let req = QueueListRequest {
            after: after.clone(),
            limit: Some(MAX_QUEUE_LIST_LIMIT),
        };
        let page = match retry_admin(
            &mut client,
            global,
            "queue list",
            page_timeout,
            RetryPolicy::Standard,
            async |c| c.queue_list_with_timeout(&req, page_timeout).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };

        max_uncounted = max_uncounted.max(page.uncounted);
        all_queues.extend(page.queues);
        let Some(next) = page.next_cursor else {
            break;
        };
        if QueueName::new(&next).is_err()
            || after.as_deref().is_some_and(|prev| next.as_str() <= prev)
        {
            eprintln!(
                "autobus queue list: server returned non-advancing cursor {next:?} after {}",
                after.as_deref().unwrap_or("<start>")
            );
            client.close().await;
            return EXIT_ERR;
        }
        after = Some(next);
    }

    client.close().await;

    let combined = QueueListResponse {
        queues: all_queues,
        next_cursor: None,
        uncounted: max_uncounted,
    };
    let code = write_stdout("queue list", |out| {
        if global.json {
            write_json_line(out, &combined)
        } else {
            write_queue_list_text(out, &combined)
        }
    });
    if code == EXIT_OK && combined.uncounted > 0 {
        eprintln!(
            "warning: {} offset(s) across shards could not be counted (no holder answered or an ended epoch is not recovered yet); some queues may be missing and record counts may be too low; this may pass, ask again",
            combined.uncounted
        );
    }
    code
}

async fn run_queue_info(global: &GlobalOpts, args: QueueInfoArgs) -> u8 {
    let queue = match QueueName::new(&args.queue) {
        Ok(q) => q,
        Err(_) => {
            eprintln!("autobus queue info: invalid queue name {:?}", args.queue);
            return EXIT_INVALID_ARG;
        }
    };
    if let Some(ref raw) = args.after
        && raw.parse::<Cursor>().is_err()
    {
        eprintln!("autobus queue info: invalid --after cursor {raw:?}");
        return EXIT_INVALID_ARG;
    }

    let count_timeout = match resolve_timeout(global, DEFAULT_QUEUE_LIST_TIMEOUT) {
        Ok(t) => t,
        Err((code, msg)) => {
            eprintln!("autobus queue info: {msg}");
            return code;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "queue info").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let req = QueueInfoRequest { after: args.after };
    let resp = match retry_admin(
        &mut client,
        global,
        "queue info",
        count_timeout,
        RetryPolicy::Standard,
        async |c| c.queue_info_with_timeout(&queue, &req, count_timeout).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };

    let shard = if global.json {
        None
    } else {
        let info = match fetch_cluster_info(&mut client, global, "queue info", op_timeout).await {
            Ok(info) => info,
            Err(code) => {
                client.close().await;
                return code;
            }
        };
        if info.shard_count == 0 {
            eprintln!("autobus queue info: server INFO reported 0 shards");
            client.close().await;
            return EXIT_ERR;
        }
        Some(shard_of(&queue, info.shard_count))
    };
    client.close().await;

    let code = write_stdout("queue info", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_queue_info_text(out, &resp, shard.expect("shard computed for text output"))
        }
    });
    if code == EXIT_OK && resp.uncounted > 0 {
        eprintln!(
            "warning: {} shard offset(s) could not be counted (no holder answered or an ended epoch is not recovered yet); the record count may be too low and records may exist before first or after last; this may pass, ask again",
            resp.uncounted
        );
    }
    code
}

/// Runs `autobus token ...` and returns the process exit code.
pub async fn run_token(global: &GlobalOpts, args: TokenArgs) -> u8 {
    match args.command {
        TokenCommand::Create(create) => run_token_create(global, create).await,
        TokenCommand::List(list) => run_token_list(global, list).await,
        TokenCommand::Revoke(revoke) => run_token_revoke(global, revoke).await,
    }
}

/// Runs `autobus key ...` and returns the process exit code.
pub async fn run_key(global: &GlobalOpts, args: KeyArgs) -> u8 {
    match args.command {
        KeyCommand::Gen(gen_args) => run_key_gen(global, gen_args),
        KeyCommand::Add(add) => run_key_add(global, add).await,
        KeyCommand::List(list) => run_key_list(global, list).await,
        KeyCommand::Revoke(revoke) => run_key_revoke(global, revoke).await,
    }
}

fn run_key_gen(global: &GlobalOpts, args: KeyGenArgs) -> u8 {
    let place = match prepare_new_key_path(&args.out) {
        Ok(path) => path,
        Err(msg) => {
            eprintln!("autobus key gen: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let seed = NKeySeed::generate_user();
    let contents = format!("{}\n", seed.seed_string());
    if let Err(msg) = write_private_new_file(&place, contents.as_bytes()) {
        eprintln!("autobus key gen: {msg}");
        return EXIT_ERR;
    }

    let public_key = seed.public_key();
    let out_display = args.out.display().to_string();
    write_stdout("key gen", |out| {
        if global.json {
            write_json_line(
                out,
                &KeyGenJsonOutput {
                    public_key: public_key.clone(),
                    out: out_display.clone(),
                },
            )
        } else {
            writeln!(out, "public_key: {public_key}")?;
            writeln!(out, "seed_file: {out_display}")
        }
    })
}

fn prepare_new_key_path(path: &Path) -> Result<PathBuf, String> {
    let abs = std::path::absolute(path)
        .map_err(|err| format!("failed to resolve {}: {err}", path.display()))?;
    let (Some(parent), Some(name)) = (abs.parent(), abs.file_name()) else {
        return Err(format!("{} does not name a file", path.display()));
    };
    let parent = match parent.canonicalize() {
        Ok(real) if real.is_dir() => real,
        _ => {
            return Err(format!("{} is not an existing directory", parent.display()));
        }
    };
    let place = parent.join(name);
    if fs::symlink_metadata(&place).is_ok() {
        return Err(format!(
            "{} already exists; refusing to overwrite an existing key file",
            path.display()
        ));
    }
    Ok(place)
}

fn write_private_new_file(path: &Path, contents: &[u8]) -> Result<(), String> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(path)
        .map_err(|err| format!("failed to create {}: {err}", path.display()))?;
    if let Err(err) = file.write_all(contents).and_then(|()| file.sync_all()) {
        let _ = fs::remove_file(path);
        return Err(format!("failed to write {}: {err}", path.display()));
    }
    drop(file);
    #[cfg(unix)]
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty())
        && let Ok(dir) = fs::File::open(parent)
    {
        let _ = dir.sync_all();
    }
    Ok(())
}

async fn fetch_all_keys(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
    include_revoked: bool,
) -> Result<Vec<KeyInfo>, u8> {
    let mut after: Option<String> = None;
    let mut all_keys: Vec<KeyInfo> = Vec::new();
    loop {
        let req = KeyListRequest {
            after: after.clone(),
            limit: None,
            include_revoked,
        };
        let page = retry_admin(
            client,
            global,
            cmd,
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.key_list(&req).await,
        )
        .await?;
        all_keys.extend(page.keys);
        if page.next_cursor.is_none() || page.next_cursor == after {
            break;
        }
        after = page.next_cursor;
    }
    Ok(all_keys)
}

async fn run_key_add(global: &GlobalOpts, args: KeyAddArgs) -> u8 {
    let mut req = KeyAddRequest {
        key: args.pubkey,
        permissions: args.perms,
        name: args.name,
        expect: None,
        dry_run: args.dry_run,
    };
    let parsed = match req.parse_and_validate() {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("autobus key add: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "key add").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    // Include revoked keys when reading the key's last changed_slot so re-adding
    // a previously revoked key pins its real slot instead of hitting Changed.
    let keys = match fetch_all_keys(&mut client, global, "key add", op_timeout, true).await {
        Ok(keys) => keys,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = keys
        .iter()
        .find(|k| k.key == parsed.encoded_key)
        .map_or(0, |k| k.changed_slot);
    req.expect = Some(expect);

    let resp = match retry_admin(
        &mut client,
        global,
        "key add",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.add_key(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("key add", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_key_add_text(out, &resp)
        }
    })
}

async fn run_key_revoke(global: &GlobalOpts, args: KeyRevokeArgs) -> u8 {
    let mut req = KeyRevokeRequest {
        key: args.pubkey,
        expect: None,
        dry_run: args.dry_run,
    };
    let parsed = match req.parse_and_validate() {
        Ok(parsed) => parsed,
        Err(msg) => {
            eprintln!("autobus key revoke: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let client_config = match build_client_config(global) {
        Ok(cfg) => cfg,
        Err((code, msg)) => {
            eprintln!("autobus key revoke: {msg}");
            return code;
        }
    };
    let caller_key = client_config.seed.client_key();
    let op_timeout = client_config.request_timeout;

    let is_self_revoke = parsed.key == caller_key;
    if is_self_revoke {
        if args.dry_run {
            eprintln!(
                "autobus key revoke: WARNING: {} is the key this command runs under; without --dry-run, revoking it will close this session and remove your access",
                parsed.encoded_key
            );
        } else {
            eprintln!(
                "autobus key revoke: WARNING: revoking {} which is the key this command runs under; this session will be closed once the change applies",
                parsed.encoded_key
            );
        }
    }

    let mut client = match Client::connect(client_config).await {
        Ok(client) => client,
        Err(err) => return report_client_error("key revoke", err),
    };

    let keys = match fetch_all_keys(&mut client, global, "key revoke", op_timeout, true).await {
        Ok(keys) => keys,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expect = keys
        .iter()
        .find(|k| k.key == parsed.encoded_key)
        .map_or(0, |k| k.changed_slot);
    req.expect = Some(expect);

    let (resp, closed_by_self_revoke) = match retry_admin_raw(
        &mut client,
        global,
        "key revoke",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.revoke_key(&req).await,
    )
    .await
    {
        Ok(resp) => (resp, false),
        Err(ClientError::Auth(_)) if is_self_revoke && !args.dry_run => (
            KeyRevokeResponse {
                dry_run: false,
                key: parsed.encoded_key,
                expect,
                changed_slot: None,
            },
            true,
        ),
        Err(err) => {
            client.close().await;
            return report_client_error("key revoke", err);
        }
    };
    client.close().await;

    write_stdout("key revoke", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else if closed_by_self_revoke {
            writeln!(
                out,
                "key {} revoked (session closed by server; expect_slot={})",
                resp.key, resp.expect
            )
        } else {
            write_key_revoke_text(out, &resp)
        }
    })
}

async fn run_token_revoke(global: &GlobalOpts, args: TokenRevokeArgs) -> u8 {
    let req = TokenRevokeRequest {
        token_id: args.token_id,
        dry_run: args.dry_run,
    };
    if let Err(msg) = req.parse_and_validate() {
        eprintln!("autobus token revoke: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "token revoke").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let resp = match retry_admin(
        &mut client,
        global,
        "token revoke",
        op_timeout,
        write_retry_policy(args.dry_run),
        async |c| c.revoke_token(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    client.close().await;

    write_stdout("token revoke", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            write_token_revoke_text(out, &resp)
        }
    })
}

async fn run_token_list(global: &GlobalOpts, args: TokenListArgs) -> u8 {
    if let Some(0) = args.limit {
        eprintln!("autobus token list: --limit must be at least 1");
        return EXIT_INVALID_ARG;
    }
    if let Some(ref cursor) = args.after
        && parse_lower_hex::<16>(cursor).is_none()
    {
        eprintln!("autobus token list: invalid --after cursor {cursor:?}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "token list").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after = args.after;
    let mut remaining = args.limit;
    let mut all_tokens: Vec<TokenInfo> = Vec::new();
    let mut applied_slot;
    let mut registry_time_ms;
    let mut next_cursor;

    loop {
        let req = TokenListRequest {
            after: after.clone(),
            limit: remaining,
        };
        let page = match retry_admin(
            &mut client,
            global,
            "token list",
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.token_list(&req).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };

        applied_slot = page.applied_slot;
        registry_time_ms = page.registry_time_ms;
        let count = u32::try_from(page.tokens.len()).unwrap_or(u32::MAX);
        all_tokens.extend(page.tokens);
        next_cursor = page.next_cursor;

        if next_cursor.is_none() || next_cursor == after {
            break;
        }
        if let Some(rem) = remaining {
            let left = rem.saturating_sub(count);
            if left == 0 {
                break;
            }
            remaining = Some(left);
        }
        after = next_cursor.clone();
    }

    client.close().await;

    let combined = TokenListResponse {
        applied_slot,
        registry_time_ms,
        tokens: all_tokens,
        next_cursor,
    };
    write_stdout("token list", |out| {
        if global.json {
            write_json_line(out, &combined)
        } else {
            write_token_list_text(out, &combined)
        }
    })
}

async fn run_key_list(global: &GlobalOpts, args: KeyListArgs) -> u8 {
    if let Some(0) = args.limit {
        eprintln!("autobus key list: --limit must be at least 1");
        return EXIT_INVALID_ARG;
    }
    if let Some(ref cursor) = args.after
        && decode_user_public_key(cursor).is_err()
    {
        eprintln!("autobus key list: invalid --after cursor {cursor:?}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "key list").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let mut after = args.after;
    let mut remaining = args.limit;
    let mut all_keys: Vec<KeyInfo> = Vec::new();
    let mut applied_slot;
    let mut next_cursor;

    loop {
        let req = KeyListRequest {
            after: after.clone(),
            limit: remaining,
            include_revoked: args.all,
        };
        let page = match retry_admin(
            &mut client,
            global,
            "key list",
            op_timeout,
            RetryPolicy::Standard,
            async |c| c.key_list(&req).await,
        )
        .await
        {
            Ok(page) => page,
            Err(code) => {
                client.close().await;
                return code;
            }
        };

        applied_slot = page.applied_slot;
        let count = u32::try_from(page.keys.len()).unwrap_or(u32::MAX);
        all_keys.extend(page.keys);
        next_cursor = page.next_cursor;

        if next_cursor.is_none() || next_cursor == after {
            break;
        }
        if let Some(rem) = remaining {
            let left = rem.saturating_sub(count);
            if left == 0 {
                break;
            }
            remaining = Some(left);
        }
        after = next_cursor.clone();
    }

    client.close().await;

    let combined = KeyListResponse {
        applied_slot,
        keys: all_keys,
        next_cursor,
    };
    write_stdout("key list", |out| {
        if global.json {
            write_json_line(out, &combined)
        } else {
            write_key_list_text(out, &combined)
        }
    })
}

async fn run_token_create(global: &GlobalOpts, args: TokenCreateArgs) -> u8 {
    let ttl = match parse_duration(&args.ttl) {
        Ok(d) if !d.is_zero() => d,
        Ok(_) => {
            eprintln!("autobus token create: --ttl must be greater than zero");
            return EXIT_INVALID_ARG;
        }
        Err(err) => {
            eprintln!("autobus token create: invalid --ttl: {err}");
            return EXIT_INVALID_ARG;
        }
    };
    let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
    if ttl_ms > autobus_core::registry::MAX_TOKEN_LIFE_MS {
        eprintln!(
            "autobus token create: --ttl exceeds the maximum token lifetime of {} ({} ms)",
            format_duration_ms(autobus_core::registry::MAX_TOKEN_LIFE_MS),
            autobus_core::registry::MAX_TOKEN_LIFE_MS
        );
        return EXIT_INVALID_ARG;
    }

    if args.uses == 0 {
        eprintln!("autobus token create: --uses must be at least 1");
        return EXIT_INVALID_ARG;
    }

    let roles = match parse_roles(&args.roles) {
        Ok(r) => r,
        Err(msg) => {
            eprintln!("autobus token create: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let (mut client, op_timeout) = match connect_admin_client(global, "token create").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let Some(cluster_str) = client.cluster_id() else {
        eprintln!("autobus token create: server INFO omitted cluster_id");
        client.close().await;
        return EXIT_ERR;
    };
    let Some(cluster_bytes) = parse_lower_hex::<16>(cluster_str) else {
        eprintln!("autobus token create: invalid server cluster_id {cluster_str:?}");
        client.close().await;
        return EXIT_ERR;
    };
    let cluster = ClusterId(cluster_bytes);

    // Read registry_time_ms once before creating the request so every retry of
    // this invocation sends the exact same fixed expires_ms.
    let info = match fetch_cluster_info(&mut client, global, "token create", op_timeout).await {
        Ok(info) => info,
        Err(code) => {
            client.close().await;
            return code;
        }
    };
    let expires_ms = info.registry_time_ms.saturating_add(ttl_ms);

    let mut token_bytes = [0u8; 16];
    let mut secret_bytes = [0u8; 32];
    if let Err(err) =
        getrandom::fill(&mut token_bytes).and_then(|()| getrandom::fill(&mut secret_bytes))
    {
        eprintln!("autobus token create: failed to generate random token: {err}");
        client.close().await;
        return EXIT_ERR;
    }
    let join_token = JoinToken {
        cluster,
        token: TokenId(token_bytes),
        secret: secret_bytes,
    };

    // Only the canonical SHA-256 digest crosses the wire; the plaintext secret
    // stays local and is printed once on stdout.
    let req = TokenCreateRequest::from_join_token(&join_token, expires_ms, args.uses, roles);

    let resp = match retry_admin_raw(
        &mut client,
        global,
        "token create",
        op_timeout,
        RetryPolicy::Mutate,
        async |c| c.create_token(&req).await,
    )
    .await
    {
        Ok(resp) => resp,
        Err(ClientError::Server(env))
            if env.error.reason == "token_expired" || env.error.reason == "token_refused" =>
        {
            if env.error.description.ends_with(UNCERTAIN_TRY_WARNING) {
                eprintln!(
                    "autobus token create: token expiry ({expires_ms} ms) had already passed when the command applied; {UNCERTAIN_TRY_WARNING}"
                );
            } else {
                eprintln!(
                    "autobus token create: token expiry ({expires_ms} ms) had already passed when the command applied"
                );
            }
            client.close().await;
            return EXIT_ERR;
        }
        Err(err) => {
            client.close().await;
            return report_client_error("token create", err);
        }
    };
    client.close().await;

    write_stdout("token create", |out| {
        if global.json {
            let payload = TokenCreateJsonOutput {
                token: join_token.to_string(),
                token_id: resp.token_id,
                expires_ms: resp.expires_ms,
                uses: resp.uses,
                roles: roles_to_strings(roles),
            };
            write_json_line(out, &payload)
        } else {
            writeln!(out, "{join_token}")
        }
    })
}

async fn connect_admin_client(global: &GlobalOpts, cmd: &str) -> Result<(Client, Duration), u8> {
    let client_config = match build_client_config(global) {
        Ok(cfg) => cfg,
        Err((code, msg)) => {
            eprintln!("autobus {cmd}: {msg}");
            return Err(code);
        }
    };
    let op_timeout = client_config.request_timeout;
    match Client::connect(client_config).await {
        Ok(client) => Ok((client, op_timeout)),
        Err(err) => Err(report_client_error(cmd, err)),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetryPolicy {
    /// Read-only or `--dry-run` call: retries retryable server errors,
    /// disconnects, and timeouts without mutating cluster state.
    Standard,
    /// Mutating command without a pinned slot (idempotent by request/token ID):
    /// does not retry `unknown_outcome`, but warns if every try gets no answer.
    Mutate,
    /// Mutating command pinning `expect` or `requested_slot` across retries: also
    /// retries `unknown_outcome`, warns if time runs out or no answer arrives,
    /// and qualifies `changed` / `change_pending` after an uncertain try.
    PinnedSlot,
}

impl RetryPolicy {
    fn is_mutating(self) -> bool {
        matches!(self, Self::Mutate | Self::PinnedSlot)
    }
}

fn write_retry_policy(dry_run: bool) -> RetryPolicy {
    if dry_run {
        RetryPolicy::Standard
    } else {
        RetryPolicy::PinnedSlot
    }
}

pub(crate) async fn fetch_cluster_info(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
) -> Result<ClusterInfoResponse, u8> {
    retry_admin(
        client,
        global,
        cmd,
        op_timeout,
        RetryPolicy::Standard,
        async |c| c.cluster_info().await,
    )
    .await
}

pub(crate) async fn retry_admin<T, F>(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
    policy: RetryPolicy,
    call: F,
) -> Result<T, u8>
where
    F: AsyncFnMut(&Client) -> Result<T, ClientError>,
{
    retry_admin_raw(client, global, cmd, op_timeout, policy, call)
        .await
        .map_err(|err| report_client_error(cmd, err))
}

const UNCERTAIN_TRY_WARNING: &str = "an earlier try of this command got no clear answer and may have made the change: look before you try again";

fn finish_timeout_error(mut env: ErrorEnvelope, had_uncertain_try: bool) -> ClientError {
    if had_uncertain_try {
        env.error.reason = "unknown_outcome".to_owned();
        env.error.retryable = false;
        env.error.description = format!(
            "timed out; last response: {}; a try got no clear answer, so the change may have been made: look before you try again",
            env.error.description
        );
    } else {
        env.error.description = format!("timed out; last response: {}", env.error.description);
    }
    ClientError::Server(env)
}

fn finish_no_answer_error(err: ClientError) -> ClientError {
    let mut env =
        ErrorEnvelope::from_admin_error(autobus_core::ingress::AdminError::UnknownOutcome);
    env.error.description = format!(
        "{err}; no answer arrived, so the change may have been made: look before you try again"
    );
    ClientError::Server(env)
}

fn finish_refusal_after_uncertain(cmd: &str, err: ClientError) -> ClientError {
    match err {
        ClientError::Server(mut env) => {
            if env.error.reason == "changed" {
                env.error.reason = "changed_after_uncertain".to_owned();
                env.error.description = match env.error.current_slot {
                    Some(slot) => {
                        format!("state changed (current slot is {slot}); {UNCERTAIN_TRY_WARNING}")
                    }
                    None => format!("state changed; {UNCERTAIN_TRY_WARNING}"),
                };
            } else if env.error.reason == "change_pending"
                && matches!(cmd, "node promote" | "node demote")
            {
                env.error.description = format!(
                    "{}; an earlier try of this command got no clear answer and may have started this voter change: look before you try again",
                    env.error.description
                );
            } else {
                env.error.description =
                    format!("{}; {UNCERTAIN_TRY_WARNING}", env.error.description);
            }
            ClientError::Server(env)
        }
        ClientError::Auth(msg) => ClientError::Auth(format!("{msg}; {UNCERTAIN_TRY_WARNING}")),
        ClientError::Config(msg) => ClientError::Config(format!("{msg}; {UNCERTAIN_TRY_WARNING}")),
        ClientError::ServerErr(msg) => {
            ClientError::ServerErr(format!("{msg}; {UNCERTAIN_TRY_WARNING}"))
        }
        ClientError::ServiceUnavailable(msg) => {
            ClientError::ServiceUnavailable(format!("{msg}; {UNCERTAIN_TRY_WARNING}"))
        }
        ClientError::Protocol(msg) => {
            ClientError::Protocol(format!("{msg}; {UNCERTAIN_TRY_WARNING}"))
        }
        other => {
            let mut env =
                ErrorEnvelope::from_admin_error(autobus_core::ingress::AdminError::UnknownOutcome);
            env.error.description = format!("{other}; {UNCERTAIN_TRY_WARNING}");
            ClientError::Server(env)
        }
    }
}

const DEFAULT_COMPARE_WAIT: Duration = Duration::from_secs(15);
const COMPARE_POLL_INTERVAL: Duration = Duration::from_secs(1);

fn uncompared_last_copy_nodes(err: &ClientError) -> Option<Vec<u64>> {
    let ClientError::Server(env) = err else {
        return None;
    };
    if env.error.reason != "unsafe" {
        return None;
    }
    let concerns = env.error.concerns.as_deref()?;
    let mut nodes = BTreeSet::new();
    for concern in concerns {
        if (concern.kind == "takes_last_copy" || concern.kind == "hides_last_copy")
            && !concern.uncompared_nodes.is_empty()
        {
            nodes.extend(concern.uncompared_nodes.iter().copied());
        }
    }
    (!nodes.is_empty()).then(|| nodes.into_iter().collect())
}

fn is_bare_last_copy_refusal(err: &ClientError) -> bool {
    let ClientError::Server(env) = err else {
        return false;
    };
    if env.error.reason != "unsafe" {
        return false;
    }
    let Some(concerns) = env.error.concerns.as_deref() else {
        return false;
    };
    concerns.iter().any(|concern| {
        (concern.kind == "takes_last_copy" || concern.kind == "hides_last_copy")
            && concern.uncompared_nodes.is_empty()
            && concern.lacking_nodes.is_empty()
    })
}

fn format_node_list(nodes: &[u64]) -> String {
    if let [only] = nodes {
        format!("node {only}")
    } else {
        let joined = nodes
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        format!("nodes {joined}")
    }
}

async fn retry_admin_waiting_for_compare<T, F>(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
    compare_wait: Duration,
    policy: RetryPolicy,
    mut call: F,
) -> Result<T, ClientError>
where
    F: AsyncFnMut(&Client) -> Result<T, ClientError>,
{
    let deadline = Instant::now() + compare_wait;
    let mut announced = false;
    let mut final_try = false;
    let mut confirmed_bare_last_copy = false;
    loop {
        match retry_admin_raw(client, global, cmd, op_timeout, policy, async |c| {
            call(c).await
        })
        .await
        {
            Ok(resp) => return Ok(resp),
            Err(err) => {
                if let Some(uncompared) = uncompared_last_copy_nodes(&err) {
                    confirmed_bare_last_copy = false;
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if final_try || remaining.is_zero() {
                        return Err(err);
                    }
                    if !announced {
                        announced = true;
                        let who = format_node_list(&uncompared);
                        let what = if uncompared.len() == 1 {
                            "what it holds"
                        } else {
                            "what they hold"
                        };
                        eprintln!("autobus {cmd}: waiting for {who} to finish comparing {what}...");
                    }
                    let sleep_for = if remaining <= COMPARE_POLL_INTERVAL {
                        final_try = true;
                        remaining
                    } else {
                        COMPARE_POLL_INTERVAL
                    };
                    tokio::time::sleep(sleep_for).await;
                    continue;
                }
                if is_bare_last_copy_refusal(&err) && !confirmed_bare_last_copy {
                    // The registry refusal can predate the view that found both
                    // lists empty (a peer finished comparing or mending in
                    // between); ask once more immediately before reporting it.
                    confirmed_bare_last_copy = true;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

async fn retry_admin_raw<T, F>(
    client: &mut Client,
    global: &GlobalOpts,
    cmd: &str,
    op_timeout: Duration,
    policy: RetryPolicy,
    mut call: F,
) -> Result<T, ClientError>
where
    F: AsyncFnMut(&Client) -> Result<T, ClientError>,
{
    retry_with_policy(
        op_timeout,
        policy,
        global.verbose,
        cmd,
        async |needs_reconnect| {
            if needs_reconnect && let Err(err @ ClientError::Auth(_)) = client.reconnect().await {
                return Err(err);
            }
            call(client).await
        },
    )
    .await
}

async fn retry_with_policy<T, F>(
    op_timeout: Duration,
    policy: RetryPolicy,
    verbose: bool,
    cmd: &str,
    mut attempt_call: F,
) -> Result<T, ClientError>
where
    F: AsyncFnMut(bool) -> Result<T, ClientError>,
{
    let start = Instant::now();
    let mut attempt: u32 = 0;
    let mut needs_reconnect = false;
    let mut last_server_err: Option<ErrorEnvelope> = None;
    let mut had_uncertain_try = false;
    loop {
        let res = attempt_call(needs_reconnect).await;
        needs_reconnect = false;
        match res {
            Ok(resp) => return Ok(resp),
            Err(ClientError::Server(env))
                if env.error.retryable
                    || (policy == RetryPolicy::PinnedSlot
                        && env.error.reason == "unknown_outcome") =>
            {
                if policy == RetryPolicy::PinnedSlot && env.error.reason == "unknown_outcome" {
                    had_uncertain_try = true;
                }
                if start.elapsed() >= op_timeout {
                    return Err(if had_uncertain_try {
                        finish_timeout_error(env, true)
                    } else {
                        ClientError::Server(env)
                    });
                }
                last_server_err = Some(env.clone());
                attempt = attempt.saturating_add(1);
                if verbose {
                    if policy == RetryPolicy::PinnedSlot && env.error.reason == "unknown_outcome" {
                        eprintln!(
                            "autobus {cmd}: retrying with same slot after {} ({})",
                            env.error.code, env.error.description
                        );
                    } else {
                        eprintln!(
                            "autobus {cmd}: retrying after {} ({})",
                            env.error.code, env.error.description
                        );
                    }
                }
                if attempt >= 2 {
                    needs_reconnect = true;
                }
                let rem = op_timeout.saturating_sub(start.elapsed());
                if rem.is_zero() {
                    return Err(finish_timeout_error(
                        last_server_err.expect("last_server_err stored"),
                        had_uncertain_try,
                    ));
                }
                let delay = Duration::from_millis((50u64 << attempt.min(5)).min(1_000));
                tokio::time::sleep(delay.min(rem)).await;
                if start.elapsed() >= op_timeout {
                    return Err(finish_timeout_error(
                        last_server_err.expect("last_server_err stored"),
                        had_uncertain_try,
                    ));
                }
            }
            Err(err @ (ClientError::Disconnected(_) | ClientError::Timeout)) => {
                if policy.is_mutating() {
                    had_uncertain_try = true;
                }
                if start.elapsed() >= op_timeout {
                    return Err(match last_server_err {
                        Some(env) => finish_timeout_error(env, had_uncertain_try),
                        None if had_uncertain_try => finish_no_answer_error(err),
                        None => err,
                    });
                }
                attempt = attempt.saturating_add(1);
                needs_reconnect = true;
                let rem = op_timeout.saturating_sub(start.elapsed());
                if rem.is_zero() {
                    return Err(match last_server_err {
                        Some(env) => finish_timeout_error(env, had_uncertain_try),
                        None if had_uncertain_try => finish_no_answer_error(err),
                        None => err,
                    });
                }
                let delay = Duration::from_millis((50u64 << attempt.min(5)).min(1_000));
                tokio::time::sleep(delay.min(rem)).await;
                if start.elapsed() >= op_timeout {
                    return Err(match last_server_err {
                        Some(env) => finish_timeout_error(env, had_uncertain_try),
                        None if had_uncertain_try => finish_no_answer_error(err),
                        None => err,
                    });
                }
            }
            Err(err) if had_uncertain_try => {
                return Err(finish_refusal_after_uncertain(cmd, err));
            }
            Err(err) => return Err(err),
        }
    }
}

fn format_duration_ms(ms: u64) -> String {
    if ms == 0 {
        return "0ms".to_owned();
    }
    let mut rem = ms;
    let mut out = String::new();
    for (unit, scale) in [
        ("d", 86_400_000u64),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1_000),
        ("ms", 1),
    ] {
        let count = rem / scale;
        if count > 0 {
            out.push_str(&format!("{count}{unit}"));
            rem %= scale;
        }
    }
    out
}

fn format_byte_size(bytes: u64) -> String {
    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    const KIB: u64 = 1024;
    if bytes == 0 {
        "0B".to_owned()
    } else if bytes.is_multiple_of(GIB) {
        format!("{}GiB", bytes / GIB)
    } else if bytes.is_multiple_of(MIB) {
        format!("{}MiB", bytes / MIB)
    } else if bytes.is_multiple_of(KIB) {
        format!("{}KiB", bytes / KIB)
    } else {
        format!("{bytes}B")
    }
}

fn write_config_get_text(
    out: &mut impl Write,
    configured_slot: u64,
    s: &ClusterSettingsInfo,
) -> io::Result<()> {
    writeln!(out, "configured_slot: {configured_slot}")?;
    writeln!(out, "replication: {}", s.replication)?;
    writeln!(out, "retention: {}", format_duration_ms(s.retention_ms))?;
    writeln!(
        out,
        "dedup-window: {}",
        format_duration_ms(s.dedup_window_ms)
    )?;
    writeln!(
        out,
        "liveness-interval: {}",
        format_duration_ms(s.liveness_interval_ms)
    )?;
    writeln!(
        out,
        "tick-interval: {}",
        format_duration_ms(s.tick_interval_ms)
    )?;
    writeln!(
        out,
        "node-timeout: {}",
        format_duration_ms(s.node_timeout_ms)
    )?;
    writeln!(
        out,
        "store-timeout: {}",
        format_duration_ms(s.store_timeout_ms)
    )?;
    writeln!(
        out,
        "reseat-cooldown: {}",
        format_duration_ms(s.reseat_cooldown_ms)
    )?;
    writeln!(
        out,
        "follow-interval: {}",
        format_duration_ms(s.follow_interval_ms)
    )?;
    writeln!(
        out,
        "max-tick-delta: {}",
        format_duration_ms(s.max_tick_delta_ms)
    )?;
    writeln!(
        out,
        "placement-holddown: {}",
        format_duration_ms(s.placement_holddown_ms)
    )?;
    writeln!(out, "trickle-rebalance-rate: {}", s.trickle_rebalance_rate)?;
    writeln!(
        out,
        "recovery-takeover-timeout: {}",
        format_duration_ms(s.recovery_takeover_timeout_ms)
    )?;
    writeln!(
        out,
        "fresh-dial-interval: {}",
        format_duration_ms(s.fresh_dial_interval_ms)
    )?;
    writeln!(
        out,
        "lag-reply-budget: {}",
        format_duration_ms(s.lag_reply_budget_ms)
    )?;
    writeln!(
        out,
        "seal-clean-wait: {}",
        format_duration_ms(s.seal_clean_wait_ms)
    )?;
    writeln!(out, "max-planned-moves: {}", s.max_planned_moves)?;
    writeln!(out, "max-stalled-moves: {}", s.max_stalled_moves)?;
    writeln!(
        out,
        "unrecovered-write-cap-bytes: {}",
        format_byte_size(s.unrecovered_write_cap_bytes)
    )?;
    writeln!(
        out,
        "unrecovered-write-cap-age: {}",
        format_duration_ms(s.unrecovered_write_cap_age_ms)
    )?;
    Ok(())
}

fn write_config_set_text(out: &mut impl Write, resp: &ConfigSetResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(out, "config would update (expect_slot={})", resp.expect)?;
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "config updated (changed_slot={slot}, expect_slot={})",
            resp.expect
        )?;
    } else {
        writeln!(out, "config updated (expect_slot={})", resp.expect)?;
    }
    if let Some(note) = &resp.note {
        writeln!(out, "note: {note}")?;
    }
    Ok(())
}

fn write_node_update_text(out: &mut impl Write, resp: &NodeUpdateResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} would be updated (expect_slot={})",
            resp.node, resp.expect
        )
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "node {} updated (changed_slot={slot}, expect_slot={})",
            resp.node, resp.expect
        )
    } else {
        writeln!(
            out,
            "node {} updated (expect_slot={})",
            resp.node, resp.expect
        )
    }
}

fn write_node_roles_text(out: &mut impl Write, resp: &NodeRolesResponse) -> io::Result<()> {
    let roles = resp.roles.join(",");
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} roles would become: {roles} (expect_slot={})",
            resp.node, resp.expect
        )
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "node {} roles updated: {roles} (changed_slot={slot}, expect_slot={})",
            resp.node, resp.expect
        )
    } else {
        writeln!(
            out,
            "node {} roles updated: {roles} (expect_slot={})",
            resp.node, resp.expect
        )
    }
}

fn write_key_add_text(out: &mut impl Write, resp: &KeyAddResponse) -> io::Result<()> {
    let perms = resp.permissions.join(",");
    let name_suffix = resp
        .name
        .as_deref()
        .map_or_else(String::new, |n| format!(" name={n}"));
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "key {} permissions would become: {perms}{name_suffix} (expect_slot={})",
            resp.key, resp.expect
        )
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "key {} updated: permissions={perms}{name_suffix} (changed_slot={slot}, expect_slot={})",
            resp.key, resp.expect
        )
    } else {
        writeln!(
            out,
            "key {} updated: permissions={perms}{name_suffix} (expect_slot={})",
            resp.key, resp.expect
        )
    }
}

fn write_key_revoke_text(out: &mut impl Write, resp: &KeyRevokeResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "key {} would be revoked (expect_slot={})",
            resp.key, resp.expect
        )
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "key {} revoked (changed_slot={slot}, expect_slot={})",
            resp.key, resp.expect
        )
    } else {
        writeln!(
            out,
            "key {} revoked (expect_slot={})",
            resp.key, resp.expect
        )
    }
}

fn write_token_revoke_text(out: &mut impl Write, resp: &TokenRevokeResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(out, "token {} would be revoked", resp.token_id)
    } else {
        writeln!(out, "token {} revoked", resp.token_id)
    }
}

fn write_shard_rebalance_text(
    out: &mut impl Write,
    resp: &ShardRebalanceResponse,
) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "shard rebalance would start (expect_slot={})",
            resp.expect
        )
    } else if let Some(slot) = resp.started_slot {
        writeln!(
            out,
            "shard rebalance started (started_slot={slot}, expect_slot={})",
            resp.expect
        )
    } else {
        writeln!(out, "shard rebalance started (expect_slot={})", resp.expect)
    }
}

fn write_node_drain_text(
    out: &mut impl Write,
    resp: &NodeDrainResponse,
    shards_to_give_up: Option<u32>,
) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} would drain (expect_slot={})",
            resp.node, resp.expect
        )?;
    } else {
        match resp.changed_slot {
            Some(slot) => writeln!(
                out,
                "node {} draining (changed_slot={slot}, expect_slot={})",
                resp.node, resp.expect
            )?,
            None => writeln!(
                out,
                "node {} draining (expect_slot={})",
                resp.node, resp.expect
            )?,
        }
        match shards_to_give_up {
            Some(1) => writeln!(
                out,
                "1 shard still has to leave node {}; check progress with: autobus node list",
                resp.node
            )?,
            Some(n) => writeln!(
                out,
                "{n} shards still have to leave node {}; check progress with: autobus node list",
                resp.node
            )?,
            None => writeln!(out, "check drain progress with: autobus node list")?,
        }
    }
    Ok(())
}

fn write_node_undrain_text(out: &mut impl Write, resp: &NodeUndrainResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} would undrain (expect_slot={})",
            resp.node, resp.expect
        )
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "node {} active (changed_slot={slot}, expect_slot={})",
            resp.node, resp.expect
        )
    } else {
        writeln!(
            out,
            "node {} active (expect_slot={})",
            resp.node, resp.expect
        )
    }
}

fn write_node_block_text(
    out: &mut impl Write,
    resp: &NodeBlockResponse,
    voter_note: Option<&str>,
) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} would be blocked (expect_slot={})",
            resp.node, resp.expect
        )?;
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "node {} blocked (changed_slot={slot}, expect_slot={})",
            resp.node, resp.expect
        )?;
    } else {
        writeln!(
            out,
            "node {} blocked (expect_slot={})",
            resp.node, resp.expect
        )?;
    }
    if let Some(note) = voter_note {
        writeln!(out, "note: {note}")?;
    }
    Ok(())
}

fn write_node_unblock_text(out: &mut impl Write, resp: &NodeUnblockResponse) -> io::Result<()> {
    if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "node {} active (changed_slot={slot}, expect_slot={})",
            resp.node, resp.expect
        )
    } else {
        writeln!(
            out,
            "node {} active (expect_slot={})",
            resp.node, resp.expect
        )
    }
}

fn write_node_remove_text(out: &mut impl Write, resp: &NodeRemoveResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} would be removed permanently (expect_slot={})",
            resp.node, resp.expect
        )
    } else if let Some(slot) = resp.changed_slot {
        writeln!(
            out,
            "node {} removed permanently (changed_slot={slot}, expect_slot={})",
            resp.node, resp.expect
        )
    } else {
        writeln!(
            out,
            "node {} removed permanently (expect_slot={})",
            resp.node, resp.expect
        )
    }
}

fn write_node_promote_text(out: &mut impl Write, resp: &NodePromoteResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "voter_replicas would become: {} (expect_slot={})",
            join_u32(&resp.voter_replicas),
            resp.expect
        )
    } else {
        writeln!(out, "voter_replicas: {}", join_u32(&resp.voter_replicas))
    }
}

fn write_node_demote_text(out: &mut impl Write, resp: &NodeDemoteResponse) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "node {} would be demoted; voter_replicas would become: {} (expect_slot={})",
            resp.node,
            join_u32(&resp.voter_replicas),
            resp.expect
        )
    } else {
        writeln!(
            out,
            "node {} demotion recorded; voter_replicas: {} (expect_slot={})",
            resp.node,
            join_u32(&resp.voter_replicas),
            resp.expect
        )
    }
}

fn write_cluster_cancel_voters_text(
    out: &mut impl Write,
    resp: &ClusterCancelVotersResponse,
) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "pending voter change at slot {} would be cancelled",
            resp.requested_slot
        )
    } else {
        writeln!(
            out,
            "voter change at slot {} cancelled",
            resp.requested_slot
        )
    }
}

fn write_cluster_admit_clients_review_text(
    out: &mut impl Write,
    info: &ClusterInfoResponse,
    keys: &[KeyInfo],
    nodes: &[NodeInfo],
) -> io::Result<()> {
    let gen_str = info.active_generation.as_deref().unwrap_or("-");
    writeln!(
        out,
        "autobus cluster admit-clients: review required before admitting clients (nothing was proposed):"
    )?;
    writeln!(out, "  generation: {gen_str}")?;
    if info.admins_only {
        writeln!(out, "  clients: admins only")?;
    } else {
        writeln!(out, "  clients: already admitted")?;
    }
    writeln!(out, "  active_tokens: {}", info.active_tokens)?;
    writeln!(
        out,
        "  WARNING: keys revoked, blocks added, or other administrative changes made shortly before the disaster may be back or missing from this snapshot; recheck before admitting clients."
    )?;
    let active_keys: Vec<&KeyInfo> = keys.iter().filter(|k| !k.permissions.is_empty()).collect();
    if active_keys.is_empty() {
        writeln!(out, "  client_keys (0): none")?;
    } else {
        writeln!(out, "  client_keys ({}):", active_keys.len())?;
        for k in active_keys {
            let perms = k.permissions.join(",");
            match &k.name {
                Some(name) if !name.is_empty() => {
                    writeln!(out, "    {}  {perms}  ({name})", k.key)?
                }
                _ => writeln!(out, "    {}  {perms}", k.key)?,
            }
        }
    }
    let blocked: Vec<&NodeInfo> = nodes.iter().filter(|n| n.state == "blocked").collect();
    if blocked.is_empty() {
        writeln!(out, "  blocked_nodes (0): none")?;
    } else {
        writeln!(out, "  blocked_nodes ({}):", blocked.len())?;
        for n in blocked {
            let tag = if n.destroyed { "destroyed" } else { "blocked" };
            writeln!(out, "    node {} ({tag})", n.node_id)?;
        }
    }
    writeln!(
        out,
        "To admit clients for this generation, re-run with:\n  autobus cluster admit-clients --generation {gen_str} --yes"
    )
}

fn write_cluster_admit_clients_text(
    out: &mut impl Write,
    resp: &ClusterAdmitClientsResponse,
) -> io::Result<()> {
    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        writeln!(
            out,
            "clients would be admitted for generation {}",
            resp.generation
        )
    } else {
        writeln!(out, "clients admitted for generation {}", resp.generation)
    }
}

fn write_cluster_upgrade_finalize_text(
    out: &mut impl Write,
    resp: &ClusterUpgradeFinalizeResponse,
) -> io::Result<()> {
    let highest_version = resp
        .nodes
        .iter()
        .filter(|n| n.counts)
        .filter_map(|n| n.max_cluster_version)
        .max()
        .unwrap_or(resp.current_version)
        .max(resp.current_version);
    let blockers: Vec<String> = resp
        .nodes
        .iter()
        .filter(|n| n.blocking)
        .map(|n| match n.max_cluster_version {
            None => format!("node {} has never started", n.node_id),
            Some(_) if highest_version > resp.current_version => {
                format!("node {} cannot follow version {highest_version}", n.node_id)
            }
            Some(v) => format!("node {} supports only version {v}", n.node_id),
        })
        .collect();

    if resp.dry_run {
        writeln!(out, "dry run: nothing was changed")?;
        if resp.target_version > resp.current_version {
            writeln!(
                out,
                "cluster_version: {} -> {} (would advance; once finalized there is no way back and older binaries will stop)",
                resp.current_version, resp.target_version
            )?;
        } else if !blockers.is_empty() {
            writeln!(
                out,
                "cluster_version: {} (not switched: {})",
                resp.current_version,
                blockers.join(", ")
            )?;
        } else {
            writeln!(
                out,
                "cluster_version: {} (nothing to do)",
                resp.current_version
            )?;
        }
    } else if resp.changed {
        writeln!(
            out,
            "cluster_version: {} -> {} (finalized; there is no way back and older binaries will stop)",
            resp.current_version, resp.target_version
        )?;
    } else if !blockers.is_empty() {
        writeln!(
            out,
            "cluster_version: {} (not switched: {})",
            resp.current_version,
            blockers.join(", ")
        )?;
    } else {
        writeln!(
            out,
            "cluster_version: {} (nothing to do)",
            resp.current_version
        )?;
    }

    writeln!(
        out,
        "NODE\tSTATE\tUP\tBINARY\tMAX_VERSION\tCOUNTS\tBLOCKING"
    )?;
    for n in &resp.nodes {
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            n.node_id,
            n.state,
            if n.up { "yes" } else { "no" },
            n.binary_version.as_deref().unwrap_or("-"),
            n.max_cluster_version
                .map_or_else(|| "-".to_owned(), |v| v.to_string()),
            if n.counts { "yes" } else { "no" },
            if n.blocking { "yes" } else { "no" },
        )?;
    }
    Ok(())
}

fn write_stdout(cmd: &str, f: impl FnOnce(&mut io::StdoutLock<'_>) -> io::Result<()>) -> u8 {
    let mut stdout = io::stdout().lock();
    if let Err(err) = f(&mut stdout).and_then(|()| stdout.flush()) {
        eprintln!("autobus {cmd}: stdout write failed: {err}");
        return EXIT_ERR;
    }
    EXIT_OK
}

fn write_json_line<T: Serialize>(out: &mut impl Write, value: &T) -> io::Result<()> {
    serde_json::to_writer(&mut *out, value).map_err(io::Error::other)?;
    out.write_all(b"\n")
}

fn write_cluster_info_text(out: &mut impl Write, info: &ClusterInfoResponse) -> io::Result<()> {
    writeln!(out, "cluster_id: {}", info.cluster_id)?;
    writeln!(out, "cluster_version: {}", info.cluster_version)?;
    writeln!(
        out,
        "active_generation: {}",
        info.active_generation.as_deref().unwrap_or("-")
    )?;
    if info.admins_only {
        writeln!(
            out,
            "clients: admins only (run `autobus cluster admit-clients` after rechecking keys and blocked nodes)"
        )?;
    }
    writeln!(out, "applied_slot: {}", info.applied_slot)?;
    writeln!(out, "registry_time_ms: {}", info.registry_time_ms)?;
    writeln!(out, "tick_seq: {}", info.tick_seq)?;
    writeln!(out, "shards: {}", info.shard_count)?;
    writeln!(out, "nodes: {}", info.node_count)?;
    writeln!(out, "active_tokens: {}", info.active_tokens)?;
    writeln!(out, "max_payload: {}", info.max_payload)?;
    writeln!(out, "max_dedup_window_ms: {}", info.max_dedup_window_ms)?;
    writeln!(out, "configured_slot: {}", info.configured_slot)?;
    writeln!(out, "elected_slot: {}", info.elected_slot)?;
    writeln!(out, "voter_replicas: {}", join_u32(&info.voter_replicas))?;
    if !info.voter_nodes.is_empty() {
        writeln!(out, "voter_nodes: {}", join_u64(&info.voter_nodes))?;
    }
    if let Some(change) = &info.voter_change {
        write!(
            out,
            "voter_change: requested_slot={} effective_slot={} voter_replicas=[{}]",
            change.requested_slot,
            change
                .effective_slot
                .map_or_else(|| "-".to_owned(), |s| s.to_string()),
            join_u32(&change.voter_replicas)
        )?;
        if change.cancelled {
            write!(out, " cancelled=true")?;
        }
        writeln!(out)?;
    }
    write!(
        out,
        "moves: waiting={} running={} stalled={}",
        info.moves.waiting, info.moves.running, info.moves.stalled
    )?;
    if !info.moves.has_place {
        write!(out, " (no place for new epochs)")?;
    }
    writeln!(out)?;
    if let Some(rebal) = &info.rebalance {
        if rebal.running {
            writeln!(
                out,
                "rebalance: running (started_slot={}, checked={}/{}, next_shard={})",
                rebal.started_slot,
                rebal.checked_shards,
                rebal.total_shards,
                rebal.next_shard.unwrap_or(rebal.total_shards)
            )?;
        } else {
            writeln!(
                out,
                "rebalance: finished (started_slot={}, checked={}/{})",
                rebal.started_slot, rebal.checked_shards, rebal.total_shards
            )?;
        }
    }
    writeln!(out, "replication: {}", info.settings.replication)?;
    writeln!(out, "retention_ms: {}", info.settings.retention_ms)?;
    writeln!(out, "dedup_window_ms: {}", info.settings.dedup_window_ms)?;
    writeln!(out, "node_timeout_ms: {}", info.settings.node_timeout_ms)?;
    writeln!(out, "store_timeout_ms: {}", info.settings.store_timeout_ms)?;
    Ok(())
}

fn format_suspects_cell(suspected_by: &[SuspicionInfo]) -> String {
    if suspected_by.is_empty() {
        return "0".to_owned();
    }
    let paths: BTreeSet<&str> = suspected_by
        .iter()
        .flat_map(|s| s.failed_paths.iter().map(String::as_str))
        .filter(|path| !path.is_empty())
        .collect();
    if paths.is_empty() {
        suspected_by.len().to_string()
    } else {
        let joined: Vec<&str> = paths.into_iter().collect();
        format!("{} {}", suspected_by.len(), joined.join(","))
    }
}

fn write_node_list_text(out: &mut impl Write, resp: &NodeListResponse) -> io::Result<()> {
    writeln!(
        out,
        "NODE\tREPLICA\tSTATE\tUP\tVOTER\tROLES\tWEIGHT\tZONE\tBOOT\tSUSPECTS\tBANNED\tURL\tFULL\tTO_LEAVE\tBINARY\tMAX_VERSION"
    )?;
    for n in &resp.nodes {
        let state_cell = if n.destroyed {
            format!("{}(destroyed)", n.state)
        } else {
            n.state.clone()
        };
        let suspects_cell = format_suspects_cell(&n.suspected_by);
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            n.node_id,
            n.replica_id,
            state_cell,
            if n.up { "yes" } else { "no" },
            if n.voter { "yes" } else { "no" },
            if n.roles.is_empty() {
                "-".to_owned()
            } else {
                n.roles.join(",")
            },
            n.weight,
            n.zone.as_deref().unwrap_or("-"),
            n.boot_slot
                .map_or_else(|| "-".to_owned(), |s| s.to_string()),
            suspects_cell,
            n.banned.len(),
            n.url,
            if n.full { "yes" } else { "no" },
            n.shards_to_give_up,
            n.binary_version.as_deref().unwrap_or("-"),
            n.max_cluster_version
                .map_or_else(|| "-".to_owned(), |v| v.to_string()),
        )?;
    }
    if let Some(cursor) = &resp.next_cursor {
        writeln!(out, "next_cursor: {cursor}")?;
    }
    Ok(())
}

fn write_node_info_text(
    out: &mut impl Write,
    applied_slot: u64,
    node: &NodeInfo,
    sequencer_shards: usize,
    replica_shards: usize,
) -> io::Result<()> {
    writeln!(out, "node_id: {}", node.node_id)?;
    writeln!(out, "replica_id: {}", node.replica_id)?;
    if let Some(prev) = node.previous_replica {
        writeln!(out, "previous_replica: {prev}")?;
    }
    writeln!(out, "applied_slot: {applied_slot}")?;
    if node.destroyed {
        writeln!(out, "state: {}(destroyed)", node.state)?;
    } else {
        writeln!(out, "state: {}", node.state)?;
    }
    writeln!(out, "up: {}", if node.up { "yes" } else { "no" })?;
    writeln!(out, "voter: {}", if node.voter { "yes" } else { "no" })?;
    writeln!(
        out,
        "roles: {}",
        if node.roles.is_empty() {
            "-".to_owned()
        } else {
            node.roles.join(",")
        }
    )?;
    writeln!(out, "weight: {}", node.weight)?;
    writeln!(out, "zone: {}", node.zone.as_deref().unwrap_or("-"))?;
    writeln!(out, "url: {}", node.url)?;
    writeln!(out, "key: {}", node.key)?;
    writeln!(out, "changed_slot: {}", node.changed_slot)?;
    writeln!(
        out,
        "boot_slot: {}",
        node.boot_slot
            .map_or_else(|| "-".to_owned(), |s| s.to_string())
    )?;
    writeln!(
        out,
        "binary_version: {}",
        node.binary_version.as_deref().unwrap_or("-")
    )?;
    writeln!(
        out,
        "max_cluster_version: {}",
        node.max_cluster_version
            .map_or_else(|| "-".to_owned(), |v| v.to_string())
    )?;
    writeln!(out, "stopped: {}", if node.stopped { "yes" } else { "no" })?;
    writeln!(
        out,
        "compared: {}",
        if node.compared { "yes" } else { "no" }
    )?;
    writeln!(out, "lacking_epochs: {}", node.lacking_epochs)?;
    writeln!(out, "full: {}", if node.full { "yes" } else { "no" })?;
    writeln!(
        out,
        "draining: {}",
        if node.draining { "yes" } else { "no" }
    )?;
    writeln!(out, "shards_to_give_up: {}", node.shards_to_give_up)?;
    writeln!(out, "sequencer_shards: {sequencer_shards}")?;
    writeln!(out, "replica_shards: {replica_shards}")?;
    if node.suspected_by.is_empty() {
        writeln!(out, "suspected_by: 0")?;
    } else {
        writeln!(out, "suspected_by: {}", node.suspected_by.len())?;
        for s in &node.suspected_by {
            let paths = if s.failed_paths.is_empty() {
                "-".to_owned()
            } else {
                s.failed_paths.join(",")
            };
            writeln!(
                out,
                "  node {} ({}) seq={} failed={}",
                s.reporter_node_id, s.reporter, s.seq, paths
            )?;
        }
    }
    if node.banned.is_empty() {
        writeln!(out, "banned: 0")?;
    } else {
        writeln!(out, "banned: {}", node.banned.join(", "))?;
    }
    Ok(())
}

fn write_token_list_text(out: &mut impl Write, resp: &TokenListResponse) -> io::Result<()> {
    writeln!(out, "TOKEN_ID\tUSES_LEFT\tEXPIRES_MS\tROLES\tBY")?;
    for t in &resp.tokens {
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}",
            t.token_id,
            t.uses_left,
            t.expires_ms,
            if t.roles.is_empty() {
                "-".to_owned()
            } else {
                t.roles.join(",")
            },
            t.by
        )?;
    }
    if let Some(cursor) = &resp.next_cursor {
        writeln!(out, "next_cursor: {cursor}")?;
    }
    Ok(())
}

fn write_key_list_text(out: &mut impl Write, resp: &KeyListResponse) -> io::Result<()> {
    writeln!(out, "KEY\tPERMISSIONS\tNAME\tBY\tCHANGED")?;
    for k in &resp.keys {
        let by = match (&k.by, k.by_node) {
            (Some(admin), _) => admin.clone(),
            (None, Some(node)) => format!("node {node}"),
            (None, None) => "-".to_owned(),
        };
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}",
            k.key,
            if k.permissions.is_empty() {
                "revoked".to_owned()
            } else {
                k.permissions.join(",")
            },
            k.name.as_deref().unwrap_or("-"),
            by,
            k.changed_slot
        )?;
    }
    if let Some(cursor) = &resp.next_cursor {
        writeln!(out, "next_cursor: {cursor}")?;
    }
    Ok(())
}

fn write_shard_list_text(out: &mut impl Write, resp: &ShardListResponse) -> io::Result<()> {
    writeln!(
        out,
        "SHARD\tEPOCH\tPHASE\tUNRESOLVED\tSTORE_GATE\tID_READY\tSTALLED\tSEQUENCER\tBLOCKED\tEVIDENCE"
    )?;
    for s in &resp.shards {
        let mut ev_parts: Vec<String> = Vec::new();
        if s.loss_ranges_count > 0 {
            ev_parts.push(format!("losses={}", s.loss_ranges_count));
        }
        if s.forced_loss_count > 0 {
            ev_parts.push(format!("forced={}", s.forced_loss_count));
        }
        if s.abandoned_epochs > 0 {
            ev_parts.push(format!("abandoned={}", s.abandoned_epochs));
        }
        if s.receipt_count > 0 {
            ev_parts.push(format!("receipts={}", s.receipt_count));
        }
        if s.retained_bytes_lower_bound {
            ev_parts.push(format!("retained_bytes>={}(lower_bound)", s.retained_bytes));
        }
        if let Some(kind) = &s.oldest_unresolved_stop_kind {
            ev_parts.push(format!("stop={kind}"));
        }
        if let Some(fc) = s.oldest_unresolved_final_commit {
            ev_parts.push(format!("final_commit={fc}"));
        }
        if let Some(tails) = s.oldest_unresolved_tails_reported
            && tails > 0
        {
            ev_parts.push(format!("tails={tails}"));
        }
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            s.shard,
            s.current_epoch
                .map_or_else(|| "-".to_owned(), |e| e.to_string()),
            s.phase.as_deref().unwrap_or("-"),
            s.unresolved_count,
            s.store_gate
                .map_or_else(|| "-".to_owned(), |g| g.to_string()),
            if s.id_ready { "yes" } else { "no" },
            if s.stalled { "yes" } else { "no" },
            s.sequencer.as_deref().unwrap_or("-"),
            if s.blocked_on.is_empty() {
                "-".to_owned()
            } else {
                s.blocked_on.join(",")
            },
            if ev_parts.is_empty() {
                "-".to_owned()
            } else {
                ev_parts.join(",")
            }
        )?;
    }
    if let Some(cursor) = &resp.next_cursor {
        writeln!(out, "next_cursor: {cursor}")?;
    }
    Ok(())
}

fn write_queue_list_text(out: &mut impl Write, resp: &QueueListResponse) -> io::Result<()> {
    writeln!(out, "QUEUE\tFIRST\tLAST\tRECORDS")?;
    for q in &resp.queues {
        writeln!(out, "{}\t{}\t{}\t{}", q.queue, q.first, q.last, q.records)?;
    }
    Ok(())
}

fn write_queue_info_text(
    out: &mut impl Write,
    info: &QueueInfoResponse,
    shard: ShardId,
) -> io::Result<()> {
    writeln!(out, "queue: {}", info.queue)?;
    writeln!(out, "shard: {}", shard.0)?;
    writeln!(out, "first: {}", info.first.as_deref().unwrap_or("-"))?;
    writeln!(out, "last: {}", info.last.as_deref().unwrap_or("-"))?;
    writeln!(out, "records: {}", info.records)?;
    if let Some(after) = &info.after {
        writeln!(out, "after: {after}")?;
    }
    writeln!(out, "uncounted: {}", info.uncounted)?;
    Ok(())
}

fn write_shard_info_text(out: &mut impl Write, info: &ShardInfoResponse) -> io::Result<()> {
    writeln!(out, "shard: {}", info.shard)?;
    writeln!(out, "applied_slot: {}", info.applied_slot)?;
    writeln!(out, "registry_time_ms: {}", info.registry_time_ms)?;
    writeln!(
        out,
        "current: {}",
        match (&info.current_generation, info.current_epoch) {
            (Some(g), Some(e)) => format!("{g}/{e}"),
            _ => "-".to_owned(),
        }
    )?;
    writeln!(
        out,
        "highest_epoch: {}",
        info.highest_epoch
            .map_or_else(|| "-".to_owned(), |e| e.to_string())
    )?;
    match (&info.trim, info.trim_ms) {
        (Some(trim), Some(trim_ms)) => writeln!(out, "trim: {trim} trim_ms={trim_ms}")?,
        (Some(trim), None) => writeln!(out, "trim: {trim}")?,
        (None, _) => writeln!(out, "trim: -")?,
    }
    if !info.earlier_trims.is_empty() {
        writeln!(out, "earlier_trims: {}", info.earlier_trims.join(", "))?;
    }
    if let Some(hold) = &info.trim_hold {
        if let Some(mark) = &hold.oldest_mark {
            writeln!(
                out,
                "oldest_mark: {} since_ms={} age_ms={} eligible_at_ms={}",
                mark.through,
                mark.since_ms
                    .map_or_else(|| "-".to_owned(), |v| v.to_string()),
                mark.age_ms
                    .map_or_else(|| "-".to_owned(), |v| v.to_string()),
                mark.eligible_at_ms
                    .map_or_else(|| "-".to_owned(), |v| v.to_string()),
            )?;
        } else {
            writeln!(out, "oldest_mark: -")?;
        }
        match hold.reason.as_str() {
            "unrecovered_epoch" => {
                if let Some(ep) = &hold.blocking_epoch {
                    writeln!(
                        out,
                        "trim_hold: epoch {}/{} is not recovered (phase={})",
                        ep.generation, ep.epoch, ep.phase
                    )?;
                } else {
                    writeln!(out, "trim_hold: earlier epoch is not recovered")?;
                }
            }
            "no_mark" => {
                writeln!(out, "trim_hold: no mark yet")?;
            }
            "not_old_enough" => {
                let extra_after = hold
                    .trim_after_ms
                    .filter(|&after| after != hold.retention_ms)
                    .map_or_else(String::new, |after| format!(", trim_after_ms={after}"));
                if let Some(eligible_at) = hold.oldest_mark.as_ref().and_then(|m| m.eligible_at_ms)
                {
                    let remaining_ms = eligible_at.saturating_sub(info.registry_time_ms);
                    writeln!(
                        out,
                        "trim_hold: not old enough (remaining_ms={remaining_ms}, retention_ms={}{extra_after})",
                        hold.retention_ms
                    )?;
                } else {
                    writeln!(
                        out,
                        "trim_hold: not old enough (awaiting first tick after mark, retention_ms={}{extra_after})",
                        hold.retention_ms
                    )?;
                }
            }
            "ready" => {
                if let Some(eligible_at) = hold.oldest_mark.as_ref().and_then(|m| m.eligible_at_ms)
                {
                    writeln!(
                        out,
                        "trim_hold: ready (eligible at registry time {eligible_at} ms)"
                    )?;
                } else {
                    writeln!(out, "trim_hold: ready")?;
                }
            }
            other => {
                writeln!(out, "trim_hold: {other}")?;
            }
        }
    }
    writeln!(
        out,
        "store_gate: {}",
        info.store_gate
            .map_or_else(|| "-".to_owned(), |g| g.to_string())
    )?;
    writeln!(out, "id_ready: {}", info.id_ready)?;
    writeln!(out, "stalled: {}", info.stalled)?;
    if info.has_to_move {
        let wait_desc = match info.move_waiting_for.as_deref() {
            Some("node") => "waiting for an eligible node",
            Some("slot") => "waiting for a free slot",
            Some(other) => other,
            None => "waiting",
        };
        writeln!(out, "has_to_move: true ({wait_desc})")?;
    } else {
        writeln!(out, "has_to_move: false")?;
    }
    if let Some(cap) = &info.write_cap {
        writeln!(
            out,
            "write_cap: since_ms={} used_bytes={}",
            cap.since_ms,
            cap.used_bytes
                .map_or_else(|| "unknown".to_owned(), |b| b.to_string())
        )?;
    }
    if let Some(hold) = &info.id_hold {
        writeln!(
            out,
            "id_hold: since_slot={} base_ms={} window_ms={}",
            hold.since_slot,
            hold.base_ms
                .map_or_else(|| "-".to_owned(), |b| b.to_string()),
            hold.window_ms
        )?;
    }
    for ep in &info.epochs {
        write!(
            out,
            "epoch {}/{}: phase={} seq={} replicas=[{}] committed={} durable={} repair_from={} stopped={} fenced=[{}]",
            ep.generation,
            ep.epoch,
            ep.phase,
            ep.sequencer,
            ep.replicas.join(","),
            ep.committed_prefix,
            ep.durable_prefix,
            ep.repair_from,
            ep.stopped,
            join_u64(&ep.fenced),
        )?;
        if ep.floor > 0 {
            write!(out, " floor={}", ep.floor)?;
        }
        writeln!(out)?;
        if let Some(dec) = &ep.decision {
            let losses: Vec<String> = dec
                .losses
                .iter()
                .map(|l| match l.last {
                    Some(last) => format!("{}:{last}", l.first),
                    None => format!("{}:end", l.first),
                })
                .collect();
            writeln!(
                out,
                "  decision: slot={} version={} end={} retained_bytes={} losses=[{}]",
                dec.decided_at_slot,
                dec.version,
                dec.end,
                dec.retained_bytes
                    .map_or_else(|| "unknown".to_owned(), |b| b.to_string()),
                losses.join(",")
            )?;
        }
        if !ep.locations.is_empty() {
            let copies: Vec<String> = ep
                .locations
                .iter()
                .map(|loc| format!("node {} ({}:{})", loc.node_id, loc.first, loc.last))
                .collect();
            writeln!(out, "  copies: {}", copies.join(", "))?;
        } else if let Some(dec) = &ep.decision
            && !dec.sources.is_empty()
        {
            let copies: Vec<String> = dec
                .sources
                .iter()
                .map(|loc| format!("node {} ({}:{})", loc.node_id, loc.first, loc.last))
                .collect();
            writeln!(out, "  copies: {}", copies.join(", "))?;
        }
        if !ep.lacking.is_empty() {
            let lacking: Vec<String> = ep
                .lacking
                .iter()
                .map(|l| format!("node {} ({})", l.node_id, format_offset_ranges(&l.ranges)))
                .collect();
            writeln!(out, "  lacking: {}", lacking.join(", "))?;
        }
        if !ep.repair_ranges.is_empty() {
            let ranges: Vec<String> = ep
                .repair_ranges
                .iter()
                .map(|r| format!("{}:{}", r.first, r.last))
                .collect();
            writeln!(out, "  repair_ranges: {}", ranges.join(","))?;
        }
        if !ep.unheld_repair_ranges.is_empty() {
            let ranges: Vec<String> = ep
                .unheld_repair_ranges
                .iter()
                .map(|r| format!("{}:{}", r.first, r.last))
                .collect();
            if let Some(remaining_ms) = ep.unheld_search_remaining_ms {
                writeln!(
                    out,
                    "  no_holder_on_record: {} (recovery is still looking for a copy, try again after {} s)",
                    ranges.join(","),
                    remaining_ms.div_ceil(1_000)
                )?;
            } else {
                writeln!(
                    out,
                    "  no_holder_on_record: {} (no node is on record for this range; declare lost without giving up any node:)",
                    ranges.join(",")
                )?;
                if let Some(dec) = &ep.decision {
                    for (idx, r) in ep.unheld_repair_ranges.iter().enumerate() {
                        writeln!(
                            out,
                            "    autobus shard force-end {} --generation {} --epoch {} --expected-state {} --decision-version {} --loss-range {}:{} --accept-loss",
                            ep.shard,
                            ep.generation,
                            ep.epoch,
                            ep.phase,
                            dec.version.saturating_add(idx as u32),
                            r.first,
                            r.last
                        )?;
                    }
                }
                if let Some(warning) = format_unheld_down_nodes_warning(&ep.unheld_down_nodes) {
                    writeln!(out, "    {warning}")?;
                }
            }
        }
        if !ep.blocked_on.is_empty() {
            writeln!(out, "  blocked_on: {}", ep.blocked_on.join(","))?;
        }
        if let Some(reported) = ep.reported_bytes {
            writeln!(out, "  reported_bytes: {reported}")?;
        }
        if let Some(final_commit) = ep.final_commit {
            writeln!(out, "  final_commit: {final_commit}")?;
        }
        if let Some(stop) = &ep.stop_evidence {
            write!(out, "  stop_evidence: kind={}", stop.kind)?;
            if let Some(seq) = &stop.sequencer {
                write!(out, " sequencer={seq}")?;
            }
            if let Some(committed) = stop.committed {
                write!(out, " committed={committed}")?;
            }
            if let Some(attested_by) = &stop.attested_by {
                write!(out, " attested_by={attested_by}")?;
            }
            if let Some(op_key) = &stop.operator_key {
                write!(out, " by={op_key}")?;
            }
            if let Some(reason) = &stop.reason
                && !reason.is_empty()
            {
                write!(out, " reason={reason}")?;
            }
            writeln!(out)?;
        }
        for me in &ep.member_evidence {
            writeln!(out, "  member {} ({}):", me.node_id, me.incarnation)?;
            if let Some(f) = &me.fence {
                writeln!(
                    out,
                    "    fence: fenced_by={} applied_slot={}",
                    f.fenced_by, f.applied_slot
                )?;
            } else {
                writeln!(out, "    fence: none")?;
            }
            if let Some(t) = &me.tail {
                write!(
                    out,
                    "    tail: clean={} floor={} tail={} committed={} retained_bytes={}",
                    t.clean, t.floor, t.tail, t.committed, t.retained_bytes
                )?;
                if let Some(boot) = me.reported_by {
                    write!(out, " reported_by={boot}")?;
                }
                if !t.beyond.is_empty() {
                    let ranges: Vec<String> = t
                        .beyond
                        .iter()
                        .map(|r| format!("{}:{}", r.first, r.last))
                        .collect();
                    write!(out, " beyond=[{}]", ranges.join(","))?;
                }
                if !t.unavailable.is_empty() {
                    let ranges: Vec<String> = t
                        .unavailable
                        .iter()
                        .map(|r| format!("{}:{}", r.first, r.last))
                        .collect();
                    write!(out, " unavailable=[{}]", ranges.join(","))?;
                }
                writeln!(out)?;
            } else {
                writeln!(out, "    tail: none")?;
            }
        }
        for r in &ep.receipts {
            let ranges: Vec<String> = r
                .ranges
                .iter()
                .map(|x| format!("{}:{}", x.first, x.last))
                .collect();
            writeln!(
                out,
                "  receipt: holder={} decided_at={} ranges=[{}]",
                r.holder,
                r.decided_at_slot,
                ranges.join(",")
            )?;
        }
        for fl in &ep.forced_losses {
            let range_str = fl
                .range
                .map_or_else(|| "end".to_owned(), |r| format!("{}:{}", r.first, r.last));
            write!(
                out,
                "  forced_loss: slot={} range={} gone=[{}]",
                fl.slot,
                range_str,
                fl.gone.join(",")
            )?;
            if let Some(op_key) = &fl.operator_key {
                write!(out, " by={op_key}")?;
            }
            if let Some(reason) = &fl.reason
                && !reason.is_empty()
            {
                write!(out, " reason={reason}")?;
            }
            writeln!(out)?;
        }
        if let Some(ab) = &ep.abandoned {
            write!(
                out,
                "  abandoned: slot={} banned=[{}]",
                ab.slot,
                ab.banned.join(",")
            )?;
            if let Some(op_key) = &ab.operator_key {
                write!(out, " by={op_key}")?;
            }
            if let Some(reason) = &ab.reason
                && !reason.is_empty()
            {
                write!(out, " reason={reason}")?;
            }
            writeln!(out)?;
        }
    }
    Ok(())
}

fn join_u32(values: &[u32]) -> String {
    values
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn join_u64(values: &[u64]) -> String {
    values
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn write_unsafe_refusal(
    out: &mut impl Write,
    cmd: &str,
    concerns: &[ConcernInfo],
) -> io::Result<()> {
    writeln!(out, "autobus {cmd}: refused as unsafe:")?;
    let mut forceable_count = 0usize;
    let mut blocking_count = 0usize;
    let has_takes_last_copy = concerns.iter().any(|c| c.kind == "takes_last_copy");
    let has_true_takes_last_copy = concerns.iter().any(|c| {
        c.kind == "takes_last_copy" && c.uncompared_nodes.is_empty() && c.lacking_nodes.is_empty()
    });
    for concern in concerns {
        let formatted = if (concern.kind == "takes_last_copy" || concern.kind == "hides_last_copy")
            && !concern.uncompared_nodes.is_empty()
        {
            let who = format_node_list(&concern.uncompared_nodes);
            let verb = if concern.uncompared_nodes.len() == 1 {
                "has not compared what it holds"
            } else {
                "have not compared what they hold"
            };
            let shards_part = concern.shards.map_or_else(String::new, |n| {
                format!(" on {n} {}", if n == 1 { "shard" } else { "shards" })
            });
            format!(
                "cannot confirm another copy{shards_part}: {who} still {verb} since starting; check {who} and try again"
            )
        } else if (concern.kind == "takes_last_copy" || concern.kind == "hides_last_copy")
            && !concern.lacking_nodes.is_empty()
        {
            let who = format_node_list(&concern.lacking_nodes);
            let (lack_verb, get_verb, finish_verb) = if concern.lacking_nodes.len() == 1 {
                ("lacks", "is getting", "it finishes")
            } else {
                ("lack", "are getting", "they finish")
            };
            let shards_part = concern.shards.map_or_else(String::new, |n| {
                format!(" on {n} {}", if n == 1 { "shard" } else { "shards" })
            });
            format!(
                "{who} {lack_verb} some of the records{shards_part} and {get_verb} them again from others, which takes a moment; try again once {finish_verb}"
            )
        } else if concern.kind == "has_copies"
            && let Some(shards) = concern.shards
        {
            let noun = if shards == 1 { "shard" } else { "shards" };
            let copies_clause = match concern.left {
                Some(0) => {
                    "0 copies would stay on up nodes, so at least one record would have no copy left"
                        .to_owned()
                }
                Some(1) => {
                    "only 1 copy would stay of at least one record on up nodes, so one more failure loses it"
                        .to_owned()
                }
                Some(n) => format!("at least {n} copies would stay on other up nodes"),
                None if has_takes_last_copy => {
                    "including shards where it holds the last copy".to_owned()
                }
                None => "other nodes have them too".to_owned(),
            };
            match concern.for_ms {
                Some(ms) => format!(
                    "this node still holds retained copies on {shards} {noun} ({copies_clause}; the last of them is trimmed in about {})",
                    format_duration_ms(ms)
                ),
                None => format!(
                    "this node still holds retained copies on {shards} {noun} ({copies_clause}; no time is known because at least one shard has no open epoch, so such records go only once the shard has one again)"
                ),
            }
        } else {
            concern
                .description
                .trim_end_matches("; retry with force to override")
                .trim_end_matches("; cannot be overridden with force")
                .to_owned()
        };
        if concern.forceable {
            forceable_count += 1;
            writeln!(out, "  - {formatted} (--force passes over this)")?;
        } else {
            blocking_count += 1;
            writeln!(out, "  - {formatted} (cannot be overridden)")?;
        }
    }
    if has_true_takes_last_copy {
        writeln!(
            out,
            "declare lost records with `autobus shard force-end` first, or wait until they expire"
        )?;
    }
    if forceable_count > 0 && blocking_count == 0 {
        let noun = if forceable_count == 1 {
            "this concern"
        } else {
            "these concerns"
        };
        writeln!(out, "re-run with --force to pass over {noun}")?;
    } else if forceable_count > 0 && blocking_count > 0 {
        writeln!(out, "cannot proceed while non-overridable concerns remain")?;
    }
    Ok(())
}

fn report_client_error(cmd: &str, err: ClientError) -> u8 {
    match err {
        ClientError::Auth(msg) => {
            eprintln!("autobus {cmd}: {msg}");
            EXIT_AUTH
        }
        ClientError::Config(msg) => {
            eprintln!("autobus {cmd}: {msg}");
            EXIT_INVALID_ARG
        }
        ClientError::Server(env) => {
            if matches!(env.error.reason.as_str(), "still_held" | "holder_no_answer") {
                let mut stderr = io::stderr().lock();
                let _ = writeln!(stderr, "autobus {cmd}: {}", env.error.description);
                if let Some(holders) = env.error.holders.as_deref() {
                    let _ = write_force_end_holders_text(&mut stderr, holders);
                }
                return if env.error.reason == "holder_no_answer" {
                    EXIT_RETRYABLE
                } else {
                    EXIT_ERR
                };
            }
            if env.error.reason == "unsafe"
                && let Some(concerns) = env.error.concerns.as_deref()
                && !concerns.is_empty()
            {
                let mut stderr = io::stderr().lock();
                let _ = write_unsafe_refusal(&mut stderr, cmd, concerns);
                if env.error.description.ends_with(UNCERTAIN_TRY_WARNING) {
                    let _ = writeln!(stderr, "autobus {cmd}: {UNCERTAIN_TRY_WARNING}");
                }
                return EXIT_ERR;
            }
            if env.error.reason == "changed" {
                match env.error.current_slot {
                    Some(slot) => eprintln!(
                        "autobus {cmd}: state was changed by someone else in the meantime (current slot is {slot}); inspect the current state and try again"
                    ),
                    None => eprintln!(
                        "autobus {cmd}: state was changed by someone else in the meantime; inspect the current state and try again"
                    ),
                }
                return EXIT_ERR;
            }
            if cmd == "node block" && env.error.reason == "change_pending" {
                if env.error.description.ends_with(UNCERTAIN_TRY_WARNING) {
                    eprintln!(
                        "autobus node block: a voter reconfiguration is already pending; wait for it to finish or run `autobus cluster cancel-voters` first; {UNCERTAIN_TRY_WARNING}"
                    );
                } else {
                    eprintln!(
                        "autobus node block: a voter reconfiguration is already pending; wait for it to finish or run `autobus cluster cancel-voters` first"
                    );
                }
                return EXIT_ERR;
            }
            eprintln!("autobus {cmd}: {}", env.error.description);
            if env.error.code == 403 {
                EXIT_AUTH
            } else if env.error.code == 400 {
                EXIT_INVALID_ARG
            } else if env.error.retryable {
                EXIT_RETRYABLE
            } else {
                EXIT_ERR
            }
        }
        ClientError::Timeout
        | ClientError::Disconnected(_)
        | ClientError::ServiceUnavailable(_) => {
            eprintln!("autobus {cmd}: {err}");
            EXIT_RETRYABLE
        }
        other => {
            eprintln!("autobus {cmd}: {other}");
            EXIT_ERR
        }
    }
}

#[cfg(test)]
mod json_names;

#[cfg(test)]
mod tests {
    use autobus_core::id::{NodeId, Slot};

    use super::*;

    fn mk_node(id: u64, up: bool, boot_slot: Option<u64>, voter: bool) -> NodeInfo {
        NodeInfo {
            node_id: id,
            replica_id: id as u32,
            previous_replica: None,
            key: format!("{id:064x}"),
            url: format!("ws://127.0.0.1:{}", 7400 + id),
            zone: None,
            roles: vec!["storage".into(), "sequencer".into()],
            weight: 10,
            state: "active".into(),
            changed_slot: 1,
            full: false,
            draining: false,
            shards_to_give_up: 0,
            up,
            boot_slot,
            binary_version: None,
            max_cluster_version: None,
            stopped: false,
            compared: true,
            lacking_epochs: 0,
            voter,
            suspected_by: Vec::new(),
            banned: Vec::new(),
            destroyed: false,
        }
    }

    fn mk_inc(node: u64, slot: u64) -> Incarnation {
        Incarnation {
            generation: GenerationId([0xaa; 16]),
            node: NodeId(node),
            boot_slot: Slot(slot),
        }
    }

    #[test]
    fn abandon_risk_is_none_when_named_non_voters_are_down_on_same_boot() {
        let gen_id = GenerationId([0xaa; 16]);
        let nodes = vec![
            mk_node(1, false, Some(11), false),
            mk_node(2, false, Some(12), false),
            mk_node(3, true, Some(13), true),
        ];
        assert_eq!(
            evaluate_abandon_risk(gen_id, 1, 2, &[mk_inc(1, 11), mk_inc(2, 12)], &nodes),
            None
        );
    }

    #[test]
    fn abandon_risk_warns_for_up_incarnation_newer_boot_and_voter_quorum() {
        let gen_id = GenerationId([0xaa; 16]);
        let other_gen = GenerationId([0xbb; 16]);
        // 3 voters (1, 2, 3): node 1 is UP on named boot (voter), node 2 booted
        // since (12 -> 25, voter, not banning its current boot), node 3 is up voter.
        let nodes = vec![
            mk_node(1, true, Some(11), true),
            mk_node(2, true, Some(25), true),
            mk_node(3, true, Some(13), true),
        ];
        let w = evaluate_abandon_risk(gen_id, 4, 1, &[mk_inc(1, 11), mk_inc(2, 12)], &nodes)
            .expect("warning expected");
        assert!(!w.loses_voter_majority);
        assert_eq!(
            w.confirm_token,
            format!("shard-4/{gen_id}/e1:1:11=up,2:12->25,voters=2/3")
        );
        let w_other =
            evaluate_abandon_risk(other_gen, 4, 1, &[mk_inc(1, 11), mk_inc(2, 12)], &nodes)
                .expect("other gen warning expected");
        assert_ne!(w.confirm_token, w_other.confirm_token);
        assert!(w.lines.iter().any(|l| l.contains("currently UP")));
        assert!(w.lines.iter().any(|l| l.contains("current boot slot 25")));
        assert!(w.lines.iter().any(|l| l.contains("2 of 3 voters")));

        // Banning current boots of 2 of 3 voters (even if down!) loses majority.
        let nodes_quorum_loss = vec![
            mk_node(1, false, Some(11), true),
            mk_node(2, false, Some(12), true),
            mk_node(3, true, Some(13), true),
        ];
        let w2 = evaluate_abandon_risk(
            gen_id,
            4,
            1,
            &[mk_inc(1, 11), mk_inc(2, 12)],
            &nodes_quorum_loss,
        )
        .expect("quorum loss warning expected");
        assert!(w2.loses_voter_majority);
        assert_eq!(
            w2.confirm_token,
            format!("shard-4/{gen_id}/e1:voters=1/3:no-majority")
        );
        assert!(w2.lines.iter().any(|l| l.contains("CRITICAL")));
        assert!(w2.lines.iter().any(|l| l.contains("1 of 3 voters")));
        assert!(w2.lines.iter().any(|l| l.contains("NO MAJORITY")));
    }

    #[test]
    fn force_end_confirm_token_round_trips_and_rejects_mismatches() {
        let gen_id = GenerationId([0xaa; 16]);
        let other_gen = GenerationId([0xbb; 16]);
        let g3 = Incarnation {
            generation: gen_id,
            node: NodeId(3),
            boot_slot: Slot(20),
        };
        let g1 = Incarnation {
            generation: gen_id,
            node: NodeId(1),
            boot_slot: Slot(11),
        };
        let nodes_1_up_3_down = vec![
            mk_node(1, true, Some(11), true),
            mk_node(3, false, Some(20), true),
        ];

        // Fenced clean ("nothing would be lost") with node 3 down.
        let clean_resp = ShardForceEndResponse {
            dry_run: true,
            shard: 2,
            generation: gen_id.to_string(),
            epoch: 4,
            phase: "fenced".into(),
            decision_version: None,
            end: Some(100),
            loss_range: None,
            losses: Vec::new(),
            gone: vec![g3.to_string()],
            unheld_down_nodes: Vec::new(),
            holders: Vec::new(),
            warnings: Vec::new(),
            stop_required_sequencer: None,
        };
        let tok_clean = format_force_end_confirm_token(&clean_resp, &nodes_1_up_3_down);
        assert_eq!(
            tok_clean,
            format!("shard-2/{gen_id}/e4:fenced:end=100:losses=none:gone=3:20")
        );
        let parsed =
            parse_force_end_confirm_token(&tok_clean, gen_id, 2, 4, "fenced", None, None, &[g3])
                .expect("clean token parses");
        let reviewed = parsed.reviewed.expect("reviewed");
        assert_eq!(reviewed.end, 100);
        assert!(reviewed.losses.is_empty());
        assert!(parsed.confirmed_up.is_empty());

        // Fenced dirty with unknown tail and node 1 UP -> carries `1:11=up`.
        let dirty_resp = ShardForceEndResponse {
            losses: vec![LossRangeInfo {
                first: 81,
                last: None,
            }],
            end: Some(80),
            gone: vec![g1.to_string(), g3.to_string()],
            ..clean_resp.clone()
        };
        let tok_dirty = format_force_end_confirm_token(&dirty_resp, &nodes_1_up_3_down);
        assert_eq!(
            tok_dirty,
            format!("shard-2/{gen_id}/e4:fenced:end=80:losses=81:end:gone=1:11=up,3:20")
        );
        let parsed_dirty = parse_force_end_confirm_token(
            &tok_dirty,
            gen_id,
            2,
            4,
            "fenced",
            None,
            None,
            &[g1, g3],
        )
        .expect("dirty token parses");
        let dirty_reviewed = parsed_dirty.reviewed.expect("reviewed");
        assert_eq!(dirty_reviewed.end, 80);
        assert_eq!(
            dirty_reviewed.losses,
            vec![LossRangeInfo {
                first: 81,
                last: None
            }]
        );
        assert_eq!(parsed_dirty.confirmed_up, vec![1]);

        // Fenced review with both bounded loss(es) and an unknown tail
        // (lost 1:1 and 5:end, kept 2:4) round-trips cleanly through the token.
        let multi_resp = ShardForceEndResponse {
            end: Some(4),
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
            gone: vec![g3.to_string()],
            ..clean_resp.clone()
        };
        let tok_multi = format_force_end_confirm_token(&multi_resp, &nodes_1_up_3_down);
        assert_eq!(
            tok_multi,
            format!("shard-2/{gen_id}/e4:fenced:end=4:losses=1:1,5:end:gone=3:20")
        );
        let parsed_multi =
            parse_force_end_confirm_token(&tok_multi, gen_id, 2, 4, "fenced", None, None, &[g3])
                .expect("multi-loss fenced token parses");
        let multi_reviewed = parsed_multi.reviewed.expect("reviewed");
        assert_eq!(multi_reviewed.end, 4);
        assert_eq!(
            multi_reviewed.losses,
            vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(1),
                },
                LossRangeInfo {
                    first: 5,
                    last: None,
                },
            ]
        );
        assert!(parsed_multi.confirmed_up.is_empty());

        // Bounded loss reaching end or unknown tail not at end+1 is rejected in token.
        let bad_tok_at_end = format!("shard-2/{gen_id}/e4:fenced:end=4:losses=1:4,5:end:gone=3:20");
        assert!(
            parse_force_end_confirm_token(
                &bad_tok_at_end,
                gen_id,
                2,
                4,
                "fenced",
                None,
                None,
                &[g3],
            )
            .is_err()
        );
        let bad_tok_tail = format!("shard-2/{gen_id}/e4:fenced:end=4:losses=1:1,6:end:gone=3:20");
        assert!(
            parse_force_end_confirm_token(
                &bad_tok_tail,
                gen_id,
                2,
                4,
                "fenced",
                None,
                None,
                &[g3],
            )
            .is_err()
        );

        // Decided/recovered form with live node 1.
        let rec_resp = ShardForceEndResponse {
            dry_run: true,
            shard: 0,
            generation: gen_id.to_string(),
            epoch: 1,
            phase: "recovered".into(),
            decision_version: Some(2),
            end: Some(50),
            loss_range: Some(OffsetRangeInfo { first: 5, last: 9 }),
            losses: vec![LossRangeInfo {
                first: 5,
                last: Some(9),
            }],
            gone: vec![g1.to_string()],
            unheld_down_nodes: Vec::new(),
            holders: Vec::new(),
            warnings: Vec::new(),
            stop_required_sequencer: None,
        };
        let tok_rec = format_force_end_confirm_token(&rec_resp, &nodes_1_up_3_down);
        assert_eq!(
            tok_rec,
            format!("shard-0/{gen_id}/e1:recovered:v2:range=5:9:gone=1:11=up")
        );
        assert_eq!(
            parse_force_end_confirm_token(
                &tok_rec,
                gen_id,
                0,
                1,
                "recovered",
                Some(2),
                Some(OffsetRangeInfo { first: 5, last: 9 }),
                &[g1],
            ),
            Ok(ParsedForceEndToken {
                reviewed: None,
                confirmed_up: vec![1],
            })
        );

        // Any mismatch on generation, shard, epoch, state, version, range, or gone fails.
        assert!(
            parse_force_end_confirm_token(&tok_clean, other_gen, 2, 4, "fenced", None, None, &[g3])
                .is_err()
        );
        assert!(
            parse_force_end_confirm_token(&tok_clean, gen_id, 9, 4, "fenced", None, None, &[g3])
                .is_err()
        );
        assert!(
            parse_force_end_confirm_token(&tok_clean, gen_id, 2, 5, "fenced", None, None, &[g3])
                .is_err()
        );
        assert!(
            parse_force_end_confirm_token(&tok_clean, gen_id, 2, 4, "fenced", None, None, &[g1])
                .is_err()
        );
        assert!(
            parse_force_end_confirm_token(
                &tok_rec,
                gen_id,
                0,
                1,
                "recovered",
                Some(3),
                Some(OffsetRangeInfo { first: 5, last: 9 }),
                &[g1],
            )
            .is_err()
        );
        assert!(
            parse_force_end_confirm_token(
                &tok_rec,
                gen_id,
                0,
                1,
                "recovered",
                Some(2),
                Some(OffsetRangeInfo { first: 5, last: 10 }),
                &[g1],
            )
            .is_err()
        );
    }

    #[test]
    fn parse_loss_range_arg_validates_canonical_inclusive_bounds() {
        assert_eq!(
            parse_loss_range_arg("1:5"),
            Ok(OffsetRangeInfo { first: 1, last: 5 })
        );
        assert_eq!(
            parse_loss_range_arg("7:7"),
            Ok(OffsetRangeInfo { first: 7, last: 7 })
        );
        for bad in ["0:5", "5:4", "01:5", "1:05", "1:2:3", "abc", "1:"] {
            assert!(parse_loss_range_arg(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn validate_force_end_plan_file_checks_internal_consistency() {
        let gen_id = GenerationId([0xaa; 16]);
        let g3 = format!("{gen_id}:3:13");
        let valid_plan = ForceEndPlanFile {
            plan_version: FORCE_END_PLAN_VERSION,
            cluster_id: "11".repeat(16),
            applied_slot: 40,
            destroyed_node: g3.clone(),
            entries: vec![
                ForceEndPlanFileEntry {
                    request_id: "ab".repeat(16),
                    generation: gen_id.to_string(),
                    shard: 1,
                    epoch: 1,
                    expected_state: "fenced".into(),
                    decision_version: None,
                    decided_end: None,
                    reviewed: Some(ReviewedEndInfo {
                        end: 80,
                        losses: vec![LossRangeInfo {
                            first: 81,
                            last: None,
                        }],
                    }),
                    loss_range: None,
                    surviving_ranges: vec![OffsetRangeInfo { first: 1, last: 80 }],
                    proposed_losses: vec![LossRangeInfo {
                        first: 81,
                        last: None,
                    }],
                    gone: vec![g3.clone()],
                    notes: Vec::new(),
                },
                ForceEndPlanFileEntry {
                    request_id: "cd".repeat(16),
                    generation: gen_id.to_string(),
                    shard: 2,
                    epoch: 1,
                    expected_state: "decided".into(),
                    decision_version: Some(0),
                    decided_end: Some(60),
                    reviewed: None,
                    loss_range: Some(OffsetRangeInfo {
                        first: 41,
                        last: 60,
                    }),
                    surviving_ranges: vec![OffsetRangeInfo { first: 1, last: 40 }],
                    proposed_losses: vec![LossRangeInfo {
                        first: 41,
                        last: Some(60),
                    }],
                    gone: vec![g3.clone()],
                    notes: Vec::new(),
                },
            ],
            excluded: vec![ForceEndPlanExcluded {
                generation: gen_id.to_string(),
                shard: 0,
                epoch: 1,
                phase: "closing".into(),
                reason: "no_fence".into(),
                detail: "no applied fence".into(),
            }],
        };
        assert!(validate_force_end_plan_file(&valid_plan).is_ok());

        // Edited fenced surviving_ranges disagreeing with reviewed.end fails.
        let mut bad_surv = valid_plan.clone();
        bad_surv.entries[0].surviving_ranges = vec![OffsetRangeInfo { first: 1, last: 90 }];
        assert!(validate_force_end_plan_file(&bad_surv).is_err());

        // Edited fenced proposed_losses disagreeing with reviewed.losses fails.
        let mut bad_prop = valid_plan.clone();
        bad_prop.entries[0].proposed_losses.clear();
        assert!(validate_force_end_plan_file(&bad_prop).is_err());

        // Unfenced "closing" entry in plan fails.
        let mut unfenced = valid_plan.clone();
        unfenced.entries[0].expected_state = "closing".into();
        assert!(validate_force_end_plan_file(&unfenced).is_err());

        // Decided loss_range overlapping surviving_ranges fails.
        let mut overlap = valid_plan.clone();
        overlap.entries[1].surviving_ranges = vec![OffsetRangeInfo { first: 1, last: 45 }];
        assert!(validate_force_end_plan_file(&overlap).is_err());

        // Duplicate request_id fails.
        let mut dup_id = valid_plan.clone();
        dup_id.entries[1].request_id = dup_id.entries[0].request_id.clone();
        assert!(validate_force_end_plan_file(&dup_id).is_err());

        // Entry also present in excluded fails.
        let mut both = valid_plan.clone();
        both.excluded[0].shard = 1;
        assert!(validate_force_end_plan_file(&both).is_err());

        // Entry dropping destroyed_node from gone fails.
        let mut bad_gone = valid_plan.clone();
        bad_gone.entries[0].gone = vec![format!("{gen_id}:2:12")];
        assert!(validate_force_end_plan_file(&bad_gone).is_err());

        // Fenced entry with bounded losses and an unknown tail (lost 1:1 and 5:end,
        // kept 2:4) validates cleanly.
        let mut multi_loss_plan = valid_plan.clone();
        multi_loss_plan.entries[0].reviewed = Some(ReviewedEndInfo {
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
        multi_loss_plan.entries[0].proposed_losses = multi_loss_plan.entries[0]
            .reviewed
            .as_ref()
            .expect("reviewed")
            .losses
            .clone();
        multi_loss_plan.entries[0].surviving_ranges = vec![OffsetRangeInfo { first: 2, last: 4 }];
        assert!(validate_force_end_plan_file(&multi_loss_plan).is_ok());

        // Multiple bounded losses + unknown tail (lost 1:2, 5:6, 11:end; kept 3:4, 7:10).
        let mut two_holes_plan = valid_plan.clone();
        two_holes_plan.entries[0].reviewed = Some(ReviewedEndInfo {
            end: 10,
            losses: vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(2),
                },
                LossRangeInfo {
                    first: 5,
                    last: Some(6),
                },
                LossRangeInfo {
                    first: 11,
                    last: None,
                },
            ],
        });
        two_holes_plan.entries[0].proposed_losses = two_holes_plan.entries[0]
            .reviewed
            .as_ref()
            .expect("reviewed")
            .losses
            .clone();
        two_holes_plan.entries[0].surviving_ranges = vec![
            OffsetRangeInfo { first: 3, last: 4 },
            OffsetRangeInfo { first: 7, last: 10 },
        ];
        assert!(validate_force_end_plan_file(&two_holes_plan).is_ok());

        // Mismatched surviving_ranges for multi-loss review fails.
        let mut bad_multi_surv = multi_loss_plan.clone();
        bad_multi_surv.entries[0].surviving_ranges = vec![OffsetRangeInfo { first: 1, last: 4 }];
        assert!(validate_force_end_plan_file(&bad_multi_surv).is_err());

        // Bounded loss touching reviewed.end fails (end itself must be retained).
        let mut bad_bounded_at_end = multi_loss_plan.clone();
        bad_bounded_at_end.entries[0].reviewed = Some(ReviewedEndInfo {
            end: 4,
            losses: vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(4),
                },
                LossRangeInfo {
                    first: 5,
                    last: None,
                },
            ],
        });
        bad_bounded_at_end.entries[0].proposed_losses = bad_bounded_at_end.entries[0]
            .reviewed
            .as_ref()
            .expect("reviewed")
            .losses
            .clone();
        bad_bounded_at_end.entries[0].surviving_ranges.clear();
        assert!(validate_force_end_plan_file(&bad_bounded_at_end).is_err());

        // Bounded loss past reviewed.end fails.
        let mut bad_bounded_past_end = multi_loss_plan.clone();
        bad_bounded_past_end.entries[0].reviewed = Some(ReviewedEndInfo {
            end: 4,
            losses: vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(1),
                },
                LossRangeInfo {
                    first: 5,
                    last: Some(6),
                },
            ],
        });
        bad_bounded_past_end.entries[0].proposed_losses = bad_bounded_past_end.entries[0]
            .reviewed
            .as_ref()
            .expect("reviewed")
            .losses
            .clone();
        assert!(validate_force_end_plan_file(&bad_bounded_past_end).is_err());

        // Unknown tail not starting at end + 1 fails.
        let mut bad_multi_tail = multi_loss_plan;
        bad_multi_tail.entries[0].reviewed = Some(ReviewedEndInfo {
            end: 4,
            losses: vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(1),
                },
                LossRangeInfo {
                    first: 6,
                    last: None,
                },
            ],
        });
        bad_multi_tail.entries[0].proposed_losses = bad_multi_tail.entries[0]
            .reviewed
            .as_ref()
            .expect("reviewed")
            .losses
            .clone();
        assert!(validate_force_end_plan_file(&bad_multi_tail).is_err());

        // Plan for a node whose last boot is in a later generation may carry
        // entries for earlier-generation epochs, empty cut-off epochs, and
        // gone lists mixing prior- and current-generation boots.
        let gen1 = GenerationId([0xaa; 16]);
        let gen2 = GenerationId([0xbb; 16]);
        let cross_gen_plan = ForceEndPlanFile {
            plan_version: FORCE_END_PLAN_VERSION,
            cluster_id: "11".repeat(16),
            applied_slot: 60,
            destroyed_node: format!("{gen2}:5:55"),
            entries: vec![
                ForceEndPlanFileEntry {
                    request_id: "e1".repeat(16),
                    generation: gen1.to_string(),
                    shard: 0,
                    epoch: 1,
                    expected_state: "fenced".into(),
                    decision_version: None,
                    decided_end: None,
                    reviewed: Some(ReviewedEndInfo {
                        end: 0,
                        losses: vec![LossRangeInfo {
                            first: 1,
                            last: None,
                        }],
                    }),
                    loss_range: None,
                    surviving_ranges: Vec::new(),
                    proposed_losses: vec![LossRangeInfo {
                        first: 1,
                        last: None,
                    }],
                    gone: vec![format!("{gen1}:2:12"), format!("{gen2}:5:55")],
                    notes: Vec::new(),
                },
                ForceEndPlanFileEntry {
                    request_id: "e2".repeat(16),
                    generation: gen1.to_string(),
                    shard: 1,
                    epoch: 1,
                    expected_state: "decided".into(),
                    decision_version: Some(0),
                    decided_end: Some(60),
                    reviewed: None,
                    loss_range: Some(OffsetRangeInfo {
                        first: 41,
                        last: 60,
                    }),
                    surviving_ranges: vec![OffsetRangeInfo { first: 1, last: 40 }],
                    proposed_losses: vec![LossRangeInfo {
                        first: 41,
                        last: Some(60),
                    }],
                    gone: vec![format!("{gen2}:5:55")],
                    notes: Vec::new(),
                },
            ],
            excluded: Vec::new(),
        };
        assert!(validate_force_end_plan_file(&cross_gen_plan).is_ok());
    }

    #[test]
    fn multi_loss_fenced_review_formats_review_apply_and_plan_text() {
        let gen_id = GenerationId([0xcc; 16]);
        let g3 = format!("{gen_id}:3:20");
        let losses = vec![
            LossRangeInfo {
                first: 1,
                last: Some(1),
            },
            LossRangeInfo {
                first: 5,
                last: None,
            },
        ];
        let review_resp = ShardForceEndResponse {
            dry_run: true,
            shard: 1,
            generation: gen_id.to_string(),
            epoch: 2,
            phase: "fenced".into(),
            decision_version: None,
            end: Some(4),
            loss_range: None,
            losses: losses.clone(),
            gone: vec![g3.clone()],
            unheld_down_nodes: Vec::new(),
            holders: Vec::new(),
            warnings: Vec::new(),
            stop_required_sequencer: None,
        };
        let nodes = vec![mk_node(3, false, Some(20), true)];
        let token = format_force_end_confirm_token(&review_resp, &nodes);
        let mut review_buf = Vec::new();
        write_shard_force_end_review_text(&mut review_buf, &review_resp, &[], &token, false)
            .expect("review text");
        let review_text = String::from_utf8(review_buf).expect("utf8");
        assert!(review_text.contains("  end: 4\n"), "text={review_text}");
        assert!(
            review_text.contains("  surviving: 2:4\n"),
            "text={review_text}"
        );
        assert!(
            review_text.contains("  losses: 1:1,5:end\n"),
            "text={review_text}"
        );
        assert!(
            review_text.contains(&format!(
                "--confirm-force-end shard-1/{gen_id}/e2:fenced:end=4:losses=1:1,5:end:gone=3:20"
            )),
            "text={review_text}"
        );

        let apply_resp = ShardForceEndResponse {
            dry_run: false,
            phase: "decided".into(),
            decision_version: Some(0),
            ..review_resp
        };
        let mut apply_buf = Vec::new();
        write_shard_force_end_text(&mut apply_buf, &apply_resp).expect("apply text");
        let apply_text = String::from_utf8(apply_buf).expect("utf8");
        assert!(
            apply_text.contains("end=4 losses=[1:1,5:end]"),
            "text={apply_text}"
        );

        let plan = ForceEndPlanFile {
            plan_version: FORCE_END_PLAN_VERSION,
            cluster_id: "11".repeat(16),
            applied_slot: 40,
            destroyed_node: g3.clone(),
            entries: vec![ForceEndPlanFileEntry {
                request_id: "ab".repeat(16),
                generation: gen_id.to_string(),
                shard: 1,
                epoch: 2,
                expected_state: "fenced".into(),
                decision_version: None,
                decided_end: None,
                reviewed: Some(ReviewedEndInfo {
                    end: 4,
                    losses: losses.clone(),
                }),
                loss_range: None,
                surviving_ranges: vec![OffsetRangeInfo { first: 2, last: 4 }],
                proposed_losses: losses,
                gone: vec![g3],
                notes: Vec::new(),
            }],
            excluded: Vec::new(),
        };
        assert!(validate_force_end_plan_file(&plan).is_ok());
        let mut plan_buf = Vec::new();
        write_force_end_plan_text(&mut plan_buf, Path::new("/tmp/plan.json"), &plan)
            .expect("plan text");
        let plan_text = String::from_utf8(plan_buf).expect("utf8");
        assert!(
            plan_text.contains("surviving=[2:4] proposed_loss=[1:1,5:end]"),
            "text={plan_text}"
        );
    }

    #[test]
    fn empty_gone_range_review_unknown_retained_bytes_and_unheld_shard_info_format_text() {
        use autobus_nats::{DecisionInfo, EpochInfo};

        let gen_id = GenerationId([0xdd; 16]);
        let resp = ShardForceEndResponse {
            dry_run: true,
            shard: 1,
            generation: gen_id.to_string(),
            epoch: 2,
            phase: "decided".into(),
            decision_version: Some(0),
            end: Some(7),
            loss_range: Some(OffsetRangeInfo { first: 5, last: 5 }),
            losses: vec![LossRangeInfo {
                first: 5,
                last: Some(5),
            }],
            gone: Vec::new(),
            unheld_down_nodes: Vec::new(),
            holders: Vec::new(),
            warnings: Vec::new(),
            stop_required_sequencer: None,
        };
        let token = format_force_end_confirm_token(&resp, &[]);
        assert_eq!(
            token,
            format!("shard-1/{gen_id}/e2:decided:v0:range=5:5:gone=none")
        );
        assert_eq!(
            parse_force_end_confirm_token(
                &token,
                gen_id,
                1,
                2,
                "decided",
                Some(0),
                Some(OffsetRangeInfo { first: 5, last: 5 }),
                &[],
            ),
            Ok(ParsedForceEndToken {
                reviewed: None,
                confirmed_up: Vec::new(),
            })
        );
        let mut review_buf = Vec::new();
        write_shard_force_end_review_text(&mut review_buf, &resp, &[], &token, true)
            .expect("review text");
        let review_text = String::from_utf8(review_buf).expect("utf8");
        assert!(
            review_text.contains("no node is on record for range 5:5; no node is given up"),
            "text={review_text}"
        );
        assert!(!review_text.contains("WARNING:"), "text={review_text}");

        // With 1 down candidate node, empty-gone review warns right before the token.
        let mut resp_down1 = resp.clone();
        resp_down1.unheld_down_nodes = vec![4];
        let mut review_down1_buf = Vec::new();
        write_shard_force_end_review_text(&mut review_down1_buf, &resp_down1, &[], &token, true)
            .expect("review down1 text");
        let review_down1_text = String::from_utf8(review_down1_buf).expect("utf8");
        let warn1_pos = review_down1_text
            .find("  WARNING: node 4 is down and may still have it\n")
            .expect("singular down-node warning");
        let tok1_pos = review_down1_text
            .find("--confirm-force-end")
            .expect("confirm token");
        assert!(warn1_pos < tok1_pos, "text={review_down1_text}");

        // With many down candidate nodes, empty-gone review prints ONE line before the token.
        let mut resp_many = resp;
        resp_many.unheld_down_nodes = vec![3, 4, 7, 11];
        let mut review_many_buf = Vec::new();
        write_shard_force_end_review_text(&mut review_many_buf, &resp_many, &[], &token, true)
            .expect("review many text");
        let review_many_text = String::from_utf8(review_many_buf).expect("utf8");
        let warn_many_pos = review_many_text
            .find("  WARNING: nodes 3, 4, 7, 11 are down and may still have it\n")
            .expect("plural down-nodes warning");
        let tok_many_pos = review_many_text
            .find("--confirm-force-end")
            .expect("confirm token");
        assert!(warn_many_pos < tok_many_pos, "text={review_many_text}");
        assert_eq!(
            review_many_text
                .lines()
                .filter(|l| l.contains("down and may still have it"))
                .count(),
            1,
            "text={review_many_text}"
        );

        let info = ShardInfoResponse {
            applied_slot: 30,
            registry_time_ms: 20_000,
            shard: 1,
            current_generation: None,
            current_epoch: None,
            highest_epoch: Some(2),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: None,
            trim_hold: None,
            store_gate: None,
            write_cap: None,
            id_hold: None,
            id_ready: false,
            stalled: true,
            has_to_move: false,
            move_waiting_for: None,
            epochs: vec![EpochInfo {
                generation: gen_id.to_string(),
                shard: 1,
                epoch: 2,
                phase: "decided".into(),
                sequencer: format!("{gen_id}:1:11"),
                replicas: vec![format!("{gen_id}:1:11")],
                dedup_window_ms: 120_000,
                created_slot: 20,
                floor: 0,
                superseded_slot: Some(25),
                last_transition_ms: 10_000,
                fenced: vec![1],
                committed_prefix: 0,
                durable: Vec::new(),
                durable_prefix: 0,
                repair_from: 0,
                repair_ranges: vec![OffsetRangeInfo { first: 1, last: 7 }],
                unheld_repair_ranges: vec![OffsetRangeInfo { first: 5, last: 5 }],
                unheld_search_remaining_ms: Some(5_000),
                unheld_down_nodes: vec![3],
                stopped: true,
                recovered_slot: None,
                decision: Some(DecisionInfo {
                    decided_at_slot: 26,
                    version: 0,
                    end: 7,
                    losses: Vec::new(),
                    sources: Vec::new(),
                    retained_bytes: None,
                }),
                locations: Vec::new(),
                lacking: Vec::new(),
                blocked_on: vec!["repair:1:7".into()],
                member_evidence: Vec::new(),
                reported_bytes: None,
                stop_evidence: None,
                final_commit: None,
                receipts: Vec::new(),
                forced_losses: Vec::new(),
                abandoned: None,
            }],
        };
        // While search is still under way, shard info reports remaining wait and
        // does not print the force-end command yet.
        let mut early_info_buf = Vec::new();
        write_shard_info_text(&mut early_info_buf, &info).expect("early shard info text");
        let early_info_text = String::from_utf8(early_info_buf).expect("utf8");
        assert!(
            early_info_text.contains("retained_bytes=unknown"),
            "text={early_info_text}"
        );
        assert!(
            early_info_text.contains(
                "no_holder_on_record: 5:5 (recovery is still looking for a copy, try again after 5 s)"
            ),
            "text={early_info_text}"
        );
        assert!(
            !early_info_text.contains("autobus shard force-end"),
            "text={early_info_text}"
        );

        // Once the wait has elapsed, shard info prints the force-end command and
        // names any down member that may still come back with the record.
        let mut ready_info = info;
        ready_info.epochs[0].unheld_search_remaining_ms = None;
        let mut info_buf = Vec::new();
        write_shard_info_text(&mut info_buf, &ready_info).expect("shard info text");
        let info_text = String::from_utf8(info_buf).expect("utf8");
        assert!(
            info_text.contains("retained_bytes=unknown"),
            "text={info_text}"
        );
        assert!(
            info_text.contains("no_holder_on_record: 5:5"),
            "text={info_text}"
        );
        assert!(
            info_text.contains(&format!(
                "autobus shard force-end 1 --generation {gen_id} --epoch 2 --expected-state decided --decision-version 0 --loss-range 5:5 --accept-loss"
            )),
            "text={info_text}"
        );
        assert!(
            info_text.contains("node 3 is down and may still have it"),
            "text={info_text}"
        );

        // With many down candidate nodes, shard info prints ONE line naming all of them.
        ready_info.epochs[0].unheld_down_nodes = vec![3, 4, 7, 11];
        let mut many_info_buf = Vec::new();
        write_shard_info_text(&mut many_info_buf, &ready_info).expect("many shard info text");
        let many_info_text = String::from_utf8(many_info_buf).expect("utf8");
        assert!(
            many_info_text.contains("    nodes 3, 4, 7, 11 are down and may still have it\n"),
            "text={many_info_text}"
        );
        assert_eq!(
            many_info_text
                .lines()
                .filter(|l| l.contains("down and may still have it"))
                .count(),
            1,
            "text={many_info_text}"
        );

        let list = ShardListResponse {
            applied_slot: 30,
            registry_time_ms: 20_000,
            shards: vec![ShardSummary {
                shard: 1,
                current_generation: None,
                current_epoch: None,
                phase: None,
                sequencer: None,
                replicas: Vec::new(),
                retained_epochs: 2,
                unresolved_count: 1,
                highest_epoch: Some(2),
                trim: None,
                store_gate: None,
                write_cap: None,
                id_hold: None,
                id_ready: false,
                stalled: true,
                has_to_move: false,
                move_waiting_for: None,
                oldest_unresolved_age_ms: Some(10_000),
                blocked_on: vec!["epoch-2:repair:1:7".into()],
                loss_ranges_count: 0,
                forced_loss_count: 0,
                abandoned_epochs: 0,
                receipt_count: 0,
                retained_bytes: 4_000,
                retained_bytes_lower_bound: true,
                reported_bytes: None,
                oldest_unresolved_stop_kind: None,
                oldest_unresolved_final_commit: None,
                oldest_unresolved_tails_reported: None,
            }],
            next_cursor: None,
        };
        let mut list_buf = Vec::new();
        write_shard_list_text(&mut list_buf, &list).expect("shard list text");
        let list_text = String::from_utf8(list_buf).expect("utf8");
        assert!(
            list_text.contains("retained_bytes>=4000(lower_bound)"),
            "text={list_text}"
        );
    }

    #[test]
    fn shard_info_text_renders_trim_hold_reasons_and_epoch_floor() {
        use autobus_nats::{
            EpochInfo, OldestMarkInfo, ShardInfoResponse, TrimBlockingEpochInfo, TrimHoldInfo,
        };

        let gen_id = GenerationId([0x44; 16]).to_string();
        let mut info = ShardInfoResponse {
            applied_slot: 40,
            registry_time_ms: 50_000,
            shard: 0,
            current_generation: Some(gen_id.clone()),
            current_epoch: Some(1),
            highest_epoch: Some(1),
            trim: Some(format!("{gen_id}:1:5")),
            earlier_trims: Vec::new(),
            trim_ms: Some(8_000),
            trim_hold: Some(TrimHoldInfo {
                reason: "no_mark".to_owned(),
                retention_ms: 259_200_000,
                trim_after_ms: None,
                oldest_mark: None,
                blocking_epoch: None,
            }),
            store_gate: Some(40),
            write_cap: None,
            id_hold: None,
            id_ready: true,
            stalled: false,
            has_to_move: false,
            move_waiting_for: None,
            epochs: vec![EpochInfo {
                generation: gen_id.clone(),
                shard: 0,
                epoch: 1,
                phase: "open".into(),
                sequencer: format!("{gen_id}:1:11"),
                replicas: vec![format!("{gen_id}:1:11")],
                dedup_window_ms: 120_000,
                created_slot: 10,
                floor: 5,
                superseded_slot: None,
                last_transition_ms: 10_000,
                fenced: Vec::new(),
                committed_prefix: 40,
                durable: Vec::new(),
                durable_prefix: 40,
                repair_from: 40,
                repair_ranges: Vec::new(),
                unheld_repair_ranges: Vec::new(),
                unheld_search_remaining_ms: None,
                unheld_down_nodes: Vec::new(),
                stopped: false,
                recovered_slot: None,
                decision: None,
                locations: Vec::new(),
                lacking: Vec::new(),
                blocked_on: Vec::new(),
                member_evidence: Vec::new(),
                reported_bytes: None,
                stop_evidence: None,
                final_commit: None,
                receipts: Vec::new(),
                forced_losses: Vec::new(),
                abandoned: None,
            }],
        };

        let render = |resp: &ShardInfoResponse| {
            let mut buf = Vec::new();
            write_shard_info_text(&mut buf, resp).expect("render");
            String::from_utf8(buf).expect("utf8")
        };

        let no_mark = render(&info);
        assert!(
            no_mark.contains(&format!("trim: {gen_id}:1:5 trim_ms=8000\n")),
            "text={no_mark}"
        );
        assert!(no_mark.contains("oldest_mark: -\n"), "text={no_mark}");
        assert!(
            no_mark.contains("trim_hold: no mark yet\n"),
            "text={no_mark}"
        );
        assert!(no_mark.contains(" floor=5\n"), "text={no_mark}");

        let mut untrimmed = info.clone();
        untrimmed.trim = None;
        untrimmed.trim_ms = None;
        let untrimmed_text = render(&untrimmed);
        assert!(
            untrimmed_text.contains("trim: -\n"),
            "text={untrimmed_text}"
        );
        assert!(
            !untrimmed_text.contains("trim_ms="),
            "text={untrimmed_text}"
        );

        info.trim_hold = Some(TrimHoldInfo {
            reason: "not_old_enough".to_owned(),
            retention_ms: 259_200_000,
            trim_after_ms: None,
            oldest_mark: Some(OldestMarkInfo {
                through: format!("{gen_id}:1:40"),
                since_ms: None,
                age_ms: None,
                eligible_at_ms: None,
            }),
            blocking_epoch: None,
        });
        let unticked = render(&info);
        assert!(
            unticked.contains(&format!(
                "oldest_mark: {gen_id}:1:40 since_ms=- age_ms=- eligible_at_ms=-\n"
            )),
            "text={unticked}"
        );
        assert!(
            unticked.contains(
                "trim_hold: not old enough (awaiting first tick after mark, retention_ms=259200000)\n"
            ),
            "text={unticked}"
        );

        info.trim_hold = Some(TrimHoldInfo {
            reason: "not_old_enough".to_owned(),
            retention_ms: 259_200_000,
            trim_after_ms: None,
            oldest_mark: Some(OldestMarkInfo {
                through: format!("{gen_id}:1:40"),
                since_ms: Some(12_000),
                age_ms: Some(38_000),
                eligible_at_ms: Some(259_212_000),
            }),
            blocking_epoch: None,
        });
        let young = render(&info);
        assert!(
            young.contains(&format!(
                "oldest_mark: {gen_id}:1:40 since_ms=12000 age_ms=38000 eligible_at_ms=259212000\n"
            )),
            "text={young}"
        );
        assert!(
            young.contains(
                "trim_hold: not old enough (remaining_ms=259162000, retention_ms=259200000)\n"
            ),
            "text={young}"
        );

        info.trim_hold = Some(TrimHoldInfo {
            reason: "unrecovered_epoch".to_owned(),
            retention_ms: 259_200_000,
            trim_after_ms: None,
            oldest_mark: Some(OldestMarkInfo {
                through: format!("{gen_id}:2:10"),
                since_ms: Some(12_000),
                age_ms: Some(38_000),
                eligible_at_ms: Some(259_212_000),
            }),
            blocking_epoch: Some(TrimBlockingEpochInfo {
                generation: gen_id.clone(),
                epoch: 1,
                phase: "decided".to_owned(),
            }),
        });
        let blocked = render(&info);
        assert!(
            blocked.contains(&format!(
                "trim_hold: epoch {gen_id}/1 is not recovered (phase=decided)\n"
            )),
            "text={blocked}"
        );

        info.trim_hold = Some(TrimHoldInfo {
            reason: "ready".to_owned(),
            retention_ms: 259_200_000,
            trim_after_ms: None,
            oldest_mark: Some(OldestMarkInfo {
                through: format!("{gen_id}:1:40"),
                since_ms: Some(12_000),
                age_ms: Some(259_200_000),
                eligible_at_ms: Some(259_212_000),
            }),
            blocking_epoch: None,
        });
        let ready = render(&info);
        assert!(
            ready.contains("trim_hold: ready (eligible at registry time 259212000 ms)\n"),
            "text={ready}"
        );

        // When trim_after_ms differs from retention_ms, show it beside retention_ms.
        info.registry_time_ms = 72_000;
        info.trim_hold = Some(TrimHoldInfo {
            reason: "not_old_enough".to_owned(),
            retention_ms: 60_000,
            trim_after_ms: Some(121_875),
            oldest_mark: Some(OldestMarkInfo {
                through: format!("{gen_id}:1:40"),
                since_ms: Some(12_000),
                age_ms: Some(60_000),
                eligible_at_ms: Some(133_875),
            }),
            blocking_epoch: None,
        });
        let dedup_held = render(&info);
        assert!(
            dedup_held.contains(
                "trim_hold: not old enough (remaining_ms=61875, retention_ms=60000, trim_after_ms=121875)\n"
            ),
            "text={dedup_held}"
        );

        info.trim_hold = Some(TrimHoldInfo {
            reason: "not_old_enough".to_owned(),
            retention_ms: 60_000,
            trim_after_ms: Some(121_875),
            oldest_mark: Some(OldestMarkInfo {
                through: format!("{gen_id}:1:40"),
                since_ms: None,
                age_ms: None,
                eligible_at_ms: None,
            }),
            blocking_epoch: None,
        });
        let dedup_unticked = render(&info);
        assert!(
            dedup_unticked.contains(
                "trim_hold: not old enough (awaiting first tick after mark, retention_ms=60000, trim_after_ms=121875)\n"
            ),
            "text={dedup_unticked}"
        );
        assert!(
            !dedup_unticked.contains("earlier_trims:"),
            "empty earlier_trims should be omitted: {dedup_unticked}"
        );

        let old_gen = GenerationId([0x22; 16]).to_string();
        info.earlier_trims = vec![format!("{old_gen}:1:end"), format!("{old_gen}:2:9")];
        let with_earlier = render(&info);
        assert!(
            with_earlier.contains(&format!("earlier_trims: {old_gen}:1:end, {old_gen}:2:9\n")),
            "text={with_earlier}"
        );
    }

    #[test]
    fn duration_and_byte_size_formatters_round_trip_and_config_get_names_all_20_flags() {
        use autobus_core::registry::Settings;

        for ms in [
            0u64,
            1,
            200,
            500,
            1_000,
            1_500,
            5_000,
            60_000,
            90_000,
            120_000,
            600_000,
            3_600_000,
            259_200_000,
            90_061_005,
        ] {
            let formatted = format_duration_ms(ms);
            let parsed = parse_duration(&formatted).expect("duration parses back");
            assert_eq!(parsed, Duration::from_millis(ms), "ms={ms} fmt={formatted}");
        }
        assert_eq!(format_duration_ms(259_200_000), "3d");
        assert_eq!(format_duration_ms(120_000), "2m");
        assert_eq!(format_duration_ms(200), "200ms");

        for bytes in [
            0u64,
            1,
            1023,
            1024,
            64 * 1024,
            1024 * 1024,
            64 << 20,
            2 << 30,
            (1 << 20) + 7,
        ] {
            let formatted = format_byte_size(bytes);
            let parsed = parse_byte_size(&formatted).expect("size parses back");
            assert_eq!(parsed, bytes, "bytes={bytes} fmt={formatted}");
        }
        assert_eq!(format_byte_size(64 << 20), "64MiB");
        assert_eq!(format_byte_size(2 << 30), "2GiB");

        let settings = ClusterSettingsInfo::from(&Settings::default());
        let mut buf = Vec::new();
        write_config_get_text(&mut buf, 42, &settings).expect("config get text");
        let text = String::from_utf8(buf).expect("utf8");
        assert!(text.contains("configured_slot: 42\n"), "text={text}");
        for expected in [
            "replication: 3\n",
            "retention: 3d\n",
            "dedup-window: 2m\n",
            "liveness-interval: 1s\n",
            "tick-interval: 1s\n",
            "node-timeout: 5s\n",
            "store-timeout: 3s\n",
            "reseat-cooldown: 30s\n",
            "follow-interval: 200ms\n",
            "max-tick-delta: 1m\n",
            "placement-holddown: 30s\n",
            "trickle-rebalance-rate: 1\n",
            "recovery-takeover-timeout: 15s\n",
            "fresh-dial-interval: 1m\n",
            "lag-reply-budget: 10s\n",
            "seal-clean-wait: 500ms\n",
            "max-planned-moves: 8\n",
            "max-stalled-moves: 8\n",
            "unrecovered-write-cap-bytes: 64MiB\n",
            "unrecovered-write-cap-age: 10m\n",
        ] {
            assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
        }
    }

    #[test]
    fn unsafe_refusal_and_ops_listings_render_forceability_moves_draining_and_move_wait() {
        use autobus_core::registry::{Concern, Settings};
        use autobus_nats::{MovesInfo, VoterChangeInfo};

        // Single forceable concern suggests --force.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node drain",
            &[ConcernInfo::from(Concern::TooFewStores {
                left: 2,
                need: 3,
            })],
        )
        .expect("render");
        let one = String::from_utf8(buf).expect("utf8");
        assert!(one.contains("(--force passes over this)"), "text={one}");
        assert!(one.contains("re-run with --force"), "text={one}");

        // Non-forceable concern alone NEVER suggests --force.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node demote",
            &[ConcernInfo::from(Concern::NoMajority { left: 1, need: 2 })],
        )
        .expect("render");
        let non_force = String::from_utf8(buf).expect("utf8");
        assert!(
            non_force.contains("(cannot be overridden)"),
            "text={non_force}"
        );
        assert!(!non_force.contains("--force"), "text={non_force}");

        // Mixed concerns label each line and do not suggest --force alone.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node drain",
            &[
                ConcernInfo::from(Concern::NoSequencer),
                ConcernInfo::from(Concern::NoMajority { left: 1, need: 2 }),
            ],
        )
        .expect("render");
        let mixed = String::from_utf8(buf).expect("utf8");
        assert!(mixed.contains("(--force passes over this)"), "text={mixed}");
        assert!(mixed.contains("(cannot be overridden)"), "text={mixed}");
        assert!(!mixed.contains("re-run with --force"), "text={mixed}");

        // INFO shows moves (including no place) and cancelled voter change.
        let info = ClusterInfoResponse {
            cluster_id: "11".repeat(16),
            cluster_version: 1,
            active_generation: Some("22".repeat(16)),
            generations: vec!["22".repeat(16)],
            applied_slot: 50,
            registry_time_ms: 100_000,
            tick_seq: 9,
            shard_count: 4,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            configured_slot: 40,
            elected_slot: 30,
            voter_replicas: vec![1, 2, 3],
            voter_nodes: vec![1, 2, 3],
            voter_change: Some(VoterChangeInfo {
                requested_slot: 48,
                voter_replicas: vec![1, 2, 3, 4],
                effective_slot: None,
                cancelled: true,
            }),
            settings: ClusterSettingsInfo::from(&Settings::default()),
            moves: MovesInfo {
                waiting: 2,
                running: 1,
                stalled: 1,
                unresolved: 2,
                blocked: 1,
                may_start: 7,
                has_place: false,
            },
            rebalance: None,
            node_count: 4,
            active_tokens: 0,
            admins_only: false,
        };
        let mut buf = Vec::new();
        write_cluster_info_text(&mut buf, &info).expect("info text");
        let info_text = String::from_utf8(buf).expect("utf8");
        assert!(
            info_text.contains(
                "voter_change: requested_slot=48 effective_slot=- voter_replicas=[1,2,3,4] cancelled=true\n"
            ),
            "text={info_text}"
        );
        assert!(
            info_text.contains("moves: waiting=2 running=1 stalled=1 (no place for new epochs)\n"),
            "text={info_text}"
        );

        // NODE.LIST shows draining, full, and shards still to leave.
        let mut n = mk_node(3, true, Some(13), true);
        n.state = "draining".into();
        n.draining = true;
        n.full = true;
        n.shards_to_give_up = 5;
        let nl = NodeListResponse {
            applied_slot: 50,
            nodes: vec![n],
            next_cursor: None,
        };
        let mut buf = Vec::new();
        write_node_list_text(&mut buf, &nl).expect("node list text");
        let nl_text = String::from_utf8(buf).expect("utf8");
        assert!(
            nl_text.contains("URL\tFULL\tTO_LEAVE\tBINARY\tMAX_VERSION"),
            "text={nl_text}"
        );
        assert!(
            nl_text.contains("3\t3\tdraining\tyes\tyes") && nl_text.contains("\tyes\t5\t-\t-\n"),
            "text={nl_text}"
        );
    }

    #[test]
    fn block_unblock_remove_text_and_copy_refusal_formatters() {
        use autobus_core::registry::Concern;

        // HasCopies alone with >= 2 copies left and known duration: human-readable duration + --force hint.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node remove",
            &[ConcernInfo::from(Concern::HasCopies {
                shards: 2,
                left: 2,
                for_ms: Some(7_200_000),
            })],
        )
        .expect("render");
        let hc_timed = String::from_utf8(buf).expect("utf8");
        assert!(hc_timed.contains("2 shards"), "text={hc_timed}");
        assert!(
            hc_timed.contains("at least 2 copies would stay on other up nodes"),
            "text={hc_timed}"
        );
        assert!(hc_timed.contains("trimmed in about 2h"), "text={hc_timed}");
        assert!(
            hc_timed.contains("(--force passes over this)"),
            "text={hc_timed}"
        );
        assert!(
            hc_timed.contains("re-run with --force to pass over this concern"),
            "text={hc_timed}"
        );
        assert!(!hc_timed.contains("shard force-end"), "text={hc_timed}");

        // HasCopies alone with left == 1 and None duration: warns one more failure loses it
        // and explains open-epoch requirement.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node remove",
            &[ConcernInfo::from(Concern::HasCopies {
                shards: 1,
                left: 1,
                for_ms: None,
            })],
        )
        .expect("render");
        let hc_none = String::from_utf8(buf).expect("utf8");
        assert!(hc_none.contains("1 shard"), "text={hc_none}");
        assert!(hc_none.contains("only 1 copy would stay"), "text={hc_none}");
        assert!(
            hc_none.contains("one more failure loses it"),
            "text={hc_none}"
        );
        assert!(hc_none.contains("no open epoch"), "text={hc_none}");
        assert!(
            hc_none.contains("once the shard has one again"),
            "text={hc_none}"
        );
        assert!(hc_none.contains("re-run with --force"), "text={hc_none}");

        // TakesLastCopy + HasCopies (left == 0) together: makes 0 copies = no copy left explicit,
        // suggests `shard force-end`, and does NOT suggest re-running with `--force`.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node remove",
            &[
                ConcernInfo::from(Concern::TakesLastCopy { shards: 1 }),
                ConcernInfo::from(Concern::HasCopies {
                    shards: 3,
                    left: 0,
                    for_ms: Some(122_000),
                }),
            ],
        )
        .expect("render");
        let both = String::from_utf8(buf).expect("utf8");
        assert!(both.contains("(cannot be overridden)"), "text={both}");
        assert!(both.contains("(--force passes over this)"), "text={both}");
        assert!(
            both.contains(
                "0 copies would stay on up nodes, so at least one record would have no copy left"
            ),
            "text={both}"
        );
        assert!(both.contains("trimmed in about 2m2s"), "text={both}");
        assert!(both.contains("autobus shard force-end"), "text={both}");
        assert!(!both.contains("re-run with --force"), "text={both}");
        assert!(
            both.contains("cannot proceed while non-overridable concerns remain"),
            "text={both}"
        );

        // Block, unblock, and remove text formatters (including voter note on block).
        let mut buf = Vec::new();
        write_node_block_text(
            &mut buf,
            &NodeBlockResponse {
                dry_run: true,
                node: 2,
                expect: 12,
                changed_slot: None,
            },
            Some("node 2 is a voter; demote it next"),
        )
        .expect("render");
        let b_dry = String::from_utf8(buf).expect("utf8");
        assert_eq!(b_dry.lines().next(), Some("dry run: nothing was changed"));
        assert!(b_dry.contains("node 2 would be blocked"), "text={b_dry}");
        assert!(b_dry.contains("note: node 2 is a voter"), "text={b_dry}");

        let mut buf = Vec::new();
        write_node_block_text(
            &mut buf,
            &NodeBlockResponse {
                dry_run: false,
                node: 4,
                expect: 14,
                changed_slot: Some(55),
            },
            None,
        )
        .expect("render");
        let b_real = String::from_utf8(buf).expect("utf8");
        assert!(
            b_real.contains("node 4 blocked (changed_slot=55, expect_slot=14)"),
            "text={b_real}"
        );
        assert!(!b_real.contains("note:"), "text={b_real}");

        let mut buf = Vec::new();
        write_node_unblock_text(
            &mut buf,
            &NodeUnblockResponse {
                dry_run: false,
                node: 4,
                expect: 55,
                changed_slot: Some(56),
            },
        )
        .expect("render");
        let u_real = String::from_utf8(buf).expect("utf8");
        assert!(
            u_real.contains("node 4 active (changed_slot=56, expect_slot=55)"),
            "text={u_real}"
        );

        let mut buf = Vec::new();
        write_node_remove_text(
            &mut buf,
            &NodeRemoveResponse {
                dry_run: true,
                node: 4,
                expect: 56,
                changed_slot: None,
            },
        )
        .expect("render");
        let r_dry = String::from_utf8(buf).expect("utf8");
        assert_eq!(r_dry.lines().next(), Some("dry run: nothing was changed"));
        assert!(
            r_dry.contains("node 4 would be removed permanently"),
            "text={r_dry}"
        );

        let mut buf = Vec::new();
        write_node_remove_text(
            &mut buf,
            &NodeRemoveResponse {
                dry_run: false,
                node: 4,
                expect: 56,
                changed_slot: Some(60),
            },
        )
        .expect("render");
        let r_real = String::from_utf8(buf).expect("utf8");
        assert!(
            r_real.contains("node 4 removed permanently (changed_slot=60, expect_slot=56)"),
            "text={r_real}"
        );
    }

    #[test]
    fn node_update_zone_mapping_and_new_text_formatters() {
        // Empty node update fails locally.
        assert!(
            build_node_update_request(&NodeUpdateArgs {
                node: 1,
                advertise: None,
                zone: None,
                weight: None,
                dry_run: false,
                force: false,
            })
            .is_err()
        );
        // Omitted --zone -> None; --zone "" -> Some(None); --zone az -> Some(Some("az")).
        let req_omitted = build_node_update_request(&NodeUpdateArgs {
            node: 1,
            advertise: None,
            zone: None,
            weight: Some(12),
            dry_run: false,
            force: false,
        })
        .expect("omitted");
        assert_eq!(req_omitted.zone, None);
        assert_eq!(req_omitted.weight, Some(12));

        let req_clear = build_node_update_request(&NodeUpdateArgs {
            node: 1,
            advertise: None,
            zone: Some(String::new()),
            weight: None,
            dry_run: false,
            force: false,
        })
        .expect("clear");
        assert_eq!(req_clear.zone, Some(None));

        let req_set = build_node_update_request(&NodeUpdateArgs {
            node: 1,
            advertise: Some("wss://n1.example.com:7422".into()),
            zone: Some("us-east-1a".into()),
            weight: None,
            dry_run: true,
            force: true,
        })
        .expect("set");
        assert_eq!(req_set.zone, Some(Some("us-east-1a".into())));
        assert_eq!(req_set.url.as_deref(), Some("wss://n1.example.com:7422"));

        // FewerZones renders as forceable in unsafe refusal output.
        let mut buf = Vec::new();
        write_unsafe_refusal(
            &mut buf,
            "node update",
            &[ConcernInfo::from(
                autobus_core::registry::Concern::FewerZones { left: 2, need: 3 },
            )],
        )
        .expect("render");
        let fz_text = String::from_utf8(buf).expect("utf8");
        assert!(fz_text.contains("2 placement zones"), "text={fz_text}");
        assert!(
            fz_text.contains("(--force passes over this)"),
            "text={fz_text}"
        );
        assert!(fz_text.contains("re-run with --force"), "text={fz_text}");
    }

    #[tokio::test]
    async fn retry_admin_reports_last_server_refusal_when_later_try_times_out() {
        use autobus_core::ingress::AdminError;
        use std::collections::VecDeque;

        // 1. Read-only (Standard): first try returns NotReady, second try times
        //    out after the deadline: reports the last server refusal without
        //    the changing-command warning.
        let mut outcomes: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::NotReady,
            ))),
            Err(ClientError::Timeout),
        ]);
        let mut calls = 0usize;
        let err = retry_with_policy(
            Duration::from_millis(250),
            RetryPolicy::Standard,
            false,
            "node list",
            async |_| {
                calls += 1;
                let next = outcomes.pop_front().unwrap_or(Err(ClientError::Timeout));
                if matches!(next, Err(ClientError::Timeout)) {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                next
            },
        )
        .await
        .expect_err("should fail with last server refusal");
        assert!(calls >= 2, "expected at least 2 tries, got {calls}");
        match err {
            ClientError::Server(env) => {
                assert!(env.error.retryable);
                assert_eq!(env.error.reason, "not_ready");
                assert!(
                    env.error.description.contains("timed out")
                        && env.error.description.contains("node is not ready")
                        && !env.error.description.contains("may have been made"),
                    "desc={}",
                    env.error.description
                );
            }
            other => panic!("expected Server(NotReady), got {other:?}"),
        }

        // 2. Read-only (Standard): first try returns NotReached, second
        //    disconnects past deadline: preserves node ID and explanation.
        let mut outcomes2: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::NotReached { node: NodeId(3) },
            ))),
            Err(ClientError::Disconnected("eof".into())),
        ]);
        let mut calls2 = 0usize;
        let err2 = retry_with_policy(
            Duration::from_millis(250),
            RetryPolicy::Standard,
            false,
            "node list",
            async |_| {
                calls2 += 1;
                let next = outcomes2
                    .pop_front()
                    .unwrap_or(Err(ClientError::Disconnected("eof".into())));
                if matches!(next, Err(ClientError::Disconnected(_))) {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                next
            },
        )
        .await
        .expect_err("should preserve NotReached");
        assert!(calls2 >= 2, "expected at least 2 tries, got {calls2}");
        match err2 {
            ClientError::Server(env) => {
                assert!(env.error.description.contains("node 3"));
                assert!(env.error.description.contains("nothing was proposed"));
                assert!(!env.error.description.contains("may have been made"));
            }
            other => panic!("expected Server(NotReached), got {other:?}"),
        }

        // 3. No server refusal ever arrived: returns Timeout directly.
        let err3: ClientError = retry_with_policy(
            Duration::from_millis(40),
            RetryPolicy::Standard,
            false,
            "node list",
            async |_| -> Result<(), ClientError> {
                tokio::time::sleep(Duration::from_millis(60)).await;
                Err(ClientError::Timeout)
            },
        )
        .await
        .expect_err("should time out");
        assert!(matches!(err3, ClientError::Timeout));

        // 4. Changing command (PinnedSlot): UnknownOutcome first, then NotReady
        //    until time runs out. Must report the last response AND warn that a
        //    try got no clear answer so the change may have been made (and must
        //    not keep reason="not_ready" or retryable=true).
        let mut outcomes4: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::UnknownOutcome,
            ))),
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::NotReady,
            ))),
        ]);
        let mut calls4 = 0usize;
        let err4 = retry_with_policy(
            Duration::from_millis(250),
            RetryPolicy::PinnedSlot,
            false,
            "node remove",
            async |_| {
                calls4 += 1;
                let next = outcomes4.pop_front().unwrap_or_else(|| {
                    Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                        AdminError::NotReady,
                    )))
                });
                if calls4 >= 2 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                next
            },
        )
        .await
        .expect_err("should warn about possible change");
        assert!(calls4 >= 2, "expected at least 2 tries, got {calls4}");
        match err4 {
            ClientError::Server(env) => {
                assert_eq!(env.error.reason, "unknown_outcome");
                assert!(!env.error.retryable);
                assert!(
                    env.error.description.contains("timed out")
                        && env.error.description.contains("node is not ready")
                        && env.error.description.contains("may have been made")
                        && env.error.description.contains("look before you try again"),
                    "desc={}",
                    env.error.description
                );
            }
            other => panic!("expected Server(unknown_outcome), got {other:?}"),
        }

        // 5. Changing command (PinnedSlot): NotReady first, then Timeout until
        //    time runs out. The later Timeout had no clear answer, so the
        //    warning must appear here too.
        let mut outcomes5: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::NotReady,
            ))),
            Err(ClientError::Timeout),
        ]);
        let mut calls5 = 0usize;
        let err5 = retry_with_policy(
            Duration::from_millis(250),
            RetryPolicy::PinnedSlot,
            false,
            "node remove",
            async |_| {
                calls5 += 1;
                let next = outcomes5.pop_front().unwrap_or(Err(ClientError::Timeout));
                if matches!(next, Err(ClientError::Timeout)) {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                next
            },
        )
        .await
        .expect_err("should warn about possible change after timeout");
        assert!(calls5 >= 2, "expected at least 2 tries, got {calls5}");
        match err5 {
            ClientError::Server(env) => {
                assert_eq!(env.error.reason, "unknown_outcome");
                assert!(!env.error.retryable);
                assert!(
                    env.error.description.contains("timed out")
                        && env.error.description.contains("node is not ready")
                        && env.error.description.contains("may have been made")
                        && env.error.description.contains("look before you try again"),
                    "desc={}",
                    env.error.description
                );
            }
            other => panic!("expected Server(unknown_outcome), got {other:?}"),
        }

        // 6. Changing command (PinnedSlot) where every try returned clear
        //    NotReady (no uncertain try): keeps reason="not_ready" and
        //    retryable=true with no spurious "may have been made" warning.
        let err6: ClientError = retry_with_policy(
            Duration::from_millis(120),
            RetryPolicy::PinnedSlot,
            false,
            "node remove",
            async |_| -> Result<(), ClientError> {
                Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                    AdminError::NotReady,
                )))
            },
        )
        .await
        .expect_err("should fail with NotReady");
        match err6 {
            ClientError::Server(env) => {
                assert_eq!(env.error.reason, "not_ready");
                assert!(env.error.retryable);
                assert!(!env.error.description.contains("may have been made"));
            }
            other => panic!("expected Server(not_ready), got {other:?}"),
        }

        // 7. Changing command (PinnedSlot): first try gets UnknownOutcome
        //    (change applied, answer lost), second try gets Rejected::Changed:
        //    must NOT say "by someone else" and must warn that an earlier try
        //    of this command may have made the change.
        let mut outcomes7: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::UnknownOutcome,
            ))),
            Err(ClientError::Server(ErrorEnvelope::from_rejected(
                autobus_core::registry::Rejected::Changed { current: Slot(42) },
            ))),
        ]);
        let err7 = retry_with_policy(
            Duration::from_secs(2),
            RetryPolicy::PinnedSlot,
            false,
            "node promote",
            async |_| outcomes7.pop_front().unwrap_or(Err(ClientError::Timeout)),
        )
        .await
        .expect_err("should qualify changed after uncertain try");
        match err7 {
            ClientError::Server(env) => {
                assert_eq!(env.error.reason, "changed_after_uncertain");
                assert!(!env.error.description.contains("someone else"));
                assert!(
                    env.error.description.contains("current slot is 42")
                        && env
                            .error
                            .description
                            .contains("earlier try of this command")
                        && env.error.description.contains("may have made the change")
                        && env.error.description.contains("look before you try again"),
                    "desc={}",
                    env.error.description
                );
            }
            other => panic!("expected Server(changed_after_uncertain), got {other:?}"),
        }

        // 8. Changing command (PinnedSlot and Mutate) with NO answer at all
        //    (every try times out or disconnects): warns that the change may
        //    have been made, while ReadOnly / dry-run stays bare Timeout.
        for policy in [RetryPolicy::PinnedSlot, RetryPolicy::Mutate] {
            let err_to: ClientError = retry_with_policy(
                Duration::from_millis(40),
                policy,
                false,
                "node drain",
                async |_| -> Result<(), ClientError> {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Err(ClientError::Timeout)
                },
            )
            .await
            .expect_err("should warn on no-answer timeout");
            match err_to {
                ClientError::Server(env) => {
                    assert_eq!(env.error.reason, "unknown_outcome");
                    assert!(!env.error.retryable);
                    assert!(
                        env.error.description.contains("request timed out")
                            && env.error.description.contains("no answer arrived")
                            && env.error.description.contains("may have been made")
                            && env.error.description.contains("look before you try again"),
                        "policy={policy:?} desc={}",
                        env.error.description
                    );
                }
                other => panic!("expected Server(unknown_outcome) for {policy:?}, got {other:?}"),
            }

            let err_dc: ClientError = retry_with_policy(
                Duration::from_millis(40),
                policy,
                false,
                "node drain",
                async |_| -> Result<(), ClientError> {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Err(ClientError::Disconnected("eof".into()))
                },
            )
            .await
            .expect_err("should warn on no-answer disconnect");
            match err_dc {
                ClientError::Server(env) => {
                    assert_eq!(env.error.reason, "unknown_outcome");
                    assert!(!env.error.retryable);
                    assert!(
                        env.error.description.contains("disconnected")
                            && env.error.description.contains("no answer arrived")
                            && env.error.description.contains("may have been made"),
                        "policy={policy:?} desc={}",
                        env.error.description
                    );
                }
                other => panic!("expected Server(unknown_outcome) for {policy:?}, got {other:?}"),
            }
        }
        assert_eq!(write_retry_policy(true), RetryPolicy::Standard);
        assert_eq!(write_retry_policy(false), RetryPolicy::PinnedSlot);

        // 9. Every refusal after an uncertain try on a changing command carries
        //    the warning (including `not_admin`, `ClientError::Auth` on
        //    reconnect, and `Mutate` refusals), while read-only / first-try
        //    refusals do not.
        let mut outcomes_not_admin: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::UnknownOutcome,
            ))),
            Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                AdminError::NotAdmin,
            ))),
        ]);
        let err_not_admin = retry_with_policy(
            Duration::from_secs(2),
            RetryPolicy::PinnedSlot,
            false,
            "key revoke",
            async |_| {
                outcomes_not_admin
                    .pop_front()
                    .unwrap_or(Err(ClientError::Timeout))
            },
        )
        .await
        .expect_err("should warn on not_admin after uncertain try");
        match err_not_admin {
            ClientError::Server(env) => {
                assert_eq!(env.error.code, 403);
                assert_eq!(env.error.reason, "permission_denied");
                assert!(
                    env.error.description.ends_with(UNCERTAIN_TRY_WARNING),
                    "desc={}",
                    env.error.description
                );
            }
            other => panic!("expected Server(permission_denied), got {other:?}"),
        }

        let mut outcomes_auth: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Disconnected("eof".into())),
            Err(ClientError::Auth("revoked key".into())),
        ]);
        let err_auth = retry_with_policy(
            Duration::from_secs(2),
            RetryPolicy::PinnedSlot,
            false,
            "key revoke",
            async |_| {
                outcomes_auth
                    .pop_front()
                    .unwrap_or(Err(ClientError::Timeout))
            },
        )
        .await
        .expect_err("should warn on ClientError::Auth after uncertain try");
        match err_auth {
            ClientError::Auth(msg) => {
                assert!(
                    msg.contains("revoked key") && msg.ends_with(UNCERTAIN_TRY_WARNING),
                    "msg={msg}"
                );
            }
            other => panic!("expected ClientError::Auth, got {other:?}"),
        }

        let mut outcomes_mutate: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Disconnected("eof".into())),
            Err(ClientError::Server(ErrorEnvelope::from_rejected(
                autobus_core::registry::Rejected::WrongState {
                    phase: autobus_core::registry::Phase::Recovered,
                    version: Some(1),
                },
            ))),
        ]);
        let err_mutate = retry_with_policy(
            Duration::from_secs(2),
            RetryPolicy::Mutate,
            false,
            "shard force-end",
            async |_| {
                outcomes_mutate
                    .pop_front()
                    .unwrap_or(Err(ClientError::Timeout))
            },
        )
        .await
        .expect_err("should warn on Mutate refusal after disconnect");
        match err_mutate {
            ClientError::Server(env) => {
                assert_eq!(env.error.reason, "wrong_state");
                assert!(
                    env.error.description.ends_with(UNCERTAIN_TRY_WARNING),
                    "desc={}",
                    env.error.description
                );
            }
            other => panic!("expected Server(wrong_state), got {other:?}"),
        }

        // Standard (read-only / --dry-run): disconnect then Auth/NotAdmin gets
        // NO uncertain-change warning.
        let mut outcomes_std: VecDeque<Result<(), ClientError>> = VecDeque::from([
            Err(ClientError::Disconnected("eof".into())),
            Err(ClientError::Auth("revoked key".into())),
        ]);
        let err_std = retry_with_policy(
            Duration::from_secs(2),
            RetryPolicy::Standard,
            false,
            "key list",
            async |_| {
                outcomes_std
                    .pop_front()
                    .unwrap_or(Err(ClientError::Timeout))
            },
        )
        .await
        .expect_err("should return plain Auth on Standard");
        match err_std {
            ClientError::Auth(msg) => {
                assert!(!msg.contains("may have made the change"), "msg={msg}");
            }
            other => panic!("expected ClientError::Auth, got {other:?}"),
        }

        // First-try refusal on a changing command (no prior uncertain try): NO
        // uncertain-change warning.
        let err_first: ClientError = retry_with_policy(
            Duration::from_secs(2),
            RetryPolicy::PinnedSlot,
            false,
            "key revoke",
            async |_| -> Result<(), ClientError> {
                Err(ClientError::Server(ErrorEnvelope::from_admin_error(
                    AdminError::NotAdmin,
                )))
            },
        )
        .await
        .expect_err("should return plain NotAdmin on first try");
        match err_first {
            ClientError::Server(env) => {
                assert!(!env.error.description.contains("may have made the change"));
            }
            other => panic!("expected Server(not_admin), got {other:?}"),
        }
    }

    #[test]
    fn queue_text_formatters_and_default_timeout_resolution() {
        let mut buf = Vec::new();
        write_queue_info_text(
            &mut buf,
            &QueueInfoResponse {
                queue: "orders.empty".into(),
                first: None,
                last: None,
                records: 0,
                uncounted: 0,
                after: None,
            },
            ShardId(17),
        )
        .expect("render empty queue info");
        let empty_text = String::from_utf8(buf).expect("utf8");
        assert_eq!(
            empty_text,
            "queue: orders.empty\nshard: 17\nfirst: -\nlast: -\nrecords: 0\nuncounted: 0\n"
        );

        let mut buf = Vec::new();
        write_queue_info_text(
            &mut buf,
            &QueueInfoResponse {
                queue: "orders.live".into(),
                first: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:1".into()),
                last: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:12".into()),
                records: 7,
                uncounted: 4,
                after: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:5".into()),
            },
            ShardId(3),
        )
        .expect("render populated queue info");
        let pop_text = String::from_utf8(buf).expect("utf8");
        assert_eq!(
            pop_text,
            "queue: orders.live\nshard: 3\nfirst: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:1\nlast: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:12\nrecords: 7\nafter: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:5\nuncounted: 4\n"
        );

        let mut buf = Vec::new();
        write_queue_list_text(
            &mut buf,
            &QueueListResponse {
                queues: vec![QueueEntryInfo {
                    queue: "orders.a".into(),
                    first: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:1".into(),
                    last: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:9".into(),
                    records: 9,
                }],
                next_cursor: None,
                uncounted: 0,
            },
        )
        .expect("render queue list");
        let list_text = String::from_utf8(buf).expect("utf8");
        assert_eq!(
            list_text,
            "QUEUE\tFIRST\tLAST\tRECORDS\norders.a\taaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:1\taaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1:9\t9\n"
        );

        let default_global = GlobalOpts {
            server: Vec::new(),
            key: None,
            ca: None,
            wireguard: None,
            timeout: None,
            json: false,
            verbose: false,
        };
        assert_eq!(
            resolve_timeout(&default_global, crate::DEFAULT_REQUEST_TIMEOUT),
            Ok(Duration::from_secs(10))
        );
        assert_eq!(
            resolve_timeout(&default_global, DEFAULT_QUEUE_LIST_TIMEOUT),
            Ok(Duration::from_secs(60))
        );
        let custom_global = GlobalOpts {
            timeout: Some("25s".into()),
            ..default_global.clone()
        };
        assert_eq!(
            resolve_timeout(&custom_global, DEFAULT_QUEUE_LIST_TIMEOUT),
            Ok(Duration::from_secs(25))
        );
        let bad_global = GlobalOpts {
            timeout: Some("bogus".into()),
            ..default_global
        };
        assert!(matches!(
            resolve_timeout(&bad_global, DEFAULT_QUEUE_LIST_TIMEOUT),
            Err((EXIT_INVALID_ARG, _))
        ));
    }

    #[test]
    fn key_list_renders_node_grant_author_and_node_list_keeps_table_columns() {
        let mut buf = Vec::new();
        write_key_list_text(
            &mut buf,
            &KeyListResponse {
                applied_slot: 50,
                keys: vec![
                    KeyInfo {
                        key: "UROOT".into(),
                        permissions: vec!["publish".into(), "read".into(), "admin".into()],
                        name: Some("root".into()),
                        by: None,
                        by_node: None,
                        changed_slot: 1,
                    },
                    KeyInfo {
                        key: "UDISK".into(),
                        permissions: vec!["publish".into(), "read".into(), "admin".into()],
                        name: None,
                        by: None,
                        by_node: Some(3),
                        changed_slot: 42,
                    },
                    KeyInfo {
                        key: "UWORKER".into(),
                        permissions: vec!["read".into()],
                        name: Some("reader".into()),
                        by: Some("UROOT".into()),
                        by_node: None,
                        changed_slot: 43,
                    },
                ],
                next_cursor: None,
            },
        )
        .expect("render key list");
        let text = String::from_utf8(buf).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "KEY\tPERMISSIONS\tNAME\tBY\tCHANGED");
        assert_eq!(lines[1], "UROOT\tpublish,read,admin\troot\t-\t1");
        assert_eq!(lines[2], "UDISK\tpublish,read,admin\t-\tnode 3\t42");
        assert_eq!(lines[3], "UWORKER\tread\treader\tUROOT\t43");

        let mut node = mk_node(4, true, Some(10), false);
        node.replica_id = 9;
        node.previous_replica = Some(4);
        let mut nbuf = Vec::new();
        write_node_list_text(
            &mut nbuf,
            &NodeListResponse {
                applied_slot: 50,
                nodes: vec![node],
                next_cursor: None,
            },
        )
        .expect("render node list");
        let ntext = String::from_utf8(nbuf).expect("utf8");
        let nlines: Vec<&str> = ntext.lines().collect();
        assert_eq!(
            nlines[0],
            "NODE\tREPLICA\tSTATE\tUP\tVOTER\tROLES\tWEIGHT\tZONE\tBOOT\tSUSPECTS\tBANNED\tURL\tFULL\tTO_LEAVE\tBINARY\tMAX_VERSION"
        );
        assert_eq!(nlines[1].split('\t').count(), 16);
        assert!(
            nlines[1].starts_with("4\t9\tactive\t"),
            "line={}",
            nlines[1]
        );
    }

    #[test]
    fn explain_bare_config_set_error_explains_older_server_refusals_and_keeps_warning() {
        let info = ClusterInfoResponse {
            cluster_id: "01".repeat(16),
            cluster_version: 1,
            active_generation: Some("02".repeat(16)),
            generations: vec!["02".repeat(16)],
            applied_slot: 10,
            registry_time_ms: 1_000,
            tick_seq: 1,
            shard_count: 4,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            configured_slot: 0,
            elected_slot: 0,
            voter_replicas: vec![1],
            voter_nodes: vec![1],
            voter_change: None,
            settings: ClusterSettingsInfo::from(&Settings::default()),
            moves: autobus_nats::MovesInfo {
                waiting: 0,
                running: 0,
                stalled: 0,
                unresolved: 0,
                blocked: 0,
                may_start: 8,
                has_place: true,
            },
            rebalance: None,
            node_count: 1,
            active_tokens: 0,
            admins_only: false,
        };
        let change = SettingsChange {
            node_timeout_ms: Some(999),
            ..SettingsChange::default()
        };

        // Bare refusal from an older server gets explained.
        let bare = ClientError::Server(ErrorEnvelope::from_rejected(Rejected::Invalid));
        let explained = explain_bare_config_set_error(&info, &change, bare);
        assert!(matches!(
            explained,
            ClientError::Server(ref env)
                if env.error.description == "node_timeout_ms is from 1000 to 86400000"
        ));

        // Uncertain-try suffix is preserved.
        let mut with_warn = ErrorEnvelope::from_rejected(Rejected::Invalid);
        with_warn.error.description =
            format!("{}; {UNCERTAIN_TRY_WARNING}", with_warn.error.description);
        let explained =
            explain_bare_config_set_error(&info, &change, ClientError::Server(with_warn));
        assert!(matches!(
            explained,
            ClientError::Server(ref env)
                if env.error.description
                    == format!("node_timeout_ms is from 1000 to 86400000; {UNCERTAIN_TRY_WARNING}")
        ));

        // A server that already explained the refusal is left untouched.
        let already = ClientError::Server(ErrorEnvelope::invalid_request(
            "node_timeout_ms is from 500 to 60000",
        ));
        let kept = explain_bare_config_set_error(&info, &change, already);
        assert!(matches!(
            kept,
            ClientError::Server(ref env)
                if env.error.description == "node_timeout_ms is from 500 to 60000"
        ));

        // A valid local setting refused by a stricter cluster stays bare.
        let valid_change = SettingsChange {
            tick_interval_ms: Some(2_000),
            ..SettingsChange::default()
        };
        let bare = ClientError::Server(ErrorEnvelope::from_rejected(Rejected::Invalid));
        let unchanged = explain_bare_config_set_error(&info, &valid_change, bare);
        assert!(matches!(
            unchanged,
            ClientError::Server(ref env)
                if env.error.description == "registry rejected command as invalid"
        ));
    }

    #[test]
    fn validate_force_end_plan_file_handles_recovered_entries_and_rejects_mixed_phases() {
        let gen_id = "11".repeat(16);
        let destroyed = format!("{gen_id}:2:12");
        let mk_entry = |req: &str, shard: u32, epoch: u32, state: &str, ver: u32, r: (u64, u64)| {
            ForceEndPlanFileEntry {
                request_id: req.into(),
                generation: gen_id.clone(),
                shard,
                epoch,
                expected_state: state.into(),
                decision_version: Some(ver),
                decided_end: Some(100),
                reviewed: None,
                loss_range: Some(OffsetRangeInfo {
                    first: r.0,
                    last: r.1,
                }),
                surviving_ranges: Vec::new(),
                proposed_losses: vec![LossRangeInfo {
                    first: r.0,
                    last: Some(r.1),
                }],
                gone: vec![destroyed.clone()],
                notes: Vec::new(),
            }
        };

        let ok_plan = ForceEndPlanFile {
            plan_version: FORCE_END_PLAN_VERSION,
            cluster_id: "aa".repeat(16),
            applied_slot: 50,
            destroyed_node: destroyed.clone(),
            entries: vec![
                mk_entry(&"01".repeat(16), 0, 1, "recovered", 2, (11, 25)),
                mk_entry(&"02".repeat(16), 0, 1, "recovered", 3, (41, 60)),
            ],
            excluded: vec![ForceEndPlanExcluded {
                generation: gen_id.clone(),
                shard: 1,
                epoch: 1,
                phase: "recovered".into(),
                reason: "needs_other_holders".into(),
                detail: "needs another holder".into(),
            }],
        };
        let validated = validate_force_end_plan_file(&ok_plan).expect("valid recovered plan");
        assert!(validated.all_gone_nodes.contains(&NodeId(2)));

        let mixed_decided_recovered = ForceEndPlanFile {
            entries: vec![
                mk_entry(&"01".repeat(16), 0, 1, "decided", 0, (1, 10)),
                mk_entry(&"02".repeat(16), 0, 1, "recovered", 1, (11, 20)),
            ],
            excluded: Vec::new(),
            ..ok_plan.clone()
        };
        let err = validate_force_end_plan_file(&mixed_decided_recovered)
            .expect_err("must reject mixed decided and recovered");
        assert!(err.contains("mixes decided and recovered"), "err={err}");

        let mixed_fenced_recovered = ForceEndPlanFile {
            entries: vec![
                ForceEndPlanFileEntry {
                    request_id: "01".repeat(16),
                    generation: gen_id.clone(),
                    shard: 0,
                    epoch: 1,
                    expected_state: "fenced".into(),
                    decision_version: None,
                    decided_end: None,
                    reviewed: Some(ReviewedEndInfo {
                        end: 10,
                        losses: vec![LossRangeInfo {
                            first: 11,
                            last: None,
                        }],
                    }),
                    loss_range: None,
                    surviving_ranges: vec![OffsetRangeInfo { first: 1, last: 10 }],
                    proposed_losses: vec![LossRangeInfo {
                        first: 11,
                        last: None,
                    }],
                    gone: vec![destroyed.clone()],
                    notes: Vec::new(),
                },
                mk_entry(&"02".repeat(16), 0, 1, "recovered", 0, (1, 10)),
            ],
            excluded: Vec::new(),
            ..ok_plan
        };
        let err = validate_force_end_plan_file(&mixed_fenced_recovered)
            .expect_err("must reject mixed fenced and recovered");
        assert!(err.contains("mixes fenced and recovered"), "err={err}");
    }

    #[test]
    fn cluster_info_admins_only_node_list_destroyed_and_admit_clients_review_text() {
        let gen_id = "ab".repeat(16);
        let mut info = ClusterInfoResponse {
            cluster_id: "01".repeat(16),
            cluster_version: 1,
            active_generation: Some(gen_id.clone()),
            generations: vec![gen_id.clone()],
            applied_slot: 50,
            registry_time_ms: 10_000,
            tick_seq: 5,
            shard_count: 4,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            configured_slot: 1,
            elected_slot: 50,
            voter_replicas: vec![3, 4, 5],
            voter_nodes: vec![3, 4, 5],
            voter_change: None,
            settings: ClusterSettingsInfo::from(&Settings::default()),
            moves: autobus_nats::MovesInfo {
                waiting: 0,
                running: 0,
                stalled: 0,
                unresolved: 0,
                blocked: 0,
                may_start: 8,
                has_place: true,
            },
            rebalance: None,
            node_count: 5,
            active_tokens: 0,
            admins_only: false,
        };

        // Text omits `clients:` when clients are admitted, shows it when admins_only=true.
        let mut buf_open = Vec::new();
        write_cluster_info_text(&mut buf_open, &info).expect("open text");
        let open_text = String::from_utf8(buf_open).expect("utf8");
        assert!(
            !open_text.contains("clients: admins only"),
            "open text must omit admins_only line: {open_text}"
        );

        info.admins_only = true;
        let mut buf_closed = Vec::new();
        write_cluster_info_text(&mut buf_closed, &info).expect("closed text");
        let closed_text = String::from_utf8(buf_closed).expect("utf8");
        assert!(
            closed_text.contains("clients: admins only")
                && closed_text.contains("autobus cluster admit-clients"),
            "closed text={closed_text}"
        );

        // Node list marks destroyed nodes in column 3 while keeping 16 TSV columns.
        let mut n_destroyed = mk_node(2, false, Some(12), false);
        n_destroyed.state = "blocked".into();
        n_destroyed.destroyed = true;
        let mut n_blocked = mk_node(4, false, Some(54), false);
        n_blocked.state = "blocked".into();
        let mut nbuf = Vec::new();
        write_node_list_text(
            &mut nbuf,
            &NodeListResponse {
                applied_slot: 50,
                nodes: vec![n_destroyed.clone(), n_blocked.clone()],
                next_cursor: None,
            },
        )
        .expect("node list text");
        let ntext = String::from_utf8(nbuf).expect("utf8");
        let nlines: Vec<&str> = ntext.lines().collect();
        assert_eq!(nlines[1].split('\t').count(), 16);
        assert_eq!(nlines[1].split('\t').nth(2), Some("blocked(destroyed)"));
        assert_eq!(nlines[2].split('\t').count(), 16);
        assert_eq!(nlines[2].split('\t').nth(2), Some("blocked"));

        // Admit-clients review shows generation, revoked-key warning, keys, blocked/destroyed nodes.
        let keys = vec![
            KeyInfo {
                key: "UADMIN".into(),
                permissions: vec!["publish".into(), "read".into(), "admin".into()],
                name: Some("root".into()),
                by: None,
                by_node: None,
                changed_slot: 1,
            },
            KeyInfo {
                key: "UAPP".into(),
                permissions: vec!["publish".into(), "read".into()],
                name: None,
                by: Some("UADMIN".into()),
                by_node: None,
                changed_slot: 2,
            },
        ];
        let mut rbuf = Vec::new();
        write_cluster_admit_clients_review_text(&mut rbuf, &info, &keys, &[n_destroyed, n_blocked])
            .expect("review text");
        let rtext = String::from_utf8(rbuf).expect("utf8");
        assert!(
            rtext.contains(&format!("generation: {gen_id}"))
                && rtext.contains("keys revoked")
                && rtext.contains("UADMIN  publish,read,admin  (root)")
                && rtext.contains("UAPP  publish,read")
                && rtext.contains("node 2 (destroyed)")
                && rtext.contains("node 4 (blocked)")
                && rtext.contains(&format!(
                    "autobus cluster admit-clients --generation {gen_id} --yes"
                )),
            "review={rtext}"
        );
    }

    #[test]
    fn write_node_list_text_names_failed_suspect_paths() {
        let mk_susp = |reporter: u64, paths: &[&str]| SuspicionInfo {
            reporter_node_id: reporter,
            reporter: format!("{}:{reporter}:1", "01".repeat(16)),
            seq: 1,
            failed_paths: paths.iter().map(|p| (*p).to_owned()).collect(),
        };

        let n1 = mk_node(1, true, Some(1), true);
        let mut n2 = mk_node(2, false, Some(4), false);
        n2.suspected_by = vec![
            mk_susp(1, &["fresh_dial"]),
            mk_susp(3, &["fresh_dial"]),
            mk_susp(4, &["fresh_dial"]),
        ];
        let mut n3 = mk_node(3, false, Some(7), false);
        n3.suspected_by = vec![
            mk_susp(1, &["fresh_dial", "probe"]),
            mk_susp(2, &["heartbeat", "custom"]),
        ];
        let mut n4 = mk_node(4, false, Some(9), false);
        n4.suspected_by = vec![mk_susp(1, &[])];

        let mut buf = Vec::new();
        write_node_list_text(
            &mut buf,
            &NodeListResponse {
                applied_slot: 50,
                nodes: vec![n1, n2, n3, n4],
                next_cursor: None,
            },
        )
        .expect("node list text");
        let text = String::from_utf8(buf).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 5);
        for line in &lines[1..] {
            assert_eq!(line.split('\t').count(), 16, "line={line}");
        }
        assert_eq!(lines[1].split('\t').nth(9), Some("0"));
        assert_eq!(lines[2].split('\t').nth(9), Some("3 fresh_dial"));
        assert_eq!(
            lines[3].split('\t').nth(9),
            Some("2 custom,fresh_dial,heartbeat,probe")
        );
        assert_eq!(lines[4].split('\t').nth(9), Some("1"));
    }

    #[test]
    fn count_node_shards_and_write_node_info_text_show_all_fields() {
        let gen_id = "aa".repeat(16);
        let mk_shard = |shard: u32, seq: Option<u64>, reps: &[u64]| ShardSummary {
            shard,
            current_generation: seq.map(|_| gen_id.clone()),
            current_epoch: seq.map(|_| 1),
            phase: seq.map(|_| "open".to_owned()),
            sequencer: seq.map(|n| format!("{gen_id}:{n}:10")),
            replicas: reps.iter().map(|n| format!("{gen_id}:{n}:10")).collect(),
            retained_epochs: usize::from(seq.is_some()),
            unresolved_count: 0,
            highest_epoch: seq.map(|_| 1),
            trim: None,
            store_gate: None,
            write_cap: None,
            id_hold: None,
            id_ready: true,
            stalled: false,
            has_to_move: false,
            move_waiting_for: None,
            oldest_unresolved_age_ms: None,
            blocked_on: Vec::new(),
            loss_ranges_count: 0,
            forced_loss_count: 0,
            abandoned_epochs: 0,
            receipt_count: 0,
            retained_bytes: 0,
            retained_bytes_lower_bound: false,
            reported_bytes: None,
            oldest_unresolved_stop_kind: None,
            oldest_unresolved_final_commit: None,
            oldest_unresolved_tails_reported: None,
        };
        let shards = vec![
            mk_shard(0, Some(1), &[1, 2]),
            mk_shard(1, Some(1), &[2, 3]),
            mk_shard(2, Some(3), &[1, 2]),
            mk_shard(3, None, &[]),
        ];
        assert_eq!(count_node_shards(1, &shards), (2, 2));
        assert_eq!(count_node_shards(2, &shards), (0, 3));
        assert_eq!(count_node_shards(3, &shards), (1, 1));
        assert_eq!(count_node_shards(99, &shards), (0, 0));

        let mut node = mk_node(2, false, Some(11), false);
        node.previous_replica = Some(7);
        node.state = "draining".into();
        node.draining = true;
        node.full = true;
        node.stopped = true;
        node.shards_to_give_up = 3;
        node.zone = Some("az-b".into());
        node.binary_version = Some("0.2.0".into());
        node.max_cluster_version = Some(2);
        node.banned = vec![format!("{gen_id}:2:4")];
        node.suspected_by = vec![SuspicionInfo {
            reporter_node_id: 1,
            reporter: format!("{gen_id}:1:10"),
            seq: 5,
            failed_paths: vec!["fresh_dial".into(), "probe".into()],
        }];
        let mut buf = Vec::new();
        write_node_info_text(&mut buf, 42, &node, 0, 3).expect("write node info");
        let text = String::from_utf8(buf).expect("utf8");
        for expected in [
            "node_id: 2\n",
            "replica_id: 2\n",
            "previous_replica: 7\n",
            "applied_slot: 42\n",
            "state: draining\n",
            "up: no\n",
            "voter: no\n",
            "roles: storage,sequencer\n",
            "weight: 10\n",
            "zone: az-b\n",
            "url: ws://127.0.0.1:7402\n",
            "boot_slot: 11\n",
            "binary_version: 0.2.0\n",
            "max_cluster_version: 2\n",
            "stopped: yes\n",
            "full: yes\n",
            "draining: yes\n",
            "shards_to_give_up: 3\n",
            "sequencer_shards: 0\n",
            "replica_shards: 3\n",
            "suspected_by: 1\n",
            "failed=fresh_dial,probe\n",
            &format!("banned: {gen_id}:2:4\n"),
        ] {
            assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
        }
    }

    #[test]
    fn cluster_upgrade_finalize_text_and_json_cover_dry_run_real_and_blockers() {
        use autobus_nats::UpgradeNodeInfo;

        let blocked_resp = ClusterUpgradeFinalizeResponse {
            dry_run: true,
            current_version: 1,
            target_version: 1,
            changed: false,
            nodes: vec![
                UpgradeNodeInfo {
                    node_id: 1,
                    state: "active".into(),
                    up: true,
                    binary_version: Some("0.2.0".into()),
                    max_cluster_version: Some(2),
                    counts: true,
                    blocking: false,
                },
                UpgradeNodeInfo {
                    node_id: 2,
                    state: "active".into(),
                    up: false,
                    binary_version: Some("0.1.0".into()),
                    max_cluster_version: Some(1),
                    counts: true,
                    blocking: true,
                },
                UpgradeNodeInfo {
                    node_id: 3,
                    state: "draining".into(),
                    up: false,
                    binary_version: None,
                    max_cluster_version: None,
                    counts: true,
                    blocking: true,
                },
                UpgradeNodeInfo {
                    node_id: 4,
                    state: "blocked".into(),
                    up: false,
                    binary_version: Some("0.1.0".into()),
                    max_cluster_version: Some(1),
                    counts: false,
                    blocking: false,
                },
            ],
        };
        let mut buf = Vec::new();
        write_cluster_upgrade_finalize_text(&mut buf, &blocked_resp).expect("write dry blocked");
        let text = String::from_utf8(buf).expect("utf8");
        assert!(
            text.contains("dry run: nothing was changed\n"),
            "text={text}"
        );
        assert!(
            text.contains(
                "cluster_version: 1 (not switched: node 2 cannot follow version 2, node 3 has never started)\n"
            ),
            "text={text}"
        );
        assert!(!text.contains("nothing to do"), "text={text}");
        assert!(
            text.contains("NODE\tSTATE\tUP\tBINARY\tMAX_VERSION\tCOUNTS\tBLOCKING\n"),
            "text={text}"
        );
        assert!(
            text.contains("3\tdraining\tno\t-\t-\tyes\tyes\n"),
            "text={text}"
        );
        assert!(
            text.contains("4\tblocked\tno\t0.1.0\t1\tno\tno\n"),
            "text={text}"
        );

        let json_val = serde_json::to_value(&blocked_resp).expect("json");
        assert_eq!(json_val["dry_run"], true);
        assert_eq!(json_val["changed"], false);
        assert_eq!(json_val["current_version"], 1);
        assert_eq!(json_val["target_version"], 1);
        let nodes = json_val["nodes"].as_array().expect("nodes");
        assert_eq!(nodes.len(), 4);
        assert_eq!(nodes[0]["node_id"], 1);
        assert_eq!(nodes[0]["blocking"], false);
        assert_eq!(nodes[1]["node_id"], 2);
        assert_eq!(nodes[1]["blocking"], true);
        assert_eq!(nodes[2]["node_id"], 3);
        assert_eq!(nodes[2]["blocking"], true);
        assert!(nodes[2].get("binary_version").is_none());
        assert_eq!(nodes[3]["node_id"], 4);
        assert_eq!(nodes[3]["counts"], false);
        assert_eq!(nodes[3]["blocking"], false);

        let finalized_resp = ClusterUpgradeFinalizeResponse {
            dry_run: false,
            current_version: 1,
            target_version: 2,
            changed: true,
            nodes: vec![UpgradeNodeInfo {
                node_id: 1,
                state: "active".into(),
                up: true,
                binary_version: Some("0.2.0".into()),
                max_cluster_version: Some(2),
                counts: true,
                blocking: false,
            }],
        };
        let mut fbuf = Vec::new();
        write_cluster_upgrade_finalize_text(&mut fbuf, &finalized_resp).expect("write finalized");
        let ftext = String::from_utf8(fbuf).expect("utf8");
        assert!(
            ftext.contains("cluster_version: 1 -> 2 (finalized; there is no way back"),
            "ftext={ftext}"
        );
        assert!(!ftext.contains("not switched"), "ftext={ftext}");

        let noop_resp = ClusterUpgradeFinalizeResponse {
            dry_run: false,
            current_version: 2,
            target_version: 2,
            changed: false,
            nodes: vec![UpgradeNodeInfo {
                node_id: 1,
                state: "active".into(),
                up: true,
                binary_version: Some("0.2.0".into()),
                max_cluster_version: Some(2),
                counts: true,
                blocking: false,
            }],
        };
        let mut nbuf = Vec::new();
        write_cluster_upgrade_finalize_text(&mut nbuf, &noop_resp).expect("write noop");
        let ntext = String::from_utf8(nbuf).expect("utf8");
        assert!(
            ntext.contains("cluster_version: 2 (nothing to do)\n"),
            "ntext={ntext}"
        );
    }

    #[test]
    fn damage_display_range_review_holders_timeout_and_last_copy_tiers_format_text() {
        use autobus_core::registry::Concern;
        use autobus_nats::{DecisionInfo, EpochInfo, LackingInfo, LocationInfo};

        // 1. node info renders compared and lacking_epochs.
        let mut node = mk_node(2, true, Some(12), true);
        node.compared = false;
        node.lacking_epochs = 3;
        let mut nbuf = Vec::new();
        write_node_info_text(&mut nbuf, 40, &node, 1, 2).expect("node info");
        let ntext = String::from_utf8(nbuf).expect("utf8");
        assert!(ntext.contains("compared: no\n"), "ntext={ntext}");
        assert!(ntext.contains("lacking_epochs: 3\n"), "ntext={ntext}");

        // 2. shard info renders copies and lacking beside each other.
        let gen_id = GenerationId([0xee; 16]);
        let sinfo = ShardInfoResponse {
            applied_slot: 40,
            registry_time_ms: 10_000,
            shard: 0,
            current_generation: None,
            current_epoch: None,
            highest_epoch: Some(1),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: None,
            trim_hold: None,
            store_gate: None,
            write_cap: None,
            id_hold: None,
            id_ready: false,
            stalled: false,
            has_to_move: false,
            move_waiting_for: None,
            epochs: vec![EpochInfo {
                generation: gen_id.to_string(),
                shard: 0,
                epoch: 1,
                phase: "recovered".into(),
                sequencer: format!("{gen_id}:1:11"),
                replicas: vec![format!("{gen_id}:1:11"), format!("{gen_id}:2:12")],
                dedup_window_ms: 120_000,
                created_slot: 10,
                floor: 0,
                superseded_slot: Some(15),
                last_transition_ms: 5_000,
                fenced: vec![1, 2],
                committed_prefix: 50,
                durable: Vec::new(),
                durable_prefix: 50,
                repair_from: 50,
                repair_ranges: Vec::new(),
                unheld_repair_ranges: Vec::new(),
                unheld_search_remaining_ms: None,
                unheld_down_nodes: Vec::new(),
                stopped: true,
                recovered_slot: Some(20),
                decision: Some(DecisionInfo {
                    decided_at_slot: 18,
                    version: 0,
                    end: 50,
                    losses: Vec::new(),
                    sources: Vec::new(),
                    retained_bytes: Some(500),
                }),
                locations: vec![
                    LocationInfo {
                        node_id: 1,
                        first: 1,
                        last: 50,
                    },
                    LocationInfo {
                        node_id: 2,
                        first: 1,
                        last: 50,
                    },
                ],
                lacking: vec![LackingInfo {
                    node_id: 2,
                    ranges: vec![
                        OffsetRangeInfo {
                            first: 10,
                            last: 12,
                        },
                        OffsetRangeInfo {
                            first: 20,
                            last: 25,
                        },
                    ],
                    at_slot: 22,
                }],
                blocked_on: Vec::new(),
                member_evidence: Vec::new(),
                reported_bytes: None,
                stop_evidence: None,
                final_commit: None,
                receipts: Vec::new(),
                forced_losses: Vec::new(),
                abandoned: None,
            }],
        };
        let mut sbuf = Vec::new();
        write_shard_info_text(&mut sbuf, &sinfo).expect("shard info");
        let stext = String::from_utf8(sbuf).expect("utf8");
        assert!(
            stext.contains(
                "  copies: node 1 (1:50), node 2 (1:50)\n  lacking: node 2 (10:12,20:25)\n"
            ),
            "stext={stext}"
        );

        // 3. Range review without --gone shows holders, warnings, no false live-node
        //    warning for confirmed-empty up holders, and suggests --gone + --confirm-force-end.
        let g1 = format!("{gen_id}:1:11");
        let g3 = format!("{gen_id}:3:13");
        let range_review = ShardForceEndResponse {
            dry_run: true,
            shard: 0,
            generation: gen_id.to_string(),
            epoch: 1,
            phase: "recovered".into(),
            decision_version: Some(0),
            end: Some(50),
            loss_range: Some(OffsetRangeInfo {
                first: 20,
                last: 30,
            }),
            losses: vec![LossRangeInfo {
                first: 20,
                last: Some(30),
            }],
            gone: vec![g1.clone(), g3.clone()],
            unheld_down_nodes: Vec::new(),
            holders: vec![
                HolderCheckInfo {
                    node_id: 1,
                    incarnation: Some(g1.clone()),
                    up: true,
                    status: "none".into(),
                    has_ranges: Vec::new(),
                },
                HolderCheckInfo {
                    node_id: 3,
                    incarnation: Some(g3.clone()),
                    up: false,
                    status: "no_answer".into(),
                    has_ranges: Vec::new(),
                },
            ],
            warnings: vec![format!(
                "node 3 ({g3}) is down and did not say; nobody knows what it has of 20:30"
            )],
            stop_required_sequencer: Some(g1.clone()),
        };
        let rnodes = vec![
            mk_node(1, true, Some(11), true),
            mk_node(3, false, Some(13), true),
        ];
        let rtok = format_force_end_confirm_token(&range_review, &rnodes);
        let live_g = vec![Incarnation {
            generation: gen_id,
            node: NodeId(1),
            boot_slot: Slot(11),
        }];
        let mut rbuf = Vec::new();
        write_shard_force_end_review_text(&mut rbuf, &range_review, &live_g, &rtok, true)
            .expect("review");
        let rtext = String::from_utf8(rbuf).expect("utf8");
        assert!(
            rtext.contains(&format!("    node 1 ({g1}, up): has nothing\n")),
            "rtext={rtext}"
        );
        assert!(
            rtext.contains(&format!("    node 3 ({g3}, down): did not say\n")),
            "rtext={rtext}"
        );
        assert!(
            rtext.contains("WARNING: node 3") && !rtext.contains("WARNING: node 1"),
            "rtext={rtext}"
        );
        let stop_cmd = format!(
            "autobus shard confirm-stop 0 --generation {gen_id} --epoch 1 --sequencer {g1} --confirm-fenced --reason \"...\""
        );
        let stop_pos = rtext
            .find(&stop_cmd)
            .expect("confirm-stop command in preview");
        let confirm_pos = rtext
            .find(&format!("--gone {g1},{g3} --confirm-force-end {rtok}"))
            .expect("confirm-force-end at end of preview");
        assert!(
            stop_pos < confirm_pos,
            "preview must not end with confirm-stop note: {rtext}"
        );
        assert!(
            rtext.contains("could still acknowledge records")
                && rtext.contains("no longer runs")
                && !rtext.contains("has loss"),
            "rtext={rtext}"
        );

        // 4. Default range force-end timeout is >= 60s and compare wait is 15s
        //    when --timeout is omitted, and respects --timeout when provided.
        let default_global = GlobalOpts {
            server: Vec::new(),
            key: None,
            ca: None,
            wireguard: None,
            timeout: None,
            json: false,
            verbose: false,
        };
        assert!(
            resolve_timeout(&default_global, DEFAULT_FORCE_END_RANGE_TIMEOUT)
                .expect("default range timeout")
                >= Duration::from_secs(60)
        );
        assert_eq!(
            resolve_timeout(&default_global, DEFAULT_COMPARE_WAIT).expect("default compare wait"),
            Duration::from_secs(15)
        );
        let custom_global = GlobalOpts {
            timeout: Some("2s".into()),
            ..default_global
        };
        assert_eq!(
            resolve_timeout(&custom_global, DEFAULT_COMPARE_WAIT).expect("custom compare wait"),
            Duration::from_secs(2)
        );

        // 5. write_unsafe_refusal renders priority 1 (uncompared), priority 2 (lacking),
        //    and priority 3 (genuine last copy) distinctly.
        let mut c_uncomp = ConcernInfo::from(Concern::TakesLastCopy { shards: 1 });
        c_uncomp.uncompared_nodes = vec![2, 3];
        c_uncomp.lacking_nodes = vec![2];
        let mut buf1 = Vec::new();
        write_unsafe_refusal(&mut buf1, "node remove", &[c_uncomp]).expect("uncompared");
        let t1 = String::from_utf8(buf1).expect("utf8");
        assert!(
            t1.contains("nodes 2, 3 still have not compared") && !t1.contains("shard force-end"),
            "t1={t1}"
        );

        let mut c_lack = ConcernInfo::from(Concern::TakesLastCopy { shards: 2 });
        c_lack.lacking_nodes = vec![2];
        let mut buf2 = Vec::new();
        write_unsafe_refusal(&mut buf2, "node remove", &[c_lack]).expect("lacking");
        let t2 = String::from_utf8(buf2).expect("utf8");
        assert!(
            t2.contains("node 2 lacks some of the records on 2 shards and is getting them again from others, which takes a moment")
                && !t2.contains("shard force-end"),
            "t2={t2}"
        );

        let c_true = ConcernInfo::from(Concern::TakesLastCopy { shards: 1 });
        let mut buf3 = Vec::new();
        write_unsafe_refusal(&mut buf3, "node remove", &[c_true]).expect("true last copy");
        let t3 = String::from_utf8(buf3).expect("utf8");
        assert!(
            t3.contains("holds the only copy") && t3.contains("autobus shard force-end"),
            "t3={t3}"
        );
    }

    #[test]
    fn force_end_plan_names_unsupported_version_before_parsing_rest() {
        // Future version with unknown fields and missing v1 fields must name
        // plan_version 2 instead of failing on deny_unknown_fields or missing fields.
        let v2 = br#"{"plan_version":2,"future_field":true}"#;
        let err2 = parse_force_end_plan_file(v2).expect_err("v2 plan must fail");
        assert!(
            err2.contains("unsupported plan_version 2 (expected 1)"),
            "err={err2}"
        );
        assert!(!err2.contains("unknown field"), "err={err2}");
        assert!(!err2.contains("missing field"), "err={err2}");

        // Future version with changed field types still names plan_version 4.
        let v4 = br#"{"plan_version":4,"cluster_id":99,"entries":"changed"}"#;
        let err4 = parse_force_end_plan_file(v4).expect_err("v4 plan must fail");
        assert!(
            err4.contains("unsupported plan_version 4 (expected 1)"),
            "err={err4}"
        );

        // Version 1 still rejects unknown fields via deny_unknown_fields.
        let bad_v1 = br#"{"plan_version":1,"extra_field":true}"#;
        let err1 = parse_force_end_plan_file(bad_v1).expect_err("v1 unknown field must fail");
        assert!(err1.contains("unknown field"), "err={err1}");
    }

    #[test]
    fn force_end_plan_accepts_unknown_excluded_phase_and_fields_but_rejects_unknown_entry_phase() {
        let gen_hex = "ab".repeat(16);
        let cluster_hex = "cd".repeat(16);
        let destroyed = format!("{gen_hex}:3:1");
        let plan_json = format!(
            r#"{{
                "plan_version": 1,
                "cluster_id": "{cluster_hex}",
                "applied_slot": 12,
                "destroyed_node": "{destroyed}",
                "entries": [{{
                    "request_id": "{}",
                    "generation": "{gen_hex}",
                    "shard": 1,
                    "epoch": 1,
                    "expected_state": "fenced",
                    "reviewed": {{ "end": 0, "losses": [{{ "first": 1 }}] }},
                    "surviving_ranges": [],
                    "proposed_losses": [{{ "first": 1 }}],
                    "gone": ["{destroyed}"]
                }}],
                "excluded": [{{
                    "generation": "{gen_hex}",
                    "shard": 0,
                    "epoch": 1,
                    "phase": "future_phase",
                    "reason": "future_reason",
                    "detail": "not touched by this plan",
                    "future_extra": 99
                }}]
            }}"#,
            "11".repeat(16)
        );
        let parsed =
            parse_force_end_plan_file(plan_json.as_bytes()).expect("excluded extras must parse");
        assert_eq!(parsed.excluded[0].phase, "future_phase");
        validate_force_end_plan_file(&parsed).expect("unknown excluded phase must validate");
        let mut rendered = Vec::new();
        write_force_end_plan_text(&mut rendered, Path::new("plan.json"), &parsed)
            .expect("render plan text");
        assert!(
            String::from_utf8(rendered)
                .expect("utf8")
                .contains("phase=future_phase")
        );

        // Entries still reject unknown phases.
        let mut bad_entry = parsed.clone();
        bad_entry.entries[0].expected_state = "future_phase".to_owned();
        let entry_err = validate_force_end_plan_file(&bad_entry)
            .expect_err("unknown entry expected_state must fail");
        assert!(
            entry_err.contains("invalid expected_state"),
            "err={entry_err}"
        );

        // ReviewedEndInfo inside an entry still rejects unknown fields.
        let bad_reviewed = plan_json.replace(
            r#""reviewed": { "end": 0, "losses": [{ "first": 1 }] }"#,
            r#""reviewed": { "end": 0, "losses": [{ "first": 1 }], "extra": 1 }"#,
        );
        let rev_err = parse_force_end_plan_file(bad_reviewed.as_bytes())
            .expect_err("unknown field in reviewed must fail");
        assert!(rev_err.contains("unknown field"), "err={rev_err}");
    }

    #[tokio::test(start_paused = true)]
    async fn queue_info_waits_past_ten_seconds_in_virtual_time_and_respects_explicit_timeout() {
        use std::sync::Arc;

        use autobus_core::id::{ClientKey, Permissions};
        use autobus_core::ingress::{
            Backend, NotReady, Publish, PublishAck, PublishError, PublishInfo, QueueInfo,
            ReadBatch, ReadError, ReadRequest, ServerInfo,
        };
        use autobus_core::registry::{ClusterView, KeyView, RegistryView};
        use autobus_nats::{Server, ServerConfig};

        struct DelayedQueueInfoBackend {
            cluster: ClusterId,
            view: Arc<RegistryView>,
            delay: Duration,
        }

        impl Backend for DelayedQueueInfoBackend {
            fn server_info(&self) -> ServerInfo {
                ServerInfo {
                    server_id: "node-1".into(),
                    server_name: "node-1".into(),
                    version: "0.1.0".into(),
                    cluster_id: self.cluster,
                    max_payload: 1024 * 1024,
                    connect_urls: Vec::new(),
                }
            }

            fn is_ready(&self) -> bool {
                true
            }

            async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
                Ok(self
                    .view
                    .keys
                    .get(&key)
                    .map_or(Permissions::NONE, |k| k.permissions))
            }

            async fn publish(&self, _publish: Publish) -> Result<PublishAck, PublishError> {
                Err(PublishError::ShardUnavailable)
            }

            async fn publish_info(&self, _queue: QueueName) -> Result<PublishInfo, PublishError> {
                Err(PublishError::ShardUnavailable)
            }

            async fn read(&self, _request: ReadRequest) -> Result<ReadBatch, ReadError> {
                Err(ReadError::Unavailable)
            }

            async fn registry(&self) -> Result<Arc<RegistryView>, NotReady> {
                Ok(Arc::clone(&self.view))
            }

            async fn queue_info(
                &self,
                _queue: QueueName,
                _after: Option<Cursor>,
            ) -> Result<QueueInfo, ReadError> {
                tokio::time::sleep(self.delay).await;
                Ok(QueueInfo {
                    first: None,
                    last: None,
                    records: 0,
                    uncounted: 0,
                })
            }
        }

        let wall_start = std::time::Instant::now();
        let dir = tempfile::tempdir().expect("tempdir");
        let seed = NKeySeed::generate_user();
        let key_path = dir.path().join("read.nk");
        fs::write(&key_path, format!("{}\n", seed.seed_string())).expect("write seed");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).expect("chmod 0600");
        }

        let cluster = ClusterId([0x77; 16]);
        let mut keys = std::collections::BTreeMap::new();
        keys.insert(
            seed.client_key(),
            KeyView {
                permissions: Permissions::READ,
                name: Some("reader".into()),
                by: None,
                changed: autobus_core::id::Slot(1),
            },
        );
        let view = Arc::new(RegistryView {
            applied: autobus_core::id::Slot(1),
            time_ms: 1_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: cluster,
                cluster_version: 1,
                generations: vec![GenerationId([0x88; 16])],
                begins: vec![autobus_core::id::Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 64,
                max_payload: 1024 * 1024,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: autobus_core::id::Slot(0),
                voters: vec![autobus_core::id::ReplicaId(1)],
                elected: autobus_core::id::Slot(0),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(std::collections::BTreeMap::new()),
            shards: Vec::new(),
            tokens: Arc::new(std::collections::BTreeMap::new()),
            keys: Arc::new(keys),
        });

        let backend = Arc::new(DelayedQueueInfoBackend {
            cluster,
            view,
            delay: Duration::from_secs(15),
        });
        let (server, handle) = Server::bind(
            "127.0.0.1:0".parse().expect("addr"),
            backend,
            ServerConfig::default(),
        )
        .await
        .expect("bind");
        let url = format!("ws://{}", handle.local_addr());
        let task = tokio::spawn(async move {
            let _ = server.run().await;
        });

        // Without --timeout, queue info must wait past 10s (server answers at 15s).
        let default_global = GlobalOpts {
            server: vec![url.clone()],
            key: Some(key_path.clone()),
            ca: None,
            wireguard: None,
            timeout: None,
            json: true,
            verbose: false,
        };
        let code = run_queue_info(
            &default_global,
            QueueInfoArgs {
                queue: "orders.slow".into(),
                after: None,
            },
        )
        .await;
        assert_eq!(code, EXIT_OK, "default queue info must wait past 10s");

        // With an explicit --timeout shorter than 15s, it gives up on time.
        let short_global = GlobalOpts {
            timeout: Some("5s".into()),
            ..default_global
        };
        let short_code = run_queue_info(
            &short_global,
            QueueInfoArgs {
                queue: "orders.slow".into(),
                after: None,
            },
        )
        .await;
        assert_eq!(short_code, EXIT_RETRYABLE);

        handle.shutdown();
        let _ = task.await;
        assert!(
            wall_start.elapsed() < Duration::from_secs(5),
            "test must finish in virtual time, took {:?}",
            wall_start.elapsed()
        );
    }
}
