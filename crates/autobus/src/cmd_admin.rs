//! Admin CLI subcommands (`info`, `node`, `shard`, `token`, `key`).

use std::collections::HashMap;
use std::io::{self, Write};
use std::time::{Duration, Instant};

use autobus_core::id::{ClusterId, Incarnation, JoinToken, ShardId, TokenId};
use autobus_nats::{
    Client, ClientError, ClusterInfoResponse, KeyInfo, KeyListRequest, KeyListResponse, NodeInfo,
    NodeListRequest, NodeListResponse, NodePromoteRequest, ShardAbandonEpochRequest,
    ShardAbandonEpochResponse, ShardConfirmStopRequest, ShardConfirmStopResponse,
    ShardInfoResponse, ShardListRequest, ShardListResponse, ShardSummary, TokenCreateRequest,
    TokenInfo, TokenListRequest, TokenListResponse, decode_user_public_key, encode_lower_hex,
    parse_canonical_u32, parse_canonical_u64, parse_lower_hex, parse_roles, roles_to_strings,
};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::duration::parse_duration;
use crate::{
    EXIT_AUTH, EXIT_ERR, EXIT_INVALID_ARG, EXIT_OK, EXIT_RETRYABLE, GlobalOpts, build_client_config,
};

/// Arguments for `autobus info`.
#[derive(Args, Debug)]
pub struct InfoArgs {}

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
    /// Promote one or more nodes into the consensus voter set.
    Promote(NodePromoteArgs),
}

/// Arguments for `autobus node promote`.
#[derive(Args, Debug)]
pub struct NodePromoteArgs {
    /// One or more numeric node IDs to add to the voter set.
    #[arg(required = true, num_args = 1.., value_name = "NODE")]
    pub nodes: Vec<u64>,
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
    /// Record operator confirmation that a superseded sequencer has been fenced externally.
    ConfirmStop(ShardConfirmStopArgs),
    /// Break-glass abandonment of an unfenced superseded epoch whose incarnations are destroyed.
    AbandonEpoch(ShardAbandonEpochArgs),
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
    /// List active client NKeys and their permissions.
    List(KeyListArgs),
}

/// Arguments for `autobus key list`.
#[derive(Args, Debug)]
pub struct KeyListArgs {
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
    /// Validity duration of the token in registry time (e.g. `1h`).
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
struct TokenCreateJsonOutput {
    token: String,
    token_id: String,
    expires_ms: u64,
    uses: u32,
    roles: Vec<String>,
}

/// Runs `autobus info` and returns the process exit code.
pub async fn run_info(global: &GlobalOpts, _args: InfoArgs) -> u8 {
    let (mut client, op_timeout) = match connect_admin_client(global, "info").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let start = Instant::now();
    let mut attempt: u32 = 0;
    let info = loop {
        match client.cluster_info().await {
            Ok(info) => break info,
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "info",
                    start,
                    op_timeout,
                    &mut attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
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

/// Runs `autobus node ...` and returns the process exit code.
pub async fn run_node(global: &GlobalOpts, args: NodeArgs) -> u8 {
    match args.command {
        NodeCommand::List(list) => run_node_list(global, list).await,
        NodeCommand::Promote(promote) => run_node_promote(global, promote).await,
    }
}

async fn run_node_promote(global: &GlobalOpts, args: NodePromoteArgs) -> u8 {
    let req = NodePromoteRequest {
        nodes: args.nodes,
        expect: None,
    };
    if let Err(msg) = req.parse_and_validate() {
        eprintln!("autobus node promote: {msg}");
        return EXIT_INVALID_ARG;
    }

    let (mut client, op_timeout) = match connect_admin_client(global, "node promote").await {
        Ok(pair) => pair,
        Err(code) => return code,
    };

    let start = Instant::now();
    let mut attempt: u32 = 0;
    let resp = loop {
        match client.promote_nodes(&req).await {
            Ok(resp) => break resp,
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "node promote",
                    start,
                    op_timeout,
                    &mut attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
        }
    };
    client.close().await;

    write_stdout("node promote", |out| {
        if global.json {
            write_json_line(out, &resp)
        } else {
            writeln!(out, "voters: {}", join_u32(&resp.voters))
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
        let start = Instant::now();
        let mut attempt: u32 = 0;
        let page = loop {
            match client.node_list(&req).await {
                Ok(page) => break page,
                Err(err) => {
                    if let Err(code) = maybe_retry_admin(
                        global,
                        "node list",
                        start,
                        op_timeout,
                        &mut attempt,
                        &mut client,
                        err,
                    )
                    .await
                    {
                        client.close().await;
                        return code;
                    }
                }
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

/// Runs `autobus shard ...` and returns the process exit code.
pub async fn run_shard(global: &GlobalOpts, args: ShardArgs) -> u8 {
    match args.command {
        ShardCommand::List(list) => run_shard_list(global, list).await,
        ShardCommand::Info(info) => run_shard_info(global, info).await,
        ShardCommand::ConfirmStop(confirm) => run_shard_confirm_stop(global, confirm).await,
        ShardCommand::AbandonEpoch(abandon) => run_shard_abandon_epoch(global, abandon).await,
    }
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
        let start = Instant::now();
        let mut attempt: u32 = 0;
        let page = loop {
            match client.shard_list(&req).await {
                Ok(page) => break page,
                Err(err) => {
                    if let Err(code) = maybe_retry_admin(
                        global,
                        "shard list",
                        start,
                        op_timeout,
                        &mut attempt,
                        &mut client,
                        err,
                    )
                    .await
                    {
                        client.close().await;
                        return code;
                    }
                }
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
    let start = Instant::now();
    let mut attempt: u32 = 0;
    let info = loop {
        match client.shard_info(shard).await {
            Ok(info) => break info,
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "shard info",
                    start,
                    op_timeout,
                    &mut attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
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

    let start = Instant::now();
    let mut attempt: u32 = 0;
    let resp = loop {
        match client.confirm_stop(&req).await {
            Ok(resp) => break resp,
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "shard confirm-stop",
                    start,
                    op_timeout,
                    &mut attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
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
    if let Some(warning) =
        evaluate_abandon_risk(args.shard, args.epoch, &named_incarnations, &nodes)
        && args.confirm_abandon_risk.as_deref() != Some(warning.confirm_token.as_str())
    {
        let level = if warning.loses_voter_majority {
            "CRITICAL"
        } else {
            "WARNING"
        };
        eprintln!(
            "autobus shard abandon-epoch: {level}: abandoning shard {} epoch {} carries live or quorum risks in the current registry view:",
            args.shard, args.epoch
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

    let start = Instant::now();
    let mut attempt: u32 = 0;
    let resp = loop {
        match client.abandon_epoch(&req).await {
            Ok(resp) => break resp,
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "shard abandon-epoch",
                    start,
                    op_timeout,
                    &mut attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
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
        let start = Instant::now();
        let mut attempt: u32 = 0;
        let page = loop {
            match client.node_list(&req).await {
                Ok(page) => break page,
                Err(err) => {
                    maybe_retry_admin(global, cmd, start, op_timeout, &mut attempt, client, err)
                        .await?;
                }
            }
        };
        all_nodes.extend(page.nodes);
        if page.next_cursor.is_none() || page.next_cursor == after {
            break;
        }
        after = page.next_cursor;
    }
    Ok(all_nodes)
}

fn evaluate_abandon_risk(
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
        confirm_token: format!("shard-{shard}/e{epoch}:{}", token_parts.join(",")),
        loses_voter_majority,
    })
}

/// Runs `autobus token ...` and returns the process exit code.
pub async fn run_token(global: &GlobalOpts, args: TokenArgs) -> u8 {
    match args.command {
        TokenCommand::Create(create) => run_token_create(global, create).await,
        TokenCommand::List(list) => run_token_list(global, list).await,
    }
}

/// Runs `autobus key ...` and returns the process exit code.
pub async fn run_key(global: &GlobalOpts, args: KeyArgs) -> u8 {
    match args.command {
        KeyCommand::List(list) => run_key_list(global, list).await,
    }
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
        let start = Instant::now();
        let mut attempt: u32 = 0;
        let page = loop {
            match client.token_list(&req).await {
                Ok(page) => break page,
                Err(err) => {
                    if let Err(code) = maybe_retry_admin(
                        global,
                        "token list",
                        start,
                        op_timeout,
                        &mut attempt,
                        &mut client,
                        err,
                    )
                    .await
                    {
                        client.close().await;
                        return code;
                    }
                }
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
        };
        let start = Instant::now();
        let mut attempt: u32 = 0;
        let page = loop {
            match client.key_list(&req).await {
                Ok(page) => break page,
                Err(err) => {
                    if let Err(code) = maybe_retry_admin(
                        global,
                        "key list",
                        start,
                        op_timeout,
                        &mut attempt,
                        &mut client,
                        err,
                    )
                    .await
                    {
                        client.close().await;
                        return code;
                    }
                }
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
    let info_start = Instant::now();
    let mut info_attempt: u32 = 0;
    let info = loop {
        match client.cluster_info().await {
            Ok(info) => break info,
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "token create",
                    info_start,
                    op_timeout,
                    &mut info_attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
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

    let start = Instant::now();
    let mut attempt: u32 = 0;
    let resp = loop {
        match client.create_token(&req).await {
            Ok(resp) => break resp,
            Err(ClientError::Server(env))
                if env.error.reason == "token_expired" || env.error.reason == "token_refused" =>
            {
                eprintln!(
                    "autobus token create: token expiry ({expires_ms} ms) had already passed when the command applied"
                );
                client.close().await;
                return EXIT_ERR;
            }
            Err(err) => {
                if let Err(code) = maybe_retry_admin(
                    global,
                    "token create",
                    start,
                    op_timeout,
                    &mut attempt,
                    &mut client,
                    err,
                )
                .await
                {
                    client.close().await;
                    return code;
                }
            }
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

async fn maybe_retry_admin(
    global: &GlobalOpts,
    cmd: &str,
    start: Instant,
    op_timeout: Duration,
    attempt: &mut u32,
    client: &mut Client,
    err: ClientError,
) -> Result<(), u8> {
    match err {
        ClientError::Server(env) if env.error.retryable && start.elapsed() < op_timeout => {
            *attempt = attempt.saturating_add(1);
            if global.verbose {
                eprintln!(
                    "autobus {cmd}: retrying after {} ({})",
                    env.error.code, env.error.description
                );
            }
            if *attempt >= 2 {
                let _ = client.reconnect().await;
            }
            tokio::time::sleep(Duration::from_millis(
                (50u64 << (*attempt).min(5)).min(1_000),
            ))
            .await;
            Ok(())
        }
        ClientError::Disconnected(_) | ClientError::Timeout if start.elapsed() < op_timeout => {
            *attempt = attempt.saturating_add(1);
            let _ = client.reconnect().await;
            tokio::time::sleep(Duration::from_millis(
                (50u64 << (*attempt).min(5)).min(1_000),
            ))
            .await;
            Ok(())
        }
        other => Err(report_client_error(cmd, other)),
    }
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
    writeln!(out, "applied_slot: {}", info.applied_slot)?;
    writeln!(out, "registry_time_ms: {}", info.registry_time_ms)?;
    writeln!(out, "tick_seq: {}", info.tick_seq)?;
    writeln!(out, "shards: {}", info.shard_count)?;
    writeln!(out, "nodes: {}", info.node_count)?;
    writeln!(out, "active_tokens: {}", info.active_tokens)?;
    writeln!(out, "max_payload: {}", info.max_payload)?;
    writeln!(out, "max_dedup_window_ms: {}", info.max_dedup_window_ms)?;
    writeln!(out, "voters: {}", join_u32(&info.voters))?;
    if !info.voter_nodes.is_empty() {
        writeln!(out, "voter_nodes: {}", join_u64(&info.voter_nodes))?;
    }
    if let Some(change) = &info.voter_change {
        writeln!(
            out,
            "voter_change: requested={} effective={} target=[{}]",
            change.requested_slot,
            change
                .effective_slot
                .map_or_else(|| "-".to_owned(), |s| s.to_string()),
            join_u32(&change.voters)
        )?;
    }
    writeln!(out, "replication: {}", info.settings.replication)?;
    writeln!(out, "retention_ms: {}", info.settings.retention_ms)?;
    writeln!(out, "dedup_window_ms: {}", info.settings.dedup_window_ms)?;
    writeln!(out, "node_timeout_ms: {}", info.settings.node_timeout_ms)?;
    writeln!(out, "store_timeout_ms: {}", info.settings.store_timeout_ms)?;
    Ok(())
}

fn write_node_list_text(out: &mut impl Write, resp: &NodeListResponse) -> io::Result<()> {
    writeln!(
        out,
        "NODE\tREPLICA\tSTATE\tUP\tVOTER\tROLES\tWEIGHT\tZONE\tBOOT\tSUSPECTS\tBANNED\tURL"
    )?;
    for n in &resp.nodes {
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            n.node_id,
            n.replica_id,
            n.state,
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
            n.suspected_by.len(),
            n.banned.len(),
            n.url
        )?;
    }
    if let Some(cursor) = &resp.next_cursor {
        writeln!(out, "next_cursor: {cursor}")?;
    }
    Ok(())
}

fn write_token_list_text(out: &mut impl Write, resp: &TokenListResponse) -> io::Result<()> {
    writeln!(out, "TOKEN_ID\tUSES_LEFT\tEXPIRES_MS\tROLES")?;
    for t in &resp.tokens {
        writeln!(
            out,
            "{}\t{}\t{}\t{}",
            t.token_id,
            t.uses_left,
            t.expires_ms,
            if t.roles.is_empty() {
                "-".to_owned()
            } else {
                t.roles.join(",")
            }
        )?;
    }
    if let Some(cursor) = &resp.next_cursor {
        writeln!(out, "next_cursor: {cursor}")?;
    }
    Ok(())
}

fn write_key_list_text(out: &mut impl Write, resp: &KeyListResponse) -> io::Result<()> {
    writeln!(out, "KEY\tPERMISSIONS")?;
    for k in &resp.keys {
        writeln!(
            out,
            "{}\t{}",
            k.key,
            if k.permissions.is_empty() {
                "-".to_owned()
            } else {
                k.permissions.join(",")
            }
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
        "high_water: {}",
        info.high_water
            .map_or_else(|| "-".to_owned(), |e| e.to_string())
    )?;
    writeln!(out, "trim: {}", info.trim.as_deref().unwrap_or("-"))?;
    writeln!(
        out,
        "store_gate: {}",
        info.store_gate
            .map_or_else(|| "-".to_owned(), |g| g.to_string())
    )?;
    writeln!(out, "id_ready: {}", info.id_ready)?;
    writeln!(out, "stalled: {}", info.stalled)?;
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
        writeln!(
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
                dec.retained_bytes,
                losses.join(",")
            )?;
        }
        if !ep.repair_ranges.is_empty() {
            let ranges: Vec<String> = ep
                .repair_ranges
                .iter()
                .map(|r| format!("{}:{}", r.first, r.last))
                .collect();
            writeln!(out, "  repair_ranges: {}", ranges.join(","))?;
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
mod tests {
    use autobus_core::id::{GenerationId, NodeId, Slot};

    use super::*;

    fn mk_node(id: u64, up: bool, boot_slot: Option<u64>, voter: bool) -> NodeInfo {
        NodeInfo {
            node_id: id,
            replica_id: id as u32,
            key: format!("{id:064x}"),
            url: format!("ws://127.0.0.1:{}", 7400 + id),
            zone: None,
            roles: vec!["storage".into(), "sequencer".into()],
            weight: 10,
            state: "active".into(),
            up,
            boot_slot,
            stopped: false,
            voter,
            suspected_by: Vec::new(),
            banned: Vec::new(),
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
        let nodes = vec![
            mk_node(1, false, Some(11), false),
            mk_node(2, false, Some(12), false),
            mk_node(3, true, Some(13), true),
        ];
        assert_eq!(
            evaluate_abandon_risk(1, 2, &[mk_inc(1, 11), mk_inc(2, 12)], &nodes),
            None
        );
    }

    #[test]
    fn abandon_risk_warns_for_up_incarnation_newer_boot_and_voter_quorum() {
        // 3 voters (1, 2, 3): node 1 is UP on named boot (voter), node 2 booted
        // since (12 -> 25, voter, not banning its current boot), node 3 is up voter.
        let nodes = vec![
            mk_node(1, true, Some(11), true),
            mk_node(2, true, Some(25), true),
            mk_node(3, true, Some(13), true),
        ];
        let w = evaluate_abandon_risk(4, 1, &[mk_inc(1, 11), mk_inc(2, 12)], &nodes)
            .expect("warning expected");
        assert!(!w.loses_voter_majority);
        assert_eq!(w.confirm_token, "shard-4/e1:1:11=up,2:12->25,voters=2/3");
        assert!(w.lines.iter().any(|l| l.contains("currently UP")));
        assert!(w.lines.iter().any(|l| l.contains("current boot slot 25")));
        assert!(w.lines.iter().any(|l| l.contains("2 of 3 voters")));

        // Banning current boots of 2 of 3 voters (even if down!) loses majority.
        let nodes_quorum_loss = vec![
            mk_node(1, false, Some(11), true),
            mk_node(2, false, Some(12), true),
            mk_node(3, true, Some(13), true),
        ];
        let w2 = evaluate_abandon_risk(4, 1, &[mk_inc(1, 11), mk_inc(2, 12)], &nodes_quorum_loss)
            .expect("quorum loss warning expected");
        assert!(w2.loses_voter_majority);
        assert_eq!(w2.confirm_token, "shard-4/e1:voters=1/3:no-majority");
        assert!(w2.lines.iter().any(|l| l.contains("CRITICAL")));
        assert!(w2.lines.iter().any(|l| l.contains("1 of 3 voters")));
        assert!(w2.lines.iter().any(|l| l.contains("NO MAJORITY")));
    }
}
