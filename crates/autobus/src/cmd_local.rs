//! The commands for a node that does not run: `local inspect`,
//! `local snapshot-export`, `local add-admin-key`, `local rebind-registry` and
//! `local recover-cluster`.

use std::io::{self, Write};
use std::path::PathBuf;

use autobus_core::id::{ClientKey, EpochKey, NodeId, Permissions, ReplicaId, Roles, ShardId};
use autobus_core::range::{OffsetRange, union, without};
use autobus_core::registry::{KeyView, NodeState, RegistryView, Trimmed, keeps_seat};
use autobus_core::store::{Marker, Survivor};
use autobus_nats::admin::permissions_to_strings;
use autobus_nats::nkey::{decode_user_public_key, encode_user_public_key};
use autobus_node::local::inspect::{
    Checked, DataFile, EpochOnRecord, Look, Repair, Report, Trouble,
};
use autobus_node::local::{self, Compared, Inspection, Preparation, Rebound};
use clap::{Args, Subcommand};
use serde_json::{Value, json};

use crate::{EXIT_ERR, EXIT_INVALID_ARG, EXIT_OK, GlobalOpts};

/// Arguments of `autobus local`.
#[derive(Args, Debug)]
pub struct LocalArgs {
    #[command(subcommand)]
    command: LocalCommand,
}

#[derive(Subcommand, Debug)]
enum LocalCommand {
    /// Show what is in the store and the registry of a node that does not
    /// run. Nothing in them changes, and no node can start on them meanwhile.
    Inspect(InspectArgs),
    /// Write the registry of a node that does not run to a file, to rebuild a
    /// cluster from that has lost its voters.
    SnapshotExport(ExportArgs),
    /// Let in a new admin key when every one of a cluster is lost. The node
    /// has to be a voter. The key counts once it has started again.
    AddAdminKey(GrantArgs),
    /// Go on with a node whose registry is lost or cannot be read. It keeps
    /// its ID, its key and its records, and gets a new member ID and the
    /// registry from another node. A voter has to be demoted first. Nothing
    /// changes if what is left of the registry is of another history than that
    /// of the other node.
    RebindRegistry(RebindArgs),
    /// Begin a new generation of a cluster that has lost most of its voters
    /// for good. Every node that is left has to be stopped, and none that is
    /// lost may ever start again.
    #[command(subcommand)]
    RecoverCluster(RecoverCommand),
}

#[derive(Subcommand, Debug)]
enum RecoverCommand {
    /// Make the new generation, once for the whole cluster, from the latest
    /// state that any node has left. It changes nothing in the cluster, and
    /// names the shards that lose something. One whose copies are all left can
    /// still lose its last records, if a node that has one of them crashed.
    Prepare(PrepareArgs),
    /// Take it in on every node that is left, before any of them starts.
    Install(InstallArgs),
}

#[derive(Args, Debug)]
struct InspectArgs {
    /// The data directory of the node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// Read every record and check it, as a start does. Without this only
    /// the journal and the headers of the blocks are read. If records are
    /// damaged or gone that somebody can still ask for, and the node has no
    /// other copy of them, the command says so on stderr and ends with 1.
    #[arg(long)]
    verify_crc: bool,
}

#[derive(Args, Debug)]
struct ExportArgs {
    /// The data directory of the node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// The file to write. It must not exist yet.
    #[arg(long, value_name = "FILE")]
    out: PathBuf,
    /// Export what is left of a damaged registry too. More can have been
    /// decided than what the file then holds.
    #[arg(long)]
    force: bool,
}

#[derive(Args, Debug)]
struct GrantArgs {
    /// The data directory of the node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// The metadata directory of the node, if it has a separate one. It has to
    /// be named, since this command changes it, and a copy of a data directory
    /// still leads to that of the original.
    #[arg(long, value_name = "DIR")]
    meta_dir: Option<PathBuf>,
    /// The public key of the new admin, as `autobus key gen` prints it.
    #[arg(long, value_name = "PUBKEY")]
    pubkey: String,
}

#[derive(Args, Debug)]
struct RebindArgs {
    /// The data directory of the node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// The metadata directory of the node, if it has a separate one. It has to
    /// be named, since this command changes it, and a copy of a data directory
    /// still leads to that of the original.
    #[arg(long, value_name = "DIR")]
    meta_dir: Option<PathBuf>,
    /// The URL of another node of the cluster.
    #[arg(long, value_name = "URL")]
    seed: String,
}

#[derive(Args, Debug)]
struct PrepareArgs {
    /// The data directory of a node that is left.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// The metadata directory of the node, if it has a separate one. It has to
    /// be named, since this command changes it, and a copy of a data directory
    /// still leads to that of the original.
    #[arg(long, value_name = "DIR")]
    meta_dir: Option<PathBuf>,
    /// The latest state of the registry, from `local snapshot-export`.
    #[arg(long, value_name = "FILE")]
    snapshot: PathBuf,
    /// The new file for what every node has to install.
    #[arg(long, value_name = "BUNDLE")]
    out: PathBuf,
    /// The nodes that vote from now on, the first one leads.
    #[arg(long, value_name = "NODE_ID", value_delimiter = ',', required = true)]
    voters: Vec<u64>,
    /// The nodes that are destroyed. What only they had is lost, and they are
    /// kept out from now on.
    #[arg(long, value_name = "NODE_ID", value_delimiter = ',')]
    confirm_destroyed_voters: Vec<u64>,
    /// Go on although the registry in DIR cannot be read to its end, or a new
    /// generation was made there before. Two of them are two clusters.
    #[arg(long)]
    force: bool,
}

#[derive(Args, Debug)]
struct InstallArgs {
    /// The data directory of the node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// The metadata directory of the node, if it has a separate one. It has to
    /// be named, since this command changes it, and a copy of a data directory
    /// still leads to that of the original.
    #[arg(long, value_name = "DIR")]
    meta_dir: Option<PathBuf>,
    /// The file that `prepare` made.
    #[arg(long, value_name = "BUNDLE")]
    bundle: PathBuf,
    /// Go on although the registry of the node cannot be read to its end, or
    /// another new generation was made there.
    #[arg(long)]
    force: bool,
}

/// Runs one of the commands.
pub async fn run(global: &GlobalOpts, args: LocalArgs) -> u8 {
    match args.command {
        LocalCommand::Inspect(args) => run_inspect(global, args),
        LocalCommand::SnapshotExport(args) => run_export(global, args),
        LocalCommand::AddAdminKey(args) => run_grant(global, args),
        LocalCommand::RebindRegistry(args) => run_rebind(global, args).await,
        LocalCommand::RecoverCluster(RecoverCommand::Prepare(args)) => run_prepare(global, args),
        LocalCommand::RecoverCluster(RecoverCommand::Install(args)) => run_install(global, args),
    }
}

fn run_grant(global: &GlobalOpts, args: GrantArgs) -> u8 {
    let key = match decode_user_public_key(&args.pubkey) {
        Ok(key) => key,
        Err(error) => {
            eprintln!("autobus: local add-admin-key: --pubkey: {error}");
            return EXIT_INVALID_ARG;
        }
    };
    let granted = match local::add_admin_key(&args.data, args.meta_dir.as_deref(), key) {
        Ok(granted) => granted,
        Err(error) => {
            eprintln!("autobus: local add-admin-key: {error}");
            return EXIT_ERR;
        }
    };
    let file = granted.file.display();
    let mut out = io::stdout().lock();
    let written = match global.json {
        true => writeln!(
            out,
            "{}",
            json!({
                "node": granted.node.0,
                "pubkey": args.pubkey,
                "grant_id": granted.grant_id,
                "file": file.to_string(),
                "state": "pending",
            })
        ),
        false => writeln!(
            out,
            "node: {}\npubkey: {}\ngrant_id: {}\nfile: {file}\nstate: pending",
            granted.node, args.pubkey, granted.grant_id,
        ),
    };
    if let Err(error) = written.and_then(|()| out.flush()) {
        eprintln!("autobus: local add-admin-key: cannot write: {error}");
        return EXIT_ERR;
    }
    eprintln!(
        "autobus: the key is an admin once node {} has started",
        granted.node
    );
    EXIT_OK
}

fn rebound_json(rebound: &Rebound) -> Value {
    let path = |dir: &PathBuf| dir.display().to_string();
    json!({
        "node": rebound.node.0,
        "previous_replica": rebound.previous,
        "replica": rebound.replica,
        "registry": path(&rebound.registry),
        "unused": rebound.unused.iter().map(path).collect::<Vec<_>>(),
    })
}

async fn run_rebind(global: &GlobalOpts, args: RebindArgs) -> u8 {
    let (meta, ca) = (args.meta_dir.as_deref(), global.ca.as_deref());
    let rebound = local::rebind(&args.data, meta, &args.seed, ca);
    let rebound = match rebound.await {
        Ok(rebound) => rebound,
        Err(error) => {
            eprintln!("autobus: local rebind-registry: {error}");
            return EXIT_ERR;
        }
    };
    let registry = rebound.registry.display();
    let mut out = io::stdout().lock();
    let written = match global.json {
        true => writeln!(out, "{}", rebound_json(&rebound)),
        false => writeln!(
            out,
            "node: {}\nprevious_replica: {}\nreplica: {}\nregistry: {registry}",
            rebound.node, rebound.previous, rebound.replica,
        ),
    };
    if let Err(error) = written.and_then(|()| out.flush()) {
        eprintln!("autobus: local rebind-registry: cannot write: {error}");
        return EXIT_ERR;
    }
    for dir in &rebound.unused {
        eprintln!("autobus: nothing uses {} any more", dir.display());
    }
    if let Some(note) = rebound.compared.and_then(not_compared) {
        eprintln!(
            "autobus: {note}. That is only safe if {} is a voter",
            args.seed
        );
    }
    EXIT_OK
}

// What nobody knows of the history that a node goes on with.
fn not_compared(compared: Compared) -> Option<String> {
    match compared {
        Compared::Whole => None,
        Compared::Through(slot) => Some(format!(
            "the old registry could only be read up to slot {slot}, and nobody has compared the \
             rest with the history of the cluster"
        )),
        Compared::Nothing => Some(
            "the old registry could not be read, so nobody has compared its history with that of \
             the cluster"
                .to_owned(),
        ),
    }
}

fn run_prepare(global: &GlobalOpts, args: PrepareArgs) -> u8 {
    let prepared = local::prepare(&Preparation {
        data: args.data,
        meta: args.meta_dir,
        snapshot: args.snapshot,
        out: args.out.clone(),
        voters: args.voters.into_iter().map(NodeId).collect(),
        destroyed: args
            .confirm_destroyed_voters
            .into_iter()
            .map(NodeId)
            .collect(),
        force: args.force,
    });
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            eprintln!("autobus: local recover-cluster prepare: {error}");
            return EXIT_ERR;
        }
    };
    let view = &prepared.view;
    let blocked = view.nodes.iter();
    let blocked = blocked.filter(|(_, node)| node.state == NodeState::Blocked);
    let blocked: Vec<NodeId> = blocked.map(|(node, _)| *node).collect();
    let numbers = |shards: &[ShardId]| shards.iter().map(|shard| shard.0).collect::<Vec<_>>();
    let mut out = io::stdout().lock();
    let written = match global.json {
        true => writeln!(
            out,
            "{}",
            json!({
                "file": args.out.display().to_string(),
                "generation": prepared.generation.to_string(),
                "source_generation": prepared.source_generation.to_string(),
                "slot": prepared.through.0,
                "whole": prepared.is_whole,
                "old_voters": prepared.old_voters.iter().map(|node| node.0).collect::<Vec<_>>(),
                "others": prepared.others.iter().map(|node| node.0).collect::<Vec<_>>(),
                "blocked": blocked.iter().map(|node| node.0).collect::<Vec<_>>(),
                "keys": view.keys.iter().map(key_json).collect::<Vec<_>>(),
                "shards_losing": numbers(&prepared.losing),
                "shards_doubtful": numbers(&prepared.doubtful),
            })
        ),
        false => writeln!(
            out,
            "file: {}\ngeneration: {}\nsource_generation: {}\nslot: {}\nwhole: {}\n\
             old_voters: {}\nblocked: {}\nshards_losing: {}\nshards_doubtful: {}{}",
            args.out.display(),
            prepared.generation,
            prepared.source_generation,
            prepared.through,
            prepared.is_whole,
            join(&prepared.old_voters),
            join(&blocked),
            join(&stretches(&numbers(&prepared.losing))),
            join(&stretches(&numbers(&prepared.doubtful))),
            view.keys.iter().map(key_line).collect::<String>(),
        ),
    };
    if let Err(error) = written.and_then(|()| out.flush()) {
        eprintln!("autobus: local recover-cluster prepare: cannot write: {error}");
        return EXIT_ERR;
    }
    if !prepared.is_whole {
        eprintln!(
            "autobus: the registry that the snapshot was taken from does not open: more can have \
             been decided than what is in it"
        );
    }
    let removed = view.nodes.iter();
    let removed = removed.filter(|(_, node)| node.state == NodeState::Removed);
    let removed: Vec<NodeId> = removed.map(|(node, _)| *node).collect();
    if !removed.is_empty() {
        eprintln!(
            "autobus: nodes that were removed earlier count as destroyed too, since none of them \
             gives a copy any more: {}",
            join(&removed)
        );
    }
    for (shards, what) in [
        (
            &prepared.losing,
            "lose records that only destroyed or removed nodes had",
        ),
        (
            &prepared.doubtful,
            "may lose the last records of an epoch, as it has no end on record",
        ),
    ] {
        if !shards.is_empty() {
            eprintln!(
                "autobus: {} of {} shards {what}. Readers are told where",
                shards.len(),
                view.shards.len()
            );
        }
    }
    eprintln!(
        "autobus: keys and blocks are as they were at slot {}: whatever was revoked or blocked \
         after it is not any more, and all join tokens are gone. The new generation lets in \
         admins only, until one of them runs `autobus cluster admit-clients`",
        prepared.through
    );
    let voters = view.cluster.voters.len();
    if voters < 3 {
        eprintln!(
            "autobus: with fewer than three voters (here: {voters}) none of them may fail: join \
             more nodes and let them vote as soon as the cluster runs"
        );
    }
    let settings = &view.cluster.settings;
    let copies = settings.replication;
    let nodes = view.nodes.values();
    let store = nodes
        .filter(|node| keeps_seat(node.state, node.roles, node.weight, Roles::STORAGE))
        .count();
    if store < usize::from(copies) {
        eprintln!(
            "autobus: {store} of the nodes that are left take new records, and there are {copies} \
             copies of each: no shard accepts anything before more nodes have joined, and what \
             was not on {copies} disks before is not repaired either. With a lower `replication` \
             (autobus config set --replication) shards accept records again, but only for {} s \
             and {} bytes each until there are {copies} nodes to repair the old ones \
             (`unrecovered_write_cap_age_ms`, `unrecovered_write_cap_bytes`)",
            settings.unrecovered_write_cap_age_ms / 1000,
            settings.unrecovered_write_cap_bytes
        );
    }
    for node in &prepared.old_voters {
        eprintln!(
            "autobus: node {node} voted and is neither destroyed nor to vote: it must not run \
             before it has this installed"
        );
    }
    for node in &prepared.others {
        eprintln!(
            "autobus: node {node} is neither destroyed nor to vote: it goes on once it has this \
             installed, and nobody may prepare another new generation from it"
        );
    }
    let waiting = blocked
        .iter()
        .filter(|node| !view.cluster.destroyed.contains(node));
    for node in waiting {
        eprintln!(
            "autobus: node {node} is blocked, and not named as destroyed: with this installed it \
             waits until it is unblocked, and epochs can wait for what it holds. If it is not to \
             come back, name it as destroyed"
        );
    }
    EXIT_OK
}

fn run_install(global: &GlobalOpts, args: InstallArgs) -> u8 {
    let meta = args.meta_dir.as_deref();
    let installed = match local::install(&args.data, meta, &args.bundle, args.force) {
        Ok(installed) => installed,
        Err(error) => {
            eprintln!("autobus: local recover-cluster install: {error}");
            return EXIT_ERR;
        }
    };
    let registry = installed.registry.display();
    let mut out = io::stdout().lock();
    let written = match global.json {
        true => writeln!(
            out,
            "{}",
            json!({
                "node": installed.node.0,
                "generation": installed.generation.to_string(),
                "replica": installed.replica.0,
                "registry": registry.to_string(),
                "repeat": installed.is_repeat,
            })
        ),
        false => writeln!(
            out,
            "node: {}\ngeneration: {}\nreplica: {}\nregistry: {registry}\nrepeat: {}",
            installed.node, installed.generation, installed.replica, installed.is_repeat,
        ),
    };
    if let Err(error) = written.and_then(|()| out.flush()) {
        eprintln!("autobus: local recover-cluster install: cannot write: {error}");
        return EXIT_ERR;
    }
    EXIT_OK
}

fn run_export(global: &GlobalOpts, args: ExportArgs) -> u8 {
    let export = match local::export(&args.data, &args.out, args.force) {
        Ok(export) => export,
        Err(error) => {
            eprintln!("autobus: local snapshot-export: {error}");
            return EXIT_ERR;
        }
    };
    let digest = hex(&export.state.sha256);
    let mut out = io::stdout().lock();
    let written = match global.json {
        true => writeln!(
            out,
            "{}",
            json!({
                "file": args.out.display().to_string(),
                "node": export.node.0,
                "generation": export.genesis.generation.to_string(),
                "slot": export.state.through.0,
                "state_sha256": digest,
                "whole": export.is_whole,
            })
        ),
        false => writeln!(
            out,
            "file: {}\nnode: {}\ngeneration: {}\nslot: {}\nstate_sha256: {digest}\nwhole: {}",
            args.out.display(),
            export.node,
            export.genesis.generation,
            export.state.through,
            export.is_whole,
        ),
    };
    if let Err(error) = written.and_then(|()| out.flush()) {
        eprintln!("autobus: local snapshot-export: cannot write: {error}");
        return EXIT_ERR;
    }
    EXIT_OK
}

fn run_inspect(global: &GlobalOpts, args: InspectArgs) -> u8 {
    let look = match args.verify_crc {
        true => Look::Records,
        false => Look::Headers,
    };
    let found = match local::inspect(&args.data, look) {
        Ok(found) => found,
        Err(error) => {
            eprintln!("autobus: local inspect: {error}");
            return EXIT_ERR;
        }
    };
    let mut out = io::stdout().lock();
    let written = match global.json {
        true => writeln!(out, "{}", to_json(&found)),
        false => write_text(&mut out, &found),
    };
    if let Err(error) = written.and_then(|()| out.flush()) {
        eprintln!("autobus: local inspect: cannot write: {error}");
        return EXIT_ERR;
    }
    // The registry of another cluster or node says nothing of this store.
    let known = found.registry.as_ref().filter(|_| !found.is_strange);
    let view = known.and_then(|registry| registry.view.as_deref());
    let store = found.store.as_ref();
    let lacking = store.is_ok_and(|report| lacks_records(report, view));
    if lacking {
        eprintln!(
            "autobus: local inspect: records are damaged or gone, and this node has no other \
             copy of them: see damaged and missing_copies"
        );
    }
    // What nobody could look at is no answer, and neither is a registry that
    // ends too early.
    let registry = found.registry.is_some() && found.registry_refusal().is_none();
    match found.identity.is_ok() && registry && found.store.is_ok() && !lacking {
        true => EXIT_OK,
        false => EXIT_ERR,
    }
}

// Whether the store misses anything of what it had that somebody can still ask
// for, once every record is read. A damaged stretch that was copied again is
// whole. The files that lost something say nothing of that by themselves: they
// stay on record after everything in them was copied or has expired.
fn lacks_records(report: &Report, view: Option<&RegistryView>) -> bool {
    let Some(checked) = &report.checked else {
        return false;
    };
    let damaged = checked.startup.epochs.iter().map(|epoch| {
        let copies = checked.startup.copies.iter();
        let copies = copies.filter(|copy| copy.key == epoch.key);
        let copied: Vec<OffsetRange> = copies.map(|copy| copy.range).collect();
        (epoch.key, without(&epoch.unavailable, &union(copied)))
    });
    let mut missing = damaged.chain(checked.missing_copies.iter().cloned());
    missing.any(|(key, ranges)| is_missed(view, key, ranges))
}

// An epoch that this state of the registry does not know can have come after
// it, and counts.
fn is_missed(view: Option<&RegistryView>, key: EpochKey, ranges: Vec<OffsetRange>) -> bool {
    match view.and_then(|view| view.epoch(key)) {
        Some(epoch) => !epoch.kept(ranges).is_empty(),
        None => {
            let trimmed = view.and_then(|view| view.trimmed(key));
            trimmed != Some(Trimmed::Whole) && !ranges.is_empty()
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn key_json((key, known): (&ClientKey, &KeyView)) -> Value {
    json!({
        "key": encode_user_public_key(*key),
        "name": known.name,
        "permissions": permissions_to_strings(known.permissions),
    })
}

fn key_line((key, known): (&ClientKey, &KeyView)) -> String {
    // It stays on record, and nobody may think that it is let in.
    let permissions = match known.permissions == Permissions::NONE {
        true => "revoked".to_owned(),
        false => join(&permissions_to_strings(known.permissions)),
    };
    let name = known.name.as_deref().unwrap_or("-").escape_debug();
    let key = encode_user_public_key(*key);
    format!("\nkey: {key} {permissions} {name}")
}

// Numbers in ascending order, with those that follow each other as `first-last`.
fn stretches(numbers: &[u32]) -> Vec<String> {
    let runs = numbers.chunk_by(|a, b| a + 1 == *b);
    let run = |run: &[u32]| match run {
        [only] => only.to_string(),
        _ => format!("{}-{}", run[0], run[run.len() - 1]),
    };
    runs.map(run).collect()
}

fn join<T: ToString>(items: &[T]) -> String {
    let items: Vec<String> = items.iter().map(T::to_string).collect();
    match items.is_empty() {
        true => "-".to_owned(),
        false => items.join(","),
    }
}

fn or_none<T: ToString>(item: Option<T>) -> String {
    item.map_or_else(|| "-".to_owned(), |item| item.to_string())
}

fn marker_name(marker: Marker) -> &'static str {
    match marker {
        Marker::Empty => "empty",
        Marker::Open => "open",
        Marker::Quiesced { .. } => "quiesced",
        Marker::Sealed => "sealed",
        Marker::Clean { .. } => "clean",
    }
}

fn trouble_text(trouble: Trouble) -> String {
    match trouble {
        Trouble::NoHeader => "no block where one should be".to_owned(),
        Trouble::BrokenHeader => "a damaged header".to_owned(),
        Trouble::Unreadable => "the disk does not give it back".to_owned(),
        Trouble::CutShort => "the file ends too early".to_owned(),
        Trouble::Gap { expected, found } => {
            format!("block {found} where {expected} should be")
        }
    }
}

fn trimmed_text(trimmed: Trimmed) -> String {
    match trimmed {
        Trimmed::Nothing => "nothing".to_owned(),
        Trimmed::Through(through) => format!("through {through}"),
        Trimmed::Whole => "whole".to_owned(),
    }
}

fn repair_text(repair: &Repair) -> String {
    match repair {
        Repair::CutJournal { bytes } => {
            format!("drop {bytes} bytes at the end of the journal that are no whole entry")
        }
        Repair::RemoveFile { part } => format!("remove file {part}, of which all is trimmed"),
        Repair::CutFile { part, from, to } if from == to => {
            format!("give back the space behind the end of file {part}")
        }
        Repair::CutFile { part, from, to } => {
            format!("cut file {part} from {from} to {to} bytes, behind its last whole block")
        }
        Repair::RecordEpoch { key, through } => {
            format!("record that epoch {key} is there through {through} and did not end cleanly")
        }
        Repair::RecordCopies { key, ranges } => {
            format!("record copies of epoch {key}: {}", join(ranges))
        }
        Repair::ForgetEpoch { key } => format!("forget epoch {key}, which is trimmed whole"),
    }
}

fn write_text(out: &mut impl Write, found: &Inspection) -> io::Result<()> {
    writeln!(out, "node: {}", found.node)?;
    writeln!(out, "store: {}", found.store_id)?;
    writeln!(out, "metadata: {}", found.meta.display())?;
    match &found.identity {
        Ok(identity) => {
            writeln!(out, "cluster: {}", identity.cluster)?;
            writeln!(out, "generation: {}", identity.generation)?;
            writeln!(out, "replica: {}", identity.replica)?;
            writeln!(out, "advertise: {}", identity.advertise)?;
        }
        Err(error) => writeln!(out, "node_file: not readable: {error}")?,
    }
    write_registry(out, found)?;
    let report = match &found.store {
        Ok(report) => report,
        Err(error) => return writeln!(out, "journal: not readable: {error}"),
    };
    writeln!(out, "last_run: {}", or_none(report.last_boot))?;
    writeln!(out, "stopped_cleanly: {}", report.clean_shutdown)?;
    writeln!(out, "registry_slot: {}", report.highest_slot)?;
    if !report.generations_left.is_empty() {
        writeln!(out, "generations_left: {}", join(&report.generations_left))?;
    }
    writeln!(out, "journal_torn_bytes: {}", report.journal_cut)?;
    writeln!(out, "missing_files: {}", join(&report.missing_files))?;
    for file in &report.files {
        write_file(out, file)?;
    }
    for floor in &report.floors {
        let trimmed = trimmed_text(floor.trimmed);
        writeln!(out, "trimmed {}: {trimmed}", floor.key)?;
    }
    for epoch in &report.epochs {
        write_epoch(out, epoch)?;
    }
    for (key, ranges) in &report.copies {
        writeln!(out, "copies {key}: {}", join(ranges))?;
    }
    match &report.checked {
        Some(checked) => write_checked(out, checked),
        None => writeln!(
            out,
            "records: not read. The above is what the journal and the headers say; \
             --verify-crc reads the records too"
        ),
    }
}

// The voters by node, and by replica where the registry has no node for one.
fn voters(view: &RegistryView, voters: &[ReplicaId]) -> Vec<String> {
    let name = |voter: &ReplicaId| {
        let mut nodes = view.nodes.iter();
        let node = nodes.find(|(_, node)| node.replica == *voter);
        node.map_or_else(|| format!("replica {voter}"), |(id, _)| id.to_string())
    };
    voters.iter().map(name).collect()
}

fn state_name(state: NodeState) -> &'static str {
    match state {
        NodeState::Active => "active",
        NodeState::Draining => "draining",
        NodeState::Blocked => "blocked",
        NodeState::Removed => "removed",
    }
}

fn write_registry(out: &mut impl Write, found: &Inspection) -> io::Result<()> {
    let Some(registry) = &found.registry else {
        return writeln!(
            out,
            "registry: not read, because the node's own file is needed for it"
        );
    };
    if let Some(why) = found.registry_refusal() {
        writeln!(out, "registry_refused: {why}")?;
    }
    if let Some(torn) = &registry.torn {
        writeln!(
            out,
            "registry_torn: {} bytes at {}",
            torn.bytes, torn.offset
        )?;
    }
    writeln!(
        out,
        "registry_format: {} schema={} checkpoint={}",
        or_none(registry.format),
        or_none(registry.schema),
        or_none(registry.checkpoint),
    )?;
    let Some(view) = registry.view.as_deref() else {
        return Ok(());
    };
    writeln!(out, "registry_applied: {}", view.applied)?;
    writeln!(out, "registry_cluster: {}", view.cluster.cluster_id)?;
    writeln!(
        out,
        "registry_generations: {}",
        join(&view.cluster.generations)
    )?;
    writeln!(out, "voters: {}", join(&voters(view, &view.cluster.voters)))?;
    if let Some(change) = &view.cluster.change {
        let next = join(&voters(view, &change.voters));
        writeln!(out, "voters_asked_for: {next}")?;
    }
    if let Some(digest) = registry.digests.last() {
        let sum = hex(&digest.sha256);
        writeln!(out, "registry_digest: slot={} sha256={sum}", digest.through)?;
    }
    for (id, node) in view.nodes.iter() {
        writeln!(
            out,
            "node {id}: replica={} state={} up={} boot={} url={}",
            node.replica,
            state_name(node.state),
            node.up,
            or_none(node.boot),
            node.url,
        )?;
    }
    Ok(())
}

fn write_file(out: &mut impl Write, file: &DataFile) -> io::Result<()> {
    write!(
        out,
        "file {}: bytes={} on_disk={} confirmed={} headers_whole={}",
        file.part,
        file.bytes,
        or_none(file.allocated),
        file.confirmed,
        file.headers,
    )?;
    if file.given_up {
        write!(out, " given up")?;
    }
    match file.trouble {
        Some(trouble) => writeln!(out, " trouble: {}", trouble_text(trouble)),
        None => writeln!(out),
    }
}

fn write_epoch(out: &mut impl Write, epoch: &EpochOnRecord) -> io::Result<()> {
    writeln!(
        out,
        "epoch {}: marker={} tail={} committed={} clean={} fenced={} sealed={}",
        epoch.member.key,
        marker_name(epoch.marker),
        epoch.tail,
        epoch.committed,
        !epoch.dirty,
        or_none(epoch.fence.map(|fence| fence.applied)),
        or_none(epoch.sealed.as_ref().map(|report| report.tail)),
    )
}

fn write_checked(out: &mut impl Write, checked: &Checked) -> io::Result<()> {
    writeln!(out, "records: read and checked")?;
    writeln!(out, "disk_full: {}", checked.startup.full)?;
    writeln!(out, "unknown_files: {}", join(&checked.unknown_files))?;
    for epoch in &checked.startup.epochs {
        writeln!(
            out,
            "found {}: whole_through={} beyond={} damaged={} committed={} clean={}",
            epoch.key,
            epoch.durable,
            join(&epoch.beyond),
            join(&epoch.unavailable),
            epoch.saved_commit,
            epoch.clean,
        )?;
    }
    for copy in &checked.startup.copies {
        writeln!(out, "found_copy {}: {}", copy.key, copy.range)?;
    }
    for (key, ranges) in &checked.missing_copies {
        writeln!(out, "missing_copies {key}: {}", join(ranges))?;
    }
    for repair in &checked.repairs {
        writeln!(out, "next_start: {}", repair_text(repair))?;
    }
    Ok(())
}

fn texts<T: ToString>(items: &[T]) -> Vec<String> {
    items.iter().map(T::to_string).collect()
}

fn to_json(found: &Inspection) -> Value {
    let identity = match &found.identity {
        Ok(identity) => json!({
            "cluster_id": identity.cluster,
            "generation": identity.generation,
            "replica": identity.replica,
            "advertise": identity.advertise,
        }),
        Err(error) => json!({ "error": error.to_string() }),
    };
    json!({
        "node": found.node.0,
        "store_id": found.store_id,
        "metadata": found.meta.display().to_string(),
        "identity": identity,
        "registry": registry_json(found),
        "store": store_json(found),
    })
}

fn registry_json(found: &Inspection) -> Value {
    let Some(registry) = &found.registry else {
        return Value::Null;
    };
    let digests = registry.digests.iter().map(|digest| {
        json!({
            "slot": digest.through.0,
            "schema": digest.schema,
            "sha256": hex(&digest.sha256),
        })
    });
    let torn = registry.torn.as_ref();
    let mut json = json!({
        "refused": found.registry_refusal(),
        "torn": torn.map(|torn| json!({ "offset": torn.offset, "bytes": torn.bytes })),
        "format": registry.format,
        "schema": registry.schema,
        "checkpoint_slot": registry.checkpoint.map(|slot| slot.0),
        "digests": digests.collect::<Vec<_>>(),
    });
    let Some(view) = registry.view.as_deref() else {
        return json;
    };
    let nodes = view.nodes.iter().map(|(id, node)| {
        json!({
            "node": id.0,
            "replica": node.replica.0,
            "state": state_name(node.state),
            "up": node.up,
            "boot_slot": node.boot.map(|slot| slot.0),
            "url": node.url,
        })
    });
    let change = view.cluster.change.as_ref();
    json["applied_slot"] = json!(view.applied.0);
    json["cluster_id"] = json!(view.cluster.cluster_id.to_string());
    json["generations"] = json!(texts(&view.cluster.generations));
    json["voters"] = json!(voters(view, &view.cluster.voters));
    json["voters_asked_for"] = json!(change.map(|change| voters(view, &change.voters)));
    json["nodes"] = json!(nodes.collect::<Vec<_>>());
    json
}

fn store_json(found: &Inspection) -> Value {
    let report = match &found.store {
        Ok(report) => report,
        Err(error) => return json!({ "error": error.to_string() }),
    };
    let floors = report.floors.iter().map(|floor| {
        json!({
            "epoch": floor.key.to_string(),
            "trimmed": trimmed_text(floor.trimmed),
        })
    });
    json!({
        "last_run": report.last_boot.map(|boot| boot.to_string()),
        "stopped_cleanly": report.clean_shutdown,
        "registry_slot": report.highest_slot.0,
        "generations_left": texts(&report.generations_left),
        "journal_torn_bytes": report.journal_cut,
        "missing_files": report.missing_files,
        "files": report.files.iter().map(file_json).collect::<Vec<_>>(),
        "floors": floors.collect::<Vec<_>>(),
        "epochs": report.epochs.iter().map(epoch_json).collect::<Vec<_>>(),
        "copies": copies_json(&report.copies),
        "checked": report.checked.as_ref().map(checked_json),
    })
}

fn copies_json(copies: &[(autobus_core::id::EpochKey, Vec<OffsetRange>)]) -> Vec<Value> {
    let copies = copies.iter();
    copies
        .map(|(key, ranges)| json!({ "epoch": key.to_string(), "ranges": texts(ranges) }))
        .collect()
}

fn file_json(file: &DataFile) -> Value {
    json!({
        "file": file.part,
        "bytes": file.bytes,
        "on_disk": file.allocated,
        "given_up": file.given_up,
        "confirmed": file.confirmed,
        "headers_whole": file.headers,
        "trouble": file.trouble.map(trouble_text),
    })
}

fn epoch_json(epoch: &EpochOnRecord) -> Value {
    json!({
        "epoch": epoch.member.key.to_string(),
        "member": epoch.member.replica.to_string(),
        "marker": marker_name(epoch.marker),
        "clean": !epoch.dirty,
        "tail": epoch.tail.get(),
        "committed": epoch.committed.get(),
        "fenced_at_slot": epoch.fence.map(|fence| fence.applied.0),
        "sealed_tail": epoch.sealed.as_ref().map(|report| report.tail.get()),
    })
}

fn survivor_json(epoch: &Survivor) -> Value {
    json!({
        "epoch": epoch.key.to_string(),
        "whole_through": epoch.durable.get(),
        "beyond": texts(&epoch.beyond),
        "damaged": texts(&epoch.unavailable),
        "trimmed_through": epoch.floor.get(),
        "committed": epoch.saved_commit.get(),
        "clean": epoch.clean,
        "fenced": epoch.fenced,
    })
}

fn checked_json(checked: &Checked) -> Value {
    let startup = &checked.startup;
    let copies = startup.copies.iter().map(|copy| {
        json!({
            "epoch": copy.key.to_string(),
            "decided_at_slot": copy.decided_at.0,
            "range": copy.range.to_string(),
        })
    });
    json!({
        "disk_full": startup.full,
        "epochs": startup.epochs.iter().map(survivor_json).collect::<Vec<_>>(),
        "copies": copies.collect::<Vec<_>>(),
        "missing_copies": copies_json(&checked.missing_copies),
        "unknown_files": checked.unknown_files,
        "next_start": checked.repairs.iter().map(repair_text).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod json_names;
