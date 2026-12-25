//! The commands for a node that does not run: `local inspect`.

use std::io::{self, Write};
use std::path::PathBuf;

use autobus_core::range::OffsetRange;
use autobus_core::registry::Trimmed;
use autobus_core::store::{Marker, Survivor};
use autobus_node::local::inspect::{Checked, DataFile, EpochOnRecord, Look, Repair, Trouble};
use autobus_node::local::{self, Inspection};
use clap::{Args, Subcommand};
use serde_json::{Value, json};

use crate::{EXIT_ERR, EXIT_OK, GlobalOpts};

/// Arguments of `autobus local`.
#[derive(Args, Debug)]
pub struct LocalArgs {
    #[command(subcommand)]
    command: LocalCommand,
}

#[derive(Subcommand, Debug)]
enum LocalCommand {
    /// Show what is in the store of a node that does not run. Nothing in it
    /// changes, and no node can start on it meanwhile.
    Inspect(InspectArgs),
}

#[derive(Args, Debug)]
struct InspectArgs {
    /// The data directory of the node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// Read every record and check it, as a start does. Without this only
    /// the journal and the headers of the blocks are read.
    #[arg(long)]
    verify_crc: bool,
}

/// Runs one of the commands.
pub fn run(global: &GlobalOpts, args: LocalArgs) -> u8 {
    let LocalCommand::Inspect(args) = args.command;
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
    // Damage that was looked at is an answer. What nobody could look at is
    // none.
    match found.identity.is_ok() && found.store.is_ok() {
        true => EXIT_OK,
        false => EXIT_ERR,
    }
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
        "store": store_json(found),
    })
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
