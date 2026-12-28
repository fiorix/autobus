//! What `local inspect --json` and `local rebind-registry --json` print.
//! Scripts read these names and words, so none may change.

use std::fs::OpenOptions;
use std::sync::Arc;

use autobus_core::id::{
    ClusterId, Epoch, EpochKey, GenerationId, Incarnation, Member, Offset, Slot,
};
use autobus_core::registry::{FenceReceipt, TailReport, VoterChange};
use autobus_core::store::{CopyRange, Floor, Startup};
use autobus_core::wire::Digest;
use autobus_node::daemon::{self, InitOptions};
use autobus_node::local::Identity;
use autobus_node::local::inspect::Report;

use super::*;

const EPOCH: &str = "abababababababababababababababab/0/1";
const RUN: &str = "abababababababababababababababab:1:2";

fn at(offset: u64) -> Offset {
    Offset::new(offset).expect("valid")
}

fn range(first: u64, last: u64) -> OffsetRange {
    OffsetRange::new(at(first), at(last)).expect("valid")
}

// A node that has not run, with the start of a record behind its log.
fn new_node(dir: &std::path::Path) -> Inspection {
    let data = dir.join("data");
    daemon::init(&InitOptions {
        data: data.clone(),
        meta: None,
        advertise: "ws://a".into(),
        admin_key_out: dir.join("admin"),
        listen: "127.0.0.1:0".parse().expect("an address"),
        metrics_listen: None,
        shards: 1,
        replication: 1,
        zone: None,
        roles: Roles::STORAGE.union(Roles::SEQUENCER),
        max_dedup_window_ms: None,
        allow_unsafe_fs: true,
    })
    .expect("a node");
    let log = data.join("registry").join("log");
    let mut log = OpenOptions::new().append(true).open(log).expect("a log");
    log.write_all(&[1; 5]).expect("written");
    drop(log);
    local::inspect(&data, Look::Headers).expect("a look")
}

fn store() -> Report {
    let generation = GenerationId([0xab; 16]);
    let key = EpochKey {
        generation,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let boot = |slot| Incarnation {
        node: NodeId(1),
        generation,
        boot_slot: Slot(slot),
    };
    Report {
        last_boot: Some(boot(2)),
        clean_shutdown: true,
        highest_slot: Slot(3),
        generations_left: vec![generation],
        epochs: vec![EpochOnRecord {
            member: Member {
                key,
                sequencer: boot(1),
                replica: boot(2),
            },
            marker: Marker::Open,
            dirty: false,
            tail: at(4),
            committed: at(5),
            fence: Some(FenceReceipt {
                key,
                member: boot(1),
                answered_by: boot(1),
                applied: Slot(6),
            }),
            sealed: Some(TailReport {
                clean: true,
                floor: at(0),
                tail: at(7),
                beyond: Vec::new(),
                unavailable: Vec::new(),
                committed: at(0),
                retained_bytes: 0,
                newest_ms: 0,
            }),
            receipts: Vec::new(),
        }],
        copies: vec![(key, vec![range(8, 9)])],
        floors: vec![Floor {
            key,
            trimmed: Trimmed::Whole,
        }],
        journal_cut: 10,
        files: vec![DataFile {
            part: 11,
            bytes: 12,
            allocated: Some(13),
            given_up: true,
            confirmed: 14,
            headers: 15,
            trouble: Some(Trouble::NoHeader),
        }],
        missing_files: vec![16],
        checked: Some(Checked {
            startup: Startup {
                last_boot: None,
                clean_shutdown: true,
                highest_slot: Slot(0),
                full: true,
                epochs: vec![Survivor {
                    key,
                    member: None,
                    marker: Marker::Empty,
                    clean: true,
                    fenced: true,
                    floor: at(17),
                    durable: at(18),
                    beyond: vec![range(19, 20)],
                    unavailable: vec![range(21, 22)],
                    saved_commit: at(23),
                }],
                copies: vec![CopyRange {
                    key,
                    decided_at: Slot(24),
                    range: range(25, 26),
                }],
            },
            missing_copies: vec![(key, vec![range(27, 28)])],
            unknown_files: vec![29],
            repairs: vec![Repair::RemoveFile { part: 30 }],
        }),
    }
}

#[test]
fn a_look_into_a_node() {
    let dir = tempfile::tempdir().expect("a directory");
    let mut found = new_node(dir.path());
    found.store_id = "s".into();
    found.meta = "meta".into();
    found.identity = Ok(Identity {
        cluster: "c".into(),
        generation: "g".into(),
        replica: 1,
        advertise: "ws://a".into(),
    });
    found.store = Ok(store());
    let registry = found.registry.as_mut().expect("a registry");
    registry.format = Some(2);
    registry.schema = Some(3);
    registry.checkpoint = Some(Slot(4));
    registry
        .torn
        .as_mut()
        .expect("the start of a record")
        .offset = 5;
    registry.digests = vec![Digest {
        generation: GenerationId([0; 16]),
        through: Slot(6),
        schema: 7,
        sha256: [0xcd; 32],
    }];
    let view = Arc::make_mut(registry.view.as_mut().expect("a state"));
    view.applied = Slot(8);
    let cluster = Arc::make_mut(&mut view.cluster);
    cluster.cluster_id = ClusterId([0xef; 16]);
    cluster.generations = vec![GenerationId([0xab; 16])];
    cluster.change = Some(VoterChange {
        requested: Slot(9),
        voters: vec![ReplicaId(1)],
        effective: None,
        cancelled: false,
    });
    let node = Arc::make_mut(&mut view.nodes).get_mut(&NodeId(1));
    let node = node.expect("the first node");
    node.up = true;
    node.boot = Some(Slot(10));

    let mut known = json!({
        "node": 1,
        "store_id": "s",
        "metadata": "meta",
        "identity": { "cluster_id": "c", "generation": "g", "replica": 1, "advertise": "ws://a" },
        "registry": {
            "refused": null,
            "torn": { "offset": 5, "bytes": 5 },
            "format": 2,
            "schema": 3,
            "checkpoint_slot": 4,
            "digests": [{ "slot": 6, "schema": 7, "sha256": "cd".repeat(32) }],
            "applied_slot": 8,
            "cluster_id": "ef".repeat(16),
            "generations": ["ab".repeat(16)],
            "voters": ["1"],
            "voters_asked_for": ["1"],
            "nodes": [{
                "node": 1,
                "replica": 1,
                "state": "active",
                "up": true,
                "boot_slot": 10,
                "url": "ws://a",
            }],
        },
        "store": {
            "last_run": RUN,
            "stopped_cleanly": true,
            "registry_slot": 3,
            "generations_left": ["ab".repeat(16)],
            "journal_torn_bytes": 10,
            "missing_files": [16],
            "files": [{
                "file": 11,
                "bytes": 12,
                "on_disk": 13,
                "given_up": true,
                "confirmed": 14,
                "headers_whole": 15,
                "trouble": "no block where one should be",
            }],
            "floors": [{ "epoch": EPOCH, "trimmed": "whole" }],
            "epochs": [{
                "epoch": EPOCH,
                "member": RUN,
                "marker": "open",
                "clean": true,
                "tail": 4,
                "committed": 5,
                "fenced_at_slot": 6,
                "sealed_tail": 7,
            }],
            "copies": [{ "epoch": EPOCH, "ranges": ["8:9"] }],
            "checked": {
                "disk_full": true,
                "epochs": [{
                    "epoch": EPOCH,
                    "whole_through": 18,
                    "beyond": ["19:20"],
                    "damaged": ["21:22"],
                    "trimmed_through": 17,
                    "committed": 23,
                    "clean": true,
                    "fenced": true,
                }],
                "copies": [{ "epoch": EPOCH, "decided_at_slot": 24, "range": "25:26" }],
                "missing_copies": [{ "epoch": EPOCH, "ranges": ["27:28"] }],
                "unknown_files": [29],
                "next_start": ["remove file 30, of which all is trimmed"],
            },
        },
    });
    assert_eq!(to_json(&found), known);

    // What cannot be read says so in its place.
    let absent = || local::inspect(&dir.path().join("absent"), Look::Headers);
    let why = absent().expect_err("nothing is there").to_string();
    found.identity = Err(absent().expect_err("nothing is there"));
    found.store = Err(absent().expect_err("nothing is there"));
    for part in ["identity", "store"] {
        known[part] = json!({ "error": why });
    }
    assert_eq!(to_json(&found), known);
}

// A variant that is new does not compile here, and belongs into both places.
#[test]
fn the_words_for_states() {
    let marker = |marker| match marker {
        Marker::Empty => "empty",
        Marker::Open => "open",
        Marker::Quiesced { .. } => "quiesced",
        Marker::Sealed => "sealed",
        Marker::Clean { .. } => "clean",
    };
    for made in [
        Marker::Empty,
        Marker::Open,
        Marker::Quiesced { tail: at(1) },
        Marker::Sealed,
        Marker::Clean { tail: at(1) },
    ] {
        assert_eq!(marker_name(made), marker(made));
    }
    let state = |state| match state {
        NodeState::Active => "active",
        NodeState::Draining => "draining",
        NodeState::Blocked => "blocked",
        NodeState::Removed => "removed",
    };
    for made in [
        NodeState::Active,
        NodeState::Draining,
        NodeState::Blocked,
        NodeState::Removed,
    ] {
        assert_eq!(state_name(made), state(made));
    }
    let trimmed = |trimmed| match trimmed {
        Trimmed::Nothing => "nothing",
        Trimmed::Through(_) => "through 1",
        Trimmed::Whole => "whole",
    };
    for made in [Trimmed::Nothing, Trimmed::Through(at(1)), Trimmed::Whole] {
        assert_eq!(trimmed_text(made), trimmed(made));
    }
}

#[test]
fn a_node_with_a_new_registry() {
    let rebound = Rebound {
        node: NodeId(1),
        previous: 2,
        replica: 3,
        registry: "registry-3".into(),
        unused: vec!["registry-2".into()],
    };
    assert_eq!(
        rebound_json(&rebound),
        json!({
            "node": 1,
            "previous_replica": 2,
            "replica": 3,
            "registry": "registry-3",
            "unused": ["registry-2"],
        })
    );
}

// Each of them alone is enough, and whoever has a script looks at the exit
// code only.
#[test]
fn what_is_damaged_or_gone_is_told_apart_from_what_was_copied_again() {
    let whole = || {
        let mut report = store();
        report.missing_files.clear();
        let checked = report.checked.as_mut().expect("every record is read");
        checked.unknown_files.clear();
        checked.missing_copies.clear();
        checked.startup.epochs[0].unavailable.clear();
        report
    };
    let damaged = |report: &mut Report, ranges: &[OffsetRange]| {
        let checked = report.checked.as_mut().expect("every record is read");
        checked.startup.epochs[0].unavailable = ranges.to_vec();
    };
    assert!(!lacks_records(&whole()));

    let mut report = whole();
    report.missing_files = vec![16];
    assert!(lacks_records(&report));
    // The quick look reads no records, and promises nothing about them.
    report.checked = None;
    assert!(!lacks_records(&report));

    let mut report = whole();
    let checked = report.checked.as_mut().expect("every record is read");
    checked.unknown_files = vec![29];
    assert!(lacks_records(&report));

    let mut report = whole();
    let checked = report.checked.as_mut().expect("every record is read");
    checked.missing_copies = store().checked.expect("read").missing_copies;
    assert!(lacks_records(&report));

    // The copy has 25 and 26.
    let mut report = whole();
    damaged(&mut report, &[range(25, 26)]);
    assert!(!lacks_records(&report));
    damaged(&mut report, &[range(24, 26)]);
    assert!(lacks_records(&report));
    damaged(&mut report, &[range(25, 26)]);
    let checked = report.checked.as_mut().expect("every record is read");
    checked.startup.copies[0].key.shard = ShardId(1);
    assert!(lacks_records(&report));
}
