//! A registry that version 1 wrote, and that every later version has to read.
//!
//! `version-1` holds the files of one voter as they were on its disk, and one
//! message of each kind that voters send each other for consensus. They are
//! what the clusters of version 1 have, so nobody ever writes them again. A
//! build that cannot read them has to learn it. A new format gets a directory
//! and a module of its own beside these, see [`sample`](super::sample).

use autobus_core::registry::Genesis;

use super::canonical::hex;
use super::client::Scratch;
use super::inspect::open_as_seen;
use super::sample::{VOTER, describe, goes_on, list, seat_in};
use super::*;
use crate::testing::disk::{Disk, Memory};
use crate::{Inspection, inspect};

const FILES: [(&str, &[u8]); 3] = [
    ("log", include_bytes!("version-1/log")),
    ("snapshot", include_bytes!("version-1/snapshot")),
    ("boundary", include_bytes!("version-1/boundary")),
];

/// The SHA-256 of the state where the files end, as a node had it that never
/// read them.
const STATE: &str = "237b13a535c6bfdc6dc48ac21e689e52e055228d4c1e22235923c8f43f852b4b";

/// The same state in words, see [`describe`].
const TEXT: [&str; 15] = [
    "slot 425 at 364674 ms",
    "voters [1, 2, 3, 4] from slot 421",
    "change Some(([1, 2, 3], 424, true))",
    "5 keys, 2 tokens",
    "node 1: replica 1, Active, up true, full false, boot Some(217)",
    "node 2: replica 2, Active, up true, full false, boot Some(218)",
    "node 3: replica 3, Active, up true, full false, boot Some(307)",
    "node 4: replica 4, Active, up false, full true, boot Some(308)",
    "node 5: replica 8, Blocked, up false, full false, boot Some(23)",
    "node 6: replica 6, Removed, up false, full false, boot None",
    "node 7: replica 9, Active, up false, full true, boot Some(176)",
    "node 8: replica 10, Active, up true, full false, boot Some(215)",
    "node 9: replica 12, Removed, up false, full false, boot None",
    "shard 0: 11/1 Recovered through 9, 11/2 Recovered through 3, 11/3 \
     Recovered through 0, 11/4 Recovered through 0, 11/5 Recovered through 0, \
     11/6 Recovered through 0, 11/7 Recovered through 0, 22/1 Recovered through \
     0, 22/2 Recovered through 0, 22/3 Recovered through 0, 22/4 Recovered \
     through 0, 22/5 Recovered through 0, 22/6 Recovered through 9, 22/7 \
     Closing, 22/8 Recovered through 3, 22/9 Closing, 22/10 Open,",
    "shard 1: 22/1 Recovered through 12, 22/2 Recovered through 0, 22/3 \
     Recovered through 0, 22/4 Recovered through 0, 22/5 Recovered through 0, \
     22/6 Closing, 22/7 Closing, 22/8 Closing, 22/9 Closing, 22/10 Closing, \
     22/11 Open,",
];

/// What is in the log, see [`list`].
const LOG: [&str; 5] = [
    "commands: AbandonEpoch 1, Admit 1, AdmitClients 1, AdvanceProven 1, Block \
     2, Boot 2, Bootstrap 1, CancelVoters 1, Capacity 1, Compared 1, Decided 3, \
     Demote 1, Down 1, Drain 1, Fenced 1, ForceEnd 1, NodeGrant 1, Promote 1, \
     Rebalance 1, Rebind 1, Recovered 3, Released 1, Remove 1, Repaired 1, \
     Reseat 2, RevokeToken 1, SealClean 1, SetConfig 1, SetKey 1, StopSequencer \
     3, Suspect 9, Tick 4, TokenCreate 1, Unblock 1, Undrain 1, Unsuspect 1, \
     UpdateNode 1, UpgradeFinalize 1",
    "records of consensus: Compacted 1, Data 1, Decided 127, Genesis 1, \
     Incarnation 1, Recorder 128, Reservation 1",
    "changes of the voters: [(421, [1, 2, 3, 4])]",
    "decided and not applied: [427]",
    "voted for and not decided: [428]",
];

/// The cluster that the files are of. The limits are written out, because
/// what a node was founded with is not in its files.
fn genesis() -> Genesis {
    Genesis {
        generation: GenerationId([0x22; 16]),
        voters: [1, 2, 3].map(ReplicaId).into(),
        leader_order: [2, 1, 3].map(ReplicaId).into(),
        max_entry_bytes: 523_261,
        max_message_bytes: 1_047_546,
    }
}

/// What is in a copy of the files, in a real directory.
fn seen() -> Inspection {
    let copy = Scratch::new("version-1");
    for (name, file) in FILES {
        std::fs::write(copy.0.join(name), file).expect("written");
    }
    inspect(&copy.0, &genesis(), ReplicaId(VOTER.0 as u32))
}

#[track_caller]
fn assert_lines(found: &[String], expected: &[&str]) {
    for (found, expected) in found.iter().zip(expected) {
        assert_eq!(found, expected);
    }
    assert_eq!(found.len(), expected.len(), "{found:#?}");
}

#[test]
fn the_state_of_version_1_is_read() {
    let seen = seen();
    assert!(seen.refusal.is_none(), "{:?}", seen.refusal);
    assert_eq!(seen.torn, None);
    assert_eq!((seen.format, seen.schema), (Some(38), Some(1)));
    assert_eq!(seen.node, Some(VOTER));
    let view = seen.view.as_ref().expect("a cluster");
    assert_lines(&describe(view), &TEXT);
    let export = seen.export().expect("exported");
    assert_eq!(hex(&export.state.sha256), STATE);
}

#[test]
fn the_log_of_version_1_is_read() {
    assert_lines(&list(&Disk::of(&FILES), &genesis()), &LOG);
}

#[test]
fn a_registry_of_version_1_goes_on() {
    let disk = Disk::of(&FILES);
    let opened = open_as_seen(&Memory::new(disk.clone()), seat_in(&genesis()));
    assert_eq!(hex(&opened.expect("opens").registry().digest()), STATE);
    goes_on(&disk, &genesis());
}
