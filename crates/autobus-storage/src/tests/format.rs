//! What another build wrote about the store is refused, and never read as
//! something else.

use super::*;
use crate::io::Backend;
use crate::journal::{Entry, MAGIC, State, Status};
use crate::trim::Floors;
use autobus_core::codec::{Decode, DecodeError, Encode};
use autobus_core::registry::RepairReceipt;
use crc32c::crc32c;

// Written by the last build with the first format: the journal of a store
// that never had a checkpoint, and a checkpoint with the journal beside it.
// Builds after it added `State::left` and the copies in `Entry::Rescanned`, and
// kept the number for a while.
const JOURNAL_1: &str = "\
    41424d4554413031000000000000000000000000000000000af8c569c74b6748\
    41424d455441303101000000000000002500000000000000276fe8fe01000000\
    000707070707070707070707070707070701000000000000000100000000000000\
    a6fbfb31\
    41424d455441303102000000000000006500000000000000e6c410f701000000\
    010707070707070707070707070707070700000000010000000707070707070707\
    070707070707070701000000000000000100000000000000070707070707070707\
    0707070707070701000000000000000100000000000000\
    0c0000000000000019675ec6";
const CHECKPOINT_1: &str = "\
    41424d45544130310400000000000000e5000000000000006493e1e4\
    010707070707070707070707070707070701000000000000006400000000000000\
    000c00000000000000000000000000000001000000070707070707070707070707\
    070707070000000001000000070707070707070707070707070707070000000001\
    000000070707070707070707070707070707070100000000000000010000000000\
    000007070707070707070707070707070707010000000000000001000000000000\
    000101000300000000000000000000000000000000000000000000000100000001\
    00000000000000001000000000000000000000000000000000000000000000278f3829";
const JOURNAL_AFTER_1: &str = "41424d455441303104000000000000000000000000000000e154c1afc74b6748";

fn bytes(hex: &str) -> Vec<u8> {
    let digit = |d: u8| (d as char).to_digit(16).unwrap() as u8;
    let pairs = hex.as_bytes().chunks_exact(2);
    pairs.map(|p| digit(p[0]) << 4 | digit(p[1])).collect()
}

#[test]
fn a_store_of_another_format_is_refused_by_name() {
    // A journal that says nothing yet, or not even that to its end.
    let empty = &JOURNAL_1[..64];
    for (journal, checkpoint) in [
        (JOURNAL_1, None),
        (empty, None),
        (&empty[..20], None),
        (JOURNAL_AFTER_1, Some(CHECKPOINT_1)),
    ] {
        let d = Memory::default();
        let mut s = d.open(config()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        drop(s);
        d.write_meta("meta.journal", &bytes(journal), false)
            .unwrap();
        d.sync_data("meta.journal").unwrap();
        if let Some(checkpoint) = checkpoint {
            d.write_meta("meta.checkpoint", &bytes(checkpoint), false)
                .unwrap();
            d.sync_data("meta.checkpoint").unwrap();
        }
        let file = match checkpoint {
            Some(_) => "meta.checkpoint",
            None => "meta.journal",
        };
        let before = d.everything();
        let start = d.open(config()).map(drop).unwrap_err();
        let look = d.inspect(crate::inspect::Look::Headers).unwrap_err();
        for error in [start, look] {
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
            let said = error.to_string();
            for name in [file, "ABMETA01", "ABMETA03"] {
                assert!(said.contains(name), "{said}");
            }
        }
        assert!(d.everything() == before);
    }
}

// No two fields of a kind have the same value, so that none can take the place
// of another unseen.
fn samples() -> (State, Vec<Entry>) {
    let boot = |n: u8| Incarnation {
        generation: GenerationId([n; 16]),
        node: NodeId(n.into()),
        boot_slot: Slot(u64::from(n) + 100),
    };
    let key = |n: u8| EpochKey {
        generation: GenerationId([n; 16]),
        shard: ShardId(n.into()),
        epoch: Epoch::new(u32::from(n) + 1).unwrap(),
    };
    let member = |n: u8| Member {
        key: key(n),
        sequencer: boot(n + 1),
        replica: boot(n + 2),
    };
    let receipt = |n: u8| RepairReceipt {
        key: key(n),
        decided_at: Slot(31),
        holder: boot(n + 1),
        ranges: vec![range(2, 3), range(5, 8)],
    };
    let report = TailReport {
        clean: true,
        floor: off(1),
        tail: off(2),
        beyond: vec![range(4, 5)],
        unavailable: vec![range(6, 7)],
        committed: off(3),
        retained_bytes: 4,
        newest_ms: 14,
    };
    let fence = FenceReceipt {
        key: key(10),
        member: boot(11),
        answered_by: boot(12),
        applied: Slot(13),
    };
    let copies = || vec![(key(20), vec![range(1, 2)]), (key(21), vec![range(3, 4)])];
    let entries = vec![
        Entry::Boot(boot(1)),
        Entry::Open(member(1), Slot(5)),
        Entry::Progress {
            tails: vec![(member(1), off(2), off(1))],
            ends: vec![(3, 4)],
            estimate: 5,
        },
        Entry::Quiesced(member(1), off(2)),
        Entry::Fence(member(1), fence),
        Entry::Sealed(member(1), report.clone()),
        Entry::Verified(receipt(1)),
        Entry::Clean(boot(1), vec![(member(1), off(2))]),
        Entry::Rescanned {
            tails: vec![(member(1), off(2), off(1))],
            copies: copies(),
            ends: vec![(3, 4)],
        },
        Entry::Installed {
            receipt: receipt(1),
            required_slot: Slot(32),
            ends: vec![(3, 4)],
        },
        Entry::CopyScan(Slot(6)),
        Entry::Dropped {
            applied: Slot(7),
            floors: vec![(key(1), off(2))],
            parts: vec![3],
            retired: vec![key(4)],
        },
        Entry::Removed(vec![8]),
    ];
    let mut floors = Floors::default();
    floors.rise(key(30), off(9));
    let saved = |n: u8, status| crate::journal::Saved {
        member: member(n),
        status,
        dirty: true,
        fence: Some(fence),
        tail: off(8),
        committed: off(7),
        receipts: vec![receipt(n)],
    };
    let states = [
        Status::Empty,
        Status::Open,
        Status::Quiesced,
        Status::Sealed(report),
        Status::Clean,
    ];
    let epochs = (40..).zip(states);
    let state = State {
        boot: Some(boot(1)),
        left: [GenerationId([50; 16])].into(),
        clean: true,
        high: Slot(51),
        estimate: 52,
        epochs: epochs
            .map(|(n, status)| (key(n), saved(n, status)))
            .collect(),
        copies: copies().into_iter().collect(),
        confirmed: [(53, 54)].into(),
        floors,
        dropped: [55].into(),
        last: 56,
    };
    (state, entries)
}

/// If this fails, a store that is there would be read as something else: count
/// the number in `MAGIC` up, and only then put the new sums here. An entry of a
/// new kind only needs a sample and its sum.
#[test]
fn a_change_of_the_format_has_a_new_number() {
    let (state, entries) = samples();
    let expected = [
        0x0ed5_ab4b,
        0x6d13_7a2e,
        0x216a_5c88,
        0xf936_d857,
        0x2a9d_c3ef,
        0x8997_0222,
        0x4a23_8536,
        0xce46_9402,
        0x1668_85c3,
        0x0844_1a6f,
        0x5d62_3876,
        0x3c64_1d0f,
        0x8f24_2143,
    ];
    let sums: Vec<_> = entries.iter().map(|e| crc32c(&e.to_bytes())).collect();
    assert_eq!(MAGIC, *b"ABMETA03");
    assert_eq!(crc32c(&state.to_bytes()), 0x412e_4adf);
    assert_eq!(sums, expected);
    // One of each kind, in the order of their numbers.
    let numbers = entries.iter().map(|entry| entry.to_bytes()[0]);
    assert!(numbers.eq(0..entries.len() as u8));
    let next = Entry::from_slice(&[entries.len() as u8]);
    assert!(matches!(next, Err(DecodeError::InvalidTag { .. })));
}
