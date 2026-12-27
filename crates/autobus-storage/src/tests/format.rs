//! What another build wrote about the store is refused, and never read as
//! something else.

use super::*;
use crate::inspect::Look;
use crate::io::Backend;
use crate::journal::{Entry, MAGIC, State, Status};
use crate::trace::{Operation, Trace};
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
            for name in [file, "ABMETA01", "ABMETA05"] {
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
        Entry::Boot(boot(1), 4_096),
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
            torn: vec![(9, vec![(10, 11)])],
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
        torn: [(57, vec![(58, 59)])].into(),
        floors,
        dropped: [55].into(),
        last: 56,
        steps: Some(60),
    };
    (state, entries)
}

/// If this fails, a store that is there would be read as something else: count
/// the number in `MAGIC` up, and only then put the new sums here. That goes for
/// an entry of a new kind as well, and it needs a sample. Until there was a
/// release, one number can take in several changes.
#[test]
fn a_change_of_the_format_has_a_new_number() {
    let (state, entries) = samples();
    let expected = [
        0x77d4_effb,
        0x6d13_7a2e,
        0x216a_5c88,
        0xf936_d857,
        0x2a9d_c3ef,
        0x8997_0222,
        0x4a23_8536,
        0xce46_9402,
        0x7ca2_a660,
        0x0844_1a6f,
        0x5d62_3876,
        0x3c64_1d0f,
        0x8f24_2143,
    ];
    let sums: Vec<_> = entries.iter().map(|e| crc32c(&e.to_bytes())).collect();
    assert_eq!(MAGIC, *b"ABMETA05");
    assert_eq!(crc32c(&state.to_bytes()), 0x0185_cc33);
    assert_eq!(sums, expected);
    // One of each kind, in the order of their numbers.
    let numbers = entries.iter().map(|entry| entry.to_bytes()[0]);
    assert!(numbers.eq(0..entries.len() as u8));
    let next = Entry::from_slice(&[entries.len() as u8]);
    assert!(matches!(next, Err(DecodeError::InvalidTag { .. })));
}

// For a disk that has them.
pub(super) fn large_steps() -> Config {
    Config {
        max_payload: 1 << 14,
        buffer_bytes: 1 << 16,
        segment_bytes: 1 << 16,
        partition_bytes: 1 << 17,
        index_bytes: 1 << 18,
        allocation_step: 1 << 16,
        ..config()
    }
}

// The files were copied to a disk that takes only larger steps. A store that
// called all of them damaged would have everything copied again.
#[test]
fn a_disk_with_larger_steps_than_the_blocks_is_refused_and_not_called_damage() {
    let (d, _) = stopped();
    let one = {
        let d = Memory::default();
        let mut s = running(&d);
        for n in [1, 2] {
            call(&mut s, append(n, n)).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        drop(s);
        d
    };
    // This one has a file that ends with a step, and blocks that do not.
    assert_eq!(one.bytes(FILE).unwrap().len(), 8_192);
    for (d, steps) in [(&d, 8_192), (&d, 65_536), (&one, 8_192), (&one, 16_384)] {
        d.set_steps(steps);
        let said = refused_with(d, large_steps());
        for part in [
            "not damaged",
            "steps of 4096",
            &format!("steps of {steps} bytes"),
        ] {
            assert!(said.contains(part), "{said}");
        }
        d.set_steps(4_096);
        let s = d.open(config()).unwrap();
        let epoch = &s.startup().epochs[0];
        assert!(epoch.unavailable.is_empty() && epoch.durable > off(1));
        drop(s);
    }
}

// Something is wrong with the store as well, so that a start does not come by
// each of the blocks. What such a disk cannot read must not count as damaged
// or as gone, whatever the start does come by.
#[test]
fn a_disk_with_larger_steps_is_refused_whatever_is_wrong_with_the_blocks() {
    for (pages, confirmed, broken) in [
        // Short ones that were never written to their end.
        (&[2, 1, 1, 2][..], 1, &[1, 2][..]),
        (&[2, 1, 1], 1, &[1]),
        // A search passes over a whole one, by one step for two blocks, and by
        // as many steps as there are blocks.
        (&[2, 1, 1, 2], 4, &[1]),
        (&[2, 3, 1, 2], 4, &[1]),
        // The last one is shorter than a step.
        (&[2, 1], 1, &[]),
    ] {
        let (d, blocks) = torn::blocks_of(pages, confirmed);
        for n in broken {
            d.corrupt(FILE, blocks[*n].at + 8, 0x80).unwrap();
        }
        let mut before = None;
        for _ in 0..2 {
            d.set_steps(8_192);
            let said = refused_with(&d, large_steps());
            assert!(said.contains("not damaged"), "{pages:?}: {said}");
            d.set_steps(4_096);
            let s = d.open(large_steps()).unwrap();
            let epochs = s.startup().epochs.clone();
            assert!(
                before
                    .replace(epochs.clone())
                    .is_none_or(|old| old == epochs)
            );
        }
    }
}

#[test]
fn a_disk_with_smaller_steps_than_the_blocks_reads_all_of_them() {
    let cfg = large_steps();
    let d = Memory::default();
    d.set_steps(16_384);
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for n in 1..=3 {
        call(&mut s, append(n, n)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    drop(s);
    assert_eq!(d.bytes(FILE).unwrap().len(), 3 * 16_384);
    d.set_steps(4_096);
    let mut s = d.open(cfg).unwrap();
    assert_eq!(s.startup().epochs[0].durable, off(3));
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    assert!(call(&mut s, StoreOp::Read(read(3))).is_ok());
    // From now on it can have smaller ones, and there is no way back.
    drop(s);
    d.set_steps(16_384);
    assert!(refused_with(&d, large_steps()).contains("steps of 4096"));
}

// The next block would begin where the disk cannot read.
#[test]
fn a_block_that_ends_between_two_steps_is_damaged_and_the_next_ones_are_there() {
    for more in [1, 8, 4_095] {
        let (d, blocks) = torn::blocks_of(&[2, 1, 1], 3);
        rewrite(&d, FILE, blocks[0].at, |head| {
            let len = &mut head[40..44];
            assert_eq!(len, 8_192_u32.to_le_bytes());
            len.copy_from_slice(&(8_192_u32 + more).to_le_bytes());
        });
        let s = d.open(large_steps()).unwrap();
        let epoch = &s.startup().epochs[0];
        assert_eq!(epoch.unavailable, [range(1, 1)]);
        assert_eq!(epoch.beyond, [range(2, 3)]);
    }
}

/// Changes a head, and makes it whole again. This knows only what the heads of
/// all versions have to have in common.
pub(super) fn reseal(store: [u8; 16], block: &mut [u8], change: impl FnOnce(&mut [u8])) {
    let len = u32::from_le_bytes(block[8..12].try_into().unwrap()) as usize;
    let head = &mut block[..16 + len];
    change(head);
    // The ID of the store is in front of it.
    let covered = [&store, &head[..12], &head[16..]].concat();
    head[12..16].copy_from_slice(&crc32c(&covered).to_le_bytes());
}

pub(super) fn rewrite(d: &Memory, path: &str, at: usize, change: impl FnOnce(&mut [u8])) {
    let before = d.bytes(path).unwrap();
    let mut after = before.clone();
    reseal([0; 16], &mut after[at..], change);
    for (at, (old, new)) in before.iter().zip(after).enumerate() {
        if *old != new {
            d.corrupt(path, at, old ^ new).unwrap();
        }
    }
}

fn set_format(d: &Memory, path: &str, at: usize, format: &[u8; 8]) {
    rewrite(d, path, at, |head| head[..8].copy_from_slice(format));
}

// Starts and looks, and holds that nothing changes. Returns what all of them
// say.
fn refused(d: &Memory) -> String {
    refused_with(d, config())
}

fn refused_with(d: &Memory, cfg: Config) -> String {
    let before = d.everything();
    let start = d.open(cfg).map(drop).unwrap_err();
    assert!(d.everything() == before, "{start}");
    assert_eq!(start.kind(), std::io::ErrorKind::InvalidData);
    let said = start.to_string();
    for look in [Look::Headers, Look::Records] {
        assert_eq!(d.inspect(look).unwrap_err().to_string(), said);
    }
    said
}

// Two blocks in the first file and one in the second, with three records each.
fn stopped() -> (Memory, Vec<damage::Written>) {
    let (d, mut s) = removal::two_files();
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    let blocks = damage::written(&d);
    let places: Vec<_> = blocks.iter().map(|of| (&of.path[..], of.at)).collect();
    let second = "log/p-00000002.data";
    assert_eq!(places, [(FILE, 0), (FILE, 4096), (second, 0)]);
    (d, blocks)
}

#[test]
fn a_block_of_another_version_is_refused_and_everything_stays_as_it_is() {
    for format in [b"ABDATA04", b"ABDATA01", b"ABCOPY05", b"ABNEXT01"] {
        for which in [&[0, 1, 2][..], &[0], &[1], &[2]] {
            let (d, blocks) = stopped();
            for n in which {
                set_format(&d, &blocks[*n].path, blocks[*n].at, format);
            }
            let said = refused(&d);
            let first = &blocks[which[0]];
            let place = format!("{}: ", first.path);
            assert!(said.starts_with(&place), "{said}");
            let at = format!(" at {} ", first.at);
            let format = std::str::from_utf8(format).unwrap();
            for part in [&at, format, "ABDATA03", "ABCOPY04"] {
                assert!(said.contains(part), "{said}");
            }
            // Nothing is lost for whoever can read it.
            for n in which {
                set_format(&d, &blocks[*n].path, blocks[*n].at, b"ABDATA03");
            }
            let s = d.open(config()).unwrap();
            let epoch = &s.startup().epochs[0];
            assert_eq!((epoch.durable, epoch.clean), (off(9), true));
        }
    }
}

// Here a start has much to put in order, and what it does not know is where
// it would cut a file off, or comes late.
#[test]
fn a_start_that_refuses_a_block_puts_nothing_else_in_order_either() {
    let (d, mut s) = removal::two_files();
    // The first file is given up, and still there.
    d.inject(Fault::Remove(0));
    raise(&mut s, 6);
    removal::remove(&mut s);
    assert_eq!(removal::parts(&d), [1, 2]);
    // Nobody was told of the last block. The one before it is damaged, so
    // that its end has to be looked for.
    call(&mut s, append(10, 12)).unwrap();
    d.inject(Fault::MetaTear(20));
    call(&mut s, StoreOp::Flush).unwrap_err();
    drop(s);
    let blocks = damage::written(&d);
    let [.., damaged, last] = &blocks[..] else {
        panic!()
    };
    assert_eq!((&damaged.path, damaged.at, last.at), (&last.path, 0, 4096));
    d.corrupt(&damaged.path, damaged.at + 20, 1).unwrap();
    let ours = d.copy();
    set_format(&d, &last.path, last.at, b"ABDATA04");
    let said = refused(&d);
    assert!(
        said.contains(" at 4096 ") && said.contains("ABDATA04"),
        "{said}"
    );

    // What it does if it knows the block.
    let before = ours.everything();
    let s = ours.open(config()).unwrap();
    assert_eq!(s.startup().epochs[0].unavailable, [range(7, 9)]);
    assert_eq!(s.startup().epochs[0].durable, off(6));
    assert!(ours.everything() != before);
    assert_eq!(removal::parts(&ours), [2]);
}

#[test]
fn a_copy_of_another_version_is_refused() {
    let d = Memory::default();
    let mut s = running(&d);
    let copy = StoreOp::Install(install::page(31, 33, None));
    call(&mut s, copy).unwrap();
    drop(s);
    assert_eq!(&d.bytes(FILE).unwrap()[..8], b"ABCOPY04");
    set_format(&d, FILE, 0, b"ABCOPY05");
    let said = refused(&d);
    assert!(said.contains("ABCOPY05"), "{said}");
}

// In a file that is given up nobody looks.
#[test]
fn a_file_that_goes_may_have_what_nobody_knows() {
    let (d, mut s) = removal::two_files();
    d.inject(Fault::Remove(0));
    raise(&mut s, 6);
    removal::remove(&mut s);
    drop(s);
    set_format(&d, FILE, 0, b"ABDATA04");
    d.inspect(Look::Records).unwrap();
    d.open(config()).unwrap();
    assert_eq!(removal::parts(&d), [2]);
}

#[test]
fn a_flipped_bit_in_front_of_a_head_costs_one_block_and_no_start() {
    for bit in 0..8 * 16 {
        let (d, blocks) = stopped();
        let block = &blocks[1];
        let (at, mask) = (block.at + bit / 8, 1 << (bit % 8));
        d.corrupt(&block.path, at, mask).unwrap();
        inspect::foretells(&d, config());
        let s = d.open(config()).unwrap();
        let epoch = &s.startup().epochs[0];
        assert_eq!(epoch.unavailable, [range(4, 6)], "bit {bit}");
        assert_eq!(numbers::damage(&s), [1.0, 1.0], "bit {bit}");
    }
}

// Whoever sends a record says what is in it, and that can be the head of a
// block.
#[test]
fn a_whole_head_that_belongs_elsewhere_is_no_other_version() {
    for (field, value) in [(16, 7), (32, 8192)] {
        let (d, blocks) = stopped();
        rewrite(&d, FILE, blocks[1].at, |head| {
            head[..8].copy_from_slice(b"ABDATA04");
            head[field..field + 8].copy_from_slice(&u64::to_le_bytes(value));
        });
        let s = d.open(config()).unwrap();
        assert_eq!(s.startup().epochs[0].unavailable, [range(4, 6)]);
    }
}

// The same was written to two stores, and then somebody copied a file from the
// one to the other.
#[test]
fn a_block_of_another_store_is_damage() {
    let write = |id| {
        let d = Memory::default();
        d.set_id(id);
        let mut s = running(&d);
        call(&mut s, append(1, 3)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        (d, s)
    };
    let (other, _) = write([1; 16]);
    for is_running in [true, false] {
        let (d, mut s) = write([2; 16]);
        let (from, to) = (other.bytes(FILE).unwrap(), d.bytes(FILE).unwrap());
        assert_eq!(from.len(), to.len());
        for (at, (from, to)) in from.iter().zip(&to).enumerate() {
            d.corrupt(FILE, at, from ^ to).unwrap();
        }
        let gone = [range(1, 3)];
        if is_running {
            let read = call(&mut s, StoreOp::Read(read(3)));
            assert_eq!(read, Err(StoreError::Corrupt(gone[0])));
        }
        drop(s);
        inspect::foretells(&d, config());
        let s = d.open(config()).unwrap();
        assert_eq!(s.startup().epochs[0].unavailable, gone);
        drop(s);
        // With the ID that belongs to it, it is what it was.
        d.set_id([1; 16]);
        let s = d.open(config()).unwrap();
        assert_eq!(s.startup().epochs[0].durable, off(3));
    }
}

// A client sends a payload that has a whole block in it, made for the very place
// where it will be. If the head of the real block is damaged, the search for the
// next one comes by there.
#[test]
fn a_payload_that_looks_like_a_block_is_none() {
    let cfg = Config {
        max_payload: 65_536,
        buffer_bytes: 1 << 20,
        segment_bytes: 1 << 18,
        partition_bytes: 1 << 20,
        index_bytes: 1 << 20,
        ..config()
    };
    let key = member().key;
    let record = |n, queue: &str, payload| {
        Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
            queue: QueueName::new(queue).unwrap(),
            timestamp_ms: 0,
            headers: Bytes::new(),
            payload: Bytes::from(payload),
            msg_id: None,
        })
    };
    let write = |payload| {
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let append = Append {
            member: member(),
            required_slot: Slot(12),
            committed: off(0),
            records: vec![record(1, "theirs", payload)],
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        d
    };
    let plain = vec![9; 20_000];
    let bytes = write(plain.clone()).bytes(FILE).unwrap();
    let start = bytes.windows(8).position(|bytes| bytes == [9; 8]).unwrap();
    let at = start.next_multiple_of(4_096);
    // Only who knows the ID could do it.
    for (id, passes) in [([1; 16], false), ([0; 16], true)] {
        let address = block::Address {
            part: 1,
            seq: 1,
            offset: at as u64,
            len: 0,
        };
        let forged = [(key, record(2, "others", vec![8; 10]))];
        let commits = [(key, off(0))].into();
        let block = block::encode(
            block::Home::of(id),
            address,
            0,
            &forged,
            &commits,
            None,
            4_096,
        );
        let mut payload = plain.clone();
        payload[at - start..][..block.bytes.len()].copy_from_slice(&block.bytes);
        let d = write(payload);
        assert_eq!(
            d.bytes(FILE).unwrap()[at..][..block.bytes.len()],
            block.bytes
        );
        d.corrupt(FILE, 20, 1).unwrap();
        let s = d.open(cfg.clone()).unwrap();
        let epoch = &s.startup().epochs[0];
        assert_eq!(epoch.unavailable, [range(1, 1)]);
        assert_eq!(epoch.beyond.is_empty(), !passes);
    }
}

// A payload can have the begin of a head in each page, with the right place and
// a length as large as any. A search that comes by reads each of them once, and
// no further than a head can be long. Where the place is wrong it reads on
// nowhere.
#[test]
fn what_looks_like_a_head_costs_a_search_little() {
    const PAGES: usize = 40;
    let cfg = Config {
        max_payload: 1 << 20,
        buffer_bytes: 4 << 20,
        segment_bytes: 4 << 20,
        partition_bytes: 16 << 20,
        index_bytes: 16 << 20,
        ..config()
    };
    let write = |payload: &[u8]| {
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let old = record(1);
        let large = Record::new(RecordFields {
            position: old.position(),
            queue: old.queue().clone(),
            timestamp_ms: 0,
            headers: Bytes::new(),
            payload: Bytes::copy_from_slice(payload),
            msg_id: None,
        });
        let append = Append {
            member: member(),
            required_slot: Slot(12),
            committed: off(0),
            records: vec![large],
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        d
    };
    let mut payload = vec![9; (PAGES + 1) * 4_096];
    let bytes = write(&payload).bytes(FILE).unwrap();
    let start = bytes.windows(8).position(|bytes| bytes == [9; 8]).unwrap();
    // What a start reads of the file, with so long a head in each page.
    let mut read = |len: u32, part: u64| {
        for page in 1..PAGES {
            let at = page * 4_096;
            let head = &mut payload[at - start..][..40];
            head[..8].copy_from_slice(b"ABDATA03");
            head[8..12].copy_from_slice(&len.to_le_bytes());
            head[16..24].copy_from_slice(&part.to_le_bytes());
            head[32..40].copy_from_slice(&(at as u64).to_le_bytes());
        }
        let d = write(&payload);
        d.corrupt(FILE, 20, 1).unwrap();
        let trace = Trace::default();
        let s = d.open_traced(cfg.clone(), &trace).unwrap();
        assert_eq!(s.startup().epochs[0].unavailable, [range(1, 1)]);
        let events = trace.take().into_iter();
        let events = events.filter(|event| event.io.path == FILE);
        let reads = events.filter(|event| matches!(event.io.operation, Operation::Read(_)));
        reads
            .map(|event| event.result.unwrap() / 4_096)
            .sum::<usize>()
    };
    let all = bytes.len() / 4_096;
    let none = read(0, 2);
    assert!(none <= all + 2, "{none}");
    // Of another file.
    assert_eq!(read(100_000, 2), none);
    // Those of 25 pages that end before the file does, once each.
    let some = read(100_000, 1);
    assert!(some > none + 14 * 25 && some <= none + 18 * 25, "{some}");
    // Longer than any.
    assert_eq!(read(u32::MAX, 1), none);
}

// Whoever looks for a record in a file from outside finds it by this.
#[test]
fn the_crc_of_a_record_is_right_behind_its_payload() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let bytes = d.bytes(FILE).unwrap();
    for record in (1..=3).map(record) {
        let wanted = [record.payload(), &record.crc().to_le_bytes()[..]].concat();
        let found = bytes.windows(wanted.len()).filter(|bytes| *bytes == wanted);
        assert_eq!(found.count(), 1);
    }
}

#[test]
fn a_store_that_runs_takes_a_block_of_another_version_for_no_damage() {
    let (d, mut s) = removal::two_files();
    call(&mut s, fence()).unwrap();
    let verify = |first, last| StoreOp::Verify {
        key: member().key,
        decided_at: Slot(35),
        range: range(first, last),
    };
    let copy = StoreOp::Install(install::page(4, 6, Some(member())));
    // Whoever finds a chunk by the index looks at the head if that is not what
    // it should be.
    let block = &damage::written(&d)[1];
    let ours = d.bytes(FILE).unwrap();
    damage::spoil(&d, block, |_| true);
    set_format(&d, FILE, 4096, b"ABDATA04");
    let failed = Err(StoreError::Io);
    for op in [install::copy(4, 6), verify(1, 9), copy] {
        assert_eq!(call(&mut s, op), failed);
        assert_eq!(numbers::damage(&s), [0.0, 0.0]);
    }
    // Nor does the one that looks for damage take it for any.
    let mut now = NOW;
    let mut looks = 0;
    while looks < 20 {
        now = MonoTime::from_millis(now.as_millis() + 60_000);
        s.advance(now, 0);
        while s.step(Worker::Checker) {
            looks += 1;
            drive(&mut s);
        }
    }
    assert_eq!(numbers::damage(&s), [0.0, 0.0]);
    assert_eq!(removal::parts(&d), [1, 2]);
    assert_eq!(d.bytes(FILE).unwrap().len(), ours.len());
    // What does not need it goes on.
    call(&mut s, verify(1, 3)).unwrap();
    call(&mut s, append(1, 1)).unwrap_err();
    set_format(&d, FILE, 4096, b"ABDATA03");
    damage::spoil(&d, block, |_| true);
    assert_eq!(d.bytes(FILE).unwrap(), ours);
    call(&mut s, verify(1, 9)).unwrap();
    assert!(report(&mut s).clean);
}

#[test]
fn an_index_of_another_version_is_made_again() {
    let (d, _) = stopped();
    let index = index::path(1);
    let ours = d.bytes(&index).unwrap();
    d.corrupt(&index, 7, b'3' ^ b'4').unwrap();
    assert_eq!(&d.bytes(&index).unwrap()[..8], b"ABIDX004");
    let s = d.open(config()).unwrap();
    let epoch = &s.startup().epochs[0];
    assert_eq!((epoch.durable, epoch.clean), (off(9), true));
    assert_eq!(d.bytes(&index).unwrap()[..8], ours[..8]);
}

#[test]
fn an_entry_that_is_not_known_is_from_a_newer_version() {
    let (d, _) = stopped();
    let log = d.bytes("meta.journal").unwrap();
    // Behind the last frame, one with a single entry of a kind that there is
    // none of yet.
    let (_, entries) = samples();
    let mut seq = 0;
    let mut rest = &log[..];
    while !rest.is_empty() {
        seq = u64::from_le_bytes(rest[8..16].try_into().unwrap());
        let len = u64::from_le_bytes(rest[16..24].try_into().unwrap());
        rest = &rest[28 + len as usize + 4..];
    }
    let mut body = 1_u32.to_bytes();
    body.push(entries.len() as u8);
    let mut frame = MAGIC.to_vec();
    frame.extend((seq + 1).to_bytes());
    frame.extend((body.len() as u64).to_bytes());
    frame.extend(crc32c(&frame).to_bytes());
    frame.extend(body);
    frame.extend(crc32c(&frame).to_bytes());
    d.write_meta("meta.journal", &frame, true).unwrap();
    d.sync_data("meta.journal").unwrap();
    let said = refused(&d);
    for part in ["meta.journal", "a newer version wrote this", "13"] {
        assert!(said.contains(part), "{said}");
    }
}

/// If this fails, what is on a disk would be taken for damaged: count the
/// number in both of the journal and of the block up, and only then put the
/// new sums here.
#[test]
fn a_change_of_a_block_has_a_new_number() {
    let key = |n: u8| EpochKey {
        generation: GenerationId([n; 16]),
        shard: ShardId(n.into()),
        epoch: Epoch::new(u32::from(n) + 1).unwrap(),
    };
    let record = |n: u8, offset, queue, id: Option<&'static str>, ms, len| {
        let key = key(n);
        let fields = RecordFields {
            position: Position::new(key.generation, key.epoch, off(offset)).unwrap(),
            queue: QueueName::new(queue).unwrap(),
            timestamp_ms: ms,
            headers: Bytes::from_static(id.map_or(b"", |_| b"Name: value\r\n")),
            payload: Bytes::from(vec![n; len]),
            msg_id: id.map(Bytes::from),
        };
        (key, Record::new(fields))
    };
    let records = [
        record(1, 5, "a", Some("first"), 1_005, 20),
        record(1, 6, "b", None, 1_006, 20),
        // With a hole before it, earlier than the last one, and empty.
        record(1, 7, "a", None, 900, 0),
        // Another run has more of the same queue.
        record(1, 8, "a", None, 1_008, 700),
        record(2, 9, "c", Some("second"), 1_009, 20),
    ];
    let commits = [(key(1), off(3)), (key(2), off(4))].into();
    let address = block::Address {
        part: 11,
        seq: 12,
        offset: 4096 * 13,
        len: 0,
    };
    let stamp = block::Stamp {
        decided_at: Slot(14),
        required_slot: Slot(15),
    };
    // Each byte of the ID counts.
    let home = block::Home::of(std::array::from_fn(|n| n as u8 + 17));
    let original = block::encode(home, address, 16, &records, &commits, None, 4096);
    let copy = block::encode(
        home,
        address,
        16,
        &records[..4],
        &commits,
        Some(stamp),
        4096,
    );
    let sums = |block: &block::Encoded| {
        let bytes = &block.bytes;
        let head = block::header_len(bytes).unwrap();
        let chunks = damage::chunks_in(home, bytes);
        let [(_, chunk, of), .., (_, last, end)] = &chunks[..] else {
            unreachable!()
        };
        let summary = last + end.len as usize;
        let end = summary + block.header.summary_len as usize;
        [
            &bytes[..head],
            &bytes[head..chunk + of.len as usize],
            &bytes[summary..end],
            bytes,
        ]
        .map(crc32c)
    };
    // The first epoch has two runs, and in the first of them two queues.
    assert_eq!(damage::chunks_in(home, &original.bytes).len(), 4);
    assert_eq!(&original.bytes[..8], b"ABDATA03");
    let expected = [0x53f5_c9fc, 0x4234_bd5d, 0x3967_35db, 0x4aeb_269e];
    assert_eq!(sums(&original), expected);
    assert_eq!(&copy.bytes[..8], b"ABCOPY04");
    let expected = [0xee2c_cad6, 0xb3a6_d0af, 0xf3a3_6cd1, 0x7340_cac3];
    assert_eq!(sums(&copy), expected);
}
