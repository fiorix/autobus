//! Files of which a start cannot make out all blocks.

use super::removal::{append_to, parts, remove, second, two_files};
use super::schedules::{record_of, small};
use super::*;
use crate::io::Device;
use crate::journal::{Journal, State};
use autobus_core::hash::shard_of;
use std::sync::Arc;

#[test]
fn a_file_with_a_header_that_does_not_read_stays_while_anything_is_missing() {
    let (d, mut s) = two_files();
    call(&mut s, fence()).unwrap();
    // A later file of the member has a hole, and the first one a block that
    // could be anything.
    let blocks = damage::written(&d);
    for block in [&blocks[0], &blocks[2]] {
        d.corrupt(&block.path, block.at, 0x80).unwrap();
    }
    let mut s = restart(s, &d);
    assert_eq!(
        s.startup().epochs[0].unavailable,
        [range(1, 3), range(7, 9)]
    );
    // The epoch is not clean, so nobody knows how far it went here.
    for through in [3, 6, 8, 9] {
        raise(&mut s, through);
        remove(&mut s);
        assert_eq!(parts(&d), [1, 2]);
    }
    let usage = s.pin_usage();
    assert_eq!(usage.unreadable_bytes, usage.allocated_bytes);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
    assert_eq!(s.pin_usage().unreadable_bytes, 0);
}

// The second file has two copies, made when the originals failed to read once.
// Those are good again when the store starts, and the header of the first copy
// does not read.
fn unreadable_copy() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, StoreOp::Shutdown).unwrap();
    let mut s = restart(s, &d);
    call(&mut s, fence()).unwrap();
    for (at, first) in [(4096, 4), (0, 1)] {
        d.inject(Fault::ReadError(at));
        let copy = install::page(first, first + 2, Some(member()));
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    d.corrupt(&partition::data_path(2), 0, 0x80).unwrap();
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!((found.durable, found.clean), (off(6), true));
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

#[test]
fn a_file_that_nobody_can_make_out_stays_once_its_records_can_be_the_last() {
    let (d, mut s) = unreadable_copy();
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1]);

    let (d, mut s) = unreadable_copy();
    let original = &damage::written(&d)[1];
    let at = original.chunks[0].0 + 6;
    d.corrupt(&original.path, at, 1).unwrap();
    assert!(call(&mut s, verify(4, 6)).is_err());
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

// A file with two copies of what others wrote, and one after it. Only the
// first copy is trimmed, and a start cannot make out the second.
fn misread_copy() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        let copy = install::page(first, first + 2, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    assert_eq!(parts(&d), [1, 2]);
    misread(&d);
    let mut s = restart(s, &d);
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

// The header of the second block of the first file, or as it was again.
fn misread(d: &Memory) {
    d.corrupt(FILE, 4096, 0x80).unwrap();
}

#[test]
fn a_copy_that_one_start_cannot_make_out_is_there_for_the_next() {
    let (d, s) = misread_copy();
    let there = |s: &Store| {
        s.startup()
            .copies
            .iter()
            .map(|c| c.range)
            .collect::<Vec<_>>()
    };
    assert_eq!(there(&s), [range(1, 3), range(7, 9)]);
    let usage = s.pin_usage();
    assert!(0 < usage.unreadable_bytes && usage.unreadable_bytes < usage.allocated_bytes);
    misread(&d);
    let mut s = restart(s, &d);
    assert_eq!(there(&s), [range(1, 9)]);
    assert_eq!(s.pin_usage().unreadable_bytes, 0);
    assert!(call(&mut s, verify(4, 9)).is_ok());

    // It is on record also if the journal was replaced since.
    misread(&d);
    drop(s);
    d.crash();
    let small = Config {
        checkpoint_bytes: 1,
        ..config()
    };
    let mut s = d.open(small).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(100))).unwrap();
    let mut s = restart(s, &d);
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    // Trimmed, it is not missing.
    raise(&mut s, 6);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
}

#[test]
fn a_file_that_nobody_can_make_out_goes_once_its_copy_was_made_again() {
    let (d, mut s) = misread_copy();
    for (first, last, left) in [(4, 5, vec![1, 2, 3]), (6, 6, vec![2, 3])] {
        let copy = install::page(first, last, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), left);
    }
}

// The last write was cut off within a page, and the header of an earlier block
// claims to go on until there.
#[test]
fn a_header_that_reaches_into_a_torn_end_does_not_hide_what_follows() {
    let cfg = Config {
        partition_bytes: 1 << 14,
        ..config()
    };
    let d = Memory::default();
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for first in [1, 4, 7] {
        let copy = install::page(first, first + 2, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    d.inject(Fault::Tear(2048));
    let copy = StoreOp::Install(install::page(10, 12, None));
    assert!(call(&mut s, copy).is_err());
    drop(s);
    d.crash();
    let len = d.bytes(FILE).unwrap().len();
    assert_eq!((parts(&d), len), (vec![1], 3 * 4096 + 2048));
    // Two pages more than it has.
    d.corrupt(FILE, 4096 + 9, 0x20).unwrap();

    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    assert_eq!(left_above(&d, &mut s, 3), [1]);
    assert!(s.pin_usage().unreadable_bytes > 0);
    let there: Vec<_> = s.startup().copies.iter().map(|c| c.range).collect();
    assert_eq!(there, [range(1, 3), range(7, 9)]);
    assert_eq!(left_above(&d, &mut s, 9), []);
}

// The second copy was made twice, the first time in the file that nobody can
// make out now. Returns where the good one is.
fn copied_twice() -> (Memory, Store, damage::Written) {
    let d = Memory::default();
    let mut s = running(&d);
    let mut copy = |first, last| {
        let copy = install::page(first, last, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
    };
    copy(1, 3);
    copy(4, 6);
    d.inject(Fault::ReadError(4096));
    copy(4, 6);
    let new = damage::written(&d).pop().unwrap();
    assert_eq!(new.path, partition::data_path(2));
    misread(&d);
    let s = restart(s, &d);
    (d, s, new)
}

fn left_above(d: &Memory, s: &mut Store, floor: u64) -> Vec<u64> {
    raise(s, floor);
    remove(s);
    parts(d)
}

#[test]
fn a_copy_that_goes_bad_can_have_its_like_in_a_file_that_nobody_can_make_out() {
    let (d, mut s, _) = copied_twice();
    assert_eq!(left_above(&d, &mut s, 3), [2]);

    let (d, mut s, new) = copied_twice();
    d.corrupt(&new.path, new.chunks[0].0 + 6, 1).unwrap();
    assert!(call(&mut s, verify(4, 6)).is_err());
    assert_eq!(left_above(&d, &mut s, 3), [1, 2]);

    // An error that passes, as the next check finds.
    let (d, mut s, _) = copied_twice();
    d.inject(Fault::ReadError(0));
    assert!(call(&mut s, verify(4, 6)).is_err());
    assert_eq!(left_above(&d, &mut s, 3), [1, 2]);
    call(&mut s, verify(4, 6)).unwrap();
    assert_eq!(left_above(&d, &mut s, 3), [2]);
}

// The first file has something of the second shard, which a start cannot make
// out, and of the third, which is trimmed. The next file has something of the
// first shard, and that goes bad after the store has looked.
#[test]
fn what_goes_missing_later_can_be_of_any_epoch() {
    for copied in [true, false] {
        goes_missing_later(copied);
    }
}

fn goes_missing_later(copied: bool) {
    let member_of = |shard| Member {
        key: EpochKey {
            shard: ShardId(shard),
            ..member().key
        },
        ..member()
    };
    let write = |s: &mut Store, shard| {
        let append = append_to(member_of(shard), 3);
        let op = if copied {
            StoreOp::Install(Install {
                key: member_of(shard).key,
                records: append.records,
                ..install::page(1, 3, None)
            })
        } else {
            StoreOp::Append(append)
        };
        call(s, op).unwrap();
        call(s, StoreOp::Flush).unwrap();
    };
    let trim = |s: &mut Store, shard| {
        let floors = vec![Floor {
            key: member_of(shard).key,
            // More of an epoch that is not clean could be in there.
            trimmed: match copied {
                true => Trimmed::Through(off(3)),
                false => Trimmed::Whole,
            },
        }];
        let applied = Slot(10_000);
        call(s, StoreOp::SetFloors { applied, floors }).unwrap();
        remove(s);
    };
    let d = Memory::default();
    let mut s = d.open(small()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for shard in [1, 2, 0] {
        write(&mut s, shard);
    }
    assert_eq!(parts(&d), [1, 2]);
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    d.crash();
    d.corrupt(FILE, 0, 0x80).unwrap();
    let mut s = d.open(small()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    trim(&mut s, 2);
    assert_eq!(parts(&d), [1, 2]);

    let last = damage::written(&d).pop().unwrap();
    d.corrupt(&last.path, last.chunks[0].0 + 6, 0x80).unwrap();
    let page = StoreOp::Read(ReadOp {
        key: member_of(0).key,
        select: Select::Copy,
        ..read(3)
    });
    assert!(call(&mut s, page).is_err());
    trim(&mut s, 1);
    assert_eq!(parts(&d), [1, 2]);
    trim(&mut s, 0);
    assert_eq!(parts(&d), []);
}

#[test]
fn an_install_that_relies_on_what_goes_bad_finds_nothing_again() {
    let mut relied = 0;
    for steps in 0..12 {
        let (d, mut s, new) = copied_twice();
        let copy = StoreOp::Install(install::page(4, 7, None));
        let Ok(Started::Pending(copy)) = s.submit(copy, NOW) else {
            panic!()
        };
        for _ in 0..steps {
            s.step(Worker::Flusher);
        }
        d.corrupt(&new.path, 0, 0x80).unwrap();
        assert!(matches!(
            s.submit(verify(4, 6), NOW),
            Ok(Started::Pending(_))
        ));
        while s.step(Worker::Cold(0)) {}
        let copied = drive(&mut s).into_iter().find_map(|event| match event {
            StoreEvent::Complete { ticket, result } if ticket == copy => Some(result),
            _ => None,
        });
        let fails = copied.unwrap().is_err();
        relied += u32::from(fails);
        let left = left_above(&d, &mut s, 3);
        assert_eq!(left.contains(&1), fails, "{left:?}");
    }
    assert!(relied > 5);
}

// The records are on the disk, and the journal could not say so any more.
#[test]
fn what_no_journal_tells_of_can_be_in_a_file_that_nobody_can_make_out() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(4, 6)).unwrap();
    d.inject(Fault::MetaSync);
    assert!(call(&mut s, StoreOp::Flush).is_err());
    drop(s);
    d.crash();
    d.inject(Fault::ReadError(4096));
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    let found = &s.startup().epochs[0];
    assert_eq!((found.durable, found.unavailable.len()), (off(3), 0));
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1]);
    let s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].durable, off(6));
}

// What the journal says once nobody writes to it.
pub(super) fn on_record(d: &Memory) -> State {
    let journal = Journal::recover(&Device(Arc::new(d.clone())), 1 << 20);
    journal.unwrap().state
}

// One file goes at a time when something is missing that can be in the other.
// Before the journal has written that, the other one can go as well.
#[test]
fn a_floor_that_comes_while_a_file_is_given_up_is_written_with_the_next() {
    let cfg = Config {
        shards: small().shards,
        ..config()
    };
    let d = Memory::default();
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for first in [1, 4] {
        let mut copy = install::page(first, first + 2, None);
        let records = first..=first + 2;
        copy.records = records.map(|n| record_of(copy.key, n)).collect();
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    let mut own = member();
    own.key.shard = ShardId(1);
    for last in [3, 6, 9] {
        let mut op = append_to(own, last);
        op.records.drain(..last as usize - 3);
        call(&mut s, StoreOp::Append(op)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    assert_eq!(parts(&d), [1, 2, 3]);
    for at in [0, 4096] {
        d.corrupt(FILE, at, 0x80).unwrap();
    }

    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(20))).unwrap();
    let tell = |s: &mut Store, key, trimmed| {
        let floors = vec![Floor { key, trimmed }];
        let applied = Slot(50);
        let told = s.submit(StoreOp::SetFloors { applied, floors }, NOW);
        assert_eq!(told, Ok(Started::Ready(StoreReply::Done)));
    };
    tell(&mut s, own.key, Trimmed::Through(off(6)));
    assert!(s.step(Worker::Flusher));
    tell(&mut s, member().key, Trimmed::Whole);
    remove(&mut s);
    assert_eq!(parts(&d), [3]);
    let floors = on_record(&d.after_process_loss()).floors;
    assert_eq!(floors.of(own.key), off(6));
    assert!(floors.whole(member().key));
}

// The header says what the block has, also where the disk does not give the
// records back.
#[test]
fn a_file_goes_with_the_records_that_did_not_read() {
    let cfg = Config {
        max_payload: 8192,
        buffer_bytes: 1 << 16,
        segment_bytes: 1 << 15,
        partition_bytes: 1 << 15,
        index_bytes: 1 << 17,
        ..config()
    };
    let d = Memory::default();
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let StoreOp::Append(mut op) = append(1, 1) else {
        unreachable!()
    };
    op.records = vec![Record::new(RecordFields {
        position: record(1).position(),
        queue: record(1).queue().clone(),
        timestamp_ms: 10,
        headers: Bytes::new(),
        payload: vec![1; 8000].into(),
        msg_id: None,
    })];
    call(&mut s, StoreOp::Append(op)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    drop(s);
    d.inject(Fault::ReadError(8000));
    let mut s = d.open(cfg).unwrap();
    assert_eq!(s.startup().epochs[0].unavailable, [range(1, 1)]);
    assert_eq!(s.pin_usage().unreadable_bytes, 0);
    call(&mut s, StoreOp::BeginBoot(boot(20))).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), [1]);
    raise(&mut s, 1);
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

// Nothing else is in the file, and nobody tells of any floor.
#[test]
fn a_file_of_which_nothing_reads_does_not_go_with_the_boot() {
    for copied in [true, false] {
        let d = Memory::default();
        let mut s = running(&d);
        if copied {
            let copy = install::page(1, 3, None);
            call(&mut s, StoreOp::Install(copy)).unwrap();
        } else {
            call(&mut s, append(1, 3)).unwrap();
            // The records are there, and the journal does not know it.
            d.inject(Fault::MetaSync);
            assert!(call(&mut s, StoreOp::Flush).is_err());
        }
        drop(s);
        d.crash();
        d.inject(Fault::ReadError(0));
        let mut s = d.open(config()).unwrap();
        assert!(s.startup().copies.is_empty());
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), [1]);
        let s = restart(s, &d);
        let found = s.startup();
        if copied {
            assert_eq!(found.copies[0].range, range(1, 3));
        } else {
            assert_eq!(found.epochs[0].durable, off(3));
        }
    }
}

// The first file has the first block of an epoch and nothing else.
#[test]
fn what_was_trimmed_in_a_file_of_which_nothing_reads_is_not_lost_later() {
    for copied in [true, false] {
        let d = Memory::default();
        let mut s = running(&d);
        for (first, hours) in [(1, 0), (4, 1)] {
            s.advance(MonoTime::from_millis(hours * 3_600_000), 0);
            drive(&mut s);
            let copy = StoreOp::Install(install::page(first, first + 2, None));
            let op = if copied {
                copy
            } else {
                append(first, first + 2)
            };
            call(&mut s, op).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        assert_eq!(parts(&d), [1, 2]);
        d.corrupt(FILE, 0, 0x80).unwrap();
        let mut s = restart(s, &d);
        assert!(s.pin_usage().unreadable_bytes > 0);
        raise(&mut s, 3);
        remove(&mut s);
        if !copied {
            // More of the epoch could be in there.
            assert_eq!(parts(&d), [1, 2]);
            call(&mut s, floor(Trimmed::Whole)).unwrap();
            remove(&mut s);
            assert_eq!(parts(&d), []);
            let s = restart(s, &d);
            assert_eq!(s.startup().epochs, []);
            continue;
        }
        assert_eq!(parts(&d), [2]);
        drop(s);
        d.crash();
        let state = on_record(&d);
        assert_eq!(state.floors.of(member().key), off(3));
        assert_eq!(state.copies[&member().key], [range(4, 6)]);
    }
}

// A block of the epoch that is needed, a copy of one that is trimmed whole,
// and a write that the power cut.
#[test]
fn a_block_that_is_trimmed_can_be_made_out() {
    let d = Memory::default();
    let mut s = running(&d);
    let copy = |s: &mut Store, first| {
        let copy = install::page(first, first + 2, None);
        call(s, StoreOp::Install(copy)).unwrap();
    };
    copy(&mut s, 1);
    copy(&mut s, 4);
    let op = append_to(second(), 1);
    call(&mut s, StoreOp::Append(op)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    copy(&mut s, 7);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    let path = partition::data_path(2);
    let len = d.bytes(&path).unwrap().len();
    drop(s);
    d.crash();
    let disk = Device(Arc::new(d.clone()));
    disk.write(&path, len as u64, &[0xa5; 4096]).unwrap();
    disk.sync_data(&path).unwrap();
    let s = d.open(config()).unwrap();
    assert_eq!(s.pin_usage().unreadable_bytes, 0);
    assert_eq!(d.bytes(&path).unwrap().len(), len);
}

// An install writes its records, and the store stops before the journal
// says so. The next one finds all of them, and has nothing to write.
#[test]
fn a_copy_that_was_here_already_is_on_record_as_well() {
    let d = Memory::default();
    let mut s = running(&d);
    let install = || StoreOp::Install(install::page(1, 3, None));
    call(&mut s, StoreOp::Install(install::page(5, 6, None))).unwrap();
    s.submit(install(), NOW).unwrap();
    while damage::written(&d).len() < 2 {
        assert!(s.step(Worker::Flusher));
    }
    drop(s);
    let d = d.after_process_loss();
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    let receipt = call(&mut s, install()).unwrap();
    assert!(matches!(receipt, StoreReply::Verified(_)));
    assert_eq!(damage::written(&d).len(), 2);
    drop(s);
    d.crash();
    let known = &on_record(&d).copies[&member().key];
    assert_eq!(known, &[range(1, 3), range(5, 6)]);

    // Another one that finds all of it has nothing new to say.
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(41))).unwrap();
    let before = d.bytes("meta.journal").unwrap();
    call(&mut s, install()).unwrap();
    assert_eq!(d.bytes("meta.journal").unwrap(), before);
}

// The next start finds the copy and names it, and the one after that cannot
// read the file.
#[test]
fn a_copy_that_a_start_names_is_on_record() {
    let d = Memory::default();
    let mut s = running(&d);
    s.submit(StoreOp::Install(install::page(1, 3, None)), NOW)
        .unwrap();
    while damage::written(&d).is_empty() {
        assert!(s.step(Worker::Flusher));
    }
    drop(s);
    let d = d.after_process_loss();
    assert!(on_record(&d).copies.is_empty());
    let s = d.open(config()).unwrap();
    assert_eq!(s.startup().copies.len(), 1);
    drop(s);
    d.crash();
    assert_eq!(on_record(&d).copies[&member().key], [range(1, 3)]);

    // Once is enough.
    let before = d.bytes("meta.journal").unwrap();
    drop(d.open(config()).unwrap());
    assert_eq!(d.bytes("meta.journal").unwrap(), before);

    d.corrupt(FILE, 0, 0x80).unwrap();
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), [1]);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

// A node with an open epoch of its own for each of very many shards, copies
// of an earlier one for every fourth, and one block that nobody can make out.
// Neither a start nor a floor goes through all of them for each of them.
#[test]
#[ignore = "takes some minutes, and says how long a start takes on a large node"]
fn a_start_and_a_floor_are_quick_with_very_many_epochs() {
    const MANY: u32 = 65_536;
    const COPIED: usize = 4;
    let config = Config {
        shards: MANY,
        buffer_bytes: 1 << 17,
        segment_bytes: 1 << 17,
        partition_bytes: 1 << 19,
        index_bytes: 1 << 19,
        checkpoint_bytes: 1 << 20,
        ..config()
    };
    let mut queues = vec![None; MANY as usize];
    let mut left = MANY;
    for n in 0.. {
        let name = QueueName::new(&format!("q{n}")).unwrap();
        let queue = &mut queues[shard_of(&name, MANY).0 as usize];
        if queue.is_none() {
            *queue = Some(name);
            left -= 1;
        }
        if left == 0 {
            break;
        }
    }
    let of = |shard: u32, epoch| {
        let key = EpochKey {
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).unwrap(),
            ..member().key
        };
        let record = Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, off(1)).unwrap(),
            queue: queues[shard as usize].clone().unwrap(),
            timestamp_ms: 1,
            headers: Bytes::new(),
            payload: Bytes::from_static(b"one"),
            msg_id: None,
        });
        (key, vec![record])
    };
    let d = Memory::default();
    let mut s = d.open(config.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for shard in (0..MANY).step_by(COPIED) {
        let (key, records) = of(shard, 1);
        let copy = Install {
            key,
            range: range(1, 1),
            records,
            ..install::page(1, 1, None)
        };
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    for shard in 0..MANY {
        let (key, records) = of(shard, 2);
        let append = Append {
            member: Member { key, ..member() },
            required_slot: Slot(12),
            committed: off(0),
            records,
        };
        while let Err(error) = s.submit(StoreOp::Append(append.clone()), NOW) {
            assert_eq!(error, StoreError::Busy);
            call(&mut s, StoreOp::Flush).unwrap();
        }
    }
    call(&mut s, StoreOp::Flush).unwrap();
    drop(s);
    d.crash();
    d.corrupt(FILE, 0, 0x80).unwrap();

    let begun = std::time::Instant::now();
    let mut s = d.open(config).unwrap();
    let start = begun.elapsed();
    let found = s.startup();
    assert_eq!(found.epochs.len(), MANY as usize);
    assert_eq!(found.copies.len(), MANY as usize / COPIED - 1);
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    let files = parts(&d).len();
    let begun = std::time::Instant::now();
    for shard in 0..MANY {
        let floors = vec![Floor {
            key: of(shard, 2).0,
            trimmed: Trimmed::Whole,
        }];
        let applied = Slot(10_000);
        call(&mut s, StoreOp::SetFloors { applied, floors }).unwrap();
        remove(&mut s);
    }
    let rise = begun.elapsed() / MANY;
    println!("a start takes {start:?}, a floor {rise:?}, with {files} files");
    assert_eq!(parts(&d), []);
    assert!(start < Duration::from_secs(20), "{start:?}");
    assert!(rise < Duration::from_millis(5), "{rise:?}");
}
