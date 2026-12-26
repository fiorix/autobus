use super::schedules::{SHARDS, record_of, small};
use super::*;
use crate::inspect::{Look, Repair};
use crate::io::{Device, Reads};
use crate::journal::Journal;
use crate::trace::{JournalKind, Operation, Trace};
use autobus_core::registry::Settings;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) fn parts(d: &Memory) -> Vec<u64> {
    d.partitions().unwrap()
}

// Three blocks with three records each: two in a file that is closed, and
// one in the file that is written to.
pub(super) fn two_files() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

pub(super) fn remove(s: &mut Store) {
    drive(s);
    while s.step(Worker::Remover) {
        drive(s);
    }
}

#[test]
fn the_journal_gives_a_file_up_before_it_goes() {
    let d = Memory::default();
    let trace = Trace::default();
    let mut s = d.open_traced(config(), &trace).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    trace.take();
    let pins = StoreOp::SetPins {
        applied: Slot(20),
        unresolved: vec![member().key],
        capped: vec![],
    };
    call(&mut s, pins).unwrap();
    raise(&mut s, 5);
    remove(&mut s);
    assert_eq!(trace.take(), []);
    let before = s.pin_usage();
    assert_eq!(before.pinned_partition_bytes, before.allocated_bytes);

    raise(&mut s, 6);
    drive(&mut s);
    // It takes up space until it is gone, and holds nothing that is needed.
    let between = s.pin_usage();
    assert_eq!(between.allocated_bytes, before.allocated_bytes);
    assert!(between.pinned_partition_bytes < before.pinned_partition_bytes);
    remove(&mut s);
    let after = s.pin_usage();
    assert_eq!(after.pinned_partition_bytes, after.allocated_bytes);
    assert_eq!(after.allocated_bytes, between.pinned_partition_bytes);
    let done: Vec<_> = trace.take().into_iter().map(|event| event.io).collect();
    let done: Vec<_> = done
        .iter()
        .filter(|io| !matches!(io.operation, Operation::Len | Operation::Allocated))
        .map(|io| (io.path.as_str(), io.operation.clone(), io.entries.clone()))
        .collect();
    let dropped = vec![JournalKind::Dropped];
    let expected = [
        ("meta.journal", Operation::WriteMeta, dropped.clone()),
        ("meta.journal", Operation::Sync, dropped),
        ("log/p-00000001.index", Operation::Remove, vec![]),
        ("log/p-00000001.data", Operation::Remove, vec![]),
        ("log", Operation::SyncDir, vec![]),
    ];
    assert_eq!(done, expected);
}

#[test]
fn a_file_that_cannot_be_removed_is_tried_again() {
    for fault in [Fault::Remove(0), Fault::Remove(1), Fault::DirectorySync] {
        let (d, mut s) = two_files();
        d.inject(fault);
        raise(&mut s, 6);
        remove(&mut s);
        let left = d.bytes(FILE).is_some();
        assert_eq!(left, fault != Fault::DirectorySync);
        let left = s.pin_usage().allocated_bytes;
        assert!(left > 0);
        // The next one is not held up by it, and it goes as well then.
        s.advance(MonoTime::from_millis(3_600_000), 0);
        raise(&mut s, 9);
        remove(&mut s);
        assert_eq!(parts(&d), []);
        assert_eq!(s.pin_usage(), PinUsage::default());
        let s = restart(s, &d);
        assert_eq!(parts(&d), []);
        assert_eq!(s.pin_usage(), PinUsage::default());
    }
}

// How long records are kept is not for a store to say. Its time is a guess
// for as long as it hears nothing, and can be far ahead of the registry's.
#[test]
fn no_file_goes_because_the_store_takes_it_for_old() {
    let (d, mut s) = two_files();
    let all = StoreOp::Read(ReadOp {
        deadline: MonoTime::from_millis(u64::MAX),
        ..read(9)
    });
    let kept = call(&mut s, all.clone());
    assert!(matches!(&kept, Ok(StoreReply::Page(page)) if page.scanned_through == off(9)));
    let retention_ms = Settings::default().retention_ms;
    let late = 2 * retention_ms;
    let look = |s: &mut Store, at, registry_ms| {
        s.advance(MonoTime::from_millis(at), registry_ms);
        remove(s);
        assert!(parts(&d).starts_with(&[1, 2]), "{:?}", parts(&d));
        assert_eq!(call(s, all.clone()), kept);
    };
    look(&mut s, late, 0);
    // The tick was on its way all the while.
    look(&mut s, late, 1_000);
    call(&mut s, append(10, 12)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(stamps(&d), [0, 0, 0, late]);
    assert_eq!(parts(&d), [1, 2, 3]);
    // The next one is ahead of what was guessed.
    look(&mut s, late, late + retention_ms);
    // The next process has the time from what is on the disk.
    let mut s = restart(s, &d);
    look(&mut s, 1_000, 2_000);
    // Only this takes them.
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(parts(&d), [3]);
}

// The store looks whether anything in the open file is needed, and goes on
// writing to it after that.
#[test]
fn a_full_store_looks_again_at_what_came_into_a_file_since() {
    let d = Memory::default();
    let mut s = d.open(small()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let of = |shard| Member {
        key: EpochKey {
            shard: ShardId(shard),
            ..member().key
        },
        ..member()
    };
    let mut seconds = 0;
    let mut wait = |s: &mut Store, full| {
        d.set_full(full);
        for _ in 0..3 {
            seconds += 1;
            s.advance(MonoTime::from_millis(seconds * 1_000), 0);
            remove(s);
        }
    };
    for shard in [1, 0] {
        wait(&mut s, false);
        let append = StoreOp::Append(append_to(of(shard), 1));
        call(&mut s, append).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        // It looks after the first one. The file closes with the second.
        wait(&mut s, shard == 1);
    }
    s.advance(MonoTime::from_millis(3_700_000), 0);
    remove(&mut s);
    for (shard, left) in [(1, vec![1]), (0, vec![])] {
        let floors = vec![Floor {
            key: of(shard).key,
            trimmed: Trimmed::Through(off(1)),
        }];
        let applied = Slot(10_000);
        call(&mut s, StoreOp::SetFloors { applied, floors }).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), left);
    }
}

// Nothing else is trimmed that could take it along.
#[test]
fn a_full_store_tries_again_what_would_not_go() {
    for full in [true, false] {
        let (d, mut s) = two_files();
        d.inject(Fault::Remove(0));
        raise(&mut s, 6);
        remove(&mut s);
        assert_eq!(parts(&d), [1, 2]);
        d.set_full(full);
        for seconds in 1..4 {
            s.advance(MonoTime::from_millis(seconds * 1_000), 0);
            remove(&mut s);
        }
        let left: &[u64] = if full { &[2] } else { &[1, 2] };
        assert_eq!(parts(&d), left);
    }
}

#[test]
fn a_start_reads_nothing_of_a_file_that_it_cannot_remove() {
    let steps = |removes| {
        let (d, mut s) = two_files();
        d.inject(Fault::Remove(0));
        raise(&mut s, 6);
        remove(&mut s);
        drop(s);
        // It could not even be read.
        d.corrupt(FILE, 0, 0x80).unwrap();
        d.inject(Fault::Remove(removes));
        let trace = Trace::default();
        let s = d.open_traced(config(), &trace).unwrap();
        assert!(d.bytes(FILE).is_some());
        let looked = trace.take().into_iter().map(|event| event.io);
        let looked: Vec<_> = looked
            .filter(|io| io.path.contains("p-00000001"))
            .map(|io| io.operation)
            .collect();
        let harmless = |of: &Operation| matches!(of, Operation::Remove | Operation::Allocated);
        assert!(looked.iter().all(harmless), "{looked:?}");
        assert_eq!(s.pin_usage().unreadable_bytes, 0);
        let found = s.startup().epochs[0].clone();
        assert_eq!((found.floor, found.durable), (off(6), off(9)));
        assert!(found.beyond.is_empty() && found.unavailable.is_empty());
        (d, s)
    };
    // The store that starts there does it, without waiting for a floor.
    for removes in [0, 1] {
        let (d, mut s) = steps(removes);
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
        assert_eq!(d.bytes(&crate::index::path(1)), None);
        let mut s = restart(s, &d);
        raise(&mut s, 6);
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
    }
}

#[test]
fn an_index_without_its_file_goes_as_well() {
    let (d, mut s) = two_files();
    raise(&mut s, 6);
    drive(&mut s);
    // The directory is not synced by then.
    while d.bytes(FILE).is_some() {
        assert!(s.step(Worker::Remover));
    }
    drop(s);
    d.settle_removals(|path| path.ends_with(".data"));
    d.crash();
    let index = crate::index::path(1);
    assert!(d.bytes(FILE).is_none() && d.bytes(&index).is_some());
    let look = || d.inspect(Look::Records).unwrap().checked.unwrap();
    let removes = Repair::RemoveFile { part: 1 };
    assert!(look().repairs.contains(&removes));
    d.inject(Fault::Remove(0));
    let mut s = d.open(config()).unwrap();
    assert!(d.bytes(&index).is_some());
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    remove(&mut s);
    assert!(d.bytes(&index).is_none());
    drop(s);
    assert!(!look().repairs.contains(&removes));
}

#[test]
fn a_panic_in_a_removal_stops_neither_the_store_nor_the_next_one() {
    let d = Memory::default();
    drop(d.open(config()).unwrap());
    let mut s = Store::open(Device(Arc::new(d.clone())), config(), None, |writer| {
        let waker = std::task::Waker::noop().clone();
        Ok(Box::new(crate::threaded::Threaded::new(writer, waker)?))
    })
    .unwrap();
    let run = |s: &mut Store, op| {
        let ticket = match s.submit(op, NOW).unwrap() {
            Started::Pending(ticket) => ticket,
            Started::Ready(_) => return,
        };
        let begun = std::time::Instant::now();
        loop {
            if let Some(StoreEvent::Complete { ticket: of, result }) = s.poll()
                && of == ticket
            {
                result.unwrap();
                return;
            }
            assert!(begun.elapsed() < Duration::from_secs(5), "it never came");
        }
    };
    run(&mut s, StoreOp::BeginBoot(boot(1)));
    for first in [1, 4, 7, 10, 13] {
        run(&mut s, append(first, first + 2));
        run(&mut s, StoreOp::Flush);
    }
    assert_eq!(parts(&d), [1, 2, 3]);
    d.inject(Fault::RemovePanic);
    // One file goes with each of them. The first is tried again with the last.
    for (through, last) in [(6, 3), (12, 3), (15, 0)] {
        run(&mut s, floor(Trimmed::Through(off(through))));
        if through == 15 {
            s.advance(MonoTime::from_millis(3_600_000), 0);
        }
        let begun = std::time::Instant::now();
        let is_left = |part| parts(&d).contains(&part);
        while through == 12 && is_left(2) || through == 15 && !parts(&d).is_empty() {
            assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", parts(&d));
            s.poll();
        }
        assert_eq!(is_left(3), last == 3);
    }
    assert!(!s.is_halted());
}

#[test]
fn the_file_that_is_written_to_goes_when_the_store_is_full() {
    let (d, mut s) = two_files();
    raise(&mut s, 8);
    remove(&mut s);
    d.set_full(true);
    let mut seconds = 0;
    let mut wait = |s: &mut Store| {
        for _ in 0..3 {
            seconds += 1;
            s.advance(MonoTime::from_millis(seconds * 1_000), 0);
            remove(s);
        }
    };
    wait(&mut s);
    assert_eq!(call(&mut s, append(10, 10)), Err(StoreError::Full));
    // A record in it is still needed, so more can come into it.
    d.set_full(false);
    wait(&mut s);
    call(&mut s, append(10, 10)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(parts(&d), [2]);
    d.set_full(true);
    wait(&mut s);
    raise(&mut s, 10);
    wait(&mut s);
    assert_eq!(parts(&d), []);
    d.set_full(false);
    wait(&mut s);
    call(&mut s, append(11, 12)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(parts(&d), [3]);
    // With room left there is no hurry.
    raise(&mut s, 12);
    wait(&mut s);
    assert_eq!(parts(&d), [3]);
}

// Not a byte is left on the disk, and a file is still on its way out.
#[test]
fn a_start_without_room_makes_some_of_what_is_given_up() {
    for safe in [true, false] {
        let (d, mut s) = two_files();
        raise(&mut s, 6);
        drive(&mut s);
        if safe {
            // The journal goes on, and so what it said before is on the disk.
            call(&mut s, append(10, 10)).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        assert_eq!(parts(&d), [1, 2]);
        drop(s);
        d.crash();
        d.fill();
        if !safe {
            // Nobody knows whether the last that it said would be there
            // after a power cut. The file is needed if not.
            let error = d.open(config()).err().unwrap();
            assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
            assert_eq!(parts(&d), [1, 2]);
            continue;
        }
        let mut s = d.open(config()).unwrap();
        assert_eq!(parts(&d), [2]);
        let found = &s.startup().epochs[0];
        assert_eq!((found.floor, found.durable), (off(6), off(10)));
        assert!(found.unavailable.is_empty());
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    }
}

// The first of the two that can go does not.
#[test]
fn a_start_without_room_goes_on_after_a_file_that_stays() {
    let d = Memory::default();
    let mut s = running(&d);
    for n in 1..=3 {
        call(&mut s, append(n, n)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        s.advance(MonoTime::from_millis(n * 3_600_000), 0);
        drive(&mut s);
    }
    raise(&mut s, 2);
    drive(&mut s);
    call(&mut s, append(4, 4)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(parts(&d), [1, 2, 3, 4]);
    drop(s);
    d.crash();
    let begun = ["meta.journal.tmp", "meta.checkpoint.tmp"];
    for path in begun {
        Device(Arc::new(d.clone()))
            .write_meta(path, b"half of it", false)
            .unwrap();
    }
    d.fill();
    // What was begun goes first.
    d.inject(Fault::Remove(2));
    let s = d.open(config()).unwrap();
    assert!(!d.is_armed());
    assert_eq!(begun.map(|path| d.bytes(path)), [None, None]);
    // With the room that the other one made, it was tried again.
    assert_eq!(parts(&d), [3, 4]);
    assert_eq!(s.startup().epochs[0].durable, off(4));
}

// The journal cannot say that a file goes, and so it stays.
#[test]
fn a_file_stays_if_there_is_no_room_to_give_it_up() {
    let (d, mut s) = two_files();
    d.fill();
    raise(&mut s, 6);
    remove(&mut s);
    assert!(s.is_halted());
    assert_eq!(parts(&d), [1, 2]);
    drop(s);
    let begun = "meta.checkpoint.tmp";
    Device(Arc::new(d.clone()))
        .write_meta(begun, b"", false)
        .unwrap();
    let error = d.open(config()).err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
    assert_eq!(d.bytes(begun), None);
    assert_eq!(parts(&d), [1, 2]);
    // Somebody makes room, and then that file is begun anew.
    d.make_room();
    let cfg = Config {
        checkpoint_bytes: 1,
        ..config()
    };
    let mut s = d.open(cfg).unwrap();
    assert_eq!(s.startup().epochs[0].durable, off(9));
    call(&mut s, StoreOp::BeginBoot(boot(20))).unwrap();
    assert!(d.bytes("meta.checkpoint").is_some());
}

// The journal goes before a copy, and here it always has something to write. The
// epoch is forgotten meanwhile, and that is no reason to take its member for a
// wrong one.
#[test]
fn an_epoch_stays_trimmed_while_a_copy_of_it_waits() {
    let (d, mut s) = two_files();
    call(&mut s, fence()).unwrap();
    let copy = StoreOp::Install(install::page(10, 12, Some(member())));
    for n in 2..6 {
        let mut other = second();
        other.key.epoch = Epoch::new(n).unwrap();
        let next = StoreOp::Fence {
            member: other,
            applied: Slot(30),
        };
        assert!(matches!(s.submit(next, NOW), Ok(Started::Pending(_))));
        if n == 2 {
            let waits = s.submit(copy.clone(), NOW);
            assert!(matches!(waits, Ok(Started::Pending(_))));
            s.submit(floor(Trimmed::Whole), NOW).unwrap();
        }
        // Until one of them is on record.
        while s.poll().is_none() {
            assert!(s.step(Worker::Flusher));
            let trimmed = Err(StoreError::Trimmed { floor: Offset::MAX });
            assert_eq!(s.submit(seal(), NOW), trimmed);
            assert_eq!(s.submit(fence(), NOW), trimmed);
        }
    }
    let on_record = unreadable::on_record(&d.after_process_loss());
    assert!(!on_record.epochs.contains_key(&member().key));
}

#[test]
fn a_copy_of_what_is_trimmed_meanwhile_is_not_written() {
    let (d, mut s) = two_files();
    // The journal is busy, and the copy waits for its turn.
    s.submit(fence(), NOW).unwrap();
    let key = second().key;
    let mut copy = install::page(1, 3, None);
    copy.key = key;
    copy.records = (1..=3).map(|n| record_of(key, n)).collect();
    let Ok(Started::Pending(ticket)) = s.submit(StoreOp::Install(copy), NOW) else {
        panic!()
    };
    let trimmed = StoreOp::SetFloors {
        applied: Slot(10_000),
        floors: vec![Floor {
            key,
            trimmed: Trimmed::Through(off(3)),
        }],
    };
    s.submit(trimmed, NOW).unwrap();
    let written = damage::written(&d).len();
    let events = drive(&mut s);
    let result = events.into_iter().find_map(|event| match event {
        StoreEvent::Complete { ticket: of, result } if of == ticket => Some(result),
        _ => None,
    });
    assert_eq!(result, Some(Err(StoreError::Trimmed { floor: off(3) })));
    let blocks = damage::written(&d);
    assert!(blocks.len() <= written, "{}", blocks.len());
}

#[test]
fn how_far_all_is_trimmed_is_on_record_as_the_holes_are() {
    let (d, s) = two_files();
    let blocks = damage::written(&d);
    for block in [&blocks[0], &blocks[2]] {
        d.corrupt(&block.path, block.chunks[0].0 + 6, 0x80).unwrap();
    }
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!(found.durable, off(0));
    assert!(!found.unavailable.is_empty());
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(parts(&d), []);
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!(
        (found.floor, found.durable, found.clean),
        (off(9), off(9), false)
    );
    assert!(found.unavailable.is_empty());
    let said = report(&mut s);
    assert_eq!(
        (said.tail, said.retained_bytes, said.clean),
        (off(9), 0, false)
    );
    assert_eq!(said.committed, off(9));
}

#[test]
fn a_file_stays_until_the_last_reader_is_through_with_it() {
    let check = StoreOp::Verify {
        key: member().key,
        decided_at: Slot(35),
        range: range(1, 6),
    };
    // What each of them says once the floor has passed it.
    let trimmed = Err(StoreError::Trimmed { floor: off(6) });
    let queue: Vec<_> = (1..=6)
        .filter(|n| record(*n).queue().as_str() == "a")
        .collect();
    let page = |of: Vec<u64>| {
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(of.into_iter().map(record).collect()),
            scanned_through: off(6),
        }))
    };
    let kinds = [
        (install::copy(1, 6), page((1..=6).collect())),
        (StoreOp::Read(read(6)), page(queue)),
        (check, trimmed),
        // They are here, and were compared.
        (append(4, 9), Ok(StoreReply::Stored { tail: off(9) })),
    ];
    for (op, expected) in &kinds {
        let ready = || {
            let (d, mut s) = two_files();
            if matches!(op, StoreOp::Verify { .. }) {
                call(&mut s, fence()).unwrap();
            }
            (d, s)
        };
        let (_, mut s) = ready();
        s.submit(op.clone(), NOW).unwrap();
        let all = std::iter::from_fn(|| s.step(Worker::Cold(0)).then_some(())).count();
        assert!(all > 1);
        // The first one can be anywhere in the file when the floor comes.
        for steps in 0..all {
            let (d, mut s) = ready();
            let mut left = BTreeMap::new();
            for _ in 0..2 {
                let Ok(Started::Pending(ticket)) = s.submit(op.clone(), NOW) else {
                    panic!("{op:?}")
                };
                left.insert(ticket, expected);
            }
            for _ in 0..steps {
                assert!(s.step(Worker::Cold(0)));
            }
            raise(&mut s, 6);
            for reader in [0, 1] {
                for _ in 0..20 {
                    s.step(Worker::Flusher);
                    s.step(Worker::Remover);
                    assert_eq!(s.poll(), None);
                }
                assert_eq!(parts(&d), [1, 2], "{op:?}");
                while s.step(Worker::Cold(reader)) {}
                let Some(StoreEvent::Complete { ticket, result }) = s.poll() else {
                    panic!("{op:?}")
                };
                assert_eq!(&result, left.remove(&ticket).unwrap(), "{op:?}");
            }
            remove(&mut s);
            assert_eq!(parts(&d), [2]);
        }
    }
}

#[test]
fn a_file_stays_until_an_install_has_compared_what_is_there() {
    let (d, mut s) = two_files();
    call(&mut s, fence()).unwrap();
    call(&mut s, seal()).unwrap();
    let install = StoreOp::Install(install::page(1, 6, Some(member())));
    let Ok(Started::Pending(ticket)) = s.submit(install, NOW) else {
        panic!()
    };
    assert!(s.step(Worker::Flusher));
    raise(&mut s, 6);
    let ended = drive(&mut s).into_iter().find_map(|event| match event {
        StoreEvent::Complete { ticket: of, result } if of == ticket => Some(result),
        _ => None,
    });
    assert_eq!(ended, Some(Err(StoreError::Trimmed { floor: off(6) })));
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
}

// The disk takes no file away, for as long as the test likes.
#[test]
fn a_removal_that_hangs_holds_up_nothing_else() {
    let (d, mut s) = two_files();
    let before = s.pin_usage();
    raise(&mut s, 6);
    drive(&mut s);
    for first in [10, 13, 16] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        let page = call(&mut s, install::copy(first, first + 2)).unwrap();
        assert!(matches!(page, StoreReply::Page(_)));
    }
    raise(&mut s, 12);
    drive(&mut s);
    assert_eq!(parts(&d), [1, 2, 3]);
    let gone = Err(StoreError::Trimmed { floor: off(12) });
    assert_eq!(call(&mut s, install::copy(1, 6)), gone);
    // They still take their space.
    assert!(s.pin_usage().allocated_bytes > before.allocated_bytes);
    let mut seen = vec![parts(&d)];
    while s.step(Worker::Remover) {
        drive(&mut s);
        seen.push(parts(&d));
    }
    seen.dedup();
    assert_eq!(seen, [vec![1, 2, 3], vec![2, 3], vec![3]]);
    let s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].durable, off(18));
}

// The process or the machine stops anywhere on the way of two files.
#[test]
fn a_stop_at_any_step_leaves_all_that_is_not_trimmed_on_record() {
    let (d, mut s) = two_files();
    let mut seen = BTreeSet::new();
    let mut look = |known: &mut u64| {
        let mut least = *known;
        // Which of the removals the disk has kept: none, one or the other
        // of the two names, or both.
        for kept in 0..5 {
            let image = d.after_process_loss();
            if kept < 4 {
                image.settle_removals(|path| kept >> u8::from(path.ends_with(".data")) & 1 == 1);
                image.crash();
            }
            let mut found = image.open(config()).unwrap();
            let epochs = &found.startup().epochs;
            let floor = epochs[0].floor.get();
            let left: &[u64] = match floor {
                0 => &[1, 2],
                6 => &[2],
                9 => &[],
                other => panic!("{other}"),
            };
            assert_eq!(parts(&image), left);
            for part in 1..=2 {
                let index = image.bytes(&crate::index::path(part));
                assert_eq!(index.is_some(), left.contains(&part));
            }
            // What is on record only ever grows.
            assert!(floor >= *known, "{floor} after {known}");
            least = if kept == 0 { floor } else { least.min(floor) };
            assert_eq!((epochs.len(), epochs[0].durable), (1, off(9)));
            assert!(epochs[0].beyond.is_empty() && epochs[0].unavailable.is_empty());
            assert_eq!(found.pin_usage().unreadable_bytes, 0);
            call(&mut found, StoreOp::BeginBoot(boot(21))).unwrap();
            if floor < 9 {
                let last = call(&mut found, install::copy(7, 9)).unwrap();
                assert!(matches!(last, StoreReply::Page(_)));
            }
            seen.insert((floor, parts(&d).len()));
        }
        *known = least;
    };
    let mut known = 0;
    for (through, ms) in [(6, 0), (9, 3_600_000)] {
        s.advance(MonoTime::from_millis(ms), 0);
        let told = s.submit(floor(Trimmed::Through(off(through))), NOW);
        assert_eq!(told, Ok(Started::Ready(StoreReply::Done)));
        look(&mut known);
        while s.step(Worker::Flusher) || s.step(Worker::Remover) {
            while s.poll().is_some() {}
            look(&mut known);
        }
        assert_eq!(known, through);
    }
    assert_eq!(parts(&d), []);
    // Each of the two was on record before its file went, and not with it.
    let expected = [(0, 2), (6, 2), (6, 1), (9, 1), (9, 0)];
    assert_eq!(seen, BTreeSet::from(expected));
}

// The shards that have something in a file are trimmed in any order.
#[test]
fn a_file_goes_with_the_last_shard_that_is_trimmed_in_it() {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let of = |shard| Member {
        key: EpochKey {
            shard: ShardId(shard),
            ..member().key
        },
        ..member()
    };
    for order in orders {
        let d = Memory::default();
        let mut s = d.open(small()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        for shard in 0..SHARDS {
            let append = StoreOp::Append(append_to(of(shard), 1));
            call(&mut s, append).unwrap();
        }
        call(&mut s, StoreOp::Flush).unwrap();
        s.advance(MonoTime::from_millis(3_600_000), 0);
        for shard in order {
            remove(&mut s);
            assert_eq!(parts(&d), [1], "{order:?}");
            let floors = vec![Floor {
                key: of(shard).key,
                trimmed: Trimmed::Through(off(1)),
            }];
            let applied = Slot(10_000);
            call(&mut s, StoreOp::SetFloors { applied, floors }).unwrap();
        }
        remove(&mut s);
        assert_eq!(parts(&d), [], "{order:?}");
        drop(s);
        d.crash();
        let s = d.open(small()).unwrap();
        let found = s.startup().epochs.iter();
        assert!(found.map(|found| found.floor).eq([off(1); 3]));
    }
}

// All that one can ask of an epoch, for records that a floor of 6 trims.
fn questions(of: Member) -> Vec<StoreOp> {
    let StoreOp::Append(mut append) = append(4, 6) else {
        unreachable!()
    };
    append.member = of;
    vec![
        install::copy(1, 6),
        StoreOp::Read(read(6)),
        StoreOp::Append(append),
        StoreOp::Verify {
            key: of.key,
            decided_at: Slot(35),
            range: range(1, 3),
        },
        StoreOp::Install(install::page(4, 6, None)),
    ]
}

// Two files have blocks of the epoch, and the second one stays.
#[test]
fn what_is_trimmed_is_refused_whoever_asks() {
    for (trimmed, floor_at) in [
        (Trimmed::Whole, Offset::MAX),
        (Trimmed::Through(off(6)), off(6)),
    ] {
        let (d, mut s) = two_files();
        call(&mut s, fence()).unwrap();
        let ask = |s: &mut Store, whole: bool| {
            let mut ops = questions(member());
            if whole {
                ops.extend([fence(), seal(), append(10, 10), install::copy(7, 9)]);
                let committed = off(9);
                let member = member();
                ops.push(StoreOp::Commit { member, committed });
            }
            for op in ops {
                let answer = call(s, op.clone());
                // An epoch that takes no more records says so.
                if !whole && matches!(op, StoreOp::Append(_)) {
                    assert!(matches!(answer, Err(StoreError::Fenced)), "{answer:?}");
                    continue;
                }
                let refused = Err(StoreError::Trimmed { floor: floor_at });
                assert_eq!(answer, refused, "{op:?}");
            }
        };
        let whole = trimmed == Trimmed::Whole;
        call(&mut s, floor(trimmed)).unwrap();
        ask(&mut s, whole);
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
        ask(&mut s, whole);
        // A start asks nobody how far it was, and believes nobody who
        // thinks it was less.
        let mut s = restart(s, &d);
        ask(&mut s, whole);
        raise(&mut s, 3);
        ask(&mut s, whole);
        if whole {
            continue;
        }
        let StoreReply::Sealed(said) = call(&mut s, seal()).unwrap() else {
            panic!()
        };
        assert_eq!((said.floor, said.tail), (off(6), off(9)));
    }
}

// Records from the first on.
pub(super) fn append_to(member: Member, last: u64) -> Append {
    Append {
        member,
        required_slot: Slot(12),
        committed: off(0),
        records: (1..=last).map(|n| record_of(member.key, n)).collect(),
    }
}

// The epoch after the first one.
pub(super) fn second() -> Member {
    let epoch = Epoch::new(2).unwrap();
    let key = EpochKey {
        epoch,
        ..member().key
    };
    Member { key, ..member() }
}

// A reader holds the first file until the epoch is trimmed whole.
fn held_up() -> (Memory, Store) {
    let (d, mut s) = two_files();
    let held = s.submit(install::copy(1, 6), NOW);
    assert!(matches!(held, Ok(Started::Pending(_))));
    (d, s)
}

#[test]
fn an_epoch_with_records_to_write_is_not_forgotten_before_they_are() {
    // They were committed or not, and the floor can be past them.
    for through in [0, 9, 10, 11] {
        for flushing in [false, true] {
            let (d, mut s) = held_up();
            s.submit(append(10, 11), NOW).unwrap();
            if flushing {
                s.submit(StoreOp::Flush, NOW).unwrap();
            }
            raise(&mut s, through);
            call(&mut s, floor(Trimmed::Whole)).unwrap();
            remove(&mut s);
            assert_eq!(parts(&d), [2], "{through} {flushing}");
            call(&mut s, StoreOp::Flush).unwrap();
            s.advance(MonoTime::from_millis(3_600_000), 0);
            remove(&mut s);
            assert_eq!(parts(&d), []);
            assert_eq!(call(&mut s, StoreOp::Shutdown), Ok(StoreReply::Done));
            let s = restart(s, &d);
            assert_eq!(s.startup().epochs, []);
        }
    }
}

#[test]
fn an_epoch_does_not_rest_while_records_are_on_their_way() {
    let (d, mut s) = held_up();
    s.submit(append(10, 11), NOW).unwrap();
    // The next epoch keeps the file that both are written to, so that the
    // floor stays off the record.
    s.submit(StoreOp::Append(append_to(second(), 1)), NOW)
        .unwrap();
    s.submit(StoreOp::Flush, NOW).unwrap();
    // No floor makes the records durable that were accepted.
    raise(&mut s, 11);
    s.advance(MonoTime::from_millis(60_000), 0);
    d.inject(Fault::Tear(0));
    while s.step(Worker::Flusher) {
        while s.poll().is_some() {}
    }
    let s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!((found.floor, found.durable), (off(0), off(9)));
    assert!(!found.clean, "{found:?}");
}

#[test]
fn an_epoch_does_not_rest_while_a_flush_is_under_way() {
    for fails in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 9)).unwrap();
        let other = StoreOp::Append(append_to(second(), 1));
        call(&mut s, other).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        // Nothing is in front of it.
        call(&mut s, append(10, 11)).unwrap();
        s.submit(StoreOp::Flush, NOW).unwrap();
        raise(&mut s, 11);
        s.advance(MonoTime::from_millis(60_000), 0);
        if fails {
            d.inject(Fault::Tear(0));
        }
        while s.step(Worker::Flusher) {
            while s.poll().is_some() {}
        }
        let s = restart(s, &d);
        let found = &s.startup().epochs[0];
        let durable = if fails { 9 } else { 11 };
        assert_eq!((found.floor, found.durable), (off(0), off(durable)));
        assert!(!found.clean, "{found:?}");
    }
}

// There would be a hole in front of them.
#[test]
fn what_follows_a_write_that_failed_is_not_written() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 9)).unwrap();
    call(&mut s, StoreOp::Append(append_to(second(), 1))).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(10, 11)).unwrap();
    d.inject(Fault::Tear(0));
    s.submit(StoreOp::Flush, NOW).unwrap();
    // These wait behind the write.
    s.submit(append(12, 13), NOW).unwrap();
    let mut other = append_to(second(), 3);
    other.records.remove(0);
    s.submit(StoreOp::Append(other), NOW).unwrap();
    drive(&mut s);
    assert_eq!(call(&mut s, append(14, 14)), Err(StoreError::Dirty));
    call(&mut s, StoreOp::Flush).unwrap();
    let s = restart(s, &d);
    let found = &s.startup().epochs;
    assert_eq!(found[0].durable, off(9));
    assert!(found[0].beyond.is_empty() && !found[0].clean);
    assert_eq!(found[1].durable, off(3));
}

// The floor is past them, and the journal fails before they are on record.
#[test]
fn a_halt_names_every_epoch_with_records_on_their_way() {
    for flushing in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 9)).unwrap();
        call(&mut s, StoreOp::Append(append_to(second(), 1))).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        call(&mut s, append(10, 11)).unwrap();
        if flushing {
            s.submit(StoreOp::Flush, NOW).unwrap();
        } else {
            let fence = StoreOp::Fence {
                member: second(),
                applied: Slot(100),
            };
            s.submit(fence, NOW).unwrap();
        }
        raise(&mut s, 11);
        d.inject(Fault::MetaSync);
        let events = drive(&mut s);
        assert!(s.is_halted());
        let faults = events.iter().filter_map(|event| match event {
            StoreEvent::Fault { key, .. } => Some(*key),
            _ => None,
        });
        assert_eq!(faults.collect::<Vec<_>>(), [member().key], "{flushing}");
        assert_eq!(events.last(), Some(&StoreEvent::Halted));
    }
}

#[test]
fn an_epoch_does_not_come_back_by_going_to_rest() {
    let (d, mut s) = two_files();
    // The journal is told that it goes, while it has been idle for long.
    s.submit(floor(Trimmed::Whole), NOW).unwrap();
    s.advance(MonoTime::from_millis(60_000), 0);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    drop(s);
    let journal = Journal::recover(&Device(Arc::new(d)), 1 << 20).unwrap();
    assert!(journal.state.epochs.is_empty());
}

// Two files have something of it, and only the first of them goes.
#[test]
fn an_epoch_can_be_forgotten_while_a_file_still_has_its_blocks() {
    for copied in [false, true] {
        let d = Memory::default();
        let trace = Trace::default();
        let mut s = d.open_traced(config(), &trace).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        for first in [1, 4, 7] {
            let copy = StoreOp::Install(install::page(first, first + 2, None));
            let op = if copied {
                copy
            } else {
                append(first, first + 2)
            };
            call(&mut s, op).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        let said = |trace: &Trace| {
            let events = trace.take().into_iter();
            let written = events.filter(|event| event.io.operation == Operation::WriteMeta);
            let kinds = written.flat_map(|event| event.io.entries);
            kinds.collect::<Vec<_>>()
        };
        said(&trace);
        call(&mut s, floor(Trimmed::Whole)).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
        assert_eq!(said(&trace), [JournalKind::Dropped]);
        let reopen = |s: Store| {
            drop(s);
            d.crash();
            let s = d.open_traced(config(), &trace).unwrap();
            assert_eq!(s.startup().epochs, []);
            assert_eq!(s.startup().copies, []);
            s
        };
        // Once a start has made sure that a file is gone, nobody looks for
        // it any more.
        let s = reopen(s);
        assert!(said(&trace).contains(&JournalKind::Removed));
        let mut s = reopen(s);
        let events = trace.take();
        assert!(
            events
                .iter()
                .all(|event| event.io.operation != Operation::Remove)
        );
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), []);
        said(&trace);

        // A store that goes on running says so with the next one.
        let next = Member {
            replica: boot(21),
            sequencer: boot(21),
            ..second()
        };
        let append = StoreOp::Append(append_to(next, 1));
        call(&mut s, append).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        s.advance(MonoTime::from_millis(3_600_000), 0);
        let floors = vec![Floor {
            key: next.key,
            trimmed: Trimmed::Through(off(1)),
        }];
        let applied = Slot(10_001);
        call(&mut s, StoreOp::SetFloors { applied, floors }).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), []);
        let last = said(&trace);
        assert_eq!(
            last[last.len() - 2..],
            [JournalKind::Removed, JournalKind::Dropped]
        );
        drop(s);
        let journal = Journal::recover(&Device(Arc::new(d)), 4_096).unwrap();
        assert!(journal.state.copies.is_empty());
    }
}

#[test]
fn a_hole_in_what_is_trimmed_whole_holds_no_file() {
    let (d, s) = two_files();
    d.corrupt(FILE, 0, 0x80).unwrap();
    let mut s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].unavailable, [range(1, 3)]);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
    // Nothing of the hole is left either.
    let s = restart(s, &d);
    assert_eq!(s.startup().epochs, []);
    assert_eq!(s.pin_usage(), PinUsage::default());
}

#[test]
fn the_last_file_goes_when_it_is_old_though_nobody_writes() {
    let (d, mut s) = two_files();
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    s.advance(MonoTime::from_millis(3_599_999), 0);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    // The writer looks once a second, whatever else there is to do.
    s.advance(MonoTime::from_millis(3_600_999), 0);
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

#[test]
fn no_file_goes_if_the_journal_cannot_say_so() {
    for fault in [Fault::MetaSync, Fault::MetaTear(5)] {
        let (d, mut s) = two_files();
        d.inject(fault);
        raise(&mut s, 6);
        remove(&mut s);
        assert!(s.is_halted());
        assert_eq!(parts(&d), [1, 2]);

        let mut s = restart(s, &d);
        let found = &s.startup().epochs[0];
        assert_eq!((found.floor, found.durable), (off(0), off(9)));
        assert!(found.unavailable.is_empty());
        raise(&mut s, 6);
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
    }
}
