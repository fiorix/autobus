//! What the page of a store shows, and what moves it.

use super::removal::{remove, two_files};
use super::*;
use autobus_core::metrics::Page;

/// All that is on the page, by name and label. Debug builds panic if a name
/// is not a valid one, or is there twice.
pub(super) fn page(s: &Store) -> BTreeMap<String, f64> {
    let mut page = Page::default();
    s.metrics(&mut page);
    let text = page.into_text();
    let lines = text.lines().filter(|line| !line.starts_with('#'));
    let numbers = lines.map(|line| {
        let (name, value) = line.rsplit_once(' ').unwrap();
        (name.to_owned(), value.parse().unwrap())
    });
    numbers.collect()
}

pub(super) fn shown(s: &Store, name: &str) -> f64 {
    let name = format!("autobus_store_{name}");
    *page(s).get(&name).unwrap_or_else(|| panic!("no {name}"))
}

// Those with the same name, by their label, without the ones that are zero.
fn labelled(s: &Store, name: &str) -> Vec<(String, f64)> {
    let begin = format!("autobus_store_{name}{{");
    let page = page(s);
    let of = page.iter().filter(|(_, value)| **value != 0.0);
    of.filter_map(|(name, value)| {
        let label = name.strip_prefix(&begin)?.split('"').nth(1)?;
        Some((label.to_owned(), *value))
    })
    .collect()
}

fn only(label: &str, value: f64) -> Vec<(String, f64)> {
    vec![(label.to_owned(), value)]
}

fn ms(n: u64) -> MonoTime {
    MonoTime::from_millis(n)
}

fn size(first: u64, last: u64) -> f64 {
    let sizes = (first..=last).map(|n| record(n).encoded_len() as u64);
    sizes.sum::<u64>() as f64
}

// What a buffer is charged for these.
fn charge(first: u64, last: u64) -> f64 {
    let charges = (first..=last).map(|n| crate::block::charge(&record(n)));
    charges.sum::<usize>() as f64
}

fn pending(s: &mut Store, op: StoreOp, now: MonoTime) {
    let started = s.submit(op, now);
    assert!(matches!(started, Ok(Started::Pending(_))), "{started:?}");
}

#[test]
fn a_fresh_store_and_the_next_process_show_the_same_names() {
    let d = Memory::default();
    let s = d.open(config()).unwrap();
    let fresh = page(&s);
    assert!(fresh.keys().all(|name| name.starts_with("autobus_store_")));
    let set: Vec<_> = fresh.iter().filter(|(_, value)| **value != 0.0).collect();
    let set: Vec<_> = set.into_iter().map(|(name, _)| name.as_str()).collect();
    // Only what there is room for.
    let expected = [
        "autobus_store_free_bytes",
        "autobus_store_memory_limit_bytes{pool=\"append\"}",
        "autobus_store_memory_limit_bytes{pool=\"read\"}",
    ];
    assert_eq!(set, expected);
    drop(s);
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, StoreOp::Read(read(3))).unwrap();
    let used = page(&s);
    let s = restart(s, &d);
    let next = page(&s);
    for of in [&used, &next] {
        assert!(of.keys().eq(fresh.keys()));
    }
    // What is there still is. What was counted begins anew.
    let held = s.pin_usage().allocated_bytes;
    assert!(held > 0);
    assert_eq!(shown(&s, "held_bytes"), held as f64);
    assert_eq!(shown(&s, "appended_records_total"), 0.0);
}

#[test]
fn an_append_counts_what_is_new_and_why_it_was_refused() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, append(2, 3)).unwrap();
    call(&mut s, append(1, 3)).unwrap();
    assert_eq!(shown(&s, "appended_records_total"), 3.0);
    assert_eq!(shown(&s, "appended_bytes_total"), size(1, 3));
    assert_eq!(shown(&s, "append_seconds_count"), 3.0);
    assert_eq!(labelled(&s, "refused_appends_total"), []);

    // One buffer is on its way, and the other one gets full.
    pending(&mut s, StoreOp::Flush, NOW);
    let mut next = 4;
    while charge(4, next) <= config().buffer_bytes as f64 {
        s.submit(append(next, next), NOW).unwrap();
        next += 1;
    }
    let refusal = s.submit(append(next, next), NOW);
    assert_eq!(refusal, Err(StoreError::Busy));
    drive(&mut s);

    let mut counts = BTreeMap::from([("busy".to_owned(), 1.0)]);
    let mut refused = |s: &mut Store, first, error, reason: &str| {
        assert_eq!(call(s, append(first, first)), Err(error));
        *counts.entry(reason.to_owned()).or_insert(0.0) += 1.0;
        let expected: Vec<_> = counts.clone().into_iter().collect();
        assert_eq!(labelled(s, "refused_appends_total"), expected);
    };
    let hole = StoreError::Hole {
        expected: off(next),
    };
    refused(&mut s, next + 1, hole, "other");
    let key = member().key;
    s.set_pins(Slot(13), vec![], vec![key]).unwrap();
    refused(
        &mut s,
        next,
        StoreError::RecoveryStalled,
        "recovery_stalled",
    );
    s.set_pins(Slot(14), vec![], vec![]).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    d.set_full(true);
    s.advance(ms(1_000), 0);
    drive(&mut s);
    refused(&mut s, next, StoreError::Full, "full");
    d.set_full(false);
    s.advance(ms(2_000), 0);
    drive(&mut s);
    d.inject(Fault::DataSync);
    call(&mut s, append(next, next)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap_err();
    refused(&mut s, next + 1, StoreError::Dirty, "dirty");
    call(&mut s, fence()).unwrap();
    refused(&mut s, next + 1, StoreError::Fenced, "fenced");
    assert_eq!(shown(&s, "appended_records_total"), next as f64);
}

// Also one that is refused only after it waited.
#[test]
fn an_append_that_waits_is_counted_once_it_is_answered() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(shown(&s, "append_seconds_count"), 1.0);
    // It has to be compared with what is on the disk.
    pending(&mut s, append(1, 3), NOW);
    pending(&mut s, fence(), NOW);
    drive(&mut s);
    s.advance(NOW, 0);
    assert_eq!(shown(&s, "append_seconds_count"), 1.0);
    assert_eq!(labelled(&s, "refused_appends_total"), only("fenced", 1.0));
    assert_eq!(shown(&s, "appended_records_total"), 2.0);
}

#[test]
fn a_record_ages_until_it_is_on_the_disk() {
    let d = Memory::default();
    let mut s = running(&d);
    let pool = |s: &Store| labelled(s, "memory_bytes");
    assert_eq!(pool(&s), []);
    // The first one waits for the journal.
    pending(&mut s, append(1, 1), ms(100));
    drive(&mut s);
    s.advance(ms(350), 0);
    assert_eq!(shown(&s, "append_seconds_count"), 1.0);
    assert_eq!(shown(&s, "append_seconds_sum"), 0.25);
    assert_eq!(shown(&s, "unsynced_seconds"), 0.25);
    s.submit(append(2, 2), ms(600)).unwrap();
    assert_eq!(shown(&s, "append_seconds_count"), 2.0);
    assert_eq!(shown(&s, "append_seconds_sum"), 0.25);
    assert_eq!(shown(&s, "unsynced_seconds"), 0.5);
    assert_eq!(pool(&s), only("append", charge(1, 2)));

    // These two are on their way when the third one comes.
    s.advance(ms(1_200), 0);
    s.submit(append(3, 3), ms(1_300)).unwrap();
    assert_eq!(shown(&s, "unsynced_seconds"), 1.2);
    assert_eq!(pool(&s), only("append", charge(1, 3)));
    assert_eq!(shown(&s, "flush_seconds_count"), 0.0);
    drive(&mut s);
    assert_eq!(shown(&s, "unsynced_seconds"), 0.0);
    s.advance(ms(1_700), 0);
    assert_eq!(shown(&s, "unsynced_seconds"), 0.4);
    assert_eq!(pool(&s), only("append", charge(3, 3)));
    assert_eq!(shown(&s, "flush_seconds_count"), 1.0);
    assert_eq!(shown(&s, "flush_seconds_sum"), 0.5);
    call(&mut s, StoreOp::Flush).unwrap();
    s.advance(ms(9_000), 0);
    assert_eq!(shown(&s, "unsynced_seconds"), 0.0);
    assert_eq!(pool(&s), []);
    assert_eq!(labelled(&s, "failed_writes_total"), []);
}

#[test]
fn a_write_that_fails_is_counted_by_what_it_had() {
    let flush = |fault| {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 1)).unwrap();
        d.inject(fault);
        call(&mut s, StoreOp::Flush).unwrap_err();
        s
    };
    // The store goes on after the first one only.
    for (fault, halts) in [(Fault::DataSync, false), (Fault::MetaSync, true)] {
        let mut s = flush(fault);
        assert_eq!(s.is_halted(), halts);
        assert_eq!(labelled(&s, "failed_writes_total"), only("records", 1.0));
        s.advance(ms(1), 0);
        assert_eq!(shown(&s, "flush_seconds_count"), 0.0);
    }
    for (fault, halts) in [(Fault::DataSync, false), (Fault::MetaSync, true)] {
        let d = Memory::default();
        let mut s = running(&d);
        d.inject(fault);
        let copy = StoreOp::Install(install::page(31, 31, None));
        call(&mut s, copy).unwrap_err();
        assert_eq!(s.is_halted(), halts);
        assert_eq!(labelled(&s, "failed_writes_total"), only("copies", 1.0));
    }
    let d = Memory::default();
    let mut s = running(&d);
    d.inject(Fault::MetaSync);
    call(&mut s, append(1, 1)).unwrap_err();
    assert!(s.is_halted());
    assert_eq!(labelled(&s, "failed_writes_total"), only("journal", 1.0));
    // Its records were taken, so it was not refused.
    s.advance(ms(1), 0);
    assert_eq!(shown(&s, "appended_records_total"), 1.0);
    assert_eq!(labelled(&s, "refused_appends_total"), []);
    assert_eq!(shown(&s, "append_seconds_count"), 0.0);
}

// Nobody asks for most flushes, and a disk that is slow shows by them.
#[test]
fn a_buffer_waits_for_the_disk_without_anybody_who_asks_for_it() {
    let mut s = running(&Memory::default());
    let waiting = |s: &Store| labelled(s, "waiting_operations");
    call(&mut s, append(1, 1)).unwrap();
    s.advance(ms(999), 0);
    assert_eq!(waiting(&s), []);
    s.advance(ms(1_000), 0);
    assert_eq!(waiting(&s), only("flush", 1.0));
    // The other buffer fills up behind it. It is due once nothing fits.
    let mut next = 2;
    loop {
        match s.submit(append(next, next), ms(1_000)) {
            Ok(_) => assert_eq!(waiting(&s), only("flush", 1.0)),
            Err(error) => break assert_eq!(error, StoreError::Busy),
        }
        next += 1;
    }
    assert!(next > 3);
    assert_eq!(waiting(&s), only("flush", 2.0));
    drive(&mut s);
    assert_eq!(waiting(&s), []);
    s.advance(ms(1_000), 0);
    assert_eq!(shown(&s, "flush_seconds_count"), 2.0);
}

#[test]
fn what_waits_for_a_disk_is_shown_by_its_kind() {
    let d = Memory::default();
    let mut s = running(&d);
    let waiting = |s: &Store| labelled(s, "waiting_operations");
    assert_eq!(waiting(&s), []);
    pending(&mut s, append(1, 2), NOW);
    assert_eq!(waiting(&s), only("journal", 1.0));
    pending(&mut s, fence(), NOW);
    assert_eq!(waiting(&s), only("journal", 2.0));
    drive(&mut s);
    assert_eq!(waiting(&s), []);
    // The buffer counts, and each that waits for it.
    for n in [2.0, 3.0] {
        pending(&mut s, StoreOp::Flush, NOW);
        assert_eq!(waiting(&s), only("flush", n));
    }
    drive(&mut s);
    pending(&mut s, StoreOp::Read(read(2)), NOW);
    assert_eq!(waiting(&s), only("read", 1.0));
    pending(&mut s, StoreOp::Count(count(ms(60_000))), NOW);
    let both = [only("count", 1.0), only("read", 1.0)].concat();
    assert_eq!(waiting(&s), both);
    drive(&mut s);
    assert_eq!(waiting(&s), []);

    // Copies are made one after the other.
    let mut s = running(&Memory::default());
    for n in [31, 32] {
        let copy = StoreOp::Install(install::page(n, n, None));
        let started = s.submit(copy, NOW);
        assert_eq!(started.is_ok(), n == 31, "{started:?}");
        assert_eq!(waiting(&s), only("copy", 1.0));
    }
    drive(&mut s);
    assert_eq!(waiting(&s), []);
}

fn count(deadline: MonoTime) -> CountOp {
    CountOp {
        key: member().key,
        after: off(0),
        through: off(2),
        of: counts::all(),
        deadline,
    }
}

#[test]
fn a_read_is_counted_by_where_it_looked_and_why_it_was_turned_away() {
    let d = Memory::default();
    let mut s = running(&d);
    let look = |deadline| {
        StoreOp::Read(ReadOp {
            deadline: ms(deadline),
            ..read(2)
        })
    };
    let from = |s: &Store| labelled(s, "reads_total");
    let shed = |s: &Store| labelled(s, "shed_reads_total");
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, look(60_000)).unwrap();
    assert_eq!(from(&s), only("memory", 1.0));
    assert_eq!(shown(&s, "disk_read_seconds_count"), 0.0);
    call(&mut s, StoreOp::Flush).unwrap();

    pending(&mut s, look(60_000), ms(10));
    pending(&mut s, look(60_000), ms(20));
    assert_eq!(from(&s), [only("disk", 2.0), only("memory", 1.0)].concat());
    assert_eq!(shed(&s), []);
    let busy = Err(StoreError::Busy);
    assert_eq!(s.submit(look(60_000), ms(30)), busy);
    assert_eq!(shed(&s), only("room", 1.0));
    let looks = StoreOp::Count(count(ms(60_000)));
    assert_eq!(s.submit(looks, ms(30)), busy);
    assert_eq!(shed(&s), only("room", 2.0));
    drive(&mut s);
    s.advance(ms(40), 0);
    assert_eq!(shown(&s, "disk_read_seconds_count"), 2.0);
    assert_eq!(shown(&s, "disk_read_seconds_sum"), 0.05);

    // One comes too late, and one is still at it when its time is up.
    assert_eq!(s.submit(look(30), ms(40)), busy);
    assert_eq!(shed(&s), [only("late", 1.0), only("room", 2.0)].concat());
    pending(&mut s, look(45), ms(40));
    s.advance(ms(50), 0);
    drive(&mut s);
    assert_eq!(shed(&s), [only("late", 2.0), only("room", 2.0)].concat());
    for late in [StoreOp::Count(count(ms(30))), StoreOp::Count(count(ms(50)))] {
        if let Ok(started) = s.submit(late, ms(50)) {
            assert!(matches!(started, Started::Pending(_)));
        }
    }
    s.advance(ms(60), 0);
    drive(&mut s);
    assert_eq!(shed(&s), [only("late", 4.0), only("room", 2.0)].concat());
    // Those that got no records say nothing of how long it takes.
    s.advance(ms(70), 0);
    assert_eq!(shown(&s, "disk_read_seconds_count"), 2.0);
    d.inject(Fault::ReadRefused(0));
    assert_eq!(call(&mut s, look(60_000)), Err(StoreError::Io));
    s.advance(ms(80), 0);
    assert_eq!(shown(&s, "disk_read_seconds_count"), 2.0);
    // A slot keeps what it read into.
    assert_eq!(labelled(&s, "memory_bytes").len(), 1);
    assert!(shown(&s, "memory_bytes{pool=\"read\"}") >= 4096.0);
    // One that comes too late is turned away although it needs no disk.
    call(&mut s, append(3, 3)).unwrap();
    let hot = ReadOp {
        after: off(2),
        deadline: ms(60),
        ..read(3)
    };
    assert_eq!(s.submit(StoreOp::Read(hot), ms(80)), busy);
    assert_eq!(shed(&s), [only("late", 5.0), only("room", 2.0)].concat());
}

// One large record was read once, or counted.
#[test]
fn a_slot_does_not_keep_what_only_a_large_record_needed() {
    let cfg = Config {
        max_payload: 65_536,
        buffer_bytes: 1 << 20,
        segment_bytes: 1 << 18,
        partition_bytes: 1 << 20,
        index_bytes: 1 << 20,
        tail_bytes: 0,
        ..config()
    };
    let old = record(1);
    let large = Record::new(RecordFields {
        position: old.position(),
        queue: old.queue().clone(),
        timestamp_ms: old.timestamp_ms(),
        headers: Bytes::new(),
        payload: Bytes::from(vec![7; 40_000]),
        msg_id: None,
    });
    let look = StoreOp::Read(ReadOp {
        max_bytes: 1 << 20,
        ..read(1)
    });
    let count = StoreOp::Count(CountOp {
        key: member().key,
        after: off(0),
        through: off(1),
        of: counts::all(),
        deadline: ms(60_000),
    });
    // The head has to tell, so a count reads the record as well.
    for op in [look, count] {
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let append = Append {
            member: member(),
            required_slot: Slot(12),
            committed: off(0),
            records: vec![large.clone()],
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        call(&mut s, op).unwrap();
        let kept = shown(&s, "memory_bytes{pool=\"read\"}");
        assert!(kept <= 2.0 * 4_096.0 + 4_095.0, "{kept}");
    }
}

#[test]
fn the_records_that_are_kept_are_shown_with_their_limit() {
    let d = Memory::default();
    let cfg = Config {
        tail_bytes: 1 << 20,
        check_pct: 0,
        ..config()
    };
    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let recent = "memory_bytes{pool=\"recent\"}";
    call(&mut s, append(1, 3)).unwrap();
    assert_eq!(shown(&s, recent), 0.0);
    call(&mut s, StoreOp::Flush).unwrap();
    assert!(shown(&s, recent) >= size(1, 3));
    let slot = f64::from((64 << 20) + 4_095);
    let limits = [
        ("append", 16_384.0),
        ("read", 2.0 * slot),
        ("recent", 1_048_576.0),
    ];
    let limits = limits.map(|(pool, limit)| (pool.to_owned(), limit));
    assert_eq!(labelled(&s, "memory_limit_bytes"), limits);
    // Whoever looks for damage has a piece of its own.
    let cfg = Config {
        check_pct: 1,
        ..config()
    };
    let s = Memory::default().open(cfg).unwrap();
    let limit = shown(&s, "memory_limit_bytes{pool=\"read\"}");
    assert_eq!(limit, 2.0 * slot + f64::from(4_096 + 4_095));
}

// A reader takes a whole block if a part of it is damaged, however large the
// blocks were when it was written. It does not keep the memory for that.
#[test]
fn the_readers_take_no_more_than_their_limit() {
    let d = Memory::default();
    let large = Config {
        buffer_bytes: 1 << 16,
        segment_bytes: 1 << 15,
        partition_bytes: 1 << 16,
        index_bytes: 1 << 18,
        ..config()
    };
    let mut s = d.open(large).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    call(&mut s, append(1, 160)).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    let block = &super::damage::written(&d)[0];
    assert!(block.len > 4 * 4_096);
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(2))).unwrap();
    let takes = |s: &Store| {
        let [used, limit] = ["memory_bytes", "memory_limit_bytes"].map(|name| {
            let name = format!("{name}{{pool=\"read\"}}");
            shown(s, &name)
        });
        assert!(used <= limit, "{used} of {limit}");
        used
    };
    call(&mut s, install::copy(1, 1)).unwrap();
    let part = takes(&s);
    assert!((4_096.0..4.0 * 4_096.0).contains(&part), "{part}");
    super::damage::spoil(&d, block, |first| first > 90);
    let StoreReply::Page(page) = call(&mut s, install::copy(1, 100)).unwrap() else {
        panic!()
    };
    assert!(page.scanned_through < off(100));
    assert_eq!(shown(&s, "damaged_blocks_total"), 1.0);
    assert!(takes(&s) < 4.0 * 4_096.0);
}

#[test]
fn what_the_files_take_is_shown_until_they_are_gone() {
    let (d, mut s) = two_files();
    let held = |s: &Store| shown(s, "held_bytes");
    let both = held(&s);
    let on_disk = |d: &Memory| {
        let paths = (1..=2).flat_map(|part| [partition::data_path(part), index::path(part)]);
        let sizes = paths.filter_map(|path| Some(d.bytes(&path)?.len()));
        sizes.sum::<usize>() as f64
    };
    assert_eq!(both, on_disk(&d));
    assert_eq!(shown(&s, "pinned_bytes"), 0.0);
    s.set_pins(Slot(12), vec![member().key], vec![]).unwrap();
    s.advance(ms(1_000), 0);
    drive(&mut s);
    assert_eq!(shown(&s, "pinned_bytes"), both);
    assert!(shown(&s, "reserved_bytes") > 0.0);
    s.set_pins(Slot(13), vec![], vec![]).unwrap();
    s.advance(ms(2_000), 0);
    drive(&mut s);
    assert_eq!(shown(&s, "pinned_bytes"), 0.0);
    assert_eq!(shown(&s, "reserved_bytes"), 0.0);

    // The first file will not go, and takes its space for as long.
    d.inject(Fault::Remove(0));
    raise(&mut s, 6);
    drive(&mut s);
    assert_eq!(labelled(&s, "waiting_operations"), only("removal", 1.0));
    remove(&mut s);
    assert_eq!(labelled(&s, "waiting_operations"), []);
    assert_eq!(shown(&s, "unremovable_files"), 1.0);
    assert_eq!(shown(&s, "removed_files_total"), 0.0);
    assert_eq!(held(&s), both);
    s.advance(ms(3_600_000), 0);
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(shown(&s, "unremovable_files"), 0.0);
    assert_eq!(shown(&s, "removed_files_total"), 2.0);
    assert_eq!(held(&s), 0.0);
}

#[test]
fn the_room_that_is_left_is_looked_up_now_and_then() {
    let d = Memory::default();
    d.set_headroom(100_000);
    let mut s = d
        .open(Config {
            max_pinned_partition_bytes: None,
            ..config()
        })
        .unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let room = |s: &Store| ["free_bytes", "pinned_limit_bytes", "full"].map(|name| shown(s, name));
    assert_eq!(room(&s), [100_000.0, 50_000.0, 0.0]);
    d.set_headroom(60_000);
    for seconds in 1..=2 {
        s.advance(ms(seconds * 1_000), 0);
        drive(&mut s);
    }
    assert_eq!(room(&s), [60_000.0, 30_000.0, 0.0]);
    d.set_full(true);
    for seconds in 3..=4 {
        s.advance(ms(seconds * 1_000), 0);
        drive(&mut s);
    }
    assert_eq!(room(&s), [0.0, 0.0, 1.0]);
    // An allowance that is given does not follow the disk.
    let s = running(&Memory::default());
    assert_eq!(shown(&s, "pinned_limit_bytes"), 0.0);
}

pub(super) fn damage(s: &Store) -> [f64; 2] {
    ["damaged_blocks_total", "damaged_files_total"].map(|name| shown(s, name))
}

#[test]
fn a_damaged_block_is_counted_once_however_often_it_is_read() {
    let (d, mut s) = two_files();
    call(&mut s, fence()).unwrap();
    assert_eq!(damage(&s), [0.0, 0.0]);
    let blocks = damage::written(&d);
    assert_eq!(blocks[0].path, blocks[1].path);
    let expected = [[1.0, 1.0], [2.0, 1.0], [3.0, 2.0]];
    for ((block, first), expected) in blocks.iter().zip([1, 4, 7]).zip(expected) {
        let (chunk, _) = block.chunks[0];
        d.corrupt(&block.path, chunk + 8, 0x80).unwrap();
        let verify = StoreOp::Verify {
            key: member().key,
            decided_at: Slot(35),
            range: range(first, first + 2),
        };
        // This one serves what is in front of the damage.
        call(&mut s, install::copy(first, 9)).ok();
        assert_eq!(damage(&s), expected);
        for _ in 0..2 {
            let found = call(&mut s, verify.clone());
            assert!(matches!(found, Err(StoreError::Corrupt(_))), "{found:?}");
            assert_eq!(damage(&s), expected);
        }
    }
    // The next process finds the same by itself.
    let mut s = restart(s, &d);
    assert_eq!(damage(&s), [3.0, 2.0]);
    call(&mut s, install::copy(1, 9)).unwrap_err();
    assert_eq!(damage(&s), [3.0, 2.0]);
}

#[test]
fn a_file_that_nobody_can_make_out_is_damaged_and_shown_with_its_size() {
    let (d, mut s) = two_files();
    call(&mut s, fence()).unwrap();
    let blocks = damage::written(&d);
    for block in [&blocks[0], &blocks[2]] {
        d.corrupt(&block.path, block.at, 0x80).unwrap();
    }
    let mut s = restart(s, &d);
    assert_eq!(damage(&s), [2.0, 2.0]);
    let held = shown(&s, "held_bytes");
    assert!(held > 0.0);
    assert_eq!(shown(&s, "unreadable_bytes"), held);
    // It can have records of any epoch that waits for its recovery.
    let other = EpochKey {
        epoch: Epoch::new(9).unwrap(),
        ..member().key
    };
    for (slot, unresolved, pinned) in [(31, vec![other], held), (32, vec![], 0.0)] {
        s.set_pins(Slot(slot), unresolved, vec![]).unwrap();
        s.advance(ms(slot * 1_000), 0);
        drive(&mut s);
        assert_eq!(shown(&s, "pinned_bytes"), pinned);
    }
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(shown(&s, "unreadable_bytes"), 0.0);
    assert_eq!(damage(&s), [2.0, 2.0]);
}

// Nobody was told that it was there. Its header can be whole or not.
#[test]
fn a_block_that_was_never_finished_is_no_damage() {
    for fault in [Fault::Tear(2_000), Fault::DataTear(1), Fault::DataTear(200)] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 3)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        call(&mut s, append(4, 6)).unwrap();
        d.inject(fault);
        call(&mut s, StoreOp::Flush).unwrap_err();
        let s = restart(s, &d);
        assert_eq!(s.startup().epochs[0].durable, off(3), "{fault:?}");
        assert_eq!(damage(&s), [0.0, 0.0], "{fault:?}");
    }
}

#[test]
fn a_block_that_a_start_cannot_read_to_its_end_is_damaged() {
    let d = Memory::default();
    let cfg = Config {
        buffer_bytes: 32_768,
        segment_bytes: 16_384,
        partition_bytes: 32_768,
        index_bytes: 131_072,
        ..config()
    };
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    call(&mut s, append(1, 30)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    drop(s);
    d.crash();
    assert_eq!(damage::written(&d).len(), 1);
    // Its header is in the page before this one.
    d.inject(Fault::ReadError(4_096 + 512));
    let s = d.open(cfg.clone()).unwrap();
    assert!(!d.is_armed());
    assert_eq!(damage(&s), [1.0, 1.0]);
    drop(s);
    // It can read again the next time.
    let s = d.open(cfg).unwrap();
    assert_eq!(damage(&s), [0.0, 0.0]);
}
