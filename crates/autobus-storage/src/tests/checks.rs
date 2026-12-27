//! Reading all files through for damage.
use super::damage::written;
use super::numbers::shown;
use super::*;
use crate::check::{Check, Checked, pause};
use crate::io::{AlignedBuf, Backend, Device, ReadSlot, Reads, finish};
use crate::partition::Block;
use crate::read;
use std::sync::Arc;
use std::time::Duration;

const HOUR: Duration = Duration::from_secs(3600);
pub(super) const DAY: Duration = Duration::from_secs(24 * 3600);

// Many small blocks in one file, or one large one.
pub(super) fn wide() -> Config {
    Config {
        buffer_bytes: 1 << 16,
        segment_bytes: 1 << 15,
        partition_bytes: 1 << 17,
        index_bytes: 1 << 18,
        partition_age: 400 * DAY,
        ..config()
    }
}

pub(super) fn open(d: &Memory, cfg: Config) -> Store {
    let mut s = d.open(cfg).unwrap();
    let boots = s.startup().last_boot.map_or(1, |of| of.boot_slot.0 + 20);
    call(&mut s, StoreOp::BeginBoot(boot(boots))).unwrap();
    s.advance(NOW, 0);
    s
}

pub(super) fn write(first: u64, last: u64, s: &mut Store) {
    call(s, append(first, last)).unwrap();
    call(s, StoreOp::Flush).unwrap();
}

// Lets time go by, a second at a time where anything is read. Returns how much
// that was.
pub(super) fn pass(s: &mut Store, now: &mut MonoTime, time: Duration) -> u64 {
    let before = shown(s, "checked_bytes_total");
    *now = *now + time;
    loop {
        s.advance(*now, 0);
        drive(s);
        let mut goes_on = false;
        while s.step(Worker::Checker) {
            goes_on = true;
            drive(s);
        }
        if !goes_on {
            return (shown(s, "checked_bytes_total") - before) as u64;
        }
        *now = *now + Duration::from_secs(1);
    }
}

fn size(d: &Memory) -> u64 {
    written(d).iter().map(|of| of.len as u64).sum()
}

pub(super) fn look(d: &Memory, block: &Arc<Block>, piece: usize) -> Option<read::Broken> {
    let (d, mut slot) = (Device(Arc::new(d.clone())), ReadSlot::default());
    let mut check = Box::new(Check::new(block.clone(), piece, Arc::default()));
    loop {
        match finish(check.run_on(&d, &mut slot)).0 {
            Checked::More(next) => check = next,
            Checked::Over(broken) => return broken,
            Checked::Failed(e) => panic!("{e}"),
        }
    }
}

#[test]
fn a_block_that_is_read_in_pieces_has_the_same_damage_as_a_whole_one() {
    // Large records, and so many small ones that their lists have several
    // pages.
    for (records, payload) in [(60, 900), (2_400, 5)] {
        let d = Memory::default();
        let records: Vec<_> = (0..records)
            .map(|n| {
                let key = blocks::key_of((n % 3) as u32, 1);
                let position = Position::new(key.generation, key.epoch, off(n / 3 + 1));
                let record = Record::new(RecordFields {
                    position: position.unwrap(),
                    queue: QueueName::new(["a", "b"][(n % 2) as usize]).unwrap(),
                    timestamp_ms: n,
                    headers: Bytes::new(),
                    payload: Bytes::from(vec![n as u8; payload]),
                    msg_id: n.is_multiple_of(5).then(|| Bytes::from(format!("{n}"))),
                });
                (key, record)
            })
            .collect();
        let mut records = records;
        records.sort_by_key(|(key, r)| (*key, r.position().offset()));
        let commits = records.iter().map(|(key, _)| (*key, off(0))).collect();
        let address = block::Address {
            part: 1,
            seq: 1,
            offset: 4096,
            len: 0,
        };
        let new = block::encode(home(), address, 0, &records, &commits, None, 4096);
        let len = new.bytes.len();
        assert!(len > 32_000);
        let mut buf = AlignedBuf::new(len, 4096).unwrap();
        buf.copy_from_slice(&new.bytes);
        d.write_at(FILE, 4096, buf).1.unwrap();
        d.sync_data(FILE).unwrap();
        let entry = Arc::new(Block::new(&new.header, None));
        let device = Device(Arc::new(d.clone()));
        let mut kinds = [0; 3];
        let mut compare = |what: &str, fault: Option<fn(u64) -> Fault>, at: u64| {
            for piece in [4_096, 12_288, 1 << 20] {
                let arm = || {
                    if let Some(fault) = fault {
                        d.inject(fault(4096 + at));
                    }
                };
                arm();
                let found = look(&d, &entry, piece);
                assert!(!d.is_armed());
                arm();
                let (mut broken, mut slot) = (Vec::new(), ReadSlot::default());
                finish(read::load(&device, &mut slot, &entry, &mut broken)).unwrap();
                assert!(!d.is_armed());
                let expected = broken.pop().map(|of| of.bad);
                kinds[match &expected {
                    None => 0,
                    Some(Some(_)) => 1,
                    Some(None) => 2,
                }] += 1;
                assert_eq!(
                    found.map(|of| of.bad),
                    expected,
                    "{what} at {at} by {piece}"
                );
            }
        };
        compare("nothing", None, 0);
        let ends = [0, 8, 11, 12, 15, 16, len - 9, len - 8, len - 1];
        for at in (20..len - 9).step_by(601).chain(ends) {
            d.corrupt(FILE, 4096 + at, 0x10).unwrap();
            compare("a wrong byte", None, at as u64);
            d.corrupt(FILE, 4096 + at, 0x10).unwrap();
        }
        // One that is only read wrong, or not at all, and for how often.
        for at in (0..len as u64).step_by(9_001) {
            compare("a byte read wrong once", Some(Fault::ReadFlip), at);
            compare("a page not read once", Some(Fault::ReadGlitch), at);
            compare("a page not read twice", Some(Fault::ReadError), at);
        }
        assert!(kinds.into_iter().all(|n| n > 5), "{kinds:?}");
        // The one that should be here comes after this one.
        let mut later = new.header.clone();
        later.address.seq += 1;
        let later = Arc::new(Block::new(&later, None));
        assert!(look(&d, &later, 4_096).is_some_and(|of| of.bad.is_none()));
        let other = Block::new(&new.header, None);
        let stamp = Some(block::Stamp {
            decided_at: Slot(3),
            required_slot: Slot(4),
        });
        let other = Arc::new(Block { stamp, ..other });
        assert!(look(&d, &other, 4_096).is_some_and(|of| of.bad.is_none()));
        d.truncate(FILE, (4096 + len - 4096) as u64).unwrap();
        assert!(look(&d, &entry, 4_096).is_some_and(|of| of.bad.is_none()));
    }
}

#[test]
fn a_file_is_read_a_day_after_it_was_written_and_then_once_a_week() {
    let (d, mut now) = (Memory::default(), NOW);
    let mut s = open(&d, wide());
    write(1, 100, &mut s);
    write(101, 110, &mut s);
    let first = size(&d);
    assert!(written(&d)[0].len > 3 * 4_096);
    assert_eq!(pass(&mut s, &mut now, 23 * HOUR), 0);
    assert_eq!(shown(&s, "unchecked_seconds"), 23.0 * 3600.0);
    assert_eq!(pass(&mut s, &mut now, HOUR), first);
    assert!(shown(&s, "unchecked_seconds") < 60.0);
    assert_eq!(pass(&mut s, &mut now, 6 * DAY), 0);
    assert_eq!(pass(&mut s, &mut now, DAY), first);
    // It is still written to. What is new is a day old at most, and waits no
    // longer because something comes behind it.
    for n in 1..=5 {
        assert_eq!(pass(&mut s, &mut now, 5 * HOUR), 0);
        s.advance(now, 0);
        write(110 + n, 110 + n, &mut s);
    }
    assert_eq!(pass(&mut s, &mut now, 3 * HOUR), 0);
    assert_eq!(pass(&mut s, &mut now, 2 * HOUR), size(&d));
    assert_eq!(pass(&mut s, &mut now, 6 * DAY), 0);
    // Something can come while it is read.
    now = now + DAY;
    s.advance(now, 0);
    assert!(s.step(Worker::Checker));
    write(116, 120, &mut s);
    pass(&mut s, &mut now, Duration::ZERO);
    assert_eq!(pass(&mut s, &mut now, 23 * HOUR), 0);
    assert_eq!(pass(&mut s, &mut now, HOUR), size(&d));
    assert_eq!(pass(&mut s, &mut now, 6 * DAY), 0);
    assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
}

// Every start has read all there is.
#[test]
fn a_node_that_starts_often_reads_nothing_twice_and_misses_nothing() {
    let d = Memory::default();
    let mut written = 0;
    for (runs, lasts, reads) in [(5, 1, false), (3, 6, true)] {
        for _ in 0..runs {
            let (mut s, mut now) = (open(&d, wide()), NOW);
            assert_eq!(pass(&mut s, &mut now, HOUR), 0);
            // Each start has an epoch of its own.
            let before = size(&d);
            let StoreOp::Append(mut op) = append(1, 3) else {
                unreachable!()
            };
            written += 1;
            op.member.key = blocks::key_of(0, written);
            op.member.replica = boot(s_boot(&s));
            op.member.sequencer = op.member.replica;
            op.records = op
                .records
                .iter()
                .map(|r| {
                    let key = op.member.key;
                    let at = r.position().offset();
                    Record::new(RecordFields {
                        position: Position::new(key.generation, key.epoch, at).unwrap(),
                        queue: r.queue().clone(),
                        timestamp_ms: r.timestamp_ms(),
                        headers: Bytes::new(),
                        payload: r.payload().clone(),
                        msg_id: None,
                    })
                })
                .collect();
            call(&mut s, StoreOp::Append(op)).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
            let new = size(&d) - before;
            let read = pass(&mut s, &mut now, lasts * DAY - 2 * HOUR);
            assert_eq!(read, if reads { new } else { 0 });
            assert!(shown(&s, "unchecked_seconds") <= (7 * DAY).as_secs_f64());
        }
    }
}

fn s_boot(s: &Store) -> u64 {
    s.startup().last_boot.map_or(1, |of| of.boot_slot.0 + 20)
}

#[test]
fn what_it_finds_counts_as_what_a_client_runs_into() {
    let (d, mut now) = (Memory::default(), NOW);
    let mut s = open(&d, wide());
    write(1, 3, &mut s);
    write(4, 6, &mut s);
    write(7, 9, &mut s);
    let blocks = written(&d);
    d.corrupt(FILE, blocks[1].at, 0x80).unwrap();
    // One wrong answer of the disk is nothing.
    d.inject(Fault::ReadFlip(blocks[0].at as u64 + 9));
    pass(&mut s, &mut now, DAY);
    assert!(!d.is_armed());
    let counts = |s: &Store| {
        ["damaged_blocks_total", "check_damaged_blocks_total"].map(|name| shown(s, name))
    };
    assert_eq!(counts(&s), [1.0, 1.0]);
    // The epoch goes on, and says at the end what is gone.
    write(10, 10, &mut s);
    // The next round finds the same again, and what a client found first.
    damage::ruin(&d, &blocks[2]);
    let read = StoreOp::Read(ReadOp {
        after: off(6),
        select: Select::Copy,
        deadline: now + DAY,
        ..super::read(9)
    });
    assert_eq!(call(&mut s, read), Err(StoreError::Corrupt(range(7, 9))));
    pass(&mut s, &mut now, 8 * DAY);
    assert_eq!(counts(&s), [2.0, 1.0]);
    let said = report(&mut s);
    assert_eq!((said.clean, said.tail), (false, off(3)));
    assert_eq!(said.beyond, [range(10, 10)]);
    assert_eq!(said.unavailable, [range(4, 9)]);
}

// The two looks at a block are some time apart.
#[test]
fn one_read_that_fails_costs_nothing_that_was_seen_to_be_good() {
    for (looks, fails) in (0..2).flat_map(|looks| (0..3).map(move |fails| (looks, fails))) {
        let (d, mut now) = (Memory::default(), NOW);
        let mut s = open(&d, wide());
        write(1, 4, &mut s);
        let block = &written(&d)[0];
        assert_eq!((block.len, block.chunks.len()), (4_096, 2));
        let (at, bad) = &block.chunks[1];
        d.corrupt(FILE, at + 8, 0x80).unwrap();
        // All of it, its head, or the chunk that is good.
        let good = block.chunks[0].0 as u64 + 8;
        let faults = [
            Fault::ReadGlitch(0),
            Fault::ReadFlip(30),
            Fault::ReadFlip(good),
        ];
        let fails = faults[fails];
        now = now + DAY;
        s.advance(now, 0);
        for look in 0..2 {
            if look == looks {
                d.inject(fails);
            }
            // The second of these reads.
            assert!(s.step(Worker::Checker) && s.step(Worker::Checker));
            let key = member().key;
            let told = (look == 1).then_some(StoreEvent::Damage { key });
            assert_eq!(s.poll(), told);
            assert!(!d.is_armed());
        }
        assert_eq!(shown(&s, "damaged_blocks_total"), 1.0);
        let said = report(&mut s);
        let lost: u64 = said
            .unavailable
            .iter()
            .map(|r| r.last().get() - r.first().get() + 1)
            .sum();
        assert_eq!(lost, bad.len() as u64, "{fails:?} in {looks}: {said:?}");
    }
}

#[test]
fn a_file_can_go_while_it_is_read() {
    let small = Config {
        segment_bytes: 1 << 16,
        partition_bytes: 1 << 16,
        ..wide()
    };
    for pieces in 0..7 {
        let (d, mut now) = (Memory::default(), NOW);
        let mut s = open(&d, small.clone());
        for n in 0..4 {
            write(150 * n + 1, 150 * n + 150, &mut s);
        }
        let blocks = written(&d);
        assert_eq!(blocks[0].len, 6 * 4_096);
        assert!(blocks[1].path != FILE);
        now = now + DAY;
        s.advance(now, 0);
        for _ in 0..pieces {
            assert!(s.step(Worker::Checker));
            drive(&mut s);
        }
        // One piece is on its way, and nothing waits for it.
        let through = blocks[0].chunks.iter().flat_map(|(_, of)| of).max();
        raise(&mut s, *through.unwrap());
        drive(&mut s);
        while s.step(Worker::Remover) {
            drive(&mut s);
        }
        assert_eq!(d.bytes(FILE), None, "after {pieces}");
        let left = size(&d);
        let read = pass(&mut s, &mut now, Duration::ZERO);
        assert!(read >= left, "{read} of {left} after {pieces}");
        assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
        assert_eq!(pass(&mut s, &mut now, 6 * DAY), 0);
    }
}

// Nobody misses what is trimmed, so it cannot be damaged any more.
#[test]
fn a_block_can_be_trimmed_while_it_is_read() {
    for looks in [1, 2] {
        let (d, mut now) = (Memory::default(), NOW);
        let cfg = Config {
            segment_bytes: 1 << 16,
            ..wide()
        };
        let mut s = open(&d, cfg);
        write(1, 150, &mut s);
        write(151, 153, &mut s);
        let blocks = written(&d);
        let pieces = blocks[0].len / 4_096;
        assert!(pieces > 4);
        let (last, _) = blocks[0].chunks.last().unwrap();
        d.corrupt(FILE, last + 8, 0x80).unwrap();
        now = now + DAY;
        s.advance(now, 0);
        // As far as the last piece of the first look, or of the second one.
        for _ in 1..looks * pieces {
            assert!(s.step(Worker::Checker) && s.step(Worker::Checker));
            assert_eq!(s.poll(), None);
        }
        raise(&mut s, 150);
        pass(&mut s, &mut now, Duration::ZERO);
        let read = (looks * pieces * 4_096 + blocks[1].len) as f64;
        assert_eq!(shown(&s, "checked_bytes_total"), read);
        assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
        assert!(report(&mut s).clean);
    }
}

#[test]
fn the_file_that_waits_longest_is_shown_as_long_as_it_is_there() {
    let small = Config {
        partition_age: 400 * DAY,
        ..config()
    };
    let hours = |s: &Store| shown(s, "unchecked_seconds") / HOUR.as_secs_f64();
    let (d, mut now) = (Memory::default(), NOW);
    let mut s = open(&d, small.clone());
    assert_eq!(hours(&s), 0.0);
    write(1, 3, &mut s);
    write(4, 6, &mut s);
    pass(&mut s, &mut now, 12 * HOUR);
    write(7, 12, &mut s);
    let blocks = written(&d);
    assert!(blocks[0].path == FILE && blocks.last().unwrap().path != FILE);
    pass(&mut s, &mut now, 8 * HOUR);
    assert_eq!(hours(&s), 20.0);
    raise(&mut s, 6);
    removal::remove(&mut s);
    assert_eq!(d.bytes(FILE), None);
    pass(&mut s, &mut now, HOUR);
    assert_eq!(hours(&s), 9.0);
    // The next start finds nothing that is still needed, or is told so
    // before it is told the time.
    for is_told_before in [true, false] {
        let d = Memory::default();
        let mut s = open(&d, config());
        for first in [1, 4, 7] {
            write(first, first + 2, &mut s);
        }
        if is_told_before {
            raise(&mut s, 9);
            drive(&mut s);
        }
        assert_eq!(d.partitions().unwrap(), [1, 2]);
        drop(s);
        // The start removes what it can.
        if is_told_before {
            d.inject(Fault::Remove(0));
        }
        let mut s = d.open(config()).unwrap();
        assert!(!d.is_armed() && d.partitions().unwrap() == [1, 2]);
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        if !is_told_before {
            raise(&mut s, 9);
        }
        removal::remove(&mut s);
        // The last one is closed for its age.
        let mut now = NOW;
        for _ in 0..2 {
            pass(&mut s, &mut now, HOUR);
            removal::remove(&mut s);
        }
        assert_eq!(d.partitions().unwrap(), [], "{is_told_before}");
        pass(&mut s, &mut now, 5 * DAY);
        assert_eq!(hours(&s), 0.0, "{is_told_before}");
    }
}

#[test]
fn a_stop_and_a_seal_wait_for_no_piece() {
    let (d, mut now) = (Memory::default(), NOW);
    let mut s = open(&d, wide());
    write(1, 60, &mut s);
    now = now + DAY;
    s.advance(now, 0);
    assert!(s.step(Worker::Checker));
    // Neither of these takes another step of it.
    assert!(report(&mut s).clean);
    call(&mut s, StoreOp::Shutdown).unwrap();
    while s.step(Worker::Checker) {
        drive(&mut s);
    }
    assert!(shown(&s, "checked_bytes_total") <= 4_096.0);
    s.advance(now + 30 * DAY, 0);
    assert!(!s.step(Worker::Checker));
}

#[test]
fn a_file_that_cannot_be_read_is_not_damaged_and_waits_an_hour() {
    let (d, mut now) = (Memory::default(), NOW);
    let mut s = open(&d, wide());
    write(1, 3, &mut s);
    d.inject(Fault::ReadRefused(0));
    assert_eq!(pass(&mut s, &mut now, DAY), 0);
    assert!(!d.is_armed());
    assert_eq!(pass(&mut s, &mut now, HOUR / 2), 0);
    assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
    assert!(shown(&s, "unchecked_seconds") >= DAY.as_secs_f64());
    assert_eq!(pass(&mut s, &mut now, HOUR / 2), size(&d));
    assert!(shown(&s, "unchecked_seconds") < 60.0);
}

#[test]
fn it_can_be_turned_off() {
    let (d, mut now) = (Memory::default(), NOW);
    let mut s = open(
        &d,
        Config {
            check_pct: 0,
            ..wide()
        },
    );
    write(1, 3, &mut s);
    d.corrupt(FILE, 0, 0x80).unwrap();
    assert_eq!(pass(&mut s, &mut now, 30 * DAY), 0);
    assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
    assert_eq!(shown(&s, "unchecked_seconds"), 30.0 * DAY.as_secs_f64());
}

#[test]
fn the_pause_leaves_the_rest_of_the_time_to_others() {
    let ms = Duration::from_millis;
    for (took, pct, expected) in [
        (ms(7), 10, ms(63)),
        (ms(20), 50, ms(20)),
        (ms(20), 1, ms(1_980)),
        (ms(20), 100, ms(10)),
        // However quick the disk is, the store has other things to do.
        (Duration::from_micros(80), 10, ms(10)),
    ] {
        assert_eq!(pause(took, pct), expected, "{took:?} at {pct}");
    }
}
