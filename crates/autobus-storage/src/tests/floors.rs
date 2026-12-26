use super::damage::written;
use super::install::{copy, page};
use super::*;

fn trimmed(floor: u64) -> Result<StoreReply, StoreError> {
    let floor = off(floor);
    Err(StoreError::Trimmed { floor })
}

// Refused before anything is read or written.
fn refused(floor: u64) -> Result<Started, StoreError> {
    let floor = off(floor);
    Err(StoreError::Trimmed { floor })
}

fn whole() -> Result<StoreReply, StoreError> {
    let floor = Offset::MAX;
    Err(StoreError::Trimmed { floor })
}

fn stored(tail: u64) -> Result<StoreReply, StoreError> {
    Ok(StoreReply::Stored { tail: off(tail) })
}

fn install(first: u64, last: u64) -> StoreOp {
    StoreOp::Install(page(first, last, Some(member())))
}

fn records(first: u64, last: u64) -> StoreReply {
    StoreReply::Page(ReadPage {
        items: ReadItems::Records((first..=last).map(record).collect()),
        scanned_through: off(last),
    })
}

fn ready(tail: u64) -> Started {
    Started::Ready(StoreReply::Stored { tail: off(tail) })
}

fn ticket(s: &mut Store, op: StoreOp) -> Ticket {
    match s.submit(op, NOW) {
        Ok(Started::Pending(ticket)) => ticket,
        other => panic!("{other:?}"),
    }
}

fn completed(s: &mut Store) -> BTreeMap<Ticket, Result<StoreReply, StoreError>> {
    let ended = drive(s).into_iter().filter_map(|event| match event {
        StoreEvent::Complete { ticket, result } => Some((ticket, result)),
        _ => None,
    });
    ended.collect()
}

// An append that has another payload at one offset.
fn differs(first: u64, last: u64, at: u64) -> StoreOp {
    let StoreOp::Append(mut append) = append(first, last) else {
        unreachable!()
    };
    let known = &append.records[(at - first) as usize];
    append.records[(at - first) as usize] = Record::new(RecordFields {
        position: known.position(),
        queue: known.queue().clone(),
        timestamp_ms: known.timestamp_ms(),
        headers: Bytes::new(),
        payload: Bytes::from_static(b"another"),
        msg_id: None,
    });
    StoreOp::Append(append)
}

// Three blocks with three records each.
fn blocks() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert_eq!(written(&d).len(), 3);
    (d, s)
}

fn corrupt(d: &Memory, broken: &[usize]) {
    let blocks = written(d);
    for block in broken.iter().map(|at| &blocks[*at]) {
        d.corrupt(&block.path, block.at, 0x80).unwrap();
    }
}

#[test]
fn what_reaches_below_a_floor_is_refused_and_the_rest_is_served() {
    for on_disk in [false, true] {
        let mut s = running(&Memory::default());
        call(&mut s, append(1, 10)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        if on_disk {
            call(&mut s, append(11, 11)).unwrap();
        } else {
            // This is still in memory when the floor comes.
            assert_eq!(s.submit(append(11, 11), NOW), Ok(ready(11)));
        }
        raise(&mut s, 4);
        for op in [append(2, 4), append(4, 4), copy(4, 6), copy(1, 3)] {
            assert_eq!(s.submit(op, NOW), refused(4));
        }
        assert_eq!(call(&mut s, append(5, 7)), stored(11));
        // Of a retry only what is above is compared, and taken.
        assert_eq!(call(&mut s, differs(3, 12, 4)), stored(12));
        assert_eq!(call(&mut s, differs(3, 13, 5)), Err(StoreError::Conflict));
        assert_eq!(call(&mut s, copy(5, 6)), Ok(records(5, 6)));

        let said = report(&mut s);
        assert!(said.clean && said.retained_bytes > 0, "{said:?}");
        assert_eq!((said.floor, said.tail), (off(4), off(12)));
        for op in [verify(4, 6), verify(1, 3), install(4, 6), install(1, 3)] {
            assert_eq!(s.submit(op, NOW), refused(4));
        }
        for op in [verify(5, 6), install(5, 6)] {
            let reply = call(&mut s, op);
            assert!(matches!(reply, Ok(StoreReply::Verified(_))), "{reply:?}");
        }

        raise(&mut s, 12);
        assert_eq!(call(&mut s, verify(12, 12)), trimmed(12));
        let said = report(&mut s);
        assert!(said.clean && said.retained_bytes == 0, "{said:?}");
        assert_eq!((said.floor, said.tail), (off(12), off(12)));
    }
}

/// What the next sequencer stamps can be earlier than this.
#[test]
fn a_tail_is_reported_with_the_time_of_its_last_record() {
    let last = |n| record(n).timestamp_ms();
    // Without a restart, also of what is still in memory, and of what is left
    // once some of it is trimmed.
    let (_, mut s) = blocks();
    call(&mut s, append(10, 11)).unwrap();
    assert_eq!(report(&mut s).newest_ms, last(11));
    raise(&mut s, 4);
    assert_eq!(report(&mut s).newest_ms, last(11));
    raise(&mut s, 11);
    assert_eq!(report(&mut s).newest_ms, 0);

    // After one the records say it, also behind a hole. Of those that are
    // gone nobody knows it.
    for (broken, newest_ms) in [
        (&[][..], last(9)),
        (&[0], last(9)),
        (&[1], last(9)),
        (&[2], last(6)),
        (&[1, 2], last(3)),
        (&[0, 1, 2], 0),
    ] {
        let (d, s) = blocks();
        corrupt(&d, broken);
        let mut s = restart(s, &d);
        let said = report(&mut s);
        assert_eq!(said.newest_ms, newest_ms, "{broken:?}: {said:?}");
        // The next process finds the same.
        let mut s = restart(s, &d);
        assert_eq!(report(&mut s), said);
    }
}

#[test]
fn a_floor_is_checked_and_never_falls() {
    let mut s = Memory::default().open(config()).unwrap();
    let first = floor(Trimmed::Nothing);
    assert_eq!(call(&mut s, first), Err(StoreError::Stale));
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    call(&mut s, append(1, 9)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();

    let at = |shard, epoch, trimmed| Floor {
        key: EpochKey {
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).unwrap(),
            ..member().key
        },
        trimmed,
    };
    let mut tell = |slot, floors| {
        let applied = Slot(slot);
        let told = call(&mut s, StoreOp::SetFloors { applied, floors });
        (told, call(&mut s, copy(5, 9)))
    };
    let through = |n| Trimmed::Through(off(n));
    let (done, served) = (Ok(StoreReply::Done), Ok(records(5, 9)));
    // Of a state from before this boot nothing is taken, and neither is a
    // part of what is not valid.
    let old = tell(0, vec![at(0, 1, through(5))]);
    assert_eq!(old, (Err(StoreError::Stale), served.clone()));
    let wrong = tell(1, vec![at(0, 1, through(5)), at(1, 1, through(5))]);
    assert_eq!(wrong, (Err(StoreError::Invalid), served.clone()));
    let elsewhere = Floor {
        key: EpochKey {
            generation: GenerationId([8; 16]),
            epoch: Epoch::new(3).unwrap(),
            ..member().key
        },
        trimmed: Trimmed::Whole,
    };
    assert_eq!(tell(9, vec![elsewhere]), (done.clone(), served.clone()));
    assert_eq!(tell(9, vec![at(0, 1, through(4))]), (done.clone(), served));
    for lower in [through(3), Trimmed::Nothing, through(5), through(2)] {
        assert_eq!(tell(9, vec![at(0, 1, lower)]).0, done);
    }
    let still = tell(1, vec![at(0, 1, Trimmed::Nothing)]);
    assert_eq!(still, (done.clone(), trimmed(5)));
    // An epoch below the oldest is gone, and nothing about it counts.
    let next = tell(9, vec![at(0, 2, Trimmed::Nothing)]);
    assert_eq!(next, (done.clone(), whole()));
    assert_eq!(tell(9, vec![at(0, 1, through(6))]), (done, whole()));
}

#[test]
fn nothing_brings_an_epoch_back_that_is_trimmed_whole() {
    for (known, fenced) in [(false, false), (true, false), (true, true)] {
        let d = Memory::default();
        let mut s = running(&d);
        if known {
            call(&mut s, append(1, 3)).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        if fenced {
            report(&mut s);
        }
        call(&mut s, floor(Trimmed::Whole)).unwrap();
        let commit = StoreOp::Commit {
            member: member(),
            committed: off(3),
        };
        let spare = StoreOp::Install(page(4, 5, None));
        let ops = [append(4, 5), append(1, 3), commit, fence(), seal()];
        let ranges = [verify(1, 3), verify(9, 9), copy(1, 9), spare];
        for op in ops.into_iter().chain(ranges) {
            assert_eq!(call(&mut s, op.clone()), whole(), "{op:?}");
        }
        // Nothing of the refused ones is found later.
        let s = restart(s, &d);
        let found = &s.startup().epochs;
        assert_eq!(found.len(), usize::from(known), "{found:?}");
        assert!(found.iter().all(|of| of.fenced == fenced), "{found:?}");
    }
}

#[test]
fn a_floor_that_rises_takes_back_a_check_and_lets_a_page_and_a_retry_go_on() {
    let (_d, mut s) = blocks();
    let read = ticket(&mut s, copy(2, 6));
    let retry = ticket(&mut s, append(2, 10));
    raise(&mut s, 5);
    let results = completed(&mut s);
    assert_eq!(results[&read], Ok(records(2, 6)));
    assert_eq!(results[&retry], stored(10));

    call(&mut s, fence()).unwrap();
    call(&mut s, seal()).unwrap();
    for steps in 0..6 {
        let (_d, mut s) = blocks();
        call(&mut s, fence()).unwrap();
        let [above, below] = [(4, 9), (3, 9)].map(|(first, last)| {
            let check = ticket(&mut s, verify(first, last));
            for _ in 0..steps {
                s.step(Worker::Cold(0));
            }
            // From here on its receipt is on the way to the journal.
            assert_eq!(s.poll(), None);
            check
        });
        raise(&mut s, 3);
        let results = completed(&mut s);
        assert_eq!(results[&below], trimmed(3), "after {steps}");
        assert!(results[&above].is_ok(), "{:?}", results[&above]);
    }
}

#[test]
fn a_copy_that_a_floor_overtakes_is_refused_and_the_next_one_is_made() {
    for damaged in [false, true] {
        for steps in 0..12 {
            let (d, mut s) = blocks();
            report(&mut s);
            let made = ticket(&mut s, install(2, 12));
            for _ in 0..steps {
                s.step(Worker::Flusher);
            }
            if damaged {
                corrupt(&d, &[0]);
            }
            raise(&mut s, 2);
            let results = completed(&mut s);
            assert_eq!(results[&made], trimmed(2), "after {steps}");
            // What it has of the first block is bad, and is made again.
            let mut next = call(&mut s, install(3, 12));
            if next == Err(StoreError::Corrupt(range(3, 3))) {
                assert!(damaged);
                next = call(&mut s, install(3, 12));
            }
            assert!(matches!(next, Ok(StoreReply::Verified(_))), "{next:?}");
            assert_eq!(call(&mut s, copy(3, 12)), Ok(records(3, 12)));
        }
    }
}

// All of these found the damage of the first block before the floor passed a
// part of it.
#[test]
fn what_was_found_damaged_is_named_only_above_the_floor() {
    let lost = Err(StoreError::Corrupt(range(3, 3)));
    let mut waited = 0;
    for steps in 0..24 {
        let (d, mut s) = blocks();
        report(&mut s);
        let made = ticket(&mut s, install(3, 12));
        for _ in 0..steps {
            s.step(Worker::Flusher);
        }
        corrupt(&d, &[0]);
        let check = ticket(&mut s, verify(1, 3));
        while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
        let mut events: Vec<_> = std::iter::from_fn(|| s.poll()).collect();
        raise(&mut s, 2);
        events.extend(drive(&mut s));
        for event in events {
            let StoreEvent::Complete { ticket, result } = event else {
                continue;
            };
            if ticket == made && result.is_err() {
                assert_eq!(result, lost, "after {steps}");
                waited += 1;
            }
            assert!(ticket != check || result == Err(StoreError::Corrupt(range(1, 3))));
        }
    }
    assert!(waited > 0);

    // The receipt of a check waits for the journal.
    let (d, mut s) = blocks();
    call(&mut s, fence()).unwrap();
    let vouched = ticket(&mut s, verify(3, 9));
    while s.step(Worker::Cold(0)) {}
    assert_eq!(s.poll(), None);
    corrupt(&d, &[0]);
    ticket(&mut s, verify(1, 3));
    while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
    assert!(s.poll().is_some());
    let read = ticket(&mut s, copy(2, 6));
    raise(&mut s, 2);
    let results = completed(&mut s);
    assert_eq!(results[&vouched], lost);
    // It asked from below on, and has nothing that it could be given.
    assert_eq!(results[&read], trimmed(2));
}

#[test]
fn a_copy_of_something_else_is_no_conflict_where_it_is_trimmed() {
    for (through, expected) in [(1, Err(StoreError::Conflict)), (2, trimmed(2))] {
        let (_d, mut s) = blocks();
        report(&mut s);
        let mut other = page(2, 9, Some(member()));
        let StoreOp::Append(differs) = differs(2, 9, 2) else {
            unreachable!()
        };
        other.records = differs.records;
        let made = ticket(&mut s, StoreOp::Install(other));
        raise(&mut s, through);
        assert_eq!(completed(&mut s)[&made], expected);
    }
}

#[test]
fn a_flush_that_a_floor_overtakes_ends_where_its_records_do() {
    let durable = |s: &mut Store| -> Vec<u64> {
        let through = drive(s).into_iter().filter_map(|event| match event {
            StoreEvent::Durable { through, .. } => Some(through.get()),
            _ => None,
        });
        through.collect()
    };
    let start = || {
        let mut s = running(&Memory::default());
        call(&mut s, append(1, 3)).unwrap();
        s.submit(append(4, 5), NOW).unwrap();
        ticket(&mut s, StoreOp::Flush);
        s.submit(append(6, 8), NOW).unwrap();
        s
    };
    // What is trimmed counts as here, also before it is on this disk.
    let mut s = start();
    raise(&mut s, 7);
    ticket(&mut s, StoreOp::Flush);
    assert_eq!(durable(&mut s), [7, 8]);
    let said = report(&mut s);
    assert!(said.clean && said.tail == off(8), "{said:?}");

    let mut s = start();
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    ticket(&mut s, StoreOp::Flush);
    assert_eq!(durable(&mut s), [5, 8]);
}

#[test]
fn a_retry_is_not_held_against_damage_that_is_trimmed_meanwhile() {
    let (d, mut s) = blocks();
    corrupt(&d, &[0]);
    let retry = ticket(&mut s, append(2, 10));
    let read = ticket(&mut s, copy(2, 6));
    raise(&mut s, 3);
    let results = completed(&mut s);
    assert_eq!(results[&retry], stored(10));
    assert_eq!(results[&read], trimmed(3));
    // Nothing that is still needed was damaged.
    let said = report(&mut s);
    assert_eq!((said.clean, said.tail), (true, off(10)));
}

#[test]
fn each_damaged_stretch_is_named_until_it_is_trimmed() {
    let (d, mut s) = blocks();
    call(&mut s, fence()).unwrap();
    corrupt(&d, &[0, 2]);
    let lost = |first, last| Err(StoreError::Corrupt(range(first, last)));
    // The later one is found first.
    assert_eq!(call(&mut s, verify(8, 8)), lost(7, 9));
    assert_eq!(call(&mut s, verify(2, 2)), lost(1, 3));
    let last = range(7, 9);
    for (through, tail, beyond, named) in [
        (0, 0, vec![range(4, 6)], vec![range(1, 3), last]),
        (2, 2, vec![range(4, 6)], vec![range(3, 3), last]),
        (3, 6, vec![], vec![last]),
        (8, 8, vec![], vec![range(9, 9)]),
    ] {
        raise(&mut s, through);
        let said = report(&mut s);
        assert_eq!((said.floor, said.tail), (off(through), off(tail)));
        assert_eq!((said.beyond, said.unavailable), (beyond, named));
        assert_eq!(said.retained_bytes == 0, tail == through);
    }
    raise(&mut s, 9);
    let said = report(&mut s);
    assert!(!said.clean && said.retained_bytes == 0, "{said:?}");
    assert_eq!((said.floor, said.tail), (off(9), off(9)));
    // It is not clean after a start either: it has said so.
    let mut s = restart(s, &d);
    raise(&mut s, 9);
    assert!(!report(&mut s).clean);
}

#[test]
fn a_seal_that_a_floor_overtakes_is_true_and_the_next_one_knows_the_floor() {
    let (mut overtaken, mut steps, mut ended) = (0, 0, false);
    while !ended {
        let (_d, mut s) = blocks();
        call(&mut s, append(10, 11)).unwrap();
        call(&mut s, fence()).unwrap();
        let first = ticket(&mut s, seal());
        let mut events = Vec::new();
        for _ in 0..steps {
            s.step(Worker::Flusher);
            events.extend(std::iter::from_fn(|| s.poll()));
        }
        raise(&mut s, 3);
        let before = events.len();
        events.extend(drive(&mut s));
        let answer = events
            .iter()
            .enumerate()
            .find_map(|(at, event)| match event {
                StoreEvent::Complete { ticket, result } if *ticket == first => Some((at, result)),
                _ => None,
            });
        let Some((at, Ok(StoreReply::Sealed(said)))) = answer else {
            panic!("{events:?}")
        };
        assert!(said.clean && said.tail == off(11), "{said:?}");
        ended = at < before;
        overtaken += u32::from(!ended && said.floor == Offset::ZERO);
        let next = report(&mut s);
        assert!(next.clean && next.tail == off(11), "{next:?}");
        assert_eq!(next.floor, off(3), "after {steps}");
        steps += 1;
    }
    assert!(overtaken > 0, "{steps}");
}

#[test]
fn a_seal_that_waits_learns_that_its_epoch_is_trimmed_whole() {
    // First for its flush, then for the journal.
    for reported in [false, true] {
        let (_d, mut s) = blocks();
        call(&mut s, append(10, 11)).unwrap();
        call(&mut s, fence()).unwrap();
        if reported {
            call(&mut s, StoreOp::Flush).unwrap();
        }
        let waits = ticket(&mut s, seal());
        call(&mut s, floor(Trimmed::Whole)).unwrap();
        s.submit(StoreOp::Drain, NOW).unwrap();
        let again = s.submit(seal(), NOW);
        assert_eq!(again, Err(StoreError::Trimmed { floor: Offset::MAX }));
        assert_eq!(completed(&mut s)[&waits], whole());
    }
}

#[test]
fn a_hole_counts_only_as_far_as_it_is_not_trimmed() {
    let (d, mut s) = blocks();
    report(&mut s);
    corrupt(&d, &[1]);
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!((found.durable, found.clean), (off(3), false));
    let mut before = u64::MAX;
    for (floor, tail, missing) in [
        (0, 3, Some((4, 6))),
        (2, 3, Some((4, 6))),
        (3, 3, Some((4, 6))),
        (5, 5, Some((6, 6))),
        (6, 9, None),
        (8, 9, None),
    ] {
        raise(&mut s, floor);
        let said = report(&mut s);
        assert_eq!((said.floor, said.tail), (off(floor), off(tail)));
        let missing: Vec<_> = missing.map(|(a, b)| range(a, b)).into_iter().collect();
        assert_eq!(said.unavailable, missing);
        let beyond = if tail == 9 { vec![] } else { vec![range(7, 9)] };
        assert_eq!(said.beyond, beyond);
        assert_eq!(said.retained_bytes == 0, floor == tail, "{said:?}");
        assert!(!said.clean && said.committed >= off(floor));
        if floor < 3 {
            assert!(said.retained_bytes <= before);
            before = said.retained_bytes;
        }
    }
}

// Nobody believes a member that takes back that it is not clean. The second
// start finds a block that cannot be read, and tells nobody.
#[test]
fn an_epoch_that_was_not_clean_at_one_start_is_not_at_the_next() {
    for damaged in [false, true] {
        let (d, mut s) = blocks();
        assert!(report(&mut s).clean);
        drop(s);
        d.crash();
        match damaged {
            true => corrupt(&d, &[1]),
            false => d.inject(Fault::ReadError(written(&d)[1].at as u64)),
        }
        let s = d.open(config()).unwrap();
        let found = s.startup().epochs[0].clone();
        assert!(!found.clean && found.durable < off(9), "{found:?}");
        drop(s);
        d.crash();

        let mut s = d.open(config()).unwrap();
        let next = s.startup().epochs[0].clone();
        assert_eq!((next.clean, next.durable == off(9)), (false, !damaged));
        call(&mut s, StoreOp::BeginBoot(boot(41))).unwrap();
        raise(&mut s, 6);
        let said = report(&mut s);
        assert!(!said.clean && said.unavailable.is_empty(), "{said:?}");
        assert_eq!((said.floor, said.tail), (off(6), off(9)));
    }
}

#[test]
fn a_member_that_lacks_what_was_trimmed_takes_no_more_and_is_not_clean() {
    for known in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        if known {
            call(&mut s, append(1, 3)).unwrap();
        }
        raise(&mut s, 5);
        for op in [append(4, 7), append(6, 7)] {
            assert_eq!(call(&mut s, op), Err(StoreError::Dirty));
        }
        for _ in 0..2 {
            let said = report(&mut s);
            assert!(!said.clean && said.retained_bytes == 0, "{said:?}");
            assert_eq!((said.floor, said.tail), (off(5), off(5)));
            s = restart(s, &d);
            raise(&mut s, 5);
        }
    }
}
