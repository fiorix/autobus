//! What a store says that it lacks, and when it tells of that by itself.
use super::checks::{DAY, open, pass, wide, write};
use super::damage::{later, second, verify, written};
use super::numbers::shown;
use super::*;
use autobus_core::range::union;

// The answer, and how often the store told of damage meanwhile.
fn told(s: &mut Store, op: StoreOp) -> (Result<StoreReply, StoreError>, usize) {
    let ticket = match s.submit(op, NOW) {
        Ok(Started::Pending(ticket)) => ticket,
        other => panic!("{other:?}"),
    };
    let (mut answer, mut times) = (None, 0);
    for event in drive(s) {
        match event {
            StoreEvent::Complete { ticket: of, result } if of == ticket => answer = Some(result),
            StoreEvent::Damage { key } if key == member().key => times += 1,
            other => panic!("{other:?}"),
        }
    }
    (answer.unwrap(), times)
}

fn lacking(s: &Store) -> Vec<OffsetRange> {
    s.lacks(member().key, &[range(1, 9)])
}

#[test]
fn whoever_finds_damage_the_store_tells_of_it_once() {
    // It is refused for what lies behind the damage.
    let conflict = {
        let mut page = install::page(7, 10, Some(member()));
        page.records[3] = install::record_with(10, b"other");
        page
    };
    let count = StoreOp::Count(CountOp {
        key: member().key,
        after: off(7),
        through: off(9),
        of: CountOf::Queue(QueueName::new("a").unwrap()),
        deadline: read(9).deadline,
    });
    let after = |op: ReadOp| ReadOp {
        after: off(6),
        ..op
    };
    // How each comes across the block with 7 to 9, and what is lacking then.
    let ways = [
        ("read", StoreOp::Read(after(read(9))), vec![range(7, 9)]),
        ("copy", install::copy(7, 9), vec![range(7, 9)]),
        ("count", count, vec![range(7, 9)]),
        ("check", verify(1, 9), vec![range(7, 9)]),
        // Nothing of it was missed at any moment.
        (
            "whole install",
            StoreOp::Install(install::page(7, 9, Some(member()))),
            vec![],
        ),
        // It brings the others itself.
        (
            "install",
            StoreOp::Install(install::page(7, 8, Some(member()))),
            vec![range(9, 9)],
        ),
        (
            "refused install",
            StoreOp::Install(conflict),
            vec![range(7, 9)],
        ),
    ];
    for (way, op, gone) in ways {
        let d = Memory::default();
        let mut s = open(&d, wide());
        write(1, 6, &mut s);
        write(7, 9, &mut s);
        write(10, 12, &mut s);
        call(&mut s, fence()).unwrap();
        assert!(call(&mut s, verify(1, 9)).is_ok());
        let blocks = written(&d);
        d.corrupt(FILE, blocks[1].at, 0x80).unwrap();
        assert_eq!(lacking(&s), [], "{way} has not looked yet");
        let (first, times) = told(&mut s, op.clone());
        assert_eq!(lacking(&s), gone, "{way}: {first:?}");
        assert_eq!(times, gone.len(), "{way}");
        assert_eq!(shown(&s, "damaged_blocks_total"), 1.0, "{way}");
        if way == "refused install" {
            assert_eq!(first, Err(StoreError::Conflict));
        }
        let (again, times) = told(&mut s, op);
        assert_eq!((lacking(&s), times), (gone.clone(), 0), "{way}: {again:?}");
        // The next piece is news again.
        d.corrupt(FILE, blocks[0].at, 0x80).unwrap();
        let (_, times) = told(&mut s, install::copy(1, 6));
        let all = union([vec![range(1, 6)], gone].concat());
        assert_eq!((lacking(&s), times), (all, 1));
        assert_eq!(shown(&s, "damaged_blocks_total"), 2.0, "{way}");
    }
}

#[test]
fn damage_to_what_was_trimmed_meanwhile_counts_for_nothing() {
    let d = Memory::default();
    let mut s = open(&d, wide());
    write(1, 6, &mut s);
    write(7, 9, &mut s);
    call(&mut s, fence()).unwrap();
    d.corrupt(FILE, written(&d)[0].at, 0x80).unwrap();
    s.submit(install::copy(1, 6), NOW).unwrap();
    while s.step(Worker::Cold(0)) {}
    raise(&mut s, 6);
    let events = drive(&mut s);
    assert!(
        matches!(
            events.as_slice(),
            [StoreEvent::Complete { result: Err(_), .. }]
        ),
        "{events:?}"
    );
    assert_eq!(lacking(&s), []);
    assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
}

#[test]
fn the_search_for_damage_tells_of_what_nobody_knew_yet() {
    let d = Memory::default();
    let (mut s, mut now) = (open(&d, wide()), NOW);
    write(1, 6, &mut s);
    write(7, 9, &mut s);
    call(&mut s, fence()).unwrap();
    let blocks = written(&d);
    d.corrupt(FILE, blocks[1].at, 0x80).unwrap();
    now = now + DAY;
    s.advance(now, 0);
    let mut events = Vec::new();
    while s.step(Worker::Checker) {
        events.extend(drive(&mut s));
        now = now + std::time::Duration::from_secs(1);
        s.advance(now, 0);
    }
    let key = member().key;
    assert_eq!(events, [StoreEvent::Damage { key }]);
    assert_eq!(lacking(&s), [range(7, 9)]);
    // Neither the next round nor a reader says it again.
    pass(&mut s, &mut now, 8 * DAY);
    assert_eq!(shown(&s, "check_damaged_blocks_total"), 1.0);
    let read = install::copy(7, 9);
    let StoreOp::Read(read) = read else { panic!() };
    let read = StoreOp::Read(ReadOp {
        deadline: now + DAY,
        ..read
    });
    assert_eq!(told(&mut s, read).1, 0);
}

// The broken block stays where it is, and nobody misses anything of it.
#[test]
fn damage_that_was_made_good_counts_for_nothing_at_the_next_start() {
    for (is_member, header) in [(true, true), (true, false), (false, true), (false, false)] {
        let of = is_member.then(member);
        let d = Memory::default();
        let mut s = open(&d, wide());
        if is_member {
            write(1, 6, &mut s);
            write(7, 9, &mut s);
            call(&mut s, fence()).unwrap();
        } else {
            for (first, last) in [(1, 6), (7, 9)] {
                let copied = StoreOp::Install(install::page(first, last, None));
                call(&mut s, copied).unwrap();
            }
        }
        let block = &written(&d)[0];
        let at = if header {
            block.at
        } else {
            block.chunks[0].0 + 6
        };
        d.corrupt(FILE, at, 0x80).unwrap();
        let mut s = restart(s, &d);
        assert_eq!(shown(&s, "damaged_blocks_total"), 1.0);
        let gone = lacking(&s);
        assert!(!gone.is_empty() && gone.iter().all(|of| of.last() <= off(6)));
        if is_member {
            call(&mut s, fence()).unwrap();
        }
        for hole in &gone {
            let (first, last) = (hole.first().get(), hole.last().get());
            let copy = StoreOp::Install(install::page(first, last, of));
            assert!(told(&mut s, copy).0.is_ok());
        }
        assert_eq!(lacking(&s), []);
        for _ in 0..2 {
            s = restart(s, &d);
            assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
            assert_eq!(lacking(&s), []);
            let whole = StoreReply::Page(ReadPage {
                items: ReadItems::Records((1..=9).map(record).collect()),
                scanned_through: off(9),
            });
            assert_eq!(call(&mut s, install::copy(1, 9)), Ok(whole));
        }
        // What the member itself had is still gone, and it says so.
        if is_member {
            assert_eq!(lacks(&mut s), gone);
        }
    }
}

#[test]
fn what_is_only_in_memory_is_not_lacking_until_it_can_never_be_written() {
    let d = Memory::default();
    let mut s = open(&d, wide());
    let lacks = |s: &Store, through| s.lacks(member().key, &[range(1, through)]);
    assert_eq!(lacks(&s, 4), [range(1, 4)]);
    write(1, 2, &mut s);
    call(&mut s, append(3, 4)).unwrap();
    assert_eq!(lacks(&s, 4), []);
    assert_eq!(lacks(&s, 6), [range(5, 6)]);
    d.inject(Fault::DataSync);
    let _ = call(&mut s, StoreOp::Flush);
    assert_eq!(lacks(&s, 6), [range(3, 6)]);
    // Below the floor nobody asks.
    raise(&mut s, 3);
    assert_eq!(lacks(&s, 6), [range(4, 6)]);
}

// A floor says that all epochs of the shard before that one are over.
#[test]
fn nothing_is_lacking_of_an_epoch_that_is_over() {
    let d = Memory::default();
    let mut s = open(&d, wide());
    write(1, 6, &mut s);
    write(7, 9, &mut s);
    call(&mut s, fence()).unwrap();
    d.corrupt(FILE, written(&d)[1].at, 0x80).unwrap();
    assert_eq!(told(&mut s, install::copy(7, 9)).1, 1);
    let next = StoreOp::Append(Append {
        member: second(),
        required_slot: Slot(31),
        committed: off(0),
        records: (1..=3).map(later).collect(),
    });
    call(&mut s, next).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(lacking(&s), [range(7, 9)]);
    // Its node tells it again after each start.
    for _ in 0..2 {
        let floors = vec![Floor {
            key: second().key,
            trimmed: Trimmed::Through(off(1)),
        }];
        let applied = Slot(100);
        call(&mut s, StoreOp::SetFloors { applied, floors }).unwrap();
        assert_eq!(lacking(&s), []);
        assert_eq!(s.lacks(second().key, &[range(1, 4)]), [range(4, 4)]);
        s = restart(s, &d);
    }
}
