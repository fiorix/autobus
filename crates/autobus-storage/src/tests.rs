use super::*;
use autobus_core::id::*;
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, without};
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{FenceReceipt, MemberEvidence, SealAnswer, TailReport, Trimmed};
use autobus_core::store::*;
use autobus_core::time::MonoTime;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

const NOW: MonoTime = MonoTime::ZERO;
const FILE: &str = "log/p-00000001.data";

fn config() -> Config {
    Config {
        shards: 1,
        max_payload: 512,
        buffer_bytes: 8192,
        tail_bytes: 0,
        segment_bytes: 4096,
        partition_bytes: 8192,
        index_bytes: 32768,
        allocation_step: 4096,
        max_pinned_partition_bytes: Some(0),
        ..Config::default()
    }
}
// Of a store that has the ID of a new image.
fn home() -> block::Home {
    block::Home::of([0; 16])
}
fn off(n: u64) -> Offset {
    Offset::new(n).unwrap()
}
fn boot(n: u64) -> Incarnation {
    Incarnation {
        node: NodeId(1),
        generation: GenerationId([7; 16]),
        boot_slot: Slot(n),
    }
}
fn member() -> Member {
    Member {
        key: EpochKey {
            generation: boot(1).generation,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        },
        sequencer: boot(1),
        replica: boot(1),
    }
}
fn range(first: u64, last: u64) -> OffsetRange {
    OffsetRange::new(off(first), off(last)).unwrap()
}
fn record(n: u64) -> Record {
    Record::new(RecordFields {
        position: Position::new(member().key.generation, Epoch::FIRST, off(n)).unwrap(),
        queue: QueueName::new(if n.is_multiple_of(2) { "b" } else { "a" }).unwrap(),
        timestamp_ms: n * 10,
        headers: Bytes::new(),
        payload: Bytes::from(vec![n as u8; 128]),
        msg_id: n.is_multiple_of(2).then(|| Bytes::from(format!("id-{n}"))),
    })
}
fn append(first: u64, last: u64) -> StoreOp {
    StoreOp::Append(Append {
        member: member(),
        required_slot: Slot(12),
        committed: off(first - 1),
        records: (first..=last).map(record).collect(),
    })
}
fn read(through: u64) -> ReadOp {
    ReadOp {
        key: member().key,
        after: off(0),
        through: off(through),
        select: Select::Queue(QueueName::new("a").unwrap()),
        start_ms: None,
        max_items: 100,
        max_bytes: 1 << 20,
        deadline: MonoTime::from_millis(60_000),
    }
}
fn fence() -> StoreOp {
    StoreOp::Fence {
        member: member(),
        applied: Slot(30),
    }
}
fn seal() -> StoreOp {
    StoreOp::Seal { member: member() }
}
fn floor(trimmed: Trimmed) -> StoreOp {
    StoreOp::SetFloors {
        applied: Slot(10_000),
        floors: vec![Floor {
            key: member().key,
            trimmed,
        }],
    }
}
fn raise(s: &mut Store, through: u64) {
    let told = call(s, floor(Trimmed::Through(off(through))));
    assert_eq!(told, Ok(StoreReply::Done));
}
fn drive(s: &mut Store) -> Vec<StoreEvent> {
    let mut events = Vec::new();
    for _ in 0..500 {
        while let Some(e) = s.poll() {
            events.push(e);
        }
        if !s.step(Worker::Flusher) && !s.step(Worker::Cold(0)) && !s.step(Worker::Cold(1)) {
            return events;
        }
    }
    panic!("store never idle");
}
fn call(s: &mut Store, op: StoreOp) -> Result<StoreReply, StoreError> {
    match s.submit(op, NOW)? {
        Started::Ready(r) => Ok(r),
        Started::Pending(ticket) => {
            let results: Vec<_> = drive(s)
                .into_iter()
                .filter_map(|e| match e {
                    StoreEvent::Complete { ticket: t, result } if t == ticket => Some(result),
                    _ => None,
                })
                .collect();
            assert_eq!(results.len(), 1);
            results.into_iter().next().unwrap()
        }
    }
}
fn running(d: &Memory) -> Store {
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    s
}
fn reopen(s: Store, d: &Memory) -> Store {
    reopen_with(s, d, &config())
}
fn reopen_with(s: Store, d: &Memory, cfg: &Config) -> Store {
    drop(s);
    d.crash();
    if !d.is_armed() {
        inspect::foretells(d, cfg.clone());
    }
    d.open(cfg.clone()).unwrap()
}
fn restart(s: Store, d: &Memory) -> Store {
    let mut s = reopen(s, d);
    let n = s.startup().last_boot.unwrap().boot_slot.0 + 20;
    call(&mut s, StoreOp::BeginBoot(boot(n))).unwrap();
    s
}
fn report(s: &mut Store) -> TailReport {
    call(s, fence()).unwrap();
    let StoreReply::Sealed(r) = call(s, seal()).unwrap() else {
        panic!()
    };
    r
}

// What a member that knows of damage says that it lacks.
fn lacks(s: &mut Store) -> Vec<OffsetRange> {
    let said = report(s);
    assert!(!said.clean, "{said:?}");
    said.unavailable
}

#[test]
fn first_open_is_synced_before_ack_and_quiescence_orders_a_racing_append() {
    let d = Memory::default();
    let mut s = running(&d);
    assert!(matches!(
        s.submit(append(1, 1), NOW),
        Ok(Started::Pending(_))
    ));
    assert_eq!(s.poll(), None);
    assert!(s.step(Worker::Flusher));
    assert!(s.step(Worker::Flusher));
    assert_eq!(s.poll(), None);
    assert!(s.step(Worker::Flusher));
    assert!(matches!(
        s.poll(),
        Some(StoreEvent::Complete {
            result: Ok(StoreReply::Stored { .. }),
            ..
        })
    ));
    assert_eq!(s.poll(), None);
    assert_eq!(
        s.submit(append(2, 2), NOW),
        Ok(Started::Ready(StoreReply::Stored { tail: off(2) }))
    );
    s.advance(MonoTime::from_millis(1000), 200);
    assert!(drive(&mut s).contains(&StoreEvent::Durable {
        member: member(),
        through: off(2)
    }));
    s.advance(MonoTime::from_millis(30_001), 100);
    assert!(matches!(
        s.submit(append(3, 3), MonoTime::from_millis(30_002)),
        Ok(Started::Pending(_))
    ));
    drive(&mut s);
    let mut s = restart(s, &d);
    assert_eq!(s.startup().highest_slot, Slot(12));
    assert_eq!(s.startup().epochs[0].marker, Marker::Open);
    let r = report(&mut s);
    assert!(!r.clean);
    assert_eq!(r.tail, off(2));
}

#[test]
fn clean_shutdown_fence_and_verification_survive_restart() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(
        &mut s,
        StoreOp::Commit {
            member: member(),
            committed: off(3),
        },
    )
    .unwrap();
    call(&mut s, StoreOp::Drain).unwrap();
    assert!(call(&mut s, append(4, 4)).is_err());
    call(&mut s, StoreOp::Shutdown).unwrap();
    let mut s = restart(s, &d);
    assert!(s.startup().clean_shutdown);
    assert_eq!(s.startup().epochs[0].marker, Marker::Clean { tail: off(3) });
    let synced = FenceReceipt {
        key: member().key,
        member: boot(1),
        answered_by: boot(21),
        applied: Slot(30),
    };
    assert_eq!(call(&mut s, fence()), Ok(StoreReply::Fenced(synced)));
    let report1 = report(&mut s);
    assert!(report1.clean);
    assert_eq!(report1.committed, off(3));
    assert_eq!(
        report1.retained_bytes,
        (1..=3).map(|n| record(n).encoded_len() as u64).sum()
    );
    let StoreReply::Verified(receipt) = call(
        &mut s,
        StoreOp::Verify {
            key: member().key,
            decided_at: Slot(35),
            range: range(2, 3),
        },
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(receipt.holder, boot(21));
    assert_eq!(receipt.decided_at, Slot(35));
    assert_eq!(receipt.ranges, [range(2, 3)]);
    let mut s = restart(s, &d);
    // The verified decision is later than the persisted fence.
    assert_eq!(s.startup().highest_slot, receipt.decided_at);
    assert_eq!(s.startup().epochs[0].marker, Marker::Sealed);
    // The next boot answers for the fence it finds, in its own name and
    // with the slot of the sync, whatever slot it is asked with.
    let later = StoreOp::Fence {
        member: member(),
        applied: Slot(40),
    };
    let repeated = FenceReceipt {
        answered_by: boot(41),
        ..synced
    };
    assert_eq!(call(&mut s, later), Ok(StoreReply::Fenced(repeated)));
    assert_eq!(report(&mut s), report1);
}

#[test]
fn all_who_ask_for_a_fence_or_a_seal_wait_for_the_same_sync() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    let started = |s: &mut Store, op| match s.submit(op, NOW) {
        Ok(Started::Pending(ticket)) => ticket,
        other => panic!("{other:?}"),
    };
    // Goes on until one of the two is answered, which has to be both.
    let answers = |s: &mut Store, first, second| {
        let mut answers = Vec::new();
        while answers.is_empty() {
            assert!(s.step(Worker::Flusher));
            while let Some(event) = s.poll() {
                if let StoreEvent::Complete { ticket, result } = event
                    && [first, second].contains(&ticket)
                {
                    answers.push((ticket, result.unwrap()));
                }
            }
        }
        let [(one, answer), (other, same)] = &answers[..] else {
            panic!("{answers:?}")
        };
        assert_eq!((*one, *other), (first, second));
        assert_eq!(answer, same);
        answer.clone()
    };
    let first = started(&mut s, fence());
    let later = StoreOp::Fence {
        member: member(),
        applied: Slot(40),
    };
    let second = started(&mut s, later);
    // It holds from when it was asked for.
    assert_eq!(s.submit(append(2, 2), NOW), Err(StoreError::Fenced));
    let commit = StoreOp::Commit {
        member: member(),
        committed: off(1),
    };
    assert_eq!(s.submit(commit, NOW), Err(StoreError::Fenced));
    let receipt = FenceReceipt {
        key: member().key,
        member: boot(1),
        answered_by: boot(1),
        applied: Slot(30),
    };
    let fenced = Ok(StoreReply::Fenced(receipt));
    assert_eq!(Ok(answers(&mut s, first, second)), fenced);
    drive(&mut s);
    assert_eq!(call(&mut s, fence()), fenced);

    // The second one asks while the tail is written, and another epoch has
    // something to write by then.
    let first = started(&mut s, seal());
    assert!(s.step(Worker::Flusher));
    let second = started(&mut s, seal());
    let next = damage::second();
    let record = Record::new(RecordFields {
        position: Position::new(next.key.generation, next.key.epoch, off(1)).unwrap(),
        queue: QueueName::new("a").unwrap(),
        timestamp_ms: 10,
        headers: Bytes::new(),
        payload: Bytes::new(),
        msg_id: None,
    });
    let append = StoreOp::Append(Append {
        member: next,
        required_slot: Slot(31),
        committed: off(0),
        records: vec![record],
    });
    started(&mut s, append);
    let flush = started(&mut s, StoreOp::Flush);
    let StoreReply::Sealed(report) = answers(&mut s, first, second) else {
        panic!()
    };
    assert_eq!((report.tail, report.clean), (off(1), true));
    // That one is about the other epoch as well.
    let flushed = StoreEvent::Complete {
        ticket: flush,
        result: Ok(StoreReply::Done),
    };
    assert!(drive(&mut s).contains(&flushed));
}

#[test]
fn reports_that_come_together_are_handed_out_in_one_go() {
    const SHARDS: u32 = 50;
    let config = Config {
        shards: SHARDS,
        ..config()
    };
    let mut s = Memory::default().open(config).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let of = |shard| {
        let shard = ShardId(shard);
        let key = EpochKey {
            shard,
            ..member().key
        };
        Member { key, ..member() }
    };
    for shard in 0..SHARDS {
        let (member, applied) = (of(shard), Slot(30));
        call(&mut s, StoreOp::Fence { member, applied }).unwrap();
    }
    let ask = |s: &mut Store, shards: std::ops::Range<u32>| -> BTreeSet<Ticket> {
        let seals = shards.map(|shard| StoreOp::Seal { member: of(shard) });
        let started = seals.map(|seal| s.submit(seal, NOW));
        started
            .map(|started| match started {
                Ok(Started::Pending(ticket)) => ticket,
                other => panic!("{other:?}"),
            })
            .collect()
    };
    let step = |s: &mut Store| -> BTreeSet<Ticket> {
        let mut answered = BTreeSet::new();
        while answered.is_empty() {
            assert!(s.step(Worker::Flusher));
            let events = std::iter::from_fn(|| s.poll());
            answered.extend(events.filter_map(|event| match event {
                StoreEvent::Complete { ticket, result } => result.is_ok().then_some(ticket),
                _ => None,
            }));
        }
        answered
    };
    // The first one keeps the journal busy, so the others go there together.
    let first = ask(&mut s, 0..1);
    let mut others = ask(&mut s, 1..SHARDS);
    assert_eq!(step(&mut s), first);
    // By now they are on their way, and somebody else asks for the same.
    others.extend(ask(&mut s, 1..SHARDS));
    let flush = s.submit(StoreOp::Flush, NOW);
    let Ok(Started::Pending(flush)) = flush else {
        panic!("{flush:?}")
    };
    others.insert(flush);
    crate::engine::looks();
    assert_eq!(step(&mut s), others);
    // Once at each that waited.
    assert_eq!(crate::engine::looks(), SHARDS as usize);
    // And nobody is told twice.
    assert_eq!(drive(&mut s), []);
}

#[test]
fn an_epoch_does_not_come_to_rest_while_its_fence_is_synced() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    s.submit(fence(), NOW).unwrap();
    s.advance(NOW + config().quiesce_after, 0);
    drive(&mut s);
    let s = reopen(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!((found.marker, found.fenced), (Marker::Open, true));
}

#[test]
fn a_fence_that_fails_is_told_to_all_who_ask_for_it() {
    let d = Memory::default();
    let mut s = running(&d);
    d.inject(Fault::MetaSync);
    let asked: Vec<_> = (0..3).map(|_| s.submit(fence(), NOW)).collect();
    let mut failed = Vec::new();
    for event in drive(&mut s) {
        if let StoreEvent::Complete { ticket, result } = event {
            assert_eq!(result, Err(StoreError::Io));
            failed.push(Ok(Started::Pending(ticket)));
        }
    }
    assert_eq!(asked, failed);
}

#[test]
fn retry_across_disk_and_memory_compares_before_appending() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(3, 3)).unwrap();
    assert_eq!(
        call(&mut s, append(2, 4)),
        Ok(StoreReply::Stored { tail: off(4) })
    );
    assert_eq!(
        call(&mut s, append(1, 2)),
        Ok(StoreReply::Stored { tail: off(4) })
    );
    let StoreOp::Append(mut changed) = append(1, 5) else {
        panic!()
    };
    changed.records[0] = Record::new(RecordFields {
        position: record(1).position(),
        queue: record(1).queue().clone(),
        timestamp_ms: 10,
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::new(),
    });
    assert_eq!(
        call(&mut s, StoreOp::Append(changed)),
        Err(StoreError::Conflict)
    );
    assert_eq!(
        call(&mut s, append(6, 6)),
        Err(StoreError::Hole { expected: off(5) })
    );
    s.submit(append(1, 5), NOW).unwrap();
    s.submit(fence(), NOW).unwrap();
    assert_eq!(s.submit(append(5, 5), NOW), Err(StoreError::Fenced));
    assert!(drive(&mut s).iter().any(|e| matches!(
        e,
        StoreEvent::Complete {
            result: Err(StoreError::Fenced),
            ..
        }
    )));
    let mut s = restart(s, &d);
    assert!(s.startup().epochs[0].fenced);
    assert_eq!(call(&mut s, append(5, 5)), Err(StoreError::Fenced));
    assert!(!report(&mut s).clean);
}

// The tail of an epoch never falls while the process runs: a clean one stands
// for all that was taken.
#[test]
fn a_retry_that_is_compared_for_long_takes_nothing_back() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let Started::Pending(retry) = s.submit(append(2, 3), NOW).unwrap() else {
        panic!("a cold comparison is required")
    };
    // The next records come before the disk has answered.
    assert_eq!(
        s.submit(append(3, 5), NOW),
        Ok(Started::Ready(StoreReply::Stored { tail: off(5) }))
    );
    assert!(drive(&mut s).contains(&StoreEvent::Complete {
        ticket: retry,
        result: Err(StoreError::Busy),
    }));
    assert_eq!(
        call(&mut s, append(6, 6)),
        Ok(StoreReply::Stored { tail: off(6) })
    );
    let said = report(&mut s);
    assert_eq!((said.clean, said.tail), (true, off(6)));
}

// The sync at the end of a flush speaks only of the last file.
#[test]
fn a_flush_into_two_files_fails_with_the_sync_of_the_first() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(4, 18)).unwrap();
    d.inject(Fault::DataSync);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    assert!(!d.is_armed());
    let said = report(&mut s);
    assert_eq!((said.clean, said.tail), (false, off(3)));
}

#[test]
fn never_open_and_verified_idle_are_clean() {
    let d = Memory::default();
    let s = running(&d);
    let mut s = restart(s, &d);
    let empty = report(&mut s);
    assert!(empty.clean);
    assert_eq!(empty.tail, off(0));
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    s.advance(MonoTime::from_millis(30_000), 100);
    drive(&mut s);
    let mut s = restart(s, &d);
    assert_eq!(
        s.startup().epochs[0].marker,
        Marker::Quiesced { tail: off(1) }
    );
    assert!(report(&mut s).clean);
    drop(s);
    d.corrupt("meta.journal", 1, 1).unwrap();
    assert!(d.open(config()).is_err());
}

#[test]
fn failed_flush_is_permanently_dirty_including_during_seal() {
    for during_seal in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 1)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        call(&mut s, append(2, 2)).unwrap();
        d.inject(Fault::DataSync);
        if !during_seal {
            assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
            assert_eq!(call(&mut s, append(3, 3)), Err(StoreError::Dirty));
        }
        let r = report(&mut s);
        assert!(!r.clean);
        assert_eq!(r.tail, off(1));
        call(&mut s, StoreOp::Shutdown).unwrap();
        let mut s = restart(s, &d);
        assert!(!report(&mut s).clean);
    }
}

#[test]
fn tail_and_cold_pages_obey_limits() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    let expected = StoreReply::Page(ReadPage {
        items: ReadItems::Records(vec![record(1), record(3)]),
        scanned_through: off(3),
    });
    assert_eq!(
        s.submit(StoreOp::Read(read(3)), NOW),
        Ok(Started::Ready(expected.clone()))
    );
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(call(&mut s, StoreOp::Read(read(3))), Ok(expected));
    let mut op = read(3);
    op.max_bytes = 1;
    assert_eq!(
        call(&mut s, StoreOp::Read(op.clone())),
        Err(StoreError::TooLarge {
            required: record(1).encoded_len() as u64
        })
    );
    op.max_bytes = record(1).encoded_len() as u64;
    assert_eq!(
        call(&mut s, StoreOp::Read(op.clone())),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(vec![record(1)]),
            scanned_through: off(2)
        }))
    );
    op.start_ms = Some(21);
    assert_eq!(
        call(&mut s, StoreOp::Read(op.clone())),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(vec![record(3)]),
            scanned_through: off(3)
        }))
    );
    op.start_ms = None;
    op.select = Select::Ids;
    assert_eq!(
        call(&mut s, StoreOp::Read(op.clone())),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Ids(vec![IdHit {
                offset: off(2),
                queue: record(2).queue().clone(),
                msg_id: Bytes::from("id-2")
            }]),
            scanned_through: off(3)
        }))
    );
    d.inject(Fault::ShortReads { most: 0, times: 4 });
    assert_eq!(
        call(&mut s, StoreOp::Read(op)),
        Err(StoreError::Corrupt(range(1, 3)))
    );
}

#[test]
fn a_final_block_that_ends_too_early_is_torn_and_its_filling_says_nothing() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let data = d.bytes(FILE).unwrap();
    let payload = block::header_len(&data).unwrap();
    let end = damage::end(&data);
    for at in [1, payload - 1, payload + 8, end - 1, data.len() - 1] {
        let image = Memory::default();
        let mut store = running(&image);
        call(&mut store, append(1, 2)).unwrap();
        image.inject(Fault::Tear(at));
        assert!(call(&mut store, StoreOp::Flush).is_err());
        let mut store = restart(store, &image);
        let r = report(&mut store);
        assert_eq!(r.tail, off(0));
        assert!(!r.clean);
        assert!(r.beyond.is_empty());
        assert_eq!(image.bytes(FILE).unwrap().len(), 0);
    }
    d.corrupt(FILE, end, 1).unwrap();
    let mut s = restart(s, &d);
    let r = report(&mut s);
    assert_eq!((r.tail, r.unavailable), (off(2), vec![]));
    let mut op = read(2);
    op.select = Select::Ids;
    let StoreReply::Page(page) = call(&mut s, StoreOp::Read(op)).unwrap() else {
        panic!()
    };
    assert!(matches!(page.items,ReadItems::Ids(ids) if ids.len()==1 && ids[0].offset==off(2)));
}

#[test]
fn a_bad_chunk_costs_its_ids_and_does_not_hide_later_records() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(3, 4)).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    let data = d.bytes(FILE).unwrap();
    let (_, b, _) = damage::chunks(&data).swap_remove(1);
    d.corrupt(FILE, b + 8, 1).unwrap();
    let mut s = restart(s, &d);
    let r = report(&mut s);
    assert_eq!(r.tail, off(1));
    assert!(!r.clean);
    assert_eq!(r.unavailable, [range(2, 2)]);
    assert_eq!(r.beyond, [range(3, 4)]);
    let mut op = read(2);
    op.after = off(1);
    op.select = Select::Ids;
    assert_eq!(
        call(&mut s, StoreOp::Read(op)),
        Err(StoreError::Corrupt(range(2, 2)))
    );
    let mut op = read(4);
    op.after = off(2);
    assert_eq!(
        call(&mut s, StoreOp::Read(op)),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(vec![record(3)]),
            scanned_through: off(4)
        }))
    );
}

#[test]
fn invalid_header_length_and_crc_do_not_truncate_the_next_block() {
    for byte in [8, 12, 16] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 1)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        call(&mut s, append(2, 2)).unwrap();
        call(&mut s, StoreOp::Shutdown).unwrap();
        d.corrupt(FILE, byte, 0x80).unwrap();
        let mut s = restart(s, &d);
        let r = report(&mut s);
        assert_eq!(r.tail, off(0));
        assert_eq!(r.beyond, [range(2, 2)]);
        assert_eq!(r.unavailable, [range(1, 1)]);
    }
}

#[test]
fn checkpoint_rotation_survives_each_io_boundary() {
    for stop in 0..=12 {
        let d = Memory::default();
        let mut cfg = config();
        cfg.checkpoint_bytes = 1;
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        call(&mut s, append(1, 1)).unwrap();
        s.submit(fence(), NOW).unwrap();
        for _ in 0..stop {
            s.step(Worker::Flusher);
        }
        drop(s);
        d.crash();
        let mut s = d.open(cfg).unwrap();
        assert_eq!(
            s.startup().highest_slot,
            Slot(if stop >= 3 { 30 } else { 12 })
        );
        assert_eq!(s.startup().epochs[0].fenced, stop >= 3);
        call(&mut s, StoreOp::BeginBoot(boot(40))).unwrap();
        assert!(!report(&mut s).clean);
    }
}

#[test]
fn errors_before_open_sync_never_acknowledge() {
    for fault in [Fault::MetaTear(5), Fault::MetaSync] {
        let d = Memory::default();
        let mut s = running(&d);
        d.inject(fault);
        assert_eq!(call(&mut s, append(1, 1)), Err(StoreError::Io));
        assert_eq!(call(&mut s, append(1, 1)), Err(StoreError::Io));
        let s = restart(s, &d);
        assert!(s.startup().epochs.is_empty());
    }
}

#[test]
fn capacity_and_cold_slot_pressure() {
    let d = Memory::default();
    d.set_full(true);
    let mut s = running(&d);
    assert!(s.startup().full);
    assert_eq!(call(&mut s, append(1, 1)), Err(StoreError::Full));
    d.set_full(false);
    s.advance(MonoTime::from_millis(1000), 0);
    assert!(drive(&mut s).contains(&StoreEvent::Capacity { full: false }));
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let op = StoreOp::Read(read(1));
    s.submit(op.clone(), NOW).unwrap();
    let Started::Pending(second) = s.submit(op.clone(), NOW).unwrap() else {
        panic!()
    };
    assert_eq!(s.submit(op, NOW), Err(StoreError::Busy));
    while s.step(Worker::Cold(1)) {}
    assert!(matches!(s.poll(),Some(StoreEvent::Complete{ticket,..}) if ticket==second));
    drive(&mut s);
}

#[cfg(target_os = "linux")]
mod ext4 {
    use super::*;
    use crate::inspect::{Look, Repair, Report};
    use std::fs;
    use std::path::PathBuf;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::task::{Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    pub(super) struct Scratch(pub(super) PathBuf);
    impl Scratch {
        pub(super) fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../target")
                .join(format!(
                    "autobus-io-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn ext4_requires_an_explicit_safe_data_mode_for_the_right_device() {
        use std::os::unix::fs::symlink;
        let dir = Scratch::new();
        let sys = dir.0.join("block");
        let proc = dir.0.join("ext4");
        let options = proc.join("dm-3/options");
        fs::create_dir(&sys).unwrap();
        fs::create_dir_all(proc.join("dm-3")).unwrap();
        let check = || crate::linux::check_ext4(libc::makedev(253, 3), &sys, &proc);
        let err = check().unwrap_err().to_string();
        assert!(err.contains("block/253:3"));
        symlink("../../devices/virtual/block/dm-3", sys.join("253:3")).unwrap();
        let err = check().unwrap_err().to_string();
        assert!(err.contains("253:3") && err.contains("dm-3/options"));
        for mode in ["ordered", "journal"] {
            fs::write(&options, format!("rw\ndata={mode}\ncommit=30\n")).unwrap();
            check().unwrap();
        }
        for bad in [
            "rw\ncommit=30\n",
            "data=writeback",
            "data=orderedX",
            "data=ordered\ndata=writeback\n",
        ] {
            fs::write(&options, bad).unwrap();
            let err = check().unwrap_err().to_string();
            assert!(err.contains("253:3") && err.contains("dm-3/options"));
            if bad == "data=writeback" {
                assert!(err.contains(bad));
            }
        }
    }

    struct Signal(thread::Thread);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    pub(super) fn waker() -> Waker {
        Waker::from(Arc::new(Signal(thread::current())))
    }

    fn wait(s: &mut Store, op: StoreOp) -> StoreReply {
        ask(s, op).unwrap()
    }
    pub(super) fn ask(s: &mut Store, op: StoreOp) -> Result<StoreReply, StoreError> {
        let pending = match s.submit(op, NOW)? {
            Started::Ready(r) => return Ok(r),
            Started::Pending(t) => t,
        };
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            while let Some(event) = s.poll() {
                match event {
                    StoreEvent::Complete { ticket, result } => {
                        assert_eq!(ticket, pending);
                        return result;
                    }
                    StoreEvent::Fault { error, .. } => panic!("storage fault: {error:?}"),
                    _ => {}
                }
            }
            assert!(Instant::now() < until, "missing wake for {pending:?}");
            thread::park_timeout(until.saturating_duration_since(Instant::now()));
        }
    }
    struct CountWakes(std::sync::mpsc::Sender<()>);
    impl Wake for CountWakes {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
        }
    }

    #[test]
    fn threaded_panics_wake_and_complete_their_tickets() {
        let d = Memory::default();
        drop(d.open(config()).unwrap());
        let device = crate::io::Device(Arc::new(d.clone()));
        let (tx, rx) = std::sync::mpsc::channel();
        let wake = Waker::from(Arc::new(CountWakes(tx)));
        let mut s = Store::open(device, config(), None, |writer| {
            Ok(Box::new(crate::threaded::Threaded::new(writer, wake)?))
        })
        .unwrap();
        let signaled = || rx.recv_timeout(Duration::from_secs(5)).unwrap();
        for op in [StoreOp::BeginBoot(boot(1)), append(1, 1), StoreOp::Flush] {
            assert!(matches!(s.submit(op, NOW), Ok(Started::Pending(_))));
            signaled();
            let events: Vec<_> = std::iter::from_fn(|| s.poll()).collect();
            assert!(
                events
                    .iter()
                    .any(|e| matches!(e, StoreEvent::Complete { result: Ok(_), .. }))
            );
        }
        let count = CountOp {
            key: member().key,
            after: off(0),
            through: off(1),
            of: counts::all(),
            deadline: NOW,
        };
        for op in [StoreOp::Read(read(1)), StoreOp::Count(count)] {
            d.inject(Fault::ReadPanic);
            let Started::Pending(ticket) = s.submit(op, NOW).unwrap() else {
                panic!()
            };
            signaled();
            assert_eq!(
                s.poll(),
                Some(StoreEvent::Complete {
                    ticket,
                    result: Err(StoreError::Io)
                })
            );
        }
        let mut tickets = Vec::new();
        for _ in 0..2 {
            let Started::Pending(t) = s.submit(StoreOp::Read(read(1)), NOW).unwrap() else {
                panic!()
            };
            tickets.push(t);
        }
        for _ in 0..2 {
            signaled();
            let Some(StoreEvent::Complete {
                ticket,
                result: Ok(StoreReply::Page(_)),
            }) = s.poll()
            else {
                panic!()
            };
            tickets.remove(tickets.iter().position(|&t| t == ticket).unwrap());
        }
        assert!(tickets.is_empty());

        d.inject(Fault::WritePanic);
        assert!(matches!(s.submit(append(2, 2), NOW), Ok(Started::Ready(_))));
        let Started::Pending(ticket) = s.submit(StoreOp::Flush, NOW).unwrap() else {
            panic!()
        };
        signaled();
        let events: Vec<_> = std::iter::from_fn(|| s.poll()).collect();
        assert!(s.is_halted());
        assert!(events.contains(&StoreEvent::Complete {
            ticket,
            result: Err(StoreError::Io)
        }));
        assert!(events.contains(&StoreEvent::Fault {
            key: member().key,
            last_durable: off(1),
            error: StoreError::Io
        }));
    }

    #[test]
    fn a_panic_while_it_looks_for_damage_holds_that_up_for_an_hour() {
        let d = Memory::default();
        drop(d.open(config()).unwrap());
        let (tx, rx) = std::sync::mpsc::channel();
        let wake = Waker::from(Arc::new(CountWakes(tx)));
        let device = crate::io::Device(Arc::new(d.clone()));
        let mut s = Store::open(device, config(), None, |writer| {
            Ok(Box::new(crate::threaded::Threaded::new(writer, wake)?))
        })
        .unwrap();
        let settle = |s: &mut Store, now| {
            s.advance(now, 0);
            while rx.recv_timeout(Duration::from_millis(300)).is_ok() {
                while s.poll().is_some() {}
            }
        };
        for op in [StoreOp::BeginBoot(boot(1)), append(1, 1), StoreOp::Flush] {
            assert!(matches!(s.submit(op, NOW), Ok(Started::Pending(_))));
            settle(&mut s, NOW);
        }
        let checked = |s: &Store| super::numbers::shown(s, "checked_bytes_total");
        let hours = |n: u64| NOW + Duration::from_secs(n * 3600);
        d.inject(Fault::ReadPanic);
        settle(&mut s, hours(24));
        assert!(!d.is_armed() && checked(&s) == 0.0);
        settle(&mut s, hours(25));
        assert!(checked(&s) == 4096.0 && !s.is_halted());
    }

    // With the threads that a node has, on a disk.
    #[test]
    fn ext4_is_read_through_for_damage_by_a_thread_of_its_own() {
        use super::numbers::shown;
        use std::os::unix::fs::FileExt;
        let dir = Scratch::new();
        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let start = || {
            lock.start(NodeId(1), lock.store_id(), config(), waker())
                .unwrap()
        };
        let mut s = start();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        s.advance(NOW, 0);
        for first in [1, 4, 7] {
            wait(&mut s, append(first, first + 2));
            wait(&mut s, StoreOp::Flush);
        }
        let file = fs::OpenOptions::new().write(true).open(dir.0.join(FILE));
        file.unwrap().write_all_at(&[0x55], 4096).unwrap();
        let mut now = NOW + Duration::from_secs(24 * 3600);
        s.advance(now, 0);
        let until = Instant::now() + Duration::from_secs(10);
        // Three blocks, and one of them twice.
        let mut told = Vec::new();
        while shown(&s, "checked_bytes_total") < 4.0 * 4096.0 {
            assert!(Instant::now() < until, "nobody was woken");
            thread::park_timeout(until.saturating_duration_since(Instant::now()));
            told.extend(std::iter::from_fn(|| s.poll()));
            now = now + Duration::from_secs(1);
            s.advance(now, 0);
        }
        let key = member().key;
        assert_eq!(told, [StoreEvent::Damage { key }]);
        assert_eq!(s.lacks(key, &[]), [range(4, 6)]);
        assert_eq!(shown(&s, "check_damaged_blocks_total"), 1.0);
        let missing = StoreOp::Read(ReadOp {
            select: Select::Copy,
            deadline: now + Duration::from_secs(60),
            ..read(9)
        });
        let Started::Pending(_) = s.submit(missing, now).unwrap() else {
            panic!()
        };
        // Nobody waits for the one that is reading then.
        s.advance(now + Duration::from_secs(8 * 24 * 3600), 0);
        drop(s);
    }

    #[test]
    fn ext4_gets_the_space_of_what_is_trimmed_back() {
        let dir = Scratch::new();
        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let start = || {
            lock.start(NodeId(1), lock.store_id(), config(), waker())
                .unwrap()
        };
        let mut s = start();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        for first in [1, 4, 7] {
            wait(&mut s, append(first, first + 2));
            wait(&mut s, StoreOp::Flush);
        }
        let names = || {
            let files = fs::read_dir(dir.0.join("log")).unwrap();
            let names = files.map(|file| file.unwrap().file_name().into_string().unwrap());
            names.collect::<std::collections::BTreeSet<_>>()
        };
        assert!(names().contains("p-00000001.data"), "{:?}", names());
        // Whoever has a file open keeps its space.
        let open = || {
            let files = fs::read_dir("/proc/self/fd").unwrap();
            let files = files.filter_map(|file| fs::read_link(file.ok()?.path()).ok());
            let ours = files.filter(|path| path.starts_with(&dir.0));
            let gone = ours.filter(|path| path.to_string_lossy().ends_with("(deleted)"));
            gone.count()
        };
        wait(&mut s, floor(Trimmed::Through(off(9))));
        let until = Instant::now() + Duration::from_secs(10);
        let mut now = 0;
        while names().iter().any(|name| name.starts_with("p-")) || open() > 0 {
            assert!(Instant::now() < until, "{:?}", names());
            // The last one is closed for its age.
            now += 3_600_000;
            s.advance(MonoTime::from_millis(now), 0);
            while s.poll().is_some() {}
            thread::sleep(Duration::from_millis(5));
        }
        while s.pin_usage() != PinUsage::default() {
            assert!(Instant::now() < until, "{:?}", s.pin_usage());
            while s.poll().is_some() {}
            thread::sleep(Duration::from_millis(5));
        }
        drop(s);
        let mut s = start();
        let found = &s.startup().epochs[0];
        assert_eq!((found.floor, found.durable), (off(9), off(9)));
        wait(&mut s, StoreOp::BeginBoot(boot(2)));
        assert_eq!(s.startup().highest_slot, Slot(10_000));
    }

    // A pipe nobody has open at the other end keeps the call that opens it
    // in the kernel, as a disk does that has stopped answering.
    fn hang(path: &std::path::Path) {
        let pipe = path.with_extension("pipe");
        if !pipe.exists() {
            crate::linux::mkfifo(&pipe).unwrap();
        }
        fs::rename(path, path.with_extension("aside")).unwrap();
        fs::hard_link(pipe, path).unwrap();
    }

    #[test]
    fn a_read_that_never_returns_shows_and_holds_up_nobody() {
        hanging(|_, journal, s| {
            hang(journal);
            s.submit(append(2, 2), NOW).unwrap();
            (StoreOp::Flush, [false, true, true])
        });
    }

    #[test]
    fn what_the_flusher_reads_counts_apart_from_the_readers() {
        hanging(|records, _, s| {
            wait(s, fence());
            wait(s, seal());
            hang(records);
            // It compares the copy with what is there.
            let copy = StoreOp::Install(install::page(1, 2, Some(member())));
            (copy, [true, true, false])
        });
    }

    // A read hangs, and then the flusher does with what `then` asks for.
    // The three are writes, reads and the journal.
    fn hanging(
        then: impl FnOnce(&std::path::Path, &std::path::Path, &mut Store) -> (StoreOp, [bool; 3]),
    ) {
        let dir = Scratch::new();
        let (records, journal) = (dir.0.join(FILE), dir.0.join("meta.journal"));
        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let mut s = lock
            .start(NodeId(1), lock.store_id(), config(), waker())
            .unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        wait(&mut s, append(1, 1));
        wait(&mut s, StoreOp::Flush);

        // All are let go when the test is through, or when it is stuck
        // itself.
        let (through, waited) = std::sync::mpsc::channel::<()>();
        let pipes = [&records, &journal].map(|path| path.with_extension("pipe"));
        thread::spawn(move || {
            let _ = waited.recv_timeout(Duration::from_secs(10));
            for pipe in pipes {
                let end = fs::OpenOptions::new().read(true).write(true).open(pipe);
                std::mem::forget(end);
            }
        });
        let begun = Instant::now();
        let owed = |s: &Store| {
            let work = s.disks();
            [work.writes, work.reads, work.journal].map(|work| work.owes())
        };
        let owes = |s: &mut Store, expected| {
            while owed(s) != expected {
                assert!(begun.elapsed() < Duration::from_secs(5));
                thread::yield_now();
            }
            // Longer than any call takes that does return.
            thread::sleep(Duration::from_millis(50));
            for ms in 1..100 {
                assert_eq!(owed(s), expected);
                s.advance(MonoTime::from_millis(ms), 0);
                assert_eq!(s.poll(), None);
            }
            assert!(begun.elapsed() < Duration::from_secs(5));
        };
        assert_eq!(owed(&s), [false; 3]);
        hang(&records);
        let Ok(Started::Pending(reading)) = s.submit(StoreOp::Read(read(1)), NOW) else {
            panic!()
        };
        owes(&mut s, [false, true, false]);
        // The flusher still looks at the space that is left. That is no
        // answer to the read.
        let before = s.disks();
        for sec in 1..=3 {
            let looked = s.disks().writes;
            s.advance(MonoTime::from_millis(sec * 1_000), 0);
            while s.disks().writes.finished == looked.finished || s.disks().writes.owes() {
                assert!(begun.elapsed() < Duration::from_secs(5));
                thread::yield_now();
            }
            thread::sleep(Duration::from_millis(20));
            assert_eq!(s.poll(), None);
        }
        assert_eq!(s.disks().reads, before.reads);
        // The flusher finds the file as it was.
        fs::rename(records.with_extension("aside"), &records).unwrap();
        let (op, expected) = then(&records, &journal, &mut s);
        let Ok(Started::Pending(writing)) = s.submit(op, NOW) else {
            panic!()
        };
        owes(&mut s, expected);
        // Taken or refused, but at once.
        let asked = Instant::now();
        let _ = s.submit(append(3, 3), NOW);
        assert!(asked.elapsed() < Duration::from_secs(1));

        drop(through);
        let mut failed = Vec::new();
        while failed.len() < 2 {
            if let Some(StoreEvent::Complete { ticket, result }) = s.poll() {
                assert_eq!(result, Err(StoreError::Io));
                failed.push(ticket);
            }
            assert!(begun.elapsed() < Duration::from_secs(8));
        }
        assert!(failed.contains(&reading) && failed.contains(&writing));
        drop(s);
    }

    // Others write to this disk while the test runs, so leave them a
    // margin.
    #[test]
    fn the_headroom_ends_where_the_disk_counts_as_full() {
        const MARGIN: u64 = 256 << 20;
        let headroom = |reserve_pct, meta_reserve| {
            let dir = Scratch::new();
            let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
            let config = Config {
                reserve_pct,
                meta_reserve,
                ..config()
            };
            let d = lock.device(config).unwrap();
            let left = d.headroom().unwrap();
            assert!(d.full(left.saturating_add(MARGIN), false).unwrap());
            assert_eq!(
                d.full(left.saturating_sub(MARGIN), false).unwrap(),
                left == 0
            );
            left
        };
        assert!(headroom(0, 0) > 0);
        assert_eq!(headroom(0, u64::MAX / 2), 0);
    }

    #[test]
    fn a_partition_follows_the_real_disk_when_no_size_is_given() {
        let dir = Scratch::new();
        let stats = crate::linux::fstatfs(&fs::File::open(&dir.0).unwrap()).unwrap();
        let disk = stats.f_blocks * stats.f_frsize as u64;
        let partition = (disk / 64).clamp(4096, 8 << 30);
        let index = (partition / 8).clamp(256 << 20, 1 << 30);

        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let cfg = Config {
            partition_bytes: 0,
            index_bytes: 0,
            ..config()
        };
        let mut s = lock
            .start(NodeId(1), lock.store_id(), cfg, waker())
            .unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        s.set_pins(Slot(12), vec![member().key], vec![]).unwrap();
        wait(&mut s, append(1, 1));
        assert_eq!(s.pin_usage().reserved_bytes, partition + index);
    }

    #[test]
    fn each_sync_is_timed_for_the_disk_that_it_is_of() {
        let dir = Scratch::new();
        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let mut s = lock
            .start(NodeId(1), lock.store_id(), config(), waker())
            .unwrap();
        let syncs = |s: &Store| {
            let page = numbers::page(s);
            let of = |disk| {
                let name = format!("autobus_store_{disk}_sync_seconds");
                (page[&format!("{name}_count")], page[&format!("{name}_sum")])
            };
            [of("data"), of("journal")]
        };
        let [data, journal] = syncs(&s);
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        let [data_1, journal_1] = syncs(&s);
        assert_eq!(data_1, data);
        assert!(journal_1.0 > journal.0 && journal_1.1 > journal.1);
        wait(&mut s, append(1, 1));
        wait(&mut s, StoreOp::Flush);
        let [data_2, journal_2] = syncs(&s);
        assert!(data_2.0 > data.0 && data_2.1 > data.1);
        assert!(journal_2.0 > journal_1.0);
        // The thread that read it tells how much it keeps.
        let kept = |s: &Store| numbers::page(s)["autobus_store_memory_bytes{pool=\"read\"}"];
        assert_eq!(kept(&s), 0.0);
        wait(&mut s, StoreOp::Read(read(1)));
        assert!(kept(&s) >= 4096.0);
    }

    #[test]
    fn a_partition_can_have_a_size_that_is_no_multiple_of_a_block() {
        let dir = Scratch::new();
        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let cfg = Config {
            partition_bytes: 8192 + 100,
            allocation_step: 16384,
            ..config()
        };
        let mut s = lock
            .start(NodeId(1), lock.store_id(), cfg, waker())
            .unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        for n in 1..=3 {
            wait(&mut s, append(n, n));
            wait(&mut s, StoreOp::Flush);
        }
        let len = |part| {
            dir.0
                .join(partition::data_path(part))
                .metadata()
                .unwrap()
                .len()
        };
        assert_eq!((len(1), len(2)), (8192, 4096));
    }

    #[test]
    fn drop_joins_pending_reads_and_restart_releases_unused_space() {
        use std::os::unix::fs::MetadataExt;
        let dir = Scratch::new();
        let lock = StoreLock::create(&dir.0, None, NodeId(1), false).unwrap();
        let cfg = Config {
            allocation_step: 8192,
            ..config()
        };
        let mut s = lock
            .start(NodeId(1), lock.store_id(), cfg.clone(), waker())
            .unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        wait(&mut s, append(1, 1));
        wait(&mut s, StoreOp::Flush);
        for _ in 0..2 {
            assert!(matches!(
                s.submit(StoreOp::Read(read(1)), NOW),
                Ok(Started::Pending(_))
            ));
        }
        drop(s);
        let s = lock
            .start(NodeId(1), lock.store_id(), cfg, waker())
            .unwrap();
        assert_eq!(s.startup().epochs[0].durable, off(1));
        let meta = dir.0.join(FILE).metadata().unwrap();
        assert_eq!(meta.len(), 4096);
        assert_eq!(meta.blocks() * 512, meta.len());
    }

    #[test]
    fn a_join_locks_both_directories_before_admission_and_keeps_the_pair_on_retry() {
        let dir = Scratch::new();
        let data = dir.0.join("data");
        let meta = dir.0.join("metadata");
        let other = dir.0.join("other");
        let held = ProvisionLock::acquire(&data, Some(&meta), false).unwrap();
        assert_eq!(held.meta_dir(), meta.canonicalize().unwrap());
        assert!(!data.join("store.id").exists());
        assert!(!meta.join("meta.journal").exists());
        fs::write(held.meta_dir().join("node.key"), b"same key").unwrap();
        assert!(ProvisionLock::acquire(&data, None, false).is_err());
        assert!(ProvisionLock::acquire(&other, Some(&meta), false).is_err());
        assert!(StoreLock::create(&data, None, NodeId(9), false).is_err());
        drop(held);
        assert!(ProvisionLock::acquire(&data, Some(&other), false).is_err());
        let retry = ProvisionLock::acquire(&data, None, false).unwrap();
        assert_eq!(
            fs::read(retry.meta_dir().join("node.key")).unwrap(),
            b"same key"
        );
        let store = retry.create(NodeId(7)).unwrap();
        let id = store.store_id();
        assert_eq!(store.node_id(), NodeId(7));
        assert!(ProvisionLock::acquire(&data, None, false).is_err());
        assert!(ProvisionLock::acquire(&other, Some(&meta), false).is_err());
        assert!(StoreLock::open(&data, None, false).is_err());
        fs::write(meta.join("node.json"), b"published").unwrap();
        drop(store);
        assert!(ProvisionLock::acquire(&data, None, false).is_err());
        let store = StoreLock::open(&data, None, false).unwrap();
        assert_eq!(store.store_id(), id);
        assert_eq!(store.node_id(), NodeId(7));
    }

    #[test]
    fn interrupted_init_replaces_only_empty_store_files_and_preserves_the_key() {
        for split in [true, false] {
            let dir = Scratch::new();
            let data = dir.0.join("data");
            let separate = dir.0.join("meta");
            let meta = split.then_some(separate.as_path());
            let old = StoreLock::create(&data, meta, NodeId(9), false).unwrap();
            let first = old.store_id();
            let root = old.meta_dir().to_owned();
            fs::write(root.join("node.key"), b"preserve").unwrap();
            fs::create_dir(root.join("registry")).unwrap();
            fs::write(root.join("registry/snapshot"), b"snapshot").unwrap();
            drop(old);
            assert!(StoreLock::create(&data, meta, NodeId(1), false).is_err());
            let id = data.join("store.id");
            let journal = root.join("meta.journal");
            let initial = fs::read(&journal).unwrap();
            for len in [None, Some(0), Some(5), Some(29)] {
                if let Some(len) = len {
                    fs::write(&id, &fs::read(&id).unwrap()[..len]).unwrap();
                    fs::write(&journal, &initial[..len]).unwrap();
                }
                let retry = ProvisionLock::acquire(&data, None, false).unwrap();
                let lock = retry.create(NodeId(1)).unwrap();
                assert_ne!(lock.store_id(), first);
                assert_eq!(fs::read(&journal).unwrap(), initial);
                assert_eq!(fs::read(root.join("node.key")).unwrap(), b"preserve");
                assert_eq!(
                    fs::read(root.join("registry/snapshot")).unwrap(),
                    b"snapshot"
                );
            }
            let lock = StoreLock::open(&data, meta, false).unwrap();
            let mut store = lock
                .start(NodeId(1), lock.store_id(), config(), waker())
                .unwrap();
            assert!(store.startup().last_boot.is_none());
            wait(&mut store, StoreOp::BeginBoot(boot(1)));
            drop(store);
            drop(lock);
            let before = fs::read(&journal).unwrap();
            assert!(ProvisionLock::acquire(&data, meta, false).is_err());
            assert_eq!(fs::read(&journal).unwrap(), before);
        }
    }

    #[test]
    fn a_start_on_a_disk_leaves_what_another_version_wrote_as_it_is() {
        let dir = Scratch::new();
        let (data, meta) = (dir.0.join("data"), dir.0.join("metadata"));
        let lock = StoreLock::create(&data, Some(&meta), NodeId(1), false).unwrap();
        let start = || lock.start(NodeId(1), lock.store_id(), config(), waker());
        let mut s = start().unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        for first in [1, 4, 7] {
            wait(&mut s, append(first, first + 2));
            wait(&mut s, StoreOp::Flush);
        }
        drop(s);
        // The first file is as it should be, but for bytes that a start cuts
        // off.
        let first = data.join("log/p-00000001.data");
        let mut bytes = fs::read(&first).unwrap();
        bytes.resize(bytes.len() + 4096, 0);
        fs::write(&first, bytes).unwrap();
        let last = data.join("log/p-00000002.data");
        let ours = fs::read(&last).unwrap();
        let mut bytes = ours.clone();
        format::reseal(lock.store_id(), &mut bytes, |head| {
            head[..8].copy_from_slice(b"ABDATA05")
        });
        fs::write(&last, bytes).unwrap();

        let before = everything(&dir.0);
        let said = start().map(drop).unwrap_err().to_string();
        assert!(everything(&dir.0) == before);
        assert!(said.contains("p-00000002.data") && said.contains("ABDATA05"));
        for look in [Look::Headers, Look::Records] {
            let error = lock.inspect(config(), look).unwrap_err();
            assert_eq!(error.to_string(), said);
        }
        assert!(everything(&dir.0) == before);
        fs::write(&last, ours).unwrap();
        assert_eq!(start().unwrap().startup().epochs[0].durable, off(9));
    }

    // Not even one that was never used, as this build cannot tell.
    #[test]
    fn an_unfinished_store_of_another_format_is_not_replaced() {
        let dir = Scratch::new();
        drop(StoreLock::create(&dir.0, None, NodeId(1), false).unwrap());
        let journal = dir.0.join("meta.journal");
        let mut bytes = fs::read(&journal).unwrap();
        bytes[..8].copy_from_slice(b"ABMETA01");
        fs::write(&journal, &bytes).unwrap();
        let error = ProvisionLock::acquire(&dir.0, None, false).map(drop);
        let said = error.unwrap_err().to_string();
        for part in ["meta.journal", "ABMETA01", "ABMETA06"] {
            assert!(said.contains(part), "{said}");
        }
        assert_eq!(fs::read(&journal).unwrap(), bytes);
    }

    #[test]
    fn refuses_publication_after_acquire_and_occupied_or_ambiguous_layouts() {
        use std::os::unix::fs::symlink;
        let dir = Scratch::new();
        let data = &dir.0;
        let provision = ProvisionLock::acquire(data, None, false).unwrap();
        fs::write(data.join("node.json"), b"").unwrap();
        assert!(provision.create(NodeId(1)).is_err());
        assert!(!data.join("store.id").exists());
        fs::remove_file(data.join("node.json")).unwrap();
        for name in ["node.json", "store.id", "log", "meta.journal"] {
            let path = data.join(name);
            symlink(data.join("absent"), &path).unwrap();
            assert!(ProvisionLock::acquire(data, None, false).is_err());
            fs::remove_file(path).unwrap();
        }
        for name in [
            "foreign",
            "store.id",
            "meta.journal",
            "meta.checkpoint",
            "meta.head",
        ] {
            let path = data.join(name);
            fs::write(&path, b"foreign content").unwrap();
            assert!(ProvisionLock::acquire(data, None, false).is_err());
            assert_eq!(fs::read(&path).unwrap(), b"foreign content");
            fs::remove_file(path).unwrap();
        }
        fs::create_dir(data.join("log")).unwrap();
        fs::write(data.join(FILE), b"payload").unwrap();
        assert!(ProvisionLock::acquire(data, None, false).is_err());
        assert_eq!(fs::read(data.join(FILE)).unwrap(), b"payload");
    }

    #[test]
    fn the_identity_of_a_store_has_its_format() {
        let dir = Scratch::new();
        let data = &dir.0;
        let path = data.join("store.id");
        drop(StoreLock::create(data, None, NodeId(1), false).unwrap());
        let mut bytes = b"ABSTORE1".to_vec();
        bytes.extend([2, 1, 0, 0, 0, 0, 0, 0]);
        bytes.extend([7; 16]);
        bytes.extend(0xd30c_681f_u32.to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        let lock = StoreLock::open(data, None, false).unwrap();
        assert_eq!((lock.node_id(), lock.store_id()), (NodeId(258), [7; 16]));
        drop(lock);
        // One that is of another version can have any length.
        for len in [8, 36, 60] {
            let mut other = bytes.clone();
            other[7] = b'2';
            other.resize(len, 9);
            fs::write(&path, &other).unwrap();
            for error in [
                StoreLock::open(data, None, false).map(drop).unwrap_err(),
                ReadLock::open(data, None).map(drop).unwrap_err(),
                ProvisionLock::acquire(data, None, false)
                    .map(drop)
                    .unwrap_err(),
            ] {
                let said = error.to_string();
                for part in ["store.id", "ABSTORE2", "ABSTORE1"] {
                    assert!(said.contains(part), "{said}");
                }
            }
            assert_eq!(fs::read(&path).unwrap(), other);
        }
    }

    #[test]
    fn a_conflicting_identity_or_aliased_file_stops_recreation_before_any_unlink() {
        let dir = Scratch::new();
        let data = &dir.0;
        let id = data.join("store.id");
        let journal = data.join("meta.journal");
        let lock = StoreLock::create(data, None, NodeId(1), false).unwrap();
        drop(lock);
        let bytes = fs::read(&id).unwrap();
        let initial = fs::read(&journal).unwrap();
        for len in [33, 36] {
            let mut damaged = bytes[..len].to_vec();
            damaged[32] ^= 1;
            fs::write(&id, &damaged).unwrap();
            assert!(ProvisionLock::acquire(data, None, false).is_err());
            assert_eq!(fs::read(&id).unwrap(), damaged);
            assert_eq!(fs::read(&journal).unwrap(), initial);
        }
        fs::write(&id, &bytes).unwrap();
        let held = ProvisionLock::acquire(data, None, false).unwrap();
        fs::hard_link(&journal, data.join("node.key")).unwrap();
        assert!(held.create(NodeId(2)).is_err());
        assert_eq!(fs::read(&id).unwrap(), bytes);
        assert_eq!(fs::read(&journal).unwrap(), initial);
        assert_eq!(fs::read(data.join("node.key")).unwrap(), initial);
    }

    #[test]
    fn interrupted_pairing_needs_the_right_explicit_metadata_path() {
        use std::os::unix::ffi::OsStrExt;
        for name in ["meta.ref", "meta.ref.tmp"] {
            let dir = Scratch::new();
            let data = dir.0.join("data");
            let meta = dir.0.join("metadata");
            let other = dir.0.join("another");
            fs::create_dir(&data).unwrap();
            fs::create_dir(&meta).unwrap();
            fs::create_dir(&other).unwrap();
            let canonical = meta.canonicalize().unwrap();
            let bytes = canonical.as_os_str().as_bytes();
            fs::write(data.join(name), &bytes[..bytes.len() - 1]).unwrap();
            assert!(ProvisionLock::acquire(&data, None, false).is_err());
            assert!(ProvisionLock::acquire(&data, Some(&other), false).is_err());
            let lock = ProvisionLock::acquire(&data, Some(&meta), false).unwrap();
            assert_eq!(lock.meta_dir(), canonical);
            assert_eq!(fs::read(data.join("meta.ref")).unwrap(), bytes);
            assert!(!data.join("meta.ref.tmp").exists());
            drop(lock);
            assert_eq!(
                ProvisionLock::acquire(&data, None, false)
                    .unwrap()
                    .meta_dir(),
                canonical
            );
        }
    }

    #[test]
    fn separate_metadata_and_duplicate_owners() {
        let dir = Scratch::new();
        let data = dir.0.join("data");
        let meta = dir.0.join("metadata");
        let lock = StoreLock::create(&data, Some(&meta), NodeId(1), false).unwrap();
        let id = lock.store_id();
        assert_eq!(lock.node_id(), NodeId(1));
        assert!(StoreLock::open(&data, None, false).is_err());
        assert!(StoreLock::create(&dir.0.join("another"), Some(&meta), NodeId(1), false).is_err());
        assert!(lock.start(NodeId(1), [0; 16], config(), waker()).is_err());
        assert!(lock.start(NodeId(2), id, config(), waker()).is_err());
        drop(lock);
        assert!(StoreLock::open(&data, Some(&data), false).is_err());
        let lock = StoreLock::open(&data, None, false).unwrap();
        assert_eq!(lock.meta_dir(), meta.canonicalize().unwrap());
        let store = lock.start(NodeId(1), id, config(), waker()).unwrap();
        assert!(lock.start(NodeId(1), id, config(), waker()).is_err());
        drop(lock);
        assert!(StoreLock::open(&data, None, false).is_err());
        drop(store);
        fs::write(data.join("store.id"), b"invalid").unwrap();
        assert!(StoreLock::open(&data, None, false).is_err());
    }

    // Every name below a directory, with its bytes and the time and place of
    // its last change.
    fn everything(dir: &std::path::Path) -> BTreeMap<PathBuf, (Vec<u8>, [i64; 4])> {
        use std::os::unix::fs::MetadataExt;
        let mut all = BTreeMap::new();
        let mut dirs = vec![dir.to_path_buf()];
        while let Some(path) = dirs.pop() {
            let info = fs::symlink_metadata(&path).unwrap();
            let bytes = if info.is_dir() {
                let below = fs::read_dir(&path).unwrap();
                dirs.extend(below.map(|below| below.unwrap().path()));
                Vec::new()
            } else {
                fs::read(&path).unwrap()
            };
            let change = [
                info.ctime(),
                info.ctime_nsec(),
                info.ino() as i64,
                info.blocks() as i64,
            ];
            all.insert(path, (bytes, change));
        }
        all
    }

    // Lets nobody write there, or lets them again.
    fn allow_writes(dir: &std::path::Path, allow: bool) {
        use std::os::unix::fs::PermissionsExt;
        for path in everything(dir).into_keys() {
            let mode = match (path.is_dir(), allow) {
                (true, true) => 0o700,
                (true, false) => 0o500,
                (false, true) => 0o600,
                (false, false) => 0o400,
            };
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        }
    }

    #[test]
    fn a_look_into_directories_changes_nothing_and_foretells_the_start() {
        let dir = Scratch::new();
        let (data, meta) = (dir.0.join("data"), dir.0.join("metadata"));
        let lock = StoreLock::create(&data, Some(&meta), NodeId(1), false).unwrap();
        let id = lock.store_id();
        let mut s = lock.start(NodeId(1), id, config(), waker()).unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        for n in 1..=3 {
            wait(&mut s, append(n, n));
            wait(&mut s, StoreOp::Flush);
        }
        drop((s, lock));
        // As if the last write of each had not got to its end.
        let journal = meta.join("meta.journal");
        let mut bytes = fs::read(&journal).unwrap();
        bytes.extend_from_slice(&crate::journal::MAGIC);
        fs::write(&journal, bytes).unwrap();
        let file = data.join("log/p-00000002.data");
        let mut bytes = fs::read(&file).unwrap();
        let len = bytes.len() as u64;
        bytes.resize(bytes.len() + 4096, 0);
        fs::write(&file, bytes).unwrap();

        allow_writes(&dir.0, false);
        let before = everything(&dir.0);
        let look = |look| {
            let lock = ReadLock::open(&data, None)?;
            assert_eq!((lock.node_id(), lock.store_id()), (NodeId(1), id));
            assert_eq!(lock.meta_dir(), meta.canonicalize()?);
            lock.inspect(config(), look)
        };
        let quick = look(Look::Headers);
        let full = look(Look::Records);
        let after = everything(&dir.0);
        allow_writes(&dir.0, true);
        assert!(after == before);
        let (quick, full) = (quick.unwrap(), full.unwrap());
        let checked = full.checked.clone().unwrap();
        let without = Report {
            checked: None,
            ..full.clone()
        };
        assert_eq!(quick, without);
        assert_eq!(quick.journal_cut, 8);
        let cut = Repair::CutFile {
            part: 2,
            from: len + 4096,
            to: len,
        };
        assert!(checked.repairs.contains(&cut), "{:?}", checked.repairs);

        // One who holds it alone sees the same.
        let before = everything(&dir.0);
        let lock = StoreLock::open(&data, None, false).unwrap();
        let alone = [Look::Headers, Look::Records].map(|look| lock.inspect(config(), look));
        assert!(everything(&dir.0) == before);
        assert_eq!(alone.map(|report| report.unwrap()), [quick, full]);
        let s = lock.start(NodeId(1), id, config(), waker()).unwrap();
        assert_eq!(s.startup(), &checked.startup);
        assert_eq!(fs::metadata(&file).unwrap().len(), len);
    }

    #[test]
    fn one_who_holds_the_store_alone_sees_what_any_look_sees_and_can_start_it() {
        let dir = Scratch::new();
        for (name, apart) in [("one", false), ("two", true)] {
            let (data, meta) = (dir.0.join(name), dir.0.join(format!("{name}-meta")));
            let meta = apart.then_some(meta.as_path());
            let lock = StoreLock::create(&data, meta, NodeId(1), false).unwrap();
            let id = lock.store_id();
            drop(lock);
            // Never used, then after a run that broke off, then after one
            // that ended.
            for run in 0..3 {
                let looks = [Look::Headers, Look::Records];
                let lock = ReadLock::open(&data, None).unwrap();
                let any = looks.map(|look| lock.inspect(config(), look).unwrap());
                drop(lock);
                let before = everything(&dir.0);
                let lock = StoreLock::open(&data, None, false).unwrap();
                let alone = looks.map(|look| lock.inspect(config(), look).unwrap());
                assert!(everything(&dir.0) == before);
                assert_eq!(alone, any);
                assert_eq!(any[0].clean_shutdown, run == 2);

                let mut s = lock.start(NodeId(1), id, config(), waker()).unwrap();
                let error = lock.inspect(config(), Look::Headers).unwrap_err();
                assert_eq!(error.to_string(), "store already running");
                wait(&mut s, StoreOp::BeginBoot(boot(1 + run)));
                match run {
                    0 => {
                        wait(&mut s, append(1, 3));
                        wait(&mut s, StoreOp::Flush);
                    }
                    _ => drop(wait(&mut s, StoreOp::Shutdown)),
                }
                drop(s);
                let report = lock.inspect(config(), Look::Records).unwrap();
                assert_eq!(report.last_boot, Some(boot(1 + run)));
            }
        }
    }

    #[test]
    fn a_look_and_a_node_keep_out_of_the_way_of_each_other() {
        let dir = Scratch::new();
        let (data, meta) = (dir.0.join("data"), dir.0.join("metadata"));
        let kind = |found: std::io::Result<ReadLock>| found.map(drop).map_err(|e| e.kind());
        let busy = Err(std::io::ErrorKind::WouldBlock);
        let lock = StoreLock::create(&data, Some(&meta), NodeId(1), false).unwrap();
        assert_eq!(kind(ReadLock::open(&data, None)), busy);
        drop(lock);
        // Two can look, and as long as one does, no node starts.
        let one = ReadLock::open(&data, Some(&meta)).unwrap();
        let two = ReadLock::open(&data, None).unwrap();
        drop(one);
        assert!(StoreLock::open(&data, None, false).is_err());
        two.inspect(config(), Look::Records).unwrap();
        drop(two);
        assert!(ReadLock::open(&data, Some(&data)).is_err());
        // Each of the two directories is enough to keep one of them out.
        for dir in [&data, &meta] {
            let other = fs::File::open(dir.join("lock")).unwrap();
            other.try_lock().unwrap();
            assert_eq!(kind(ReadLock::open(&data, None)), busy);
            drop(other);
            let look = ReadLock::open(&data, None).unwrap();
            let other = fs::File::open(dir.join("lock")).unwrap();
            assert!(other.try_lock().is_err());
            drop(look);
        }

        // It makes no lock file where one is missing, and then it can only
        // say afterwards that a node has started, also if that has ended.
        for (dir, ended) in [(&data, true), (&data, false), (&meta, true), (&meta, false)] {
            let lock = dir.join("lock");
            fs::remove_file(&lock).unwrap();
            let look = ReadLock::open(&data, None).unwrap();
            look.inspect(config(), Look::Records).unwrap();
            look.check().unwrap();
            assert!(!lock.exists());
            let owner = fs::File::create(&lock).unwrap();
            owner.try_lock().unwrap();
            let owner = (!ended).then_some(owner);
            // It can have taken away what the look was about to read.
            let journal = meta.join("meta.journal");
            fs::rename(&journal, meta.join("away")).unwrap();
            let looked = look.inspect(config(), Look::Records).map(drop);
            fs::rename(meta.join("away"), &journal).unwrap();
            for result in [looked, look.check()] {
                let error = result.unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
                let dir = dir.canonicalize().unwrap();
                let expected = format!("a node was started on {} meanwhile", dir.display());
                assert_eq!(error.to_string(), expected);
            }
            drop(owner);
        }
        // One that is held keeps nobody out any more once another is in its
        // place.
        let look = ReadLock::open(&data, None).unwrap();
        for dir in [&data, &meta] {
            fs::remove_file(dir.join("lock")).unwrap();
        }
        drop(StoreLock::open(&data, None, false).unwrap());
        assert!(look.check().is_err());
    }

    #[test]
    fn repaired_ranges_survive_direct_io_rotation_and_mixed_format_restart() {
        let dir = Scratch::new();
        let data = &dir.0;
        let lock = StoreLock::create(data, None, NodeId(1), false).unwrap();
        let id = lock.store_id();
        let mut s = lock.start(NodeId(1), id, config(), waker()).unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        wait(&mut s, append(1, 3));
        wait(&mut s, fence());
        wait(&mut s, seal());
        for (a, b) in [(22, 50), (4, 21)] {
            let op = StoreOp::Install(install::page(a, b, Some(member())));
            assert!(matches!(wait(&mut s,op), StoreReply::Verified(r) if r.ranges == [range(a,b)]));
        }
        wait(&mut s, StoreOp::Shutdown);
        drop(s);
        drop(lock);
        let lock = StoreLock::open(data, None, false).unwrap();
        let mut s = lock.start(NodeId(1), id, config(), waker()).unwrap();
        assert_eq!(s.startup().highest_slot, Slot(42));
        assert_eq!(s.startup().epochs[0].durable, off(3));
        assert_eq!(s.startup().copies[0].range, range(4, 50));
        wait(&mut s, StoreOp::BeginBoot(boot(43)));
        let page = wait(&mut s, install::copy(1, 50));
        assert_eq!(
            page,
            StoreReply::Page(ReadPage {
                items: ReadItems::Records((1..=50).map(record).collect()),
                scanned_through: off(50),
            })
        );
        assert!(
            matches!(wait(&mut s,verify(1,50)), StoreReply::Verified(r) if r.holder == boot(43))
        );
    }

    #[test]
    fn aligned_write_restart_and_cold_read() {
        use std::os::unix::fs::MetadataExt;
        let dir = Scratch::new();
        let data = &dir.0;
        let lock = StoreLock::create(data, None, NodeId(1), false).unwrap();
        let id = lock.store_id();
        let mut cfg = config();
        cfg.checkpoint_bytes = 1;
        cfg.allocation_step = 8192;
        let mut s = lock.start(NodeId(1), id, cfg.clone(), waker()).unwrap();
        wait(&mut s, StoreOp::BeginBoot(boot(1)));
        wait(&mut s, append(1, 3));
        wait(&mut s, StoreOp::Flush);
        let meta = data.join(FILE).metadata().unwrap();
        assert_eq!(meta.len(), 4096);
        assert!(meta.blocks() * 512 >= 8192);
        let pins = StoreOp::SetPins {
            applied: Slot(12),
            unresolved: vec![member().key],
            capped: vec![],
        };
        assert_eq!(s.submit(pins, NOW), Ok(Started::Ready(StoreReply::Done)));
        let allocation = || {
            [FILE.to_string(), index::path(1)]
                .iter()
                .map(|name| data.join(name).metadata().unwrap().blocks() * 512)
                .sum::<u64>()
        };
        assert_eq!(s.pin_usage().pinned_partition_bytes, allocation());
        let expected = wait(&mut s, StoreOp::Read(read(3)));
        wait(&mut s, StoreOp::Shutdown);
        assert_eq!(s.pin_usage().reserved_bytes, 0);
        assert_eq!(s.pin_usage().pinned_partition_bytes, allocation());
        let meta = data.join(FILE).metadata().unwrap();
        assert_eq!(meta.blocks() * 512, meta.len());
        drop(s);
        drop(lock);
        let head = data.join("meta.head");
        assert!(!head.try_exists().unwrap());
        fs::write(&head, b"obsolete").unwrap();
        let lock = StoreLock::open(data, None, false).unwrap();
        let mut s = lock.start(NodeId(1), id, cfg, waker()).unwrap();
        assert!(s.startup().clean_shutdown);
        wait(&mut s, StoreOp::BeginBoot(boot(21)));
        wait(&mut s, fence());
        let StoreReply::Sealed(r) = wait(&mut s, seal()) else {
            panic!()
        };
        assert!(r.clean);
        assert_eq!(r.tail, off(3));
        assert_eq!(wait(&mut s, StoreOp::Read(read(3))), expected);
        wait(&mut s, StoreOp::Shutdown);
        assert_eq!(fs::read(head).unwrap(), b"obsolete");
    }
}

#[test]
fn invalid_index_falls_back_and_restart_rebuilds_the_segment_and_footer() {
    let image = Memory::default();
    let mut s = running(&image);
    call(&mut s, append(1, 4)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let name = index::path(1);
    let original = image.bytes(&name).unwrap();
    assert_eq!(&original[..8], b"ABIDX003");
    image.corrupt(&name, 40, 1).unwrap();
    let expected = StoreReply::Page(ReadPage {
        items: ReadItems::Records(vec![record(1), record(3)]),
        scanned_through: off(4),
    });
    assert_eq!(call(&mut s, StoreOp::Read(read(4))), Ok(expected.clone()));
    call(&mut s, StoreOp::Shutdown).unwrap();
    let n = original.len();
    assert_eq!(&image.bytes(&name).unwrap()[n..n + 8], b"ABFILE02");
    image.corrupt(&name, n + 20, 1).unwrap();
    let mut s = restart(s, &image);
    let rebuilt = image.bytes(&name).unwrap();
    assert_eq!(rebuilt[..n], original);
    assert_eq!(&rebuilt[n..n + 8], b"ABFILE02");
    assert_eq!(call(&mut s, StoreOp::Read(read(4))), Ok(expected));
    let mut absent = read(4);
    absent.select = Select::Queue(QueueName::new("absent").unwrap());
    assert_eq!(
        call(&mut s, StoreOp::Read(absent)),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(vec![]),
            scanned_through: off(4),
        }))
    );
}

#[test]
fn split_flush_keeps_the_latest_whole_block_hot_and_backpressures() {
    let image = Memory::default();
    let mut cfg = config();
    cfg.tail_bytes = 4096;
    let mut s = image.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    call(&mut s, append(1, 24)).unwrap();
    assert!(matches!(
        s.submit(StoreOp::Flush, NOW),
        Ok(Started::Pending(_))
    ));
    assert_eq!(
        s.submit(append(25, 48), NOW),
        Ok(Started::Ready(StoreReply::Stored { tail: off(48) }))
    );
    assert_eq!(s.submit(append(49, 60), NOW), Err(StoreError::Busy));
    let events = drive(&mut s);
    let durable: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            StoreEvent::Durable { through, .. } => Some(*through),
            _ => None,
        })
        .collect();
    assert_eq!(durable, [off(24), off(48)]);
    assert_eq!(image.bytes(FILE).unwrap().len(), 8192);
    assert!(image.bytes(&partition::data_path(2)).is_some());
    let mut tail = read(48);
    tail.after = off(46);
    assert!(matches!(
        s.submit(StoreOp::Read(tail), NOW),
        Ok(Started::Ready(_))
    ));
    let mut op = read(48);
    op.after = off(22);
    let expected = StoreReply::Page(ReadPage {
        items: ReadItems::Records((23..=47).step_by(2).map(record).collect()),
        scanned_through: off(48),
    });
    assert_eq!(
        call(&mut s, StoreOp::Read(op.clone())),
        Ok(expected.clone())
    );
    call(&mut s, StoreOp::Shutdown).unwrap();
    let mut s = restart(s, &image);
    assert_eq!(s.startup().epochs[0].durable, off(48));
    assert_eq!(call(&mut s, StoreOp::Read(op)), Ok(expected));
}

#[test]
fn ambiguous_progress_fails_queued_work_and_stops_the_writer() {
    for fault in [Fault::MetaTear(35), Fault::MetaSync] {
        let image = Memory::default();
        let mut s = running(&image);
        call(&mut s, append(1, 2)).unwrap();
        image.inject(fault);
        let Started::Pending(t) = s.submit(StoreOp::Flush, NOW).unwrap() else {
            panic!()
        };
        let Started::Pending(f) = s.submit(fence(), NOW).unwrap() else {
            panic!()
        };
        let mut failed: Vec<_> = drive(&mut s)
            .into_iter()
            .filter_map(|e| match e {
                StoreEvent::Complete {
                    ticket,
                    result: Err(StoreError::Io),
                } => Some(ticket),
                StoreEvent::Fault { .. } | StoreEvent::Halted => None,
                _ => panic!("unexpected success {e:?}"),
            })
            .collect();
        failed.sort();
        assert_eq!(failed, [t, f]);
        assert_eq!(call(&mut s, StoreOp::Shutdown), Err(StoreError::Io));
        let mut s = restart(s, &image);
        assert!(!s.startup().epochs[0].fenced);
        assert!(!report(&mut s).clean);
    }
}

#[test]
fn damaged_journal_length_cannot_erase_an_open_marker() {
    let image = Memory::default();
    let mut s = running(&image);
    let at = image.bytes("meta.journal").unwrap().len();
    call(&mut s, append(1, 1)).unwrap();
    drop(s);
    image.corrupt("meta.journal", at + 20, 1).unwrap();
    image.crash();
    assert!(image.open(config()).is_err());
}

#[test]
fn verified_suffix_survives_lost_progress_as_evidence_of_damage() {
    let image = Memory::default();
    let mut s = running(&image);
    call(&mut s, append(1, 2)).unwrap();
    image.inject(Fault::MetaSync);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    let mut s = restart(s, &image);
    assert_eq!(s.startup().epochs[0].durable, off(2));
    call(&mut s, fence()).unwrap();
    let verify = StoreOp::Verify {
        key: member().key,
        decided_at: Slot(35),
        range: range(2, 2),
    };
    assert!(matches!(call(&mut s, verify), Ok(StoreReply::Verified(_))));
    image.corrupt(FILE, 0, 1).unwrap();
    let mut s = restart(s, &image);
    let r = report(&mut s);
    assert!(!r.clean);
    assert_eq!(r.tail, Offset::ZERO);
    assert_eq!(r.unavailable, [range(1, 2)]);
}

#[test]
fn hot_and_mixed_scans_match_disk_at_every_item_and_byte_boundary() {
    let image = Memory::default();
    let mut s = running(&image);
    call(&mut s, append(1, 8)).unwrap();
    let mut ops = Vec::new();
    for select in [read(8).select, Select::Ids] {
        for max_bytes in [1, 21, 22, 42, record(1).encoded_len() as u64, 500, 1000] {
            for max_items in [1, 2, 3, 4] {
                ops.push(StoreOp::Read(ReadOp {
                    select: select.clone(),
                    max_bytes,
                    max_items,
                    ..read(8)
                }));
            }
        }
    }
    let results = |s: &mut Store| ops.iter().map(|op| call(s, op.clone())).collect::<Vec<_>>();
    let hot = results(&mut s);
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(results(&mut s), hot);
    let mut mixed = running(&Memory::default());
    call(&mut mixed, append(1, 3)).unwrap();
    call(&mut mixed, StoreOp::Flush).unwrap();
    call(&mut mixed, append(4, 8)).unwrap();
    assert_eq!(results(&mut mixed), hot);
}

#[test]
fn timer_cuts_a_segment_then_closes_the_partition_without_a_new_store() {
    let image = Memory::default();
    let mut cfg = config();
    cfg.segment_bytes = 8192;
    cfg.partition_age = Duration::from_secs(15);
    let mut s = image.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    call(&mut s, append(1, 2)).unwrap();
    s.advance(MonoTime::from_millis(1000), 100);
    assert!(drive(&mut s).contains(&StoreEvent::Durable {
        member: member(),
        through: off(2)
    }));
    assert_eq!(
        block::header(home(), &image.bytes(FILE).unwrap())
            .unwrap()
            .estimate,
        1000
    );
    let name = index::path(1);
    assert!(image.bytes(&name).is_none());
    s.advance(MonoTime::from_millis(11_000), 90);
    drive(&mut s);
    let segment = image.bytes(&name).unwrap();
    assert_eq!(&segment[..8], b"ABIDX003");
    s.advance(MonoTime::from_millis(16_000), 80);
    drive(&mut s);
    assert_eq!(
        &image.bytes(&name).unwrap()[segment.len()..segment.len() + 8],
        b"ABFILE02"
    );
    call(&mut s, append(3, 4)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let data = image.bytes(&partition::data_path(2)).unwrap();
    assert_eq!(block::header(home(), &data).unwrap().estimate, 16000);
}

// What every block on the disk is stamped with, in the order they were
// written.
fn stamps(image: &Memory) -> Vec<u64> {
    let mut stamps = Vec::new();
    for data in (1..).map_while(|part| image.bytes(&partition::data_path(part))) {
        let mut at = 0;
        while let Some(header) = data
            .get(at..)
            .and_then(|bytes| block::header(home(), bytes))
        {
            stamps.push(header.estimate);
            at += header.address.len as usize;
        }
    }
    stamps
}

#[test]
fn a_tick_that_comes_late_moves_no_stamp_back() {
    let image = Memory::default();
    let mut s = running(&image);
    let store = |s: &mut Store, op, at, registry_ms| {
        s.advance(MonoTime::from_millis(at), registry_ms);
        call(s, op).unwrap();
        call(s, StoreOp::Flush).unwrap();
    };
    store(&mut s, append(1, 1), 0, 100_000);
    // A minute goes by without a word of the registry's time, and then
    // comes a tick of one second.
    store(&mut s, append(2, 2), 60_000, 100_000);
    store(&mut s, append(3, 3), 60_000, 101_000);
    store(&mut s, append(4, 4), 61_500, 101_000);
    // One that is ahead of what was guessed counts.
    store(&mut s, append(5, 5), 62_000, 170_000);
    // The next process starts its clock anew, and may hear of an earlier
    // time than the last one did.
    let mut s = restart(s, &image);
    let mut next = member();
    next.key.epoch = Epoch::new(2).unwrap();
    next.replica = boot(21);
    let first = Record::new(RecordFields {
        position: Position::new(next.key.generation, next.key.epoch, off(1)).unwrap(),
        queue: QueueName::new("a").unwrap(),
        timestamp_ms: 10,
        headers: Bytes::new(),
        payload: Bytes::new(),
        msg_id: None,
    });
    let op = StoreOp::Append(Append {
        member: next,
        required_slot: Slot(40),
        committed: Offset::ZERO,
        records: vec![first],
    });
    store(&mut s, op, 500, 101_000);
    assert_eq!(
        stamps(&image),
        [100_000, 160_000, 160_000, 161_500, 170_000, 170_500]
    );
}

// Whoever asks takes what is in front of the first record that is missing
// here, and goes to another store for the rest.
#[test]
fn a_hole_and_the_damage_behind_it_are_named_at_once() {
    let d = Memory::default();
    let mut s = running(&d);
    for n in 0..3 {
        call(&mut s, append(4 * n + 1, 4 * n + 4)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    // The second block is gone when the store starts, and the third one
    // is damaged while it runs.
    d.corrupt(FILE, 4096, 0xff).unwrap();
    let mut s = restart(s, &d);
    let beyond = &s.startup().epochs[0].beyond;
    assert_eq!(beyond, &[range(9, 12)]);
    d.corrupt(&partition::data_path(2), 300, 0xff).unwrap();
    call(&mut s, fence()).unwrap();
    assert_eq!(
        call(&mut s, StoreOp::Read(read(12))),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(vec![record(1), record(3)]),
            scanned_through: off(4),
        }))
    );
    // A read has its answer without a look at the block behind the hole.
    let behind = ReadOp {
        after: off(4),
        ..read(12)
    };
    let gap = Err(StoreError::Unavailable(range(5, 8)));
    assert_eq!(call(&mut s, StoreOp::Read(behind)), gap);
    let verify = StoreOp::Verify {
        key: member().key,
        decided_at: Slot(35),
        range: range(1, 12),
    };
    let both = Err(StoreError::Corrupt(range(5, 9)));
    assert_eq!(call(&mut s, verify), both);
}

#[test]
fn a_start_takes_the_time_from_a_block_whose_journal_record_is_lost() {
    let image = Memory::default();
    let mut s = running(&image);
    call(&mut s, append(1, 1)).unwrap();
    s.advance(NOW, 100_000);
    // The power goes after the block is on the disk and before the
    // journal says so.
    image.inject(Fault::MetaSync);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    let mut s = restart(s, &image);
    assert_eq!(s.startup().epochs[0].durable, off(1));
    let first = Append {
        member: Member {
            key: EpochKey {
                epoch: Epoch::new(2).unwrap(),
                ..member().key
            },
            sequencer: boot(21),
            replica: boot(21),
        },
        required_slot: Slot(40),
        committed: Offset::ZERO,
        records: vec![Record::new(RecordFields {
            position: Position::new(member().key.generation, Epoch::new(2).unwrap(), off(1))
                .unwrap(),
            queue: QueueName::new("a").unwrap(),
            timestamp_ms: 10,
            headers: Bytes::new(),
            payload: Bytes::new(),
            msg_id: None,
        })],
    };
    call(&mut s, StoreOp::Append(first)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(stamps(&image), [100_000, 100_000]);
}

// The store alone knows of both: the check that found all intact, and the
// read that found it damaged a moment later.
#[test]
fn damage_that_is_found_first_takes_a_waiting_receipt_back() {
    // The writer is busy with something else, or at the receipt already.
    for writer_is_busy in [true, false] {
        let d = Memory::default();
        let mut s = running(&d);
        for n in [1, 5] {
            call(&mut s, append(n, n + 3)).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        call(&mut s, fence()).unwrap();
        call(&mut s, seal()).unwrap();
        if writer_is_busy {
            s.advance(MonoTime::from_millis(5_000), 1);
        }
        let checks = [range(1, 4), range(5, 8)].map(|range| {
            let op = StoreOp::Verify {
                key: member().key,
                decided_at: Slot(35),
                range,
            };
            let Ok(Started::Pending(ticket)) = s.submit(op, NOW) else {
                panic!()
            };
            ticket
        });
        while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
        assert_eq!(s.poll(), None);
        d.corrupt(FILE, 300, 0xff).unwrap();
        let Ok(Started::Pending(found)) = s.submit(StoreOp::Read(read(4)), NOW) else {
            panic!()
        };
        while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
        let damaged = Err(StoreError::Corrupt(range(1, 1)));
        let mut results: BTreeMap<_, _> = drive(&mut s)
            .into_iter()
            .filter_map(|event| match event {
                StoreEvent::Complete { ticket, result } => Some((ticket, result)),
                _ => None,
            })
            .collect();
        assert_eq!(results.remove(&found), Some(damaged.clone()));
        assert_eq!(results.remove(&checks[0]), Some(damaged));
        // What the damage does not touch stands.
        let other = results.remove(&checks[1]);
        assert!(matches!(other, Some(Ok(StoreReply::Verified(_)))));
    }
}

#[test]
fn failed_partition_is_never_reused_by_another_epoch() {
    let image = Memory::default();
    let mut s = running(&image);
    call(&mut s, append(1, 1)).unwrap();
    image.inject(Fault::Tear(300));
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    let mut other = member();
    other.key.epoch = Epoch::new(2).unwrap();
    let r = Record::new(RecordFields {
        position: Position::new(other.key.generation, other.key.epoch, off(1)).unwrap(),
        queue: QueueName::new("a").unwrap(),
        timestamp_ms: 10,
        headers: Bytes::new(),
        payload: Bytes::new(),
        msg_id: None,
    });
    let op = StoreOp::Append(Append {
        member: other,
        required_slot: Slot(17),
        committed: off(1),
        records: vec![r],
    });
    call(&mut s, op).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    let s = restart(s, &image);
    assert_eq!(s.startup().highest_slot, Slot(17));
    let epochs = &s.startup().epochs;
    assert!(!epochs[0].clean);
    assert_eq!(epochs[0].durable, Offset::ZERO);
    assert!(epochs[1].clean);
    assert_eq!(epochs[1].saved_commit, off(1));
    assert_eq!(image.bytes(&partition::data_path(2)).unwrap().len(), 4096);
}

#[test]
fn observed_damage_withdraws_a_clean_seal_and_the_next_one_names_it() {
    let image = Memory::default();
    let mut s = running(&image);
    assert!(image.open(config()).is_err());
    call(&mut s, append(1, 2)).unwrap();
    assert!(report(&mut s).clean);
    let data = image.bytes(FILE).unwrap();
    image
        .corrupt(FILE, damage::chunks(&data)[0].1 + 8, 1)
        .unwrap();
    let error = StoreError::Corrupt(range(1, 1));
    assert_eq!(call(&mut s, StoreOp::Read(read(2))), Err(error));
    let live = report(&mut s);
    assert!(!live.clean);
    assert_eq!(live.unavailable, [range(1, 1)]);
    assert_eq!(live.beyond, [range(2, 2)]);
    let mut s = restart(s, &image);
    assert_eq!(report(&mut s), live);
}

#[test]
fn shutdown_waiting_for_an_earlier_flush_inherits_the_failure() {
    let image = Memory::default();
    let mut s = running(&image);
    assert_eq!(call(&mut s, StoreOp::Flush), Ok(StoreReply::Done));
    call(&mut s, append(1, 1)).unwrap();
    image.inject(Fault::DataSync);
    for op in [StoreOp::Flush, StoreOp::Flush, StoreOp::Shutdown] {
        assert!(matches!(s.submit(op, NOW), Ok(Started::Pending(_))));
    }
    let events = drive(&mut s);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(
                e,
                StoreEvent::Complete {
                    result: Err(StoreError::Io),
                    ..
                }
            ))
            .count(),
        3
    );
    let s = restart(s, &image);
    assert!(!s.startup().clean_shutdown);
    assert!(!s.startup().epochs[0].clean);
}

#[test]
fn same_block_can_hold_multiple_epochs_and_sorted_queue_runs() {
    let image = Memory::default();
    let mut s = running(&image);
    let mut other = member();
    other.key.epoch = Epoch::new(2).unwrap();
    let second: Vec<_> = (1..=2)
        .map(|n| {
            Record::new(RecordFields {
                position: Position::new(other.key.generation, other.key.epoch, off(n)).unwrap(),
                queue: QueueName::new("a").unwrap(),
                timestamp_ms: n,
                headers: Bytes::new(),
                payload: Bytes::from_static(b"p"),
                msg_id: None,
            })
        })
        .collect();
    let op = StoreOp::Append(Append {
        member: other,
        required_slot: Slot(54),
        committed: off(2),
        records: second.clone(),
    });
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, op).unwrap();
    call(&mut s, append(3, 4)).unwrap();
    call(&mut s, StoreOp::Drain).unwrap();
    assert_eq!(call(&mut s, append(5, 5)), Err(StoreError::Stale));
    call(&mut s, StoreOp::Shutdown).unwrap();
    let data = image.bytes(FILE).unwrap();
    let header = block::header(home(), &data).unwrap();
    assert_eq!(header.epochs.len(), 2);
    assert_eq!(damage::chunks(&data).len(), 3);
    let mut s = restart(s, &image);
    assert_eq!(s.startup().highest_slot, Slot(54));
    assert!(s.startup().epochs.iter().all(|e| e.clean));
    let op = ReadOp {
        key: other.key,
        ..read(2)
    };
    assert_eq!(
        call(&mut s, StoreOp::Read(op)),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(second),
            scanned_through: off(2),
        }))
    );
    assert_eq!(
        call(&mut s, StoreOp::Read(read(4))),
        Ok(StoreReply::Page(ReadPage {
            items: ReadItems::Records(vec![record(1), record(3)]),
            scanned_through: off(4),
        }))
    );
}

#[test]
fn reserve_stops_admission_but_drains_both_buffers() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    let Started::Pending(_) = s.submit(StoreOp::Flush, NOW).unwrap() else {
        panic!()
    };
    call(&mut s, append(2, 2)).unwrap();
    d.set_full(true);
    let events = drive(&mut s);
    assert!(events.contains(&StoreEvent::Capacity { full: true }));
    assert!(events.contains(&StoreEvent::Durable {
        member: member(),
        through: off(1)
    }));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, StoreEvent::Fault { .. }))
    );
    assert_eq!(call(&mut s, append(3, 3)), Err(StoreError::Full));
    call(&mut s, StoreOp::Shutdown).unwrap();
    let mut s = restart(s, &d);
    let r = report(&mut s);
    assert!(r.clean);
    assert_eq!(r.tail, off(2));

    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    d.inject(Fault::NoSpace);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Full));
    assert!(!report(&mut s).clean);
}

#[test]
fn index_errors_cannot_fail_a_flush_or_clean_shutdown() {
    for during_flush in [true, false] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 2)).unwrap();
        if during_flush {
            d.inject(Fault::IndexWrite);
        }
        call(&mut s, StoreOp::Flush).unwrap();
        if !during_flush {
            d.inject(Fault::IndexWrite);
        }
        call(&mut s, StoreOp::Shutdown).unwrap();
        let path = index::path(1);
        assert_eq!(d.bytes(&path).unwrap().is_empty(), during_flush);
        let expected = d.bytes(FILE).unwrap();
        let mut s = restart(s, &d);
        assert!(s.startup().clean_shutdown);
        assert!(s.startup().epochs[0].clean);
        assert_eq!(d.bytes(FILE).unwrap(), expected);
        assert!(!d.bytes(&path).unwrap().is_empty());
        assert!(matches!(
            call(&mut s, StoreOp::Read(read(2))),
            Ok(StoreReply::Page(_))
        ));
    }
}

#[test]
fn only_short_journal_tails_are_torn() {
    use crate::io::Backend;
    const LOG: &str = "meta.journal";
    for at in [0, 4, 20, 27, 35, 60] {
        for fault in [Fault::MetaTear(at), Fault::MetaZeros(at)] {
            let d = Memory::default();
            let mut s = running(&d);
            let before = d.bytes(LOG).unwrap();
            d.inject(fault);
            assert_eq!(call(&mut s, append(1, 1)), Err(StoreError::Io));
            drop(s);
            d.crash();
            let after = d.bytes(LOG).unwrap();
            if fault == Fault::MetaTear(at) {
                assert_eq!(after.len(), before.len() + at);
                let s = d.open(config()).unwrap();
                assert!(s.startup().epochs.is_empty());
                assert_eq!(d.bytes(LOG).unwrap(), before);
            } else {
                assert!(after.len() > before.len() + at);
                assert!(d.open(config()).err().unwrap().to_string().contains(LOG));
                assert_eq!(d.bytes(LOG).unwrap(), after);
            }
        }
    }
    let d = Memory::default();
    let mut s = running(&d);
    let at = d.bytes(LOG).unwrap().len();
    call(&mut s, append(1, 1)).unwrap();
    drop(s);
    for (i, b) in d.bytes(LOG).unwrap().into_iter().enumerate().skip(at) {
        d.corrupt(LOG, i, b).unwrap();
    }
    d.crash();
    assert!(d.open(config()).err().unwrap().to_string().contains(LOG));

    let d = Memory::default();
    drop(running(&d));
    d.write_meta(LOG, &[0xee; 64], true).unwrap();
    d.sync_data(LOG).unwrap();
    d.crash();
    assert!(d.open(config()).err().unwrap().to_string().contains(LOG));
}

#[test]
fn unreadable_probe_and_body_preserve_later_blocks() {
    for bad in [0, 4096] {
        let d = Memory::default();
        let cfg = Config {
            buffer_bytes: 32768,
            segment_bytes: 16384,
            partition_bytes: 32768,
            index_bytes: 65536,
            ..config()
        };
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        call(&mut s, append(1, 35)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        let len = d.bytes(FILE).unwrap().len();
        assert!(len > 4096);
        call(&mut s, append(36, 37)).unwrap();
        call(&mut s, StoreOp::Shutdown).unwrap();
        drop(s);
        d.crash();
        d.inject(Fault::ReadError(bad));
        let mut s = d.open(cfg).unwrap();
        let e = &s.startup().epochs[0];
        assert!(!e.clean);
        assert_eq!(e.durable, off(0));
        assert_eq!(e.unavailable, [range(1, 35)]);
        assert_eq!(e.beyond, [range(36, 37)]);
        assert_eq!(d.bytes(FILE).unwrap().len(), len + 4096);
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        let r = report(&mut s);
        assert_eq!(r.beyond, [range(36, 37)]);
        let op = ReadOp {
            after: off(35),
            ..read(37)
        };
        assert!(matches!(
            call(&mut s, StoreOp::Read(op)),
            Ok(StoreReply::Page(_))
        ));
    }
}

#[test]
fn rescanned_prefix_survives_later_damage_without_a_receipt() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    d.inject(Fault::MetaSync);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    drop(s);
    d.crash();
    let s = d.open(config()).unwrap();
    assert_eq!(s.startup().epochs[0].durable, off(2));
    let data = d.bytes(FILE).unwrap();
    d.corrupt(FILE, damage::chunks(&data)[0].1 + 8, 1).unwrap();
    let s = restart(s, &d);
    let e = &s.startup().epochs[0];
    assert!(!e.clean);
    assert_eq!(e.unavailable, [range(1, 1)]);
    assert_eq!(e.beyond, [range(2, 2)]);
    assert_eq!(d.bytes(FILE).unwrap().len(), data.len());
}

fn verify(first: u64, last: u64) -> StoreOp {
    StoreOp::Verify {
        key: member().key,
        decided_at: Slot(35),
        range: range(first, last),
    }
}

#[test]
fn receipt_alone_proves_the_lost_suffix_beyond_a_gap() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(2, 2)).unwrap();
    d.inject(Fault::MetaSync);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    d.corrupt(FILE, 0, 1).unwrap();
    let mut s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].durable, off(0));
    assert_eq!(s.startup().epochs[0].beyond, [range(2, 2)]);
    call(&mut s, fence()).unwrap();
    assert!(matches!(
        call(&mut s, verify(2, 2)),
        Ok(StoreReply::Verified(_))
    ));
    d.corrupt(FILE, 4096, 1).unwrap();
    let s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].unavailable, [range(1, 2)]);
}

#[test]
fn full_length_torn_block_discards_even_an_intact_chunk() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let bytes = d.bytes(FILE).unwrap();
    let list = block::header_len(&bytes).unwrap();
    let (_, first_chunk, _) = damage::chunks(&bytes).remove(0);
    for at in [0, list, first_chunk, damage::end(&bytes) - 1] {
        assert_ne!(bytes[at], 0);
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 2)).unwrap();
        d.inject(Fault::DataTear(at));
        assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
        assert_eq!(d.bytes(FILE).unwrap().len(), bytes.len());
        let s = restart(s, &d);
        let e = &s.startup().epochs[0];
        assert_eq!(e.durable, off(0));
        assert!(e.beyond.is_empty());
        assert!(!e.clean);
        assert!(d.bytes(FILE).unwrap().is_empty());
    }
}

#[test]
fn crash_at_every_flush_seal_and_shutdown_boundary() {
    for op in [StoreOp::Flush, fence(), StoreOp::Shutdown] {
        for stop in 0..80 {
            let d = Memory::default();
            let cfg = Config {
                allocation_step: 8192,
                ..config()
            };
            let mut s = d.open(cfg.clone()).unwrap();
            call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
            call(&mut s, append(1, 2)).unwrap();
            s.submit(op.clone(), NOW).unwrap();
            let mut fenced = false;
            let mut durable = false;
            let mut done = false;
            for _ in 0..stop {
                assert!(s.step(Worker::Flusher));
                while let Some(event) = s.poll() {
                    match event {
                        StoreEvent::Complete {
                            result: Ok(StoreReply::Fenced(_)),
                            ..
                        } => {
                            fenced = true;
                            s.submit(seal(), NOW).unwrap();
                        }
                        StoreEvent::Durable { through, .. } => {
                            assert_eq!(through, off(2));
                            durable = true;
                        }
                        StoreEvent::Complete {
                            result: Ok(StoreReply::Sealed(r)),
                            ..
                        } => {
                            assert!(r.clean && fenced);
                            assert_eq!(r.tail, off(2));
                            done = true;
                        }
                        StoreEvent::Complete {
                            result: Ok(StoreReply::Done),
                            ..
                        } => done = true,
                        other => panic!("unexpected event {other:?}"),
                    }
                }
                if done {
                    break;
                }
            }
            drop(s);
            d.crash();
            // Inspect the persistent prefix before startup can repair it.
            let j = journal::scan(&d).unwrap();
            let saved = &j.state.epochs[&member().key];
            if durable || done {
                assert_eq!(saved.tail, off(2));
                assert_eq!(j.state.confirmed[&1], 4096);
            }
            if saved.tail != off(0) {
                assert_eq!(d.bytes(FILE).unwrap().len(), 4096);
            }
            if j.state.clean {
                assert!(
                    d.bytes(&index::path(1))
                        .unwrap()
                        .windows(8)
                        .any(|b| b == b"ABFILE02")
                );
            }
            let s = d.open(cfg).unwrap();
            let e = &s.startup().epochs[0];
            assert!(e.unavailable.is_empty());
            if fenced {
                assert!(e.fenced);
            }
            if e.clean || durable || done {
                assert_eq!(e.durable, off(2));
            }
            match e.marker {
                Marker::Open => assert!(!e.clean),
                Marker::Sealed => assert!(e.clean && e.fenced && op == fence()),
                Marker::Clean { tail } => {
                    assert!(s.startup().clean_shutdown && e.clean && op == StoreOp::Shutdown);
                    assert_eq!(tail, off(2));
                }
                other => panic!("unexpected marker {other:?}"),
            }
            if done {
                assert_eq!(e.clean, op != StoreOp::Flush);
                break;
            }
            assert!(stop < 79, "operation did not finish");
        }
    }
}

#[test]
fn verify_waits_for_its_journal_sync_and_halt_spares_sealed_epochs() {
    for fault in [Fault::MetaSync, Fault::MetaTear(5), Fault::DirectorySync] {
        let d = Memory::default();
        let mut cfg = config();
        if fault == Fault::DirectorySync {
            cfg.checkpoint_bytes = 1;
        }
        let mut s = d.open(cfg).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        call(&mut s, append(1, 2)).unwrap();
        assert!(report(&mut s).clean);
        d.inject(fault);
        let Started::Pending(ticket) = s.submit(verify(1, 2), NOW).unwrap() else {
            panic!()
        };
        while s.step(Worker::Cold(0)) {}
        assert_eq!(s.poll(), None);
        assert!(s.step(Worker::Flusher));
        assert_eq!(s.poll(), None);
        if fault != Fault::MetaTear(5) {
            assert!(s.step(Worker::Flusher));
            assert_eq!(s.poll(), None);
        }
        assert_eq!(
            drive(&mut s),
            [
                StoreEvent::Complete {
                    ticket,
                    result: Err(StoreError::Io)
                },
                StoreEvent::Halted
            ]
        );
        assert!(s.is_halted());
        let s = restart(s, &d);
        assert!(s.startup().epochs[0].clean);
    }
}

#[test]
fn verify_refuses_unflushed_missing_and_corrupt_offsets() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(2, 2)).unwrap();
    call(&mut s, fence()).unwrap();
    assert_eq!(
        call(&mut s, verify(1, 2)),
        Err(StoreError::Unavailable(range(2, 2)))
    );
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(
        call(&mut s, verify(1, 3)),
        Err(StoreError::Unavailable(range(3, 3)))
    );
    let bytes = d.bytes(FILE).unwrap();
    d.corrupt(FILE, damage::chunks(&bytes)[0].1 + 8, 1).unwrap();
    assert_eq!(
        call(&mut s, verify(1, 2)),
        Err(StoreError::Corrupt(range(1, 1)))
    );
}

#[test]
fn new_payload_name_must_be_synced_before_progress() {
    for fail in [false, true] {
        let d = Memory::default();
        let cfg = Config {
            segment_bytes: 8192,
            ..config()
        };
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        call(&mut s, append(1, 2)).unwrap();
        if fail {
            d.inject(Fault::DirectorySync);
        }
        let result = call(&mut s, StoreOp::Flush);
        assert_eq!(
            result,
            if fail {
                Err(StoreError::Io)
            } else {
                Ok(StoreReply::Done)
            }
        );
        drop(s);
        d.crash();
        assert_eq!(d.bytes(FILE).is_some(), !fail);
        let s = d.open(cfg).unwrap();
        assert_eq!(s.startup().epochs[0].durable, off(if fail { 0 } else { 2 }));
    }
}

#[test]
fn no_quiescence_before_idle_or_after_a_flush_error() {
    for fail in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 1)).unwrap();
        if fail {
            d.inject(Fault::DataSync);
        }
        assert_eq!(call(&mut s, StoreOp::Flush).is_err(), fail);
        s.advance(MonoTime::from_millis(if fail { 31_000 } else { 29_999 }), 0);
        drive(&mut s);
        let s = restart(s, &d);
        assert_eq!(s.startup().epochs[0].marker, Marker::Open);
        assert!(!s.startup().epochs[0].clean);
    }
}

#[test]
fn read_reports_only_the_missing_interval() {
    let d = Memory::default();
    let mut s = running(&d);
    for n in [3, 4] {
        call(&mut s, if n == 3 { append(1, 3) } else { append(4, 4) }).unwrap();
        for _ in 0..2 {
            let page = ReadPage {
                items: ReadItems::Records(vec![record(1), record(3)]),
                scanned_through: off(n),
            };
            assert_eq!(
                call(&mut s, StoreOp::Read(read(n + 1))),
                Ok(StoreReply::Page(page))
            );
            let next = ReadOp {
                after: off(n),
                ..read(n + 1)
            };
            assert_eq!(
                call(&mut s, StoreOp::Read(next)),
                Err(StoreError::Unavailable(range(n + 1, n + 1)))
            );
            call(&mut s, StoreOp::Flush).unwrap();
        }
    }
    d.corrupt(FILE, 0, 1).unwrap();
    let mut s = restart(s, &d);
    assert_eq!(
        call(&mut s, StoreOp::Read(read(4))),
        Err(StoreError::Unavailable(range(1, 3)))
    );
}

#[test]
fn append_checks_hot_retries_and_only_charges_new_records() {
    let d = Memory::default();
    let mut s = running(&d);
    assert_eq!(
        call(&mut s, append(2, 2)),
        Err(StoreError::Hole { expected: off(1) })
    );
    assert_eq!(call(&mut s, append(1, 40)), Err(StoreError::Invalid));
    call(&mut s, append(1, 18)).unwrap();
    let StoreOp::Append(mut changed) = append(1, 1) else {
        panic!()
    };
    changed.records[0] = Record::new(RecordFields {
        position: record(1).position(),
        queue: record(1).queue().clone(),
        timestamp_ms: 10,
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::new(),
    });
    assert_eq!(
        call(&mut s, StoreOp::Append(changed)),
        Err(StoreError::Conflict)
    );
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(19, 30)).unwrap();
    assert_eq!(
        call(&mut s, append(1, 31)),
        Ok(StoreReply::Stored { tail: off(31) })
    );
}

#[test]
fn historical_fences_use_the_member_in_another_generation_too() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    d.crash();
    let mut s = d.open(config()).unwrap();
    let new = Incarnation {
        generation: GenerationId([9; 16]),
        ..boot(20)
    };
    call(&mut s, StoreOp::BeginBoot(new)).unwrap();
    assert_eq!(call(&mut s, append(2, 2)), Err(StoreError::Stale));
    assert_eq!(
        call(
            &mut s,
            StoreOp::Commit {
                member: member(),
                committed: off(1)
            }
        ),
        Err(StoreError::Stale)
    );
    let conflict = Member {
        sequencer: boot(2),
        ..member()
    };
    assert_eq!(
        call(
            &mut s,
            StoreOp::Fence {
                member: conflict,
                applied: Slot(30)
            }
        ),
        Err(StoreError::Stale)
    );
    let r = report(&mut s);
    assert!(r.clean);
    assert_eq!(r.tail, off(1));
}

#[test]
fn unexplained_payload_cannot_certify_an_empty_member() {
    use crate::io::Backend;
    let src = Memory::default();
    let mut s = running(&src);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let data = src.bytes(FILE).unwrap();
    for fenced in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        if fenced {
            call(&mut s, fence()).unwrap();
        }
        drop(s);
        let device = crate::io::Device(std::sync::Arc::new(d.clone()));
        device.write(FILE, 0, &data).unwrap();
        d.sync_data(FILE).unwrap();
        d.sync_dir(true).unwrap();
        d.crash();
        let result = d.open(config());
        if fenced {
            let s = result.unwrap();
            assert!(!s.startup().epochs[0].clean);
        } else {
            assert!(result.err().unwrap().to_string().contains(FILE));
        }
    }
}

#[test]
fn old_checkpoint_cannot_back_a_newer_journal() {
    use crate::io::Backend;
    let d = Memory::default();
    let cfg = Config {
        checkpoint_bytes: 1,
        ..config()
    };
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let old = d.bytes("meta.checkpoint").unwrap();
    call(&mut s, append(1, 1)).unwrap();
    drop(s);
    d.write_meta("meta.checkpoint", &old, false).unwrap();
    d.sync_data("meta.checkpoint").unwrap();
    d.crash();
    assert!(
        d.open(cfg)
            .err()
            .unwrap()
            .to_string()
            .contains("meta.checkpoint")
    );
}

#[test]
fn errors_name_the_bad_limit_and_metadata_file() {
    let cfg = Config {
        cold_slots: 0,
        ..config()
    };
    assert!(
        cfg.validate(4096)
            .unwrap_err()
            .to_string()
            .contains("cold_slots")
    );
    for name in ["meta.checkpoint", "meta.journal"] {
        let d = Memory::default();
        let cfg = Config {
            checkpoint_bytes: 1,
            ..config()
        };
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        drop(s);
        d.corrupt(name, 0, 1).unwrap();
        assert!(d.open(cfg).err().unwrap().to_string().contains(name));
    }
}

#[test]
fn aligned_slices_fit_their_allocation() {
    for align in [4096, 8192, 65536] {
        let mut buf = crate::io::AlignedBuf::new(2 * align, align).unwrap();
        assert_eq!(buf.len(), 2 * align);
        assert!(buf.as_ptr().addr().is_multiple_of(align));
        buf.fill(9);
        assert_eq!(buf[2 * align - 1], 9);
    }
    assert!(crate::io::AlignedBuf::new(8192, 6144).is_err());
}

#[test]
fn memory_that_was_written_is_taken_for_the_next_block_if_it_fits() {
    let mut buf = crate::io::AlignedBuf::new(8192, 4096).unwrap();
    buf.fill(9);
    let (at, memory) = (buf.as_ptr(), buf.memory());
    let some = |out: &mut Vec<u8>| {
        out.extend_from_slice(&[1; 100]);
        out.resize(out.len() + 3996, 0);
    };
    buf.refill(4096, 4096, some).unwrap();
    assert_eq!((buf.as_ptr(), buf.memory()), (at, memory));
    assert_eq!(*buf, [&[1; 100][..], &[0; 3996]].concat());
    // Whoever writes this would write what was there before, or too little.
    for other in [4095, 4097, 1 << 20] {
        let more = |out: &mut Vec<u8>| out.resize(out.len() + other, 7);
        assert!(buf.refill(4096, 4096, more).is_err());
        assert!(buf.is_empty());
    }
    // Without the bytes in front, and with memory that nobody has.
    assert!(buf.refill(4096, 4096, Vec::clear).is_err());
    assert!(buf.is_empty());
    buf.refill(4096, 4096, some).unwrap();
    assert!(buf.refill(1 << 63, 4096, some).is_err());
    assert!(buf.is_empty());
    let much = |out: &mut Vec<u8>| out.resize(out.len() + (4 << 20), 5);
    buf.refill(4 << 20, 4096, much).unwrap();
    assert!(buf.as_ptr().addr().is_multiple_of(4096));
    assert!(buf.len() == 4 << 20 && buf.iter().all(|byte| *byte == 5));
}

#[test]
fn recovery_persists_a_complete_frame_left_in_cache_after_a_failed_sync() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    d.inject(Fault::MetaSync);
    assert_eq!(call(&mut s, fence()), Err(StoreError::Io));
    drop(s);
    d.inject(Fault::MetaSync);
    assert!(d.open(config()).is_err());
    let s = d.open(config()).unwrap();
    assert!(s.startup().epochs[0].fenced);
    drop(s);
    d.crash();
    let s = d.open(config()).unwrap();
    assert!(s.startup().epochs[0].fenced);
}

#[test]
fn rescan_cannot_advertise_a_new_prefix_before_its_sync() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    d.inject(Fault::MetaSync);
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    drop(s);
    d.crash();
    let device = crate::io::Device(std::sync::Arc::new(d.clone()));
    let found = journal::scan(&d).unwrap();
    let heads = partition::heads(&d, &found.state).unwrap();
    let limit = config().checkpoint_bytes;
    let mut journal = journal::Journal::recover(&device, found, limit).unwrap();
    d.inject(Fault::MetaSync);
    assert!(partition::recover(&device, config(), &mut journal, heads).is_err());
    d.crash();
    let s = d.open(config()).unwrap();
    assert_eq!(s.startup().epochs[0].durable, off(2));
}

#[test]
fn failed_idle_marker_only_reports_halted_once() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    d.inject(Fault::MetaSync);
    s.advance(MonoTime::from_millis(30_000), 0);
    while s.step(Worker::Flusher) {}
    assert_eq!(s.poll(), Some(StoreEvent::Halted));
    assert_eq!(s.poll(), None);
    assert!(s.is_halted());
    assert_eq!(s.submit(append(2, 2), NOW), Err(StoreError::Io));
    assert_eq!(s.poll(), None);
}

#[test]
fn halt_follows_all_faults_and_tickets_even_with_a_read_in_flight() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let Started::Pending(read_ticket) = s.submit(StoreOp::Read(read(1)), NOW).unwrap() else {
        panic!()
    };
    assert!(s.step(Worker::Cold(0)));
    call(&mut s, append(2, 2)).unwrap();
    d.inject(Fault::MetaSync);
    let Started::Pending(flush_ticket) = s.submit(StoreOp::Flush, NOW).unwrap() else {
        panic!()
    };
    while s.step(Worker::Flusher) {}
    let events: Vec<_> = std::iter::from_fn(|| s.poll()).collect();
    assert_eq!(events.len(), 4);
    for ticket in [read_ticket, flush_ticket] {
        assert!(events.contains(&StoreEvent::Complete {
            ticket,
            result: Err(StoreError::Io)
        }));
    }
    assert!(events.contains(&StoreEvent::Fault {
        key: member().key,
        last_durable: off(1),
        error: StoreError::Io
    }));
    assert_eq!(events.last(), Some(&StoreEvent::Halted));
    while s.step(Worker::Cold(0)) {}
    assert_eq!(s.poll(), None);
}

mod batches;
mod blocks;
mod checks;
mod counts;
mod crashes;
mod damage;
mod floors;
mod format;
mod generations;
mod inspect;
mod install;
mod kept;
mod numbers;
mod pages;
mod parts;
mod pins;
mod removal;
mod schedules;
mod sizes;
mod surplus;
mod torn;
mod truth;
mod unreadable;
mod versions;

// Five boots of one store under random operations, faults, damage and
// floors. Returns how many reports they gave, how many boots reported other
// than the one before, and how often one gave a second for a new floor.
fn answers_of_five_boots(seed: u64) -> [u32; 4] {
    let [mut reports, mut changed, mut again, mut damaged] = [0; 4];
    let mut random = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut pick = |n: u64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random % n
    };
    let d = Memory::default();
    let mut s = running(&d);
    let mut now = NOW;
    let mut synced = None;
    let mut before: Option<TailReport> = None;
    let mut clean = true;
    // What the registry has on record: what the member proved durable, how
    // far that is trimmed, and the answers of the member.
    let (mut durable, mut trimmed) = (0, 0);
    let mut evidence = MemberEvidence::default();
    for turn in 0..5 {
        let me = boot(1 + 20 * turn);
        let mut said: BTreeMap<Offset, TailReport> = BTreeMap::new();
        for _ in 0..40 {
            // Half of them go on where the last ones ended.
            let first = match pick(2) {
                0 => 1 + durable,
                _ => 1 + pick(12),
            };
            let stretch = range(first, first + pick(3));
            let fault = match pick(6) {
                0 => Fault::DataSync,
                1 => Fault::NoSpace,
                2 => Fault::MetaSync,
                _ => Fault::ReadError(4096 * pick(4)),
            };
            let op = match pick(17) {
                16 => {
                    trimmed = durable.min(trimmed + pick(3));
                    floor(Trimmed::Through(off(trimmed)))
                }
                0..=4 => append(first, stretch.last().get()),
                5 => StoreOp::Commit {
                    member: member(),
                    committed: off(first),
                },
                6 => StoreOp::Flush,
                7 => StoreOp::Fence {
                    member: member(),
                    applied: Slot(200 + pick(100)),
                },
                8..=10 => seal(),
                11 => verify(first, stretch.last().get()),
                12 => StoreOp::Read(read(first)),
                13 => StoreOp::Install(Install {
                    key: member().key,
                    decided_at: Slot(35),
                    required_slot: Slot(35),
                    original: Some(member()),
                    range: stretch,
                    records: (first..=stretch.last().get()).map(record).collect(),
                }),
                14 => {
                    d.inject(fault);
                    continue;
                }
                _ => {
                    if let Some(bytes) = d.bytes(FILE).filter(|bytes| !bytes.is_empty()) {
                        let at = pick(bytes.len() as u64) as usize;
                        d.corrupt(FILE, at, 1).unwrap();
                    }
                    continue;
                }
            };
            let mut replies = Vec::new();
            if let Ok(Started::Ready(reply)) = s.submit(op, now) {
                replies.push(reply);
            }
            // Mostly some of the work is left for later operations.
            for _ in 0..pick(8) {
                s.step(Worker::Flusher);
                s.step(Worker::Cold(pick(2) as usize));
            }
            now = now + std::time::Duration::from_millis(pick(400));
            s.advance(now, 0);
            while let Some(event) = s.poll() {
                match event {
                    StoreEvent::Complete { result: Ok(r), .. } => replies.push(r),
                    StoreEvent::Durable { through, .. } => durable = through.get(),
                    _ => {}
                }
            }
            for reply in replies {
                match reply {
                    StoreReply::Fenced(fence) => {
                        let applied = *synced.get_or_insert(fence.applied);
                        let expected = FenceReceipt {
                            key: member().key,
                            member: boot(1),
                            answered_by: me,
                            applied,
                        };
                        assert_eq!(fence, expected, "seed {seed}");
                    }
                    StoreReply::Verified(receipt) => assert_eq!(receipt.holder, me),
                    StoreReply::Sealed(report) => {
                        reports += 1;
                        let known = said.entry(report.floor).or_insert(report.clone());
                        if *known != report {
                            // Damage was found since, and nothing else changes.
                            damaged += 1;
                            let [before, now] = [&*known, &report].map(TailReport::held);
                            assert_ne!(before, now, "seed {seed}");
                            assert!(without(&now, &before).is_empty(), "seed {seed}");
                            let named = without(&without(&before, &now), &report.unavailable);
                            assert!(named.is_empty() && !report.clean, "seed {seed}");
                            *known = report.clone();
                        }
                        let answer = SealAnswer {
                            fence: FenceReceipt {
                                key: member().key,
                                member: boot(1),
                                answered_by: me,
                                applied: synced.expect("a fence comes first"),
                            },
                            tail: Some(report),
                        };
                        let merged = evidence.merged(off(trimmed), off(durable), &answer);
                        evidence = merged.unwrap_or_else(|e| {
                            panic!("seed {seed}: {e:?} for {answer:?} after {evidence:?}")
                        });
                    }
                    _ => {}
                }
            }
        }
        again += u32::from(said.len() > 1);
        for (_, said) in said {
            if let Some(before) = before {
                assert!(before.committed <= said.committed, "seed {seed}");
                changed += u32::from(before != said);
            }
            before = Some(said);
        }
        drop(s);
        d.crash();
        if pick(4) == 0 {
            d.inject(Fault::ReadError(4096 * pick(4)));
        }
        s = d.open(config()).unwrap();
        let found = s.startup().epochs.first().is_none_or(|of| of.clean);
        assert!(clean || !found, "seed {seed}");
        clean = found;
        now = NOW;
        call(&mut s, StoreOp::BeginBoot(boot(21 + 20 * turn))).unwrap();
        raise(&mut s, trimmed);
    }
    [reports, changed, again, damaged]
}

// Whoever collects the answers of a member puts them in order by the boot
// they name, and refuses those of a banned one.
#[test]
fn a_boot_answers_in_its_own_name_and_reports_less_only_after_damage() {
    let add = |a: [u32; 4], b: [u32; 4]| std::array::from_fn(|i| a[i] + b[i]);
    let run = |first: u64| (first..=80).step_by(4).map(answers_of_five_boots);
    let [reports, changed, again, damaged] = std::thread::scope(|scope| {
        let parts: Vec<_> = (1..=4)
            .map(|first| scope.spawn(move || run(first).fold([0; 4], add)))
            .collect();
        let parts = parts.into_iter().map(|part| part.join().unwrap());
        parts.fold([0; 4], add)
    });
    // The schedules do reach repeats, and boots that differ.
    let enough = reports > 1_000 && changed > 5 && again > 5 && damaged > 0;
    assert!(enough, "{reports} {changed} {again} {damaged}");
}
