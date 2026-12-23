use super::*;
use autobus_core::id::*;
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::record::{Record, RecordFields};
use autobus_core::store::*;
use autobus_core::time::MonoTime;
use bytes::Bytes;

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
        ..Config::default()
    }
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
fn restart(s: Store, d: &Memory) -> Store {
    drop(s);
    d.crash();
    let mut s = d.open(config()).unwrap();
    let n = s.startup().last_boot.unwrap().boot_slot.0 + 20;
    call(&mut s, StoreOp::BeginBoot(boot(n))).unwrap();
    s
}
fn report(s: &mut Store) -> autobus_core::registry::TailReport {
    call(s, fence()).unwrap();
    let StoreReply::Sealed(r) = call(s, seal()).unwrap() else {
        panic!()
    };
    r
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
    assert!(matches!(
        drive(&mut s).as_slice(),
        [StoreEvent::Complete {
            result: Ok(StoreReply::Stored { .. }),
            ..
        }]
    ));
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
    let original = call(&mut s, fence()).unwrap();
    let StoreReply::Fenced(r) = original else {
        panic!()
    };
    assert_eq!(
        (r.member, r.answered_by, r.applied),
        (boot(1), boot(21), Slot(30))
    );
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
    assert_eq!(s.startup().highest_slot, Slot(30));
    assert_eq!(s.startup().epochs[0].marker, Marker::Sealed);
    assert_eq!(call(&mut s, fence()), Ok(original));
    assert_eq!(report(&mut s), report1);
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
    d.inject(Fault::ShortRead);
    assert_eq!(call(&mut s, StoreOp::Read(op)), Err(StoreError::Io));
}

#[test]
fn torn_final_block_and_summary_corruption() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let data = d.bytes(FILE).unwrap();
    let header = block::header(&data).unwrap();
    let payload = block::header_len(&data).unwrap();
    let summary = payload + header.chunks.iter().map(|c| c.len as usize).sum::<usize>();
    for at in [1, payload - 1, payload + 8, summary + 2, data.len() - 1] {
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
    d.corrupt(FILE, summary + 3, 1).unwrap();
    let mut s = restart(s, &d);
    let mut op = read(2);
    op.select = Select::Ids;
    let StoreReply::Page(page) = call(&mut s, StoreOp::Read(op)).unwrap() else {
        panic!()
    };
    assert!(matches!(page.items,ReadItems::Ids(ids) if ids.len()==1 && ids[0].offset==off(2)));
}

#[test]
fn intact_summary_cannot_restore_a_bad_chunk_or_hide_later_records() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(3, 4)).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    let data = d.bytes(FILE).unwrap();
    let b =
        block::header_len(&data).unwrap() + block::header(&data).unwrap().chunks[0].len as usize;
    d.corrupt(FILE, b + 6, 1).unwrap();
    let mut s = restart(s, &d);
    let r = report(&mut s);
    assert_eq!(r.tail, off(1));
    assert!(!r.clean);
    assert_eq!(r.unavailable, [range(2, 2)]);
    assert_eq!(r.beyond, [range(3, 4)]);
    let mut op = read(2);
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
