use super::*;

const FILE_BUDGET: u64 = 8192 + 32768;

fn open(d: &Memory, allowance: impl Into<Option<u64>>) -> Store {
    start(d, boot(1), allowance.into())
}

fn start(d: &Memory, boot: Incarnation, allowance: Option<u64>) -> Store {
    let mut s = d
        .open(Config {
            max_pinned_partition_bytes: allowance,
            ..config()
        })
        .unwrap();
    call(&mut s, StoreOp::BeginBoot(boot)).unwrap();
    s
}

fn charged(s: &Store) -> u64 {
    let usage = s.pin_usage();
    usage.pinned_partition_bytes + usage.reserved_bytes
}

#[test]
fn zero_disables_capped_writes_but_allows_repeats_and_release() {
    let d = Memory::default();
    let mut s = running(&d);
    let key = member().key;
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let pins = |slot, capped| StoreOp::SetPins {
        applied: Slot(slot),
        unresolved: vec![],
        capped,
    };
    let done = Ok(Started::Ready(StoreReply::Done));
    assert_eq!(s.submit(pins(13, vec![key]), NOW), done);
    assert_eq!(s.submit(pins(13, vec![key, key]), NOW), done);
    for slot in [12, 13] {
        assert_eq!(s.submit(pins(slot, vec![]), NOW), Err(StoreError::Stale));
    }
    assert_eq!(
        call(&mut s, append(1, 1)),
        Ok(StoreReply::Stored { tail: off(1) })
    );
    // A cold comparison may finish before a refusal of the new suffix.
    assert_eq!(call(&mut s, append(1, 2)), Err(StoreError::RecoveryStalled));
    assert_eq!(call(&mut s, append(2, 2)), Err(StoreError::RecoveryStalled));
    assert_eq!(charged(&s), FILE_BUDGET);
    assert_eq!(s.submit(pins(14, vec![]), NOW), done);
    assert_eq!(charged(&s), 0);
    assert_eq!(
        call(&mut s, append(2, 2)),
        Ok(StoreReply::Stored { tail: off(2) })
    );
}

#[test]
fn reservations_cover_both_buffers_reuse_room_and_precede_rotation() {
    let d = Memory::default();
    let mut s = open(&d, FILE_BUDGET);
    s.set_pins(Slot(12), vec![], vec![member().key]).unwrap();
    // A second block could need another file. No part of the batch
    // may have taken effect if it was refused.
    assert_eq!(
        call(&mut s, append(1, 16)),
        Err(StoreError::RecoveryStalled)
    );
    assert_eq!(s.pin_usage(), PinUsage::default());
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, append(2, 3)).unwrap();
    assert_eq!(s.pin_usage().reserved_bytes, FILE_BUDGET);
    assert!(matches!(
        s.submit(StoreOp::Flush, NOW),
        Ok(Started::Pending(_))
    ));
    assert_eq!(
        s.submit(append(4, 4), NOW),
        Err(StoreError::RecoveryStalled)
    );
    drive(&mut s);
    assert_eq!(d.bytes(&index::path(1)).unwrap().len(), 4096);
    assert_eq!(s.pin_usage().pinned_partition_bytes, 8192);
    assert_eq!(charged(&s), FILE_BUDGET);
    // The second block still fits this partition. A third cannot.
    call(&mut s, append(4, 4)).unwrap();
    assert_eq!(charged(&s), FILE_BUDGET);
    drive(&mut s);
    assert_eq!(d.bytes(FILE).unwrap().len(), 8192);
    assert_eq!(call(&mut s, append(5, 5)), Err(StoreError::RecoveryStalled));
    assert!(d.bytes(&partition::data_path(2)).is_none());
    s.set_pins(Slot(13), vec![], vec![]).unwrap();
    call(&mut s, append(5, 5)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(d.bytes(&partition::data_path(2)).unwrap().len(), 4096);
}

#[test]
fn shared_allocation_counts_once_until_the_last_shard_and_reader_leave() {
    use autobus_core::hash::shard_of;

    let d = Memory::default();
    let mut s = d
        .open(Config {
            shards: 2,
            allocation_step: 8192,
            max_pinned_partition_bytes: Some(FILE_BUDGET),
            ..config()
        })
        .unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let a = member().key;
    let b = EpochKey {
        shard: ShardId(1),
        ..a
    };
    s.set_pins(Slot(12), vec![], vec![a, b]).unwrap();
    for key in [a, b] {
        let queue = (1..100)
            .map(|i| QueueName::new(&format!("q{i}")).unwrap())
            .find(|q| shard_of(q, 2) == key.shard)
            .unwrap();
        let record = Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, off(1)).unwrap(),
            queue,
            timestamp_ms: 10,
            headers: Bytes::new(),
            payload: Bytes::new(),
            msg_id: None,
        });
        call(
            &mut s,
            StoreOp::Append(Append {
                member: Member { key, ..member() },
                required_slot: Slot(12),
                records: vec![record],
                committed: Offset::ZERO,
            }),
        )
        .unwrap();
    }
    assert_eq!(s.pin_usage().reserved_bytes, FILE_BUDGET);
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(d.bytes(FILE).unwrap().len(), 4096);
    let bytes = 8192 + d.bytes(&index::path(1)).unwrap().len() as u64;
    let use_now = s.pin_usage();
    assert_eq!(use_now.pinned_partition_bytes, bytes);
    assert_eq!(
        use_now.by_shard,
        [(a.shard, bytes), (b.shard, bytes)].into()
    );
    s.set_pins(Slot(13), vec![b], vec![]).unwrap();
    assert_eq!(s.pin_usage().by_shard, [(b.shard, bytes)].into());
    assert!(matches!(
        s.submit(install::copy(1, 1), NOW),
        Ok(Started::Pending(_))
    ));
    s.set_pins(Slot(14), vec![], vec![]).unwrap();
    assert_eq!(s.pin_usage().by_shard, [(a.shard, bytes)].into());
    drive(&mut s);
    assert_eq!(charged(&s), 0);
    assert_eq!(s.pin_usage().allocated_bytes, bytes);
}

#[test]
fn close_replaces_growth_with_allocation_and_restart_rebuilds_copy_charges() {
    let d = Memory::default();
    let mut s = running(&d);
    let key = member().key;
    s.set_pins(Slot(42), vec![key], vec![]).unwrap();
    // The zero allowance cannot block recovery itself.
    call(&mut s, StoreOp::Install(install::page(31, 31, None))).unwrap();
    assert_eq!(charged(&s), FILE_BUDGET);
    s.advance(MonoTime::from_millis(3_600_000), 100);
    drive(&mut s);
    let bytes = (d.bytes(FILE).unwrap().len() + d.bytes(&index::path(1)).unwrap().len()) as u64;
    assert!(bytes > 4096 && bytes < FILE_BUDGET);
    assert_eq!(s.pin_usage().reserved_bytes, 0);
    assert_eq!(charged(&s), bytes);
    drop(s);
    d.crash();
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(43))).unwrap();
    assert_eq!(
        s.set_pins(Slot(42), vec![key], vec![]),
        Err(StoreError::Stale)
    );
    s.set_pins(Slot(43), vec![key], vec![]).unwrap();
    assert_eq!(charged(&s), bytes);
    s.set_pins(Slot(44), vec![], vec![]).unwrap();
    assert_eq!(charged(&s), 0);
    assert_eq!(s.pin_usage().allocated_bytes, bytes);
}

#[test]
fn a_view_during_a_flush_reprices_both_buffers_and_allows_overage() {
    let d = Memory::default();
    let mut s = open(&d, FILE_BUDGET);
    let key = member().key;
    call(&mut s, append(1, 1)).unwrap();
    s.submit(StoreOp::Flush, NOW).unwrap();
    assert_eq!(
        s.submit(append(2, 2), NOW),
        Ok(Started::Ready(StoreReply::Stored { tail: off(2) }))
    );
    s.set_pins(Slot(13), vec![], vec![key]).unwrap();
    assert_eq!(charged(&s), 2 * FILE_BUDGET);
    assert!(s.pin_usage().over_budget);
    assert_eq!(
        s.submit(append(3, 3), NOW),
        Err(StoreError::RecoveryStalled)
    );
    drive(&mut s);
    assert!(s.pin_usage().over_budget);
    // The two blocks actually shared the same file.
    call(&mut s, StoreOp::Flush).unwrap();
    assert!(!s.pin_usage().over_budget);
    assert_eq!(charged(&s), FILE_BUDGET);
    s.set_pins(Slot(14), vec![], vec![]).unwrap();
    call(&mut s, append(3, 3)).unwrap();
    s.set_pins(Slot(15), vec![key], vec![]).unwrap();
    assert!(s.pin_usage().over_budget);
    s.submit(StoreOp::Flush, NOW).unwrap();
    s.set_pins(Slot(16), vec![], vec![]).unwrap();
    drive(&mut s);
    assert_eq!(charged(&s), 0);
    assert_eq!(
        s.pin_usage().allocated_bytes,
        [
            FILE.to_owned(),
            index::path(1),
            partition::data_path(2),
            index::path(2)
        ]
        .iter()
        .map(|path| d.bytes(path).unwrap().len() as u64)
        .sum::<u64>()
    );
}

#[test]
fn a_failed_flush_charges_the_abandoned_file_and_drops_future_growth() {
    let d = Memory::default();
    let mut s = open(&d, FILE_BUDGET);
    s.set_pins(Slot(12), vec![], vec![member().key]).unwrap();
    call(&mut s, append(1, 1)).unwrap();
    d.inject(Fault::DataTear(400));
    assert_eq!(call(&mut s, StoreOp::Flush), Err(StoreError::Io));
    let usage = s.pin_usage();
    assert_eq!(usage.reserved_bytes, 0);
    assert_eq!(
        usage.pinned_partition_bytes,
        d.bytes(FILE).unwrap().len() as u64
    );
    assert!(usage.pinned_partition_bytes > 0);
}

#[test]
fn a_delayed_comparison_observes_the_new_budget_before_appending() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 1)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let Started::Pending(ticket) = s.submit(append(1, 2), NOW).unwrap() else {
        panic!("a cold comparison is required")
    };
    s.set_pins(Slot(13), vec![], vec![member().key]).unwrap();
    assert!(drive(&mut s).contains(&StoreEvent::Complete {
        ticket,
        result: Err(StoreError::RecoveryStalled),
    }));
    assert_eq!(report(&mut s).tail, off(1));
}

#[test]
fn without_a_budget_capped_writes_reserve_half_of_what_the_disk_has_left() {
    let d = Memory::default();
    let probed = |s: &mut Store, seconds: u64, headroom| {
        d.set_headroom(headroom);
        s.advance(MonoTime::from_millis(seconds * 1000), 0);
        drive(s);
    };
    // What the disk has at the start counts at once.
    d.set_headroom(2 * FILE_BUDGET - 1);
    let mut s = open(&d, None);
    s.set_pins(Slot(12), vec![], vec![member().key]).unwrap();
    assert_eq!(call(&mut s, append(1, 1)), Err(StoreError::RecoveryStalled));
    probed(&mut s, 1, 2 * FILE_BUDGET);
    call(&mut s, append(1, 1)).unwrap();
    assert!(!s.pin_usage().over_budget);
    // Somebody else fills the disk. The file that is open can still grow
    // by more than half of what is left.
    probed(&mut s, 2, FILE_BUDGET);
    assert!(s.pin_usage().over_budget);
    assert_eq!(call(&mut s, append(2, 2)), Err(StoreError::RecoveryStalled));
    probed(&mut s, 3, u64::MAX);
    call(&mut s, append(2, 2)).unwrap();
}

#[test]
fn only_a_budget_counts_the_files_that_are_held_already() {
    // One epoch fills several partitions. Then a failover leaves it
    // unrecovered, with a successor behind it.
    let d = Memory::default();
    let mut s = open(&d, None);
    for n in 1..=7 {
        call(&mut s, append(n, n)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    drop(s);
    d.set_headroom(2 * FILE_BUDGET);
    let old = member().key;
    let stored = Ok(StoreReply::Stored { tail: off(1) });
    for (n, allowance, reply) in [
        (21, Some(2 * FILE_BUDGET), Err(StoreError::RecoveryStalled)),
        (41, None, stored),
    ] {
        let mut s = start(&d, boot(n), allowance);
        let key = EpochKey {
            epoch: Epoch::new(2).unwrap(),
            ..old
        };
        s.set_pins(Slot(60), vec![old], vec![key]).unwrap();
        let usage = s.pin_usage();
        assert!(usage.pinned_partition_bytes > FILE_BUDGET);
        assert_eq!(usage.reserved_bytes, 0);
        let first = StoreOp::Append(Append {
            member: Member {
                key,
                sequencer: boot(n),
                replica: boot(n),
            },
            required_slot: Slot(60),
            committed: Offset::ZERO,
            records: vec![Record::new(RecordFields {
                position: Position::new(key.generation, key.epoch, off(1)).unwrap(),
                queue: record(1).queue().clone(),
                timestamp_ms: 10,
                headers: Bytes::new(),
                payload: Bytes::new(),
                msg_id: None,
            })],
        });
        assert_eq!(call(&mut s, first), reply, "{allowance:?}");
    }
}

#[test]
fn a_file_is_held_only_for_records_that_are_left() {
    let d = Memory::default();
    let mut s = open(&d, FILE_BUDGET);
    let of = |epoch, n| {
        let key = EpochKey {
            epoch: Epoch::new(epoch).unwrap(),
            ..member().key
        };
        let record = Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
            queue: QueueName::new("a").unwrap(),
            timestamp_ms: n,
            headers: Bytes::new(),
            payload: Bytes::new(),
            msg_id: None,
        });
        StoreOp::Append(Append {
            member: Member { key, ..member() },
            required_slot: Slot(12),
            committed: off(0),
            records: vec![record],
        })
    };
    // The first file has two epochs, and a third is to go on elsewhere.
    for op in [append(1, 3), of(3, 1), of(3, 2)] {
        call(&mut s, op).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    let capped = EpochKey {
        epoch: Epoch::new(2).unwrap(),
        ..member().key
    };
    s.set_pins(Slot(12), vec![member().key], vec![capped])
        .unwrap();
    let held = s.pin_usage();
    assert!(held.pinned_partition_bytes > 0 && held.pinned_partition_bytes < held.allocated_bytes);
    assert_eq!(call(&mut s, of(2, 1)), Err(StoreError::RecoveryStalled));
    raise(&mut s, 2);
    assert_eq!(s.pin_usage(), held);
    raise(&mut s, 3);
    let left = PinUsage {
        allocated_bytes: held.allocated_bytes,
        ..PinUsage::default()
    };
    assert_eq!(s.pin_usage(), left);
    call(&mut s, of(2, 1)).unwrap();
}
