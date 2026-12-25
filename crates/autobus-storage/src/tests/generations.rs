use super::*;

fn boot_in(generation: u8, slot: u64) -> StoreOp {
    StoreOp::BeginBoot(Incarnation {
        generation: GenerationId([generation; 16]),
        ..boot(slot)
    })
}

fn open(d: &Memory, checkpoint_bytes: usize) -> Store {
    d.crash();
    let cfg = Config {
        checkpoint_bytes,
        ..config()
    };
    d.open(cfg).unwrap()
}

// The ID of the later one is the smaller one and the larger one in turn, and
// the journal is replaced all the time, or never.
#[test]
fn a_store_does_not_go_back_to_a_generation_that_it_has_left() {
    for (first, second, third) in [(5, 3, 8), (5, 8, 3)] {
        for checkpoint_bytes in [1, 1 << 20] {
            let d = Memory::default();
            let boots = |generation, slot| {
                let mut s = open(&d, checkpoint_bytes);
                call(&mut s, boot_in(generation, slot))
            };
            let refused = Err(StoreError::GenerationOver);
            boots(first, 1).unwrap();
            boots(first, 5).unwrap();
            boots(second, 9).unwrap();
            for slot in [5, 6, 20] {
                assert_eq!(boots(first, slot), refused);
            }
            boots(second, 12).unwrap();
            boots(third, 14).unwrap();
            assert_eq!(boots(first, 30), refused);
            assert_eq!(boots(second, 30), refused);
            boots(third, 30).unwrap();
        }
    }
}

// The change counts with the first boot that is on record, and a refusal
// leaves the store as it was.
#[test]
fn a_generation_is_left_once_a_boot_in_another_one_is_on_record() {
    let d = Memory::default();
    call(&mut open(&d, 1 << 20), boot_in(5, 1)).unwrap();
    let mut s = open(&d, 1 << 20);
    s.submit(boot_in(8, 9), NOW).unwrap();
    drop(s);
    let mut s = open(&d, 1 << 20);
    call(&mut s, boot_in(5, 5)).unwrap();
    drop(s);
    call(&mut open(&d, 1 << 20), boot_in(8, 9)).unwrap();
    let mut s = open(&d, 1 << 20);
    assert_eq!(
        call(&mut s, boot_in(5, 12)),
        Err(StoreError::GenerationOver)
    );
    call(&mut s, boot_in(8, 12)).unwrap();
}

// The registry of the new generation goes on from a slot that this store has
// seen already, and it means something else there.
#[test]
fn a_store_that_is_ahead_of_a_new_generation_takes_no_boot_in_it() {
    for (fenced, last) in [(false, 9), (true, 30)] {
        let d = Memory::default();
        let mut s = open(&d, 1 << 20);
        call(&mut s, boot_in(7, 9)).unwrap();
        if fenced {
            call(&mut s, fence()).unwrap();
        }
        drop(s);
        for generation in [5, 8] {
            for slot in [5, last] {
                let mut s = open(&d, 1 << 20);
                let refused = call(&mut s, boot_in(generation, slot));
                assert_eq!(refused, Err(StoreError::Stale));
            }
        }
        call(&mut open(&d, 1 << 20), boot_in(7, 10)).unwrap();
        call(&mut open(&d, 1 << 20), boot_in(5, last.max(10) + 1)).unwrap();
    }
}

fn epoch_in(generation: u8, epoch: u32) -> EpochKey {
    EpochKey {
        generation: GenerationId([generation; 16]),
        epoch: Epoch::new(epoch).unwrap(),
        ..member().key
    }
}

// Three records of a new epoch, on the disk.
fn write_in(s: &mut Store, boot: Incarnation, epoch: u32) -> Member {
    let key = epoch_in(boot.generation.0[0], epoch);
    let member = Member {
        key,
        sequencer: boot,
        replica: boot,
    };
    let op = StoreOp::Append(Append {
        member,
        required_slot: boot.boot_slot,
        committed: off(2),
        records: (1..=3).map(|n| of_epoch(key, n)).collect(),
    });
    call(s, op).unwrap();
    call(s, StoreOp::Flush).unwrap();
    member
}

fn of_epoch(key: EpochKey, n: u64) -> Record {
    Record::new(RecordFields {
        position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
        queue: QueueName::new("a").unwrap(),
        timestamp_ms: n,
        headers: Bytes::new(),
        payload: Bytes::from(vec![n as u8; 128]),
        msg_id: None,
    })
}

fn tell(s: &mut Store, key: EpochKey, trimmed: Trimmed) {
    let floors = StoreOp::SetFloors {
        applied: Slot(10_000),
        floors: vec![Floor { key, trimmed }],
    };
    assert_eq!(call(s, floors), Ok(StoreReply::Done));
    removal::remove(s);
}

fn begin(d: &Memory, generation: u8, slot: u64) -> (Store, Incarnation) {
    let mut s = open(d, 1 << 20);
    let StoreOp::BeginBoot(boot) = boot_in(generation, slot) else {
        unreachable!()
    };
    call(&mut s, StoreOp::BeginBoot(boot)).unwrap();
    (s, boot)
}

#[test]
fn a_member_of_an_earlier_generation_is_fenced_sealed_and_checked_in_a_later_one() {
    for (second, third) in [(3, 5), (9, 8)] {
        let d = Memory::default();
        let (mut s, boot) = begin(&d, 7, 1);
        let old = write_in(&mut s, boot, 1);
        drop(s);
        let mut reports = Vec::new();
        for (generation, slot) in [(second, 20), (third, 40)] {
            let (mut s, boot) = begin(&d, generation, slot);
            let fence = StoreOp::Fence {
                member: old,
                applied: Slot(slot + 1),
            };
            let receipt = FenceReceipt {
                key: old.key,
                member: old.replica,
                answered_by: boot,
                applied: Slot(21),
            };
            assert_eq!(call(&mut s, fence), Ok(StoreReply::Fenced(receipt)));
            let seal = call(&mut s, StoreOp::Seal { member: old });
            reports.push(seal.unwrap());
            let check = StoreOp::Verify {
                key: old.key,
                decided_at: Slot(22),
                range: range(1, 3),
            };
            let Ok(StoreReply::Verified(receipt)) = call(&mut s, check) else {
                panic!("not checked");
            };
            assert_eq!(receipt.holder, boot);
            // Nothing is written to it any more, whoever asks.
            for replica in [old.replica, boot] {
                let member = Member { replica, ..old };
                let more = StoreOp::Append(Append {
                    member,
                    required_slot: Slot(slot),
                    committed: off(3),
                    records: vec![of_epoch(old.key, 4)],
                });
                let refused = match replica == boot {
                    true => StoreError::Stale,
                    false => StoreError::Fenced,
                };
                assert_eq!(call(&mut s, more), Err(refused));
            }
            // Its number says nothing about the epoch of the new one.
            write_in(&mut s, boot, 1);
        }
        assert!(matches!(&reports[0], StoreReply::Sealed(report)
            if report.tail == off(3) && !report.clean));
        assert_eq!(reports[0], reports[1]);
    }
}

// The registry has nothing of it left, and it is told as an epoch that no
// generation gets to.
#[test]
fn the_files_of_a_generation_that_is_through_go_and_those_of_others_stay() {
    for second in [3, 9] {
        let d = Memory::default();
        let (mut s, boot) = begin(&d, 7, 1);
        for epoch in 1..=4 {
            write_in(&mut s, boot, epoch);
        }
        drop(s);
        let (mut s, boot) = begin(&d, second, 20);
        for epoch in 1..=4 {
            write_in(&mut s, boot, epoch);
        }
        let files = |d: &Memory| {
            let blocks = damage::written(d);
            let of = |generation: u8| {
                let has = |block: &&damage::Written| {
                    let mut keys = block.keys.iter();
                    keys.any(|key| key.generation.0[0] == generation)
                };
                let paths = blocks.iter().filter(has).map(|block| block.path.clone());
                paths.collect::<std::collections::BTreeSet<_>>()
            };
            (of(7), of(second))
        };
        let (old, new) = files(&d);
        assert!(old.len() > 1 && new.len() > 1);
        // Neither says anything about the other.
        tell(&mut s, epoch_in(second, 1), Trimmed::Whole);
        assert_eq!(files(&d).0, old);
        tell(&mut s, epoch_in(7, Epoch::MAX.get()), Trimmed::Whole);
        let shared: Vec<_> = old.intersection(&new).cloned().collect();
        let (left, kept) = files(&d);
        assert_eq!(left.into_iter().collect::<Vec<_>>(), shared);
        assert_eq!(kept.len(), new.len());
        drop(s);

        // Nothing of it is known after a start, and nothing comes back.
        let (mut s, _) = begin(&d, second, 40);
        let of_old = |found: &&Survivor| found.key.generation.0[0] == 7;
        assert_eq!(s.startup().epochs.iter().filter(of_old).count(), 0);
        let whole = Err(StoreError::Trimmed { floor: Offset::MAX });
        let copy = StoreOp::Install(Install {
            key: epoch_in(7, 5),
            decided_at: Slot(22),
            required_slot: Slot(23),
            original: None,
            range: range(1, 1),
            records: vec![of_epoch(epoch_in(7, 5), 1)],
        });
        assert_eq!(call(&mut s, copy), whole);
        for epoch in 2..=4 {
            let page = StoreOp::Read(ReadOp {
                key: epoch_in(second, epoch),
                ..read(3)
            });
            let Ok(StoreReply::Page(page)) = call(&mut s, page) else {
                panic!("epoch {epoch} does not read");
            };
            assert_eq!(page.scanned_through, off(3));
        }
        tell(&mut s, epoch_in(second, 4), Trimmed::Whole);
        let (left, _) = files(&d);
        assert!(left.is_empty(), "{left:?}");
    }
}
