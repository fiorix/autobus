use super::*;
use autobus_core::ingress::MAX_MSG_ID_BYTES;

pub(super) fn page(first: u64, last: u64, original: Option<Member>) -> Install {
    Install {
        key: member().key,
        decided_at: Slot(35),
        required_slot: Slot(42),
        original,
        range: range(first, last),
        records: (first..=last).map(record).collect(),
    }
}

pub(super) fn copy(first: u64, last: u64) -> StoreOp {
    StoreOp::Read(ReadOp {
        select: Select::Copy,
        after: off(first - 1),
        ..read(last)
    })
}

fn spare(first: u64, last: u64) -> StoreOp {
    StoreOp::Install(page(first, last, None))
}

fn records(first: u64, last: u64) -> StoreReply {
    StoreReply::Page(ReadPage {
        items: ReadItems::Records((first..=last).map(record).collect()),
        scanned_through: off(last),
    })
}

#[test]
fn append_and_install_check_id_and_payload_independently() {
    for (max_payload, payload, id, valid) in [
        (64, 64, MAX_MSG_ID_BYTES, true),
        (64, 65, MAX_MSG_ID_BYTES, false),
        (512, 64, MAX_MSG_ID_BYTES + 1, false),
    ] {
        let record = Record::new(RecordFields {
            position: record(1).position(),
            queue: QueueName::new("q").unwrap(),
            timestamp_ms: 1,
            headers: Bytes::new(),
            payload: vec![0; payload].into(),
            msg_id: Some(vec![b'a'; id].into()),
        });
        let StoreOp::Append(mut append) = append(1, 1) else {
            unreachable!()
        };
        append.records = vec![record.clone()];
        let mut install = page(1, 1, None);
        install.records = append.records.clone();
        for op in [StoreOp::Append(append), StoreOp::Install(install)] {
            let mut s = Memory::default()
                .open(Config {
                    max_payload,
                    ..config()
                })
                .unwrap();
            call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
            let result = call(&mut s, op);
            if !valid {
                assert_eq!(result, Err(StoreError::Invalid));
                continue;
            }
            result.unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
            assert_eq!(
                call(&mut s, copy(1, 1)),
                Ok(StoreReply::Page(ReadPage {
                    items: ReadItems::Records(vec![record.clone()]),
                    scanned_through: off(1),
                }))
            );
        }
    }
}

#[test]
fn spare_cannot_speak_for_a_member_or_an_earlier_offset() {
    let d = Memory::default();
    let mut s = running(&d);
    let Started::Pending(ticket) = s.submit(spare(51, 100), NOW).unwrap() else {
        panic!()
    };
    assert_eq!(s.submit(spare(51, 100), NOW), Err(StoreError::Busy));
    assert_eq!(s.submit(StoreOp::Shutdown, NOW), Err(StoreError::Busy));
    assert!(matches!(drive(&mut s).as_slice(), [
        StoreEvent::Complete { ticket: t, result: Ok(StoreReply::Verified(r)) }
    ] if *t == ticket && r.ranges == [range(51,100)] && r.holder == boot(1)));
    assert_eq!(
        call(&mut s, verify(1, 100)),
        Err(StoreError::Unavailable(range(1, 50)))
    );
    assert_eq!(call(&mut s, copy(51, 100)), Ok(records(51, 100)));
    assert_eq!(call(&mut s, append(1, 2)), Err(StoreError::Stale));
    assert_eq!(call(&mut s, fence()), Err(StoreError::Stale));
    let mut s = restart(s, &d);
    assert_eq!(s.startup().highest_slot, Slot(42));
    assert!(s.startup().epochs.is_empty());
    assert_eq!(
        s.startup().copies,
        [CopyRange {
            key: member().key,
            decided_at: Slot(35),
            range: range(51, 100),
        }]
    );
    assert!(
        matches!(call(&mut s, verify(51,100)), Ok(StoreReply::Verified(r)) if r.holder == boot(21))
    );
    assert_eq!(call(&mut s, copy(51, 100)), Ok(records(51, 100)));
}

#[test]
fn mixed_spans_retain_the_original_tail_even_across_a_checkpoint() {
    let d = Memory::default();
    let mut s = d
        .open(Config {
            checkpoint_bytes: 1,
            ..config()
        })
        .unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    call(&mut s, append(1, 3)).unwrap();
    let install = |a, b| StoreOp::Install(page(a, b, Some(member())));
    assert_eq!(call(&mut s, install(4, 5)), Err(StoreError::Invalid));
    let original = report(&mut s);
    assert_eq!(call(&mut s, spare(4, 5)), Err(StoreError::Invalid));
    call(&mut s, install(7, 9)).unwrap();
    assert_eq!(call(&mut s, copy(1, 9)), Ok(records(1, 3)));
    assert_eq!(
        call(&mut s, verify(1, 9)),
        Err(StoreError::Unavailable(range(4, 6)))
    );
    call(&mut s, install(3, 8)).unwrap();
    assert_eq!(call(&mut s, copy(1, 9)), Ok(records(1, 9)));
    call(&mut s, verify(1, 9)).unwrap();
    assert_eq!(report(&mut s), original);
    let mut s = restart(s, &d);
    let saved = &s.startup().epochs[0];
    assert_eq!(saved.durable, off(3));
    assert!(saved.clean && saved.unavailable.is_empty() && saved.beyond.is_empty());
    assert_eq!(s.startup().copies[0].range, range(4, 9));
    assert_eq!(call(&mut s, copy(1, 9)), Ok(records(1, 9)));
    assert_eq!(report(&mut s), original);
    let ids = ReadOp {
        select: Select::Ids,
        ..read(9)
    };
    assert!(
        matches!(call(&mut s, StoreOp::Read(ids)), Ok(StoreReply::Page(ReadPage {
        items: ReadItems::Ids(ids), scanned_through
    })) if ids.len()==4 && scanned_through == off(9))
    );
}

// Nobody could compare it with what is not on disk yet.
#[test]
fn a_copy_for_a_member_waits_for_what_the_member_has_still_to_write() {
    let mut s = running(&Memory::default());
    call(&mut s, append(1, 3)).unwrap();
    let Started::Pending(_) = s.submit(fence(), NOW).unwrap() else {
        panic!()
    };
    while s.step(Worker::Flusher) {}
    while s.poll().is_some() {}
    let mut other = page(1, 3, Some(member()));
    other.records[1] = record_with(2, b"other");
    for op in [page(1, 3, Some(member())), other.clone()] {
        let copy = s.submit(StoreOp::Install(op), NOW);
        assert_eq!(copy, Err(StoreError::Busy));
    }
    call(&mut s, StoreOp::Flush).unwrap();
    let copy = call(&mut s, StoreOp::Install(other));
    assert_eq!(copy, Err(StoreError::Conflict));
    call(&mut s, StoreOp::Install(page(1, 3, Some(member())))).unwrap();
}

pub(super) fn record_with(n: u64, payload: &'static [u8]) -> Record {
    Record::new(RecordFields {
        position: record(n).position(),
        timestamp_ms: record(n).timestamp_ms(),
        headers: Bytes::new(),
        payload: Bytes::from_static(payload),
        msg_id: None,
        queue: QueueName::new("a").unwrap(),
    })
}

#[test]
fn retries_compare_every_overlap_before_writing_and_never_change_a_decision() {
    let d = Memory::default();
    let mut s = running(&d);
    let receipt = call(&mut s, spare(3, 4)).unwrap();
    let before = (d.bytes(FILE), d.bytes("meta.journal"));
    assert_eq!(call(&mut s, spare(3, 4)), Ok(receipt));
    let mut conflict = page(1, 5, None);
    conflict.records[3] = record_with(4, b"other");
    assert_eq!(
        call(&mut s, StoreOp::Install(conflict)),
        Err(StoreError::Conflict)
    );
    let mut stale = page(2, 4, None);
    stale.decided_at = Slot(36);
    assert_eq!(
        call(&mut s, StoreOp::Install(stale)),
        Err(StoreError::Stale)
    );
    let mut malformed = page(3, 4, None);
    malformed.records.swap(0, 1);
    assert_eq!(
        call(&mut s, StoreOp::Install(malformed)),
        Err(StoreError::Invalid)
    );
    assert_eq!(before, (d.bytes(FILE), d.bytes("meta.journal")));
    call(&mut s, spare(1, 6)).unwrap();
    assert_eq!(call(&mut s, copy(1, 6)), Ok(records(1, 6)));
}

#[test]
fn a_crash_at_every_install_boundary_resumes_only_checked_records() {
    for checkpoint in [1, usize::MAX] {
        let mut finished = false;
        for cut in 0..100 {
            let d = Memory::default();
            let mut s = d
                .open(Config {
                    checkpoint_bytes: checkpoint,
                    ..config()
                })
                .unwrap();
            call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
            s.submit(spare(12, 49), NOW).unwrap();
            for _ in 0..cut {
                if !s.step(Worker::Flusher) {
                    break;
                }
            }
            let event = s.poll();
            if let Some(event) = event {
                assert!(matches!(
                    event,
                    StoreEvent::Complete {
                        result: Ok(StoreReply::Verified(_)),
                        ..
                    }
                ));
                finished = true;
            }
            let mut s = restart(s, &d);
            assert!(s.startup().epochs.is_empty());
            if finished {
                assert_eq!(s.startup().copies[0].range, range(12, 49));
            }
            for c in s.startup().copies.clone() {
                assert_eq!(s.startup().highest_slot, Slot(42));
                let (a, b) = (c.range.first().get(), c.range.last().get());
                assert_eq!(call(&mut s, copy(a, b)), Ok(records(a, b)));
            }
            call(&mut s, spare(12, 49)).unwrap();
            let mut s = restart(s, &d);
            assert_eq!(call(&mut s, copy(12, 49)), Ok(records(12, 49)));
            if finished {
                break;
            }
        }
        assert!(finished);
    }
}

#[test]
fn errors_during_copy_never_report_success() {
    for fault in [
        Fault::NoSpace,
        Fault::DirectorySync,
        Fault::DataSync,
        Fault::DataTear(0),
        Fault::ReadError(0),
        Fault::MetaSync,
        Fault::MetaTear(7),
    ] {
        let d = Memory::default();
        let mut s = running(&d);
        d.inject(fault);
        let result = call(&mut s, spare(4, 7));
        if fault == Fault::NoSpace {
            assert_eq!(result, Err(StoreError::Full));
        } else {
            assert_eq!(result, Err(StoreError::Io), "{fault:?}");
        }
        let mut s = restart(s, &d);
        assert!(s.startup().epochs.is_empty());
        call(&mut s, spare(4, 7)).unwrap();
        assert_eq!(call(&mut s, copy(4, 7)), Ok(records(4, 7)));
    }
}

#[test]
fn an_installed_middle_offset_can_replace_damage_in_an_older_block() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    let _ = report(&mut s);
    let data = d.bytes(FILE).unwrap();
    let header = block::header(&data).unwrap();
    let middle = block::header_len(&data).unwrap() + header.chunks[0].len as usize;
    d.corrupt(FILE, middle + 6, 1).unwrap();
    let mut s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].unavailable, [range(2, 2)]);
    call(&mut s, StoreOp::Install(page(2, 2, Some(member())))).unwrap();
    assert_eq!(call(&mut s, copy(1, 3)), Ok(records(1, 3)));
    let mut s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].unavailable, [range(2, 2)]);
    assert_eq!(call(&mut s, copy(1, 3)), Ok(records(1, 3)));
    call(&mut s, verify(1, 3)).unwrap();
}
