use super::*;
use autobus_core::wire::{RangeReply, Repair};

fn update(source: &mut Host, target: &mut Host) {
    let mut epoch = decided();
    epoch.committed_prefix = Offset::ZERO;
    let view = with_boot(
        with_boot(view(epoch, 20), source.replica.boot),
        target.replica.boot,
    );
    source.replica.on_view(view.clone());
    target.replica.on_view(view);
}

fn pair(src: &Memory, dst: &Memory) -> (Host, Host) {
    let mut source = Host::open(src, member().replica);
    let mut target = Host::open(dst, boot(4, 8));
    source.write(3);
    source.flush();
    update(&mut source, &mut target);
    (source, target)
}

fn request(source: &Host, target: &Host) -> Repair {
    let mut call = decided_call(span(1, 3));
    call.to = target.replica.boot;
    call.required_slot = Slot(20);
    Repair {
        call,
        source: source.replica.boot,
    }
}

fn start(target: &mut Host, repair: Repair) {
    target.out.clear();
    target.send(origin(LinkClass::Control, 77), Request::Repair(repair));
    target.drive();
}

fn take_fetch(target: &mut Host) -> Fetch {
    let Output::Ask {
        to,
        request: Request::Fetch(fetch),
    } = target.out.pop().unwrap()
    else {
        panic!("expected a pull")
    };
    assert_eq!(to, NodeId(2));
    assert_eq!(fetch.select, Select::Copy);
    assert_ne!(fetch.call.id >> 63, 0);
    assert_eq!(fetch.call.to.node, to);
    assert!(fetch.start_ms.is_none());
    fetch
}

fn link(boot: Incarnation, dialed: bool) -> Origin {
    Origin {
        peer: PeerId {
            node: boot.node,
            boot: Some(boot.boot_slot),
        },
        class: LinkClass::Bulk,
        dialed,
        link: 88,
    }
}

fn serve(source: &mut Host, target: &Host, mut fetch: Fetch) -> Reply {
    let from = link(target.replica.boot, false);
    // Exercise a source that returns a shorter page than requested.
    fetch.max_items = fetch.max_items.min(2);
    source.out.clear();
    source.send(from, Request::Fetch(fetch.clone()));
    source.drive();
    let [
        Output::Reply {
            origin,
            reply: Reply::Range(reply),
        },
    ] = source.out.as_slice()
    else {
        panic!("unexpected source output {:?}", source.out)
    };
    assert_eq!(*origin, from);
    assert_eq!(reply.call, fetch.call);
    Reply::Range(reply.clone())
}

fn deliver(target: &mut Host, origin: Origin, reply: Reply) {
    target.replica.on_reply(
        &mut target.store,
        target.now,
        origin,
        reply,
        &mut target.out,
    );
    target.drive();
}

fn done(target: &mut Host, repair: Repair) {
    assert!(
        matches!(target.receive(origin(LinkClass::Control,77), repair.call),
        Ok(RangeDone::Verified(r)) if r.holder == repair.call.to && r.ranges == [repair.call.range])
    );
    assert_eq!(target.replica.next_deadline(), None);
}

#[test]
fn a_spare_pulls_unreleased_records_and_retries_a_lost_final_answer_without_a_copy() {
    let dst = Memory::default();
    let (mut source, mut target) = pair(&Memory::default(), &dst);
    let repair = request(&source, &target);
    assert_eq!(
        source.page(fetch(decided_call(span(1, 3)))),
        Err(RangeError::Unavailable(span(1, 3)))
    );
    start(&mut target, repair);
    for expected in [span(1, 3), span(3, 3)] {
        let fetch = take_fetch(&mut target);
        assert_eq!(fetch.call.range, expected);
        let reply = serve(&mut source, &target, fetch);
        deliver(&mut target, link(source.replica.boot, true), reply);
    }
    done(&mut target, repair);
    let data = dst.bytes("log/p-00000001.data");
    start(&mut target, repair);
    done(&mut target, repair);
    assert_eq!(dst.bytes("log/p-00000001.data"), data);
    assert!(matches!(
        target.query(Request::Verify(repair.call)),
        Ok(RangeDone::Verified(_))
    ));
    let mut copy = fetch(repair.call);
    copy.select = Select::Copy;
    let page = target.page(copy).unwrap();
    assert_eq!(page.scanned_through, offset(3));
    assert!(matches!(page.items, ReadItems::Records(records) if records.len()==3));
}

#[test]
fn both_sides_can_crash_between_pages_and_resume_from_the_first_missing_offset() {
    for crash_source in [true, false] {
        let (src, dst) = (Memory::default(), Memory::default());
        let (mut source, mut target) = pair(&src, &dst);
        let repair = request(&source, &target);
        start(&mut target, repair);
        let first = take_fetch(&mut target);
        let reply = serve(&mut source, &target, first);
        deliver(&mut target, link(source.replica.boot, true), reply);
        let second = take_fetch(&mut target);
        assert_eq!(second.call.range, span(3, 3));
        let delayed = serve(&mut source, &target, second);
        if crash_source {
            drop(source);
            src.crash();
            source = Host::open(&src, boot(2, 12));
            update(&mut source, &mut target);
            deliver(&mut target, link(boot(2, 6), true), delayed);
            assert_eq!(
                target.receive(origin(LinkClass::Control, 77), repair.call),
                Err(RangeError::Stale)
            );
        } else {
            drop(target);
            dst.crash();
            target = Host::open(&dst, boot(4, 13));
            assert!(target.store.startup().epochs.is_empty());
            assert_eq!(target.store.startup().copies[0].range, span(1, 2));
            update(&mut source, &mut target);
        }
        let retry = request(&source, &target);
        start(&mut target, retry);
        let fetch = take_fetch(&mut target);
        assert_eq!(fetch.call.range, span(3, 3));
        let reply = serve(&mut source, &target, fetch);
        deliver(&mut target, link(source.replica.boot, true), reply);
        done(&mut target, retry);
    }
}

#[test]
fn a_short_original_is_fenced_and_never_promotes_copies_into_its_tail() {
    let mut source = Host::new();
    source.write(3);
    source.flush();
    let mut target = Host::open(&Memory::default(), boot(3, 7));
    let Request::Store(mut store) = append(1) else {
        unreachable!()
    };
    store.member.replica = target.replica.boot;
    let member = store.member;
    target.send(origin(LinkClass::Data, 1), Request::Store(store));
    target.drive();
    update(&mut source, &mut target);
    let repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    assert_eq!(fetch.call.range, span(2, 3));
    let reply = serve(&mut source, &target, fetch);
    deliver(&mut target, link(source.replica.boot, true), reply);
    done(&mut target, repair);
    target.out.clear();
    target.send(
        origin(LinkClass::Control, 100),
        Request::Seal(Seal {
            member,
            required_slot: Slot(9),
        }),
    );
    target.drive();
    assert!(
        matches!(target.out.last(), Some(Output::Reply {reply:Reply::Sealed(SealAnswer{tail:Some(t),..}),..}) if t.tail == offset(1))
    );
}

#[test]
fn wrong_route_call_or_boot_cannot_displace_a_pull_and_silence_expires() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let reply = serve(&mut source, &target, fetch);
    let good = link(source.replica.boot, true);
    for bad in [
        link(boot(2, 1), true),
        link(boot(1, 5), true),
        Origin {
            dialed: false,
            ..good
        },
        Origin {
            class: LinkClass::Data,
            ..good
        },
    ] {
        deliver(&mut target, bad, reply.clone());
    }
    let Reply::Range(mut different) = reply.clone() else {
        unreachable!()
    };
    different.call.range = span(1, 1);
    deliver(&mut target, good, Reply::Range(different));
    assert!(target.out.is_empty());
    let deadline = target.replica.next_deadline().unwrap();
    target.replica.on_timeout(deadline, &mut target.out);
    assert_eq!(
        target.receive(origin(LinkClass::Control, 77), repair.call),
        Err(RangeError::Busy)
    );
    assert_eq!(target.replica.next_deadline(), None);
    target.out.clear();
    deliver(&mut target, good, reply);
    assert!(target.out.is_empty());
}

#[test]
fn checks_offsets_watermark_and_decision_before_installing() {
    let dst = Memory::default();
    let (mut source, mut target) = pair(&Memory::default(), &dst);
    let repair = request(&source, &target);
    for malformed in 0..4 {
        start(&mut target, repair);
        let fetch = take_fetch(&mut target);
        let Reply::Range(reply) = serve(&mut source, &target, fetch) else {
            panic!()
        };
        let Ok(RangeDone::Page(mut page)) = reply.result else {
            panic!()
        };
        match malformed {
            0 => page.scanned_through = offset(3),
            1 => page.items = ReadItems::Ids(Vec::new()),
            2 => {
                let ReadItems::Records(records) = &mut page.items else {
                    panic!()
                };
                records.reverse();
            }
            _ => {
                let mut epoch = decided();
                epoch.decision.as_mut().unwrap().version += 1;
                target.replica.on_view(view(epoch, 21));
            }
        }
        deliver(
            &mut target,
            link(source.replica.boot, true),
            Reply::Range(Box::new(RangeReply {
                call: reply.call,
                result: Ok(RangeDone::Page(page)),
            })),
        );
        let error = if malformed == 3 {
            RangeError::Stale
        } else {
            RangeError::Invalid
        };
        assert_eq!(
            target.receive(origin(LinkClass::Control, 77), repair.call),
            Err(error)
        );
        assert!(dst.bytes("log/p-00000001.data").is_none());
    }
}

#[test]
fn consecutive_pages_must_preserve_the_order_of_timestamps() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let repair = request(&source, &target);
    start(&mut target, repair);
    let first = take_fetch(&mut target);
    let reply = serve(&mut source, &target, first);
    let from = link(source.replica.boot, true);
    deliver(&mut target, from, reply);

    let second = take_fetch(&mut target);
    let Reply::Range(mut page) = serve(&mut source, &target, second) else {
        panic!()
    };
    let Ok(RangeDone::Page(ReadPage {
        items: ReadItems::Records(records),
        ..
    })) = &mut page.result
    else {
        panic!()
    };
    let record = &records[0];
    records[0] = Record::new(RecordFields {
        position: record.position(),
        queue: record.queue().clone(),
        headers: Default::default(),
        timestamp_ms: 19, // The prior page ended at 20.
        msg_id: None,
        payload: Default::default(),
    });
    deliver(&mut target, from, Reply::Range(page));
    assert_eq!(
        target.receive(origin(LinkClass::Control, 77), repair.call),
        Err(RangeError::Invalid)
    );
    start(&mut target, repair);
    let retry = take_fetch(&mut target);
    assert_eq!(retry.call.range, span(3, 3));
    let reply = serve(&mut source, &target, retry);
    deliver(&mut target, from, reply);
    done(&mut target, repair);
}

#[test]
fn a_halt_ends_a_pending_pull_even_if_the_answer_arrives_later() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let repair = request(&source, &target);
    start(&mut target, repair);
    let first = take_fetch(&mut target);
    let delayed = serve(&mut source, &target, first);
    start(&mut target, repair);
    assert!(target.out.is_empty());
    assert_eq!(target.replica.pulls.len(), 1);
    target
        .replica
        .on_store_event(&mut target.store, NOW, StoreEvent::Halted, &mut target.out);
    assert_eq!(
        target.receive(origin(LinkClass::Control, 77), repair.call),
        Err(RangeError::Io)
    );
    assert_eq!(target.replica.next_deadline(), None);
    target.out.clear();
    deliver(&mut target, link(source.replica.boot, true), delayed);
    target.send(origin(LinkClass::Control, 77), Request::Repair(repair));
    assert!(target.out.is_empty() && target.replica.pending.is_empty());
}
