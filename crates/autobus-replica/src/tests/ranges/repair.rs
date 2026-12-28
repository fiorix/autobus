use super::*;
use autobus_core::store::Install;
use autobus_core::wire::{RangeReply, Repair};

pub(super) fn update(source: &mut Host, target: &mut Host) {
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

pub(super) fn request(source: &Host, target: &Host) -> Repair {
    let mut call = decided_call(span(1, 3));
    call.to = target.replica.boot;
    call.required_slot = Slot(20);
    Repair {
        call,
        source: source.replica.boot,
    }
}

pub(super) fn start(target: &mut Host, repair: Repair) {
    target.out.clear();
    target.send(origin(LinkClass::Control, 77), Request::Repair(repair));
    target.drive();
}

pub(super) fn take_fetch(target: &mut Host) -> Fetch {
    take_from(target, NodeId(2))
}

fn take_from(target: &mut Host, node: NodeId) -> Fetch {
    let Output::Ask {
        to,
        request: Request::Fetch(fetch),
    } = target.out.pop().unwrap()
    else {
        panic!("expected a pull")
    };
    assert_eq!(to, node);
    assert_eq!(fetch.select, Select::Copy);
    assert_ne!(fetch.call.id >> 63, 0);
    assert_eq!(fetch.call.to.node, to);
    assert!(fetch.start_ms.is_none());
    fetch
}

fn offer(target: &mut Host, id: u64, source: Incarnation) -> (Origin, Repair) {
    let alt = Repair {
        call: RangeCall {
            id,
            to: target.replica.boot,
            ..decided_call(span(1, 3))
        },
        source,
    };
    let caller = origin(LinkClass::Control, id);
    target.send(caller, Request::Repair(alt));
    (caller, alt)
}

fn answer(target: &mut Host, caller: Origin, repair: Repair) -> Result<RangeDone, RangeError> {
    let index = target
        .out
        .iter()
        .position(|output| {
            matches!(output, Output::Reply { origin, reply: Reply::Range(r) }
            if *origin == caller && r.call == repair.call)
        })
        .expect("answer for this caller and repair");
    let Output::Reply {
        reply: Reply::Range(reply),
        ..
    } = target.out.remove(index)
    else {
        unreachable!()
    };
    reply.result
}

pub(super) fn link(boot: Incarnation, dialed: bool) -> Origin {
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

pub(super) fn serve(source: &mut Host, target: &Host, mut fetch: Fetch) -> Reply {
    // Exercise a source that returns a shorter page than requested.
    fetch.max_items = fetch.max_items.min(2);
    serve_all(source, target, fetch)
}

fn serve_all(source: &mut Host, target: &Host, fetch: Fetch) -> Reply {
    let from = link(target.replica.boot, false);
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

pub(super) fn deliver(target: &mut Host, origin: Origin, reply: Reply) {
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

fn ban(view: &mut Arc<RegistryView>, boot: Incarnation) {
    Arc::make_mut(&mut Arc::make_mut(view).nodes)
        .get_mut(&boot.node)
        .unwrap()
        .banned
        .push(boot);
}

#[test]
fn a_copy_of_small_records_takes_few_pages() {
    const LAST: u64 = 20_000;
    let open = |boot| Host::start(Memory::default().open(checks::roomy(512)).unwrap(), boot);
    let (mut source, mut target) = (open(member().replica), open(boot(4, 8)));
    let records = (1..=LAST).map(|n| {
        Record::new(RecordFields {
            position: Position::new(GENERATION, Epoch::FIRST, offset(n)).unwrap(),
            queue: QueueName::new("orders").unwrap(),
            headers: Default::default(),
            timestamp_ms: n,
            msg_id: None,
            payload: vec![1; 16].into(),
        })
    });
    let store = Store {
        member: member(),
        required_slot: Slot(8),
        committed: Offset::ZERO,
        records: records.collect(),
    };
    source.send(origin(LinkClass::Data, 1), Request::Store(store));
    source.flush();
    let mut epoch = decided();
    epoch.committed_prefix = Offset::ZERO;
    epoch.decision.as_mut().unwrap().end = offset(LAST);
    for host in [&mut source, &mut target] {
        host.replica.on_view(view(epoch.clone(), 20));
    }
    let mut repair = request(&source, &target);
    repair.call.range = span(1, LAST);
    start(&mut target, repair);
    for page in [span(1, 16_384), span(16_385, LAST)] {
        let fetch = take_fetch(&mut target);
        assert_eq!(fetch.call.range, span(page.first().get(), LAST));
        let reply = serve_all(&mut source, &target, fetch);
        assert!(matches!(&reply, Reply::Range(answer)
            if matches!(&answer.result, Ok(RangeDone::Page(p)) if p.scanned_through == page.last())));
        deliver(&mut target, link(repair.source, true), reply);
    }
    done(&mut target, repair);
}

#[test]
fn a_banned_source_supplies_neither_a_page_nor_evidence_of_damage() {
    for damage in [false, true] {
        let dst = Memory::default();
        let (mut source, mut target) = pair(&Memory::default(), &dst);
        let repair = request(&source, &target);
        start(&mut target, repair);
        let page = take_fetch(&mut target);
        let mut reply = serve(&mut source, &target, page);
        let Reply::Range(answer) = &mut reply else {
            panic!()
        };
        assert!(matches!(answer.result, Ok(RangeDone::Page(_))));
        if damage {
            answer.result = Err(RangeError::Corrupt(repair.call.range));
        }
        let mut newer = view(decided(), 21);
        ban(&mut newer, repair.source);
        target.replica.on_view(newer);
        deliver(&mut target, link(repair.source, true), reply);
        let caller = origin(LinkClass::Control, 77);
        assert_eq!(target.receive(caller, repair.call), Err(RangeError::Stale));
        assert!(dst.bytes("log/p-00000001.data").is_none());
        assert_eq!(target.replica.next_deadline(), None);
        target.out.clear();
        target.send(caller, Request::Repair(repair));
        assert!(target.replica.pending.is_empty());
        assert_eq!(target.receive(caller, repair.call), Err(RangeError::Stale));
    }
}

#[test]
fn a_ban_during_install_withholds_the_receipt() {
    for banned in [boot(1, 5), boot(2, 6), boot(4, 8)] {
        let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
        let mut repair = request(&source, &target);
        repair.call.range = span(1, 2);
        start(&mut target, repair);
        let page = take_fetch(&mut target);
        let reply = serve(&mut source, &target, page);
        target.replica.on_reply(
            &mut target.store,
            target.now,
            link(repair.source, true),
            reply,
            &mut target.out,
        );
        assert_eq!(target.replica.pending.ranges().len(), 1);
        let mut newer = view(decided(), 21);
        ban(&mut newer, banned);
        target.replica.on_view(newer);
        assert_eq!(
            target.receive(origin(LinkClass::Control, 77), repair.call),
            Err(RangeError::Stale)
        );
        assert_eq!(target.replica.next_deadline(), None);
    }
}

#[test]
fn a_ban_ends_a_silent_pull_and_skips_a_banned_alternate() {
    let (source, mut target) = pair(&Memory::default(), &Memory::default());
    let first = request(&source, &target);
    start(&mut target, first);
    let lost = take_fetch(&mut target);
    let (y, second) = offer(&mut target, 2, boot(3, 7));
    let (_, third) = offer(&mut target, 3, boot(1, 5));
    target.now = MonoTime::from_millis(5);
    assert!(target.replica.next_deadline().unwrap() > target.now);
    let mut newer = view(decided(), 21);
    ban(&mut newer, first.source);
    ban(&mut newer, second.source);
    target.replica.on_view(newer);
    assert!(target.replica.next_deadline().unwrap() <= target.now);
    target.replica.on_timeout(target.now, &mut target.out);
    let next = take_from(&mut target, third.source.node);
    assert_ne!(next.call.id, lost.call.id);
    assert_eq!(
        answer(&mut target, origin(LinkClass::Control, 77), first),
        Err(RangeError::Stale)
    );
    assert_eq!(answer(&mut target, y, second), Err(RangeError::Stale));
    assert!(target.out.is_empty());
    assert!(target.replica.next_deadline().unwrap() > target.now);
}

#[test]
fn a_later_boot_of_a_banned_source_can_copy_its_other_history() {
    let disk = Memory::default();
    let (old, mut target) = pair(&disk, &Memory::default());
    let banned = old.replica.boot;
    drop(old);
    disk.crash();
    let mut source = Host::open(&disk, boot(2, 21));
    let mut newer = with_boot(view(decided(), 22), source.replica.boot);
    ban(&mut newer, banned);
    source.replica.on_view(newer.clone());
    target.replica.on_view(newer);
    let repair = request(&source, &target);
    start(&mut target, repair);
    for _ in 0..2 {
        let page = take_fetch(&mut target);
        let reply = serve(&mut source, &target, page);
        deliver(&mut target, link(repair.source, true), reply);
    }
    done(&mut target, repair);
    let mut copy = fetch(repair.call);
    copy.select = Select::Copy;
    assert!(matches!(
        target.query_from(link(repair.source, false), Request::Fetch(copy)),
        Ok(RangeDone::Page(page)) if page.scanned_through == offset(3)
    ));
}

#[test]
fn a_lost_pull_switches_to_the_waiting_source_and_answers_its_caller() {
    let dst = Memory::default();
    let (mut source, mut target) = pair(&Memory::default(), &dst);
    let mut alternate = request(&source, &target);
    let first = Repair {
        source: boot(1, 5),
        ..alternate
    };
    alternate.call.timeout_ms = 35;
    alternate.call.required_slot = Slot(19);
    let x = origin(LinkClass::Control, 77);
    let y = Origin {
        peer: link(boot(3, 7), false).peer,
        ..origin(LinkClass::Control, 78)
    };
    start(&mut target, first);
    let lost = take_from(&mut target, NodeId(1));
    target.now = MonoTime::from_millis(20);
    // Two coordinators can use the same call number.
    target.send(y, Request::Repair(alternate));
    target.send(y, Request::Repair(alternate));
    assert!(target.out.is_empty(), "{:?}", target.out);

    target.now = target.replica.next_deadline().unwrap();
    target.replica.on_timeout(target.now, &mut target.out);
    let fetch = take_fetch(&mut target);
    assert_ne!(lost.call.id, fetch.call.id);
    assert_eq!(fetch.call.timeout_ms, alternate.call.timeout_ms);
    assert_eq!(fetch.call.required_slot, alternate.call.required_slot);
    assert_eq!(target.receive(x, first.call), Err(RangeError::OutOfTime));
    target.out.clear();
    let reply = serve(&mut source, &target, fetch);
    let from = link(source.replica.boot, true);
    deliver(&mut target, from, reply);
    let fetch = take_fetch(&mut target);
    assert_eq!(fetch.call.range, span(3, 3));
    let reply = serve(&mut source, &target, fetch);
    deliver(&mut target, from, reply);
    assert!(matches!(
        target.receive(y, alternate.call),
        Ok(RangeDone::Verified(receipt)) if receipt.ranges == [alternate.call.range]
    ));
    assert_eq!(target.replica.next_deadline(), None);
    drop(target);
    dst.crash();
    let reopened = Host::open(&dst, boot(4, 12));
    assert_eq!(reopened.store.startup().copies[0].range, span(1, 3));
}

#[test]
fn only_two_distinct_sources_for_this_stretch_can_wait() {
    let (source, mut target) = pair(&Memory::default(), &Memory::default());
    let mut cluster = view(decided(), 21);
    let nodes = Arc::make_mut(&mut Arc::make_mut(&mut cluster).nodes);
    let mut extra = nodes[&NodeId(3)].clone();
    extra.boot = Some(Slot(20));
    extra.replica = ReplicaId(5);
    nodes.insert(NodeId(5), extra);
    target.replica.on_view(cluster);

    let first = request(&source, &target);
    start(&mut target, first);
    take_fetch(&mut target);
    let mut different = first;
    different.source = boot(3, 7);
    different.call.range = span(2, 3);
    let caller = origin(LinkClass::Control, 90);
    target.send(caller, Request::Repair(different));
    assert_eq!(
        answer(&mut target, caller, different),
        Err(RangeError::RepairBusy)
    );
    let (x, duplicate) = offer(&mut target, 1, first.source);
    assert_eq!(
        answer(&mut target, x, duplicate),
        Err(RangeError::RepairBusy)
    );
    let (y, second) = offer(&mut target, 2, boot(3, 7));
    target.send(y, Request::Repair(second));
    let (z, duplicate) = offer(&mut target, 3, second.source);
    assert_eq!(
        answer(&mut target, z, duplicate),
        Err(RangeError::RepairBusy)
    );
    offer(&mut target, 4, boot(1, 5));
    let (last, overflow) = offer(&mut target, 5, boot(5, 20));
    assert_eq!(
        answer(&mut target, last, overflow),
        Err(RangeError::RepairBusy)
    );
    assert!(target.out.is_empty());
    assert_eq!(target.replica.alternates.len(), 2);
    assert_eq!(target.replica.pulls.len(), 1);
    assert_eq!(target.replica.pending.ranges().len(), 0);
}

#[test]
fn a_failed_second_page_keeps_the_installed_prefix_and_the_next_sources_in_order() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let first = request(&source, &target);
    start(&mut target, first);
    let page = take_fetch(&mut target);
    let reply = serve(&mut source, &target, page);
    // Other coordinators ask while the first page is on disk.
    target.replica.on_reply(
        &mut target.store,
        target.now,
        link(first.source, true),
        reply,
        &mut target.out,
    );
    assert_eq!(target.replica.pending.ranges().len(), 1);
    let (y, second) = offer(&mut target, 2, boot(3, 7));
    let (z, third) = offer(&mut target, 3, boot(1, 5));
    target.drive();
    for (caller, current) in [(origin(LinkClass::Control, 77), first), (y, second)] {
        let page = take_from(&mut target, current.source.node);
        assert_eq!(page.call.range, span(3, 3));
        let failure = RangeError::Unavailable(page.call.range);
        let reply = Reply::Range(Box::new(RangeReply {
            call: page.call,
            result: Err(failure),
        }));
        deliver(&mut target, link(current.source, true), reply);
        assert_eq!(answer(&mut target, caller, current), Err(failure));
    }
    let last = take_from(&mut target, third.source.node);
    assert_eq!(last.call.range, span(3, 3));
    assert!(target.out.is_empty());
    assert!(target.replica.alternates.is_empty());
    target.replica.on_store_event(
        &mut target.store,
        target.now,
        StoreEvent::Halted,
        &mut target.out,
    );
    assert_eq!(answer(&mut target, z, third), Err(RangeError::Io));
}

#[test]
fn an_alternate_needs_the_same_decision_and_a_current_boot_at_promotion() {
    for change_decision in [false, true] {
        let (source, mut target) = pair(&Memory::default(), &Memory::default());
        let first = request(&source, &target);
        start(&mut target, first);
        take_fetch(&mut target);
        let (y, second) = offer(&mut target, 2, boot(3, 7));
        let (z, third) = offer(&mut target, 3, boot(1, 5));
        let mut epoch = decided();
        if change_decision {
            epoch.decision.as_mut().unwrap().version += 1;
        }
        target
            .replica
            .on_view(with_boot(view(epoch, 21), boot(3, 21)));
        target.now = target.replica.next_deadline().unwrap();
        target.replica.on_timeout(target.now, &mut target.out);
        assert_eq!(
            answer(&mut target, origin(LinkClass::Control, 77), first),
            Err(RangeError::OutOfTime)
        );
        assert_eq!(answer(&mut target, y, second), Err(RangeError::Stale));
        if change_decision {
            assert_eq!(answer(&mut target, z, third), Err(RangeError::Stale));
            assert_eq!(target.replica.next_deadline(), None);
        } else {
            take_from(&mut target, third.source.node);
        }
        assert!(target.out.is_empty() && target.replica.alternates.is_empty());
    }
}

#[test]
fn a_source_that_reboots_during_install_leaves_the_next_caller_to_verify() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let first = request(&source, &target);
    start(&mut target, first);
    let page = take_fetch(&mut target);
    let reply = serve(&mut source, &target, page);
    target.replica.on_reply(
        &mut target.store,
        target.now,
        link(first.source, true),
        reply,
        &mut target.out,
    );
    let (y, second) = offer(&mut target, 2, boot(3, 7));
    target
        .replica
        .on_view(with_boot(view(decided(), 21), boot(2, 21)));
    target.drive();
    assert_eq!(
        answer(&mut target, origin(LinkClass::Control, 77), first),
        Err(RangeError::Stale)
    );
    let fetch = take_from(&mut target, second.source.node);
    assert_eq!(fetch.call.range, span(3, 3));
    assert!(target.out.is_empty());
    target.now = target.replica.next_deadline().unwrap();
    target.replica.on_timeout(target.now, &mut target.out);
    assert_eq!(answer(&mut target, y, second), Err(RangeError::OutOfTime));
}

#[test]
fn waiting_calls_verify_the_synced_copy_or_learn_of_a_halt() {
    for halt in [false, true] {
        let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
        let first = request(&source, &target);
        start(&mut target, first);
        let (y, second) = offer(&mut target, 2, boot(3, 7));
        let (z, third) = offer(&mut target, 3, boot(1, 5));
        target.send(y, Request::Repair(second));
        if halt {
            take_fetch(&mut target);
            target.replica.on_store_event(
                &mut target.store,
                target.now,
                StoreEvent::Halted,
                &mut target.out,
            );
        } else {
            for _ in 0..2 {
                let page = take_fetch(&mut target);
                let reply = serve(&mut source, &target, page);
                deliver(&mut target, link(first.source, true), reply);
            }
        }
        let result = answer(&mut target, origin(LinkClass::Control, 77), first);
        if halt {
            assert_eq!(result, Err(RangeError::Io));
        } else {
            assert!(matches!(result, Ok(RangeDone::Verified(_))));
        }
        assert_eq!(answer(&mut target, y, second), result);
        assert_eq!(answer(&mut target, z, third), result);
        assert!(target.out.is_empty() && target.replica.alternates.is_empty());
        assert_eq!(target.replica.next_deadline(), None);
    }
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

// It was given the copy as a node that stores, and is none any more. The
// members can have lost the records since.
#[test]
fn a_node_whose_role_was_taken_answers_for_the_copy_it_has() {
    let (mut source, mut kept) = pair(&Memory::default(), &Memory::default());
    let given = request(&source, &kept);
    start(&mut kept, given);
    for _ in 0..2 {
        let fetch = take_fetch(&mut kept);
        let reply = serve(&mut source, &kept, fetch);
        deliver(&mut kept, link(source.replica.boot, true), reply);
    }
    done(&mut kept, given);

    let mut member = Host::open(&Memory::default(), boot(3, 9));
    let mut epoch = decided();
    epoch.committed_prefix = Offset::ZERO;
    let mut taken = view(epoch, 21);
    for host in [&source, &kept, &member] {
        taken = with_boot(taken, host.replica.boot);
    }
    let nodes = Arc::make_mut(&mut Arc::make_mut(&mut taken).nodes);
    nodes.get_mut(&NodeId(4)).unwrap().roles = Roles::default();
    for host in [&mut kept, &mut member] {
        host.replica.on_view(taken.clone());
    }
    assert!(matches!(
        kept.query(Request::Verify(given.call)),
        Ok(RangeDone::Verified(receipt)) if receipt.ranges == [span(1, 3)]
    ));
    // That copy is not on record, so it is given nothing for it.
    start(&mut kept, given);
    assert_eq!(
        kept.receive(origin(LinkClass::Control, 77), given.call),
        Err(RangeError::Unavailable(span(1, 3)))
    );
    let repair = request(&kept, &member);
    start(&mut member, repair);
    for _ in 0..2 {
        let fetch = take_from(&mut member, NodeId(4));
        let reply = serve(&mut kept, &member, fetch);
        deliver(&mut member, link(kept.replica.boot, true), reply);
    }
    done(&mut member, repair);
}

// What makes a node one that is given nothing new.
const RETIRED: [fn(&mut NodeView); 2] = [
    |node| node.state = NodeState::Draining,
    |node| node.roles = Roles::default(),
];

// The epoch is recovered with `on_record` as the copy of the target, which is
// no member, and the target is `retired` since.
fn retire(
    source: &mut Host,
    target: &mut Host,
    on_record: Option<OffsetRange>,
    retired: fn(&mut NodeView),
) {
    let node = target.replica.boot.node;
    let mut epoch = recovered();
    let copy = on_record.map(|range| Location { node, range });
    epoch.locations.extend(copy);
    let mut view = [&*source, &*target]
        .into_iter()
        .fold(view(epoch, 21), |view, host| {
            with_boot(view, host.replica.boot)
        });
    let nodes = Arc::make_mut(&mut Arc::make_mut(&mut view).nodes);
    retired(nodes.get_mut(&node).unwrap());
    for host in [source, target] {
        host.replica.on_view(view.clone());
    }
}

#[test]
fn a_copy_on_record_is_made_good_whatever_the_role_of_its_node_is_now() {
    for retired in RETIRED {
        let disk = Memory::default();
        let (mut source, mut target) = pair(&Memory::default(), &disk);
        let repair = request(&source, &target);
        let copy = |source: &mut Host, target: &mut Host| {
            start(target, repair);
            while matches!(target.out.last(), Some(Output::Ask { .. })) {
                let fetch = take_fetch(target);
                let reply = serve(source, target, fetch);
                deliver(target, link(source.replica.boot, true), reply);
            }
            done(target, repair);
        };
        copy(&mut source, &mut target);
        let path = "log/p-00000001.data";
        let block = disk.bytes(path).unwrap().split_off(4096);
        let payload = block.windows(64).position(|of| of == [1; 64]);
        disk.corrupt(path, 4096 + payload.unwrap(), 1).unwrap();

        retire(&mut source, &mut target, Some(span(1, 3)), retired);
        let check = Request::Verify(repair.call);
        let found = target.query(check.clone());
        assert!(matches!(found, Err(RangeError::Corrupt(_))), "{found:?}");
        copy(&mut source, &mut target);
        let found = target.query(check);
        assert!(matches!(found, Ok(RangeDone::Verified(_))), "{found:?}");
    }
}

#[test]
fn a_node_that_is_given_nothing_new_is_not_given_what_is_only_partly_on_record() {
    for retired in RETIRED {
        for on_record in [None, Some(span(1, 2)), Some(span(2, 3))] {
            let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
            let mut repair = request(&source, &target);
            retire(&mut source, &mut target, on_record, retired);
            start(&mut target, repair);
            assert_eq!(
                target.receive(origin(LinkClass::Control, 77), repair.call),
                Err(RangeError::Unavailable(span(1, 3)))
            );
            if let Some(range) = on_record {
                repair.call.range = range;
                start(&mut target, repair);
                assert_eq!(take_fetch(&mut target).call.range, range);
            }
        }
    }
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

fn short_original() -> (Host, Host, Member) {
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
    (source, target, member)
}

#[test]
fn a_sealed_member_with_its_reader_in_use_turns_away_a_copy_as_busy() {
    let mut target = Host::new();
    target.write(3);
    target.replica.on_view(view(decided(), 11));
    let lower = RangeCall {
        id: 2,
        ..decided_call(span(1, 1))
    };
    target.query(Request::Verify(lower)).unwrap();
    target.out.clear();

    let caller = origin(LinkClass::Control, 77);
    let upper = RangeCall {
        id: 4,
        ..decided_call(span(3, 3))
    };
    target.send(caller, Request::Verify(upper));
    assert_eq!(target.replica.pending.ranges().len(), 1);
    let mut repair = Repair {
        call: RangeCall { id: 5, ..lower },
        source: boot(3, 7),
    };
    target.send(caller, Request::Repair(repair));
    assert_eq!(answer(&mut target, caller, repair), Err(RangeError::Busy));
    assert!(target.out.is_empty());
    assert!(matches!(
        target.receive(caller, upper),
        Ok(RangeDone::Verified(_))
    ));

    repair.call.id += 2;
    start(&mut target, repair);
    done(&mut target, repair);
}

#[test]
fn a_gap_and_a_busy_source_leave_the_copy_unfinished() {
    let (source, mut target, _) = short_original();
    let repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    assert_eq!(fetch.call.range, span(2, 3));
    let reply = Reply::Range(Box::new(RangeReply {
        call: fetch.call,
        result: Err(RangeError::Busy),
    }));
    deliver(&mut target, link(repair.source, true), reply);
    assert_eq!(
        target.receive(origin(LinkClass::Control, 77), repair.call),
        Err(RangeError::Unfinished)
    );
}

#[test]
fn a_slow_scan_leaves_time_to_fetch_on_the_longer_retry() {
    let (mut source, mut target, _) = short_original();
    let mut repair = request(&source, &target);
    // Fence and seal once so the delayed operation is the scan itself.
    assert_eq!(
        target.query(Request::Verify(repair.call)),
        Err(RangeError::Unavailable(span(2, 3)))
    );
    let caller = origin(LinkClass::Control, 77);
    for timeout in [60_000, 120_000] {
        repair.call.id += 1;
        repair.call.timeout_ms = timeout;
        target.out.clear();
        target.send(caller, Request::Repair(repair));
        assert_eq!(target.replica.pending.ranges().len(), 1);
        target.now = target.now + std::time::Duration::from_millis(60_100);
        target.drive();
        if timeout == 60_000 {
            assert_eq!(
                answer(&mut target, caller, repair),
                Err(RangeError::OutOfTime)
            );
            assert!(target.out.is_empty() && target.replica.pulls.is_empty());
        }
    }
    let fetch = take_fetch(&mut target);
    assert_eq!(fetch.call.timeout_ms, 59_900);
    assert_eq!(fetch.call.range, span(2, 3));
    let reply = serve(&mut source, &target, fetch);
    deliver(&mut target, link(repair.source, true), reply);
    done(&mut target, repair);
}

#[test]
fn a_short_original_is_fenced_and_never_promotes_copies_into_its_tail() {
    let (mut source, mut target, member) = short_original();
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
        Err(RangeError::OutOfTime)
    );
    assert_eq!(target.replica.next_deadline(), None);
    target.out.clear();
    deliver(&mut target, good, reply);
    assert!(target.out.is_empty());
}

#[test]
fn a_page_at_the_deadline_leaves_no_time_to_install() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let reply = serve(&mut source, &target, fetch);
    target.now = target.replica.next_deadline().unwrap();
    deliver(&mut target, link(repair.source, true), reply);
    assert_eq!(
        target.receive(origin(LinkClass::Control, 77), repair.call),
        Err(RangeError::OutOfTime)
    );
    assert_eq!(target.replica.next_deadline(), None);
}

#[test]
fn a_source_refusal_leaves_the_copy_unfinished() {
    let (source, mut target) = pair(&Memory::default(), &Memory::default());
    let mut repair = request(&source, &target);
    for error in [
        RangeError::Busy,
        RangeError::Behind { applied: Slot(9) },
        RangeError::RepairBusy,
        RangeError::OutOfTime,
        RangeError::Stale,
    ] {
        repair.call.id += 1;
        start(&mut target, repair);
        let fetch = take_fetch(&mut target);
        let reply = Reply::Range(Box::new(RangeReply {
            call: fetch.call,
            result: Err(error),
        }));
        deliver(&mut target, link(repair.source, true), reply);
        assert_eq!(
            target.receive(origin(LinkClass::Control, 77), repair.call),
            Err(RangeError::Unfinished)
        );
        assert_eq!(target.replica.next_deadline(), None);
    }
}

// The source can have applied more of the log than this view has seen.
#[test]
fn a_source_that_has_trimmed_the_records_says_so_and_is_not_to_blame() {
    let (source, mut target) = pair(&Memory::default(), &Memory::default());
    let repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let (caller, alt) = offer(&mut target, 78, boot(3, 7));
    let trimmed = Err(RangeError::Trimmed { floor: offset(2) });
    let reply = Reply::Range(Box::new(RangeReply {
        call: fetch.call,
        result: trimmed.clone(),
    }));
    deliver(&mut target, link(repair.source, true), reply);
    let first = origin(LinkClass::Control, 77);
    assert_eq!(answer(&mut target, first, repair), trimmed);
    // Whoever waited has its turn, and needs no source once this view has
    // caught up.
    let fetch = take_from(&mut target, NodeId(3));
    let epoch = EpochView {
        floor: offset(2),
        ..decided()
    };
    let view = with_boot(view(epoch, 21), source.replica.boot);
    let view = with_boot(view, target.replica.boot);
    target.replica.on_view(view);
    let reply = Reply::Range(Box::new(RangeReply {
        call: fetch.call,
        result: Err(RangeError::Busy),
    }));
    deliver(&mut target, link(alt.source, true), reply);
    assert_eq!(answer(&mut target, caller, alt), trimmed);
    assert!(target.out.is_empty(), "{:?}", target.out);
    assert_eq!(target.replica.next_deadline(), None);
}

#[test]
fn a_floor_that_only_the_store_knows_ends_a_copy_and_a_check_of_what_is_there() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let mut repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let reply = serve(&mut source, &target, fetch);
    target.trim(Trimmed::Through(offset(1)));
    deliver(&mut target, link(repair.source, true), reply);
    let trimmed = Err(RangeError::Trimmed { floor: offset(1) });
    let caller = origin(LinkClass::Control, 77);
    assert_eq!(answer(&mut target, caller, repair), trimmed);
    assert_eq!(target.query(Request::Verify(repair.call)), trimmed);
    // What is above it is copied from a source that knows of it too.
    source.trim(Trimmed::Through(offset(1)));
    repair.call.id += 1;
    repair.call.range = span(2, 3);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let reply = serve(&mut source, &target, fetch);
    deliver(&mut target, link(repair.source, true), reply);
    done(&mut target, repair);
}

#[test]
fn a_busy_installer_leaves_the_copy_unfinished() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let repair = request(&source, &target);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let reply = serve(&mut source, &target, fetch);
    // Occupy the installer until the target submits the fetched page.
    let Request::Store(one) = append(1) else {
        unreachable!()
    };
    let install = StoreOp::Install(Install {
        key: repair.call.key,
        decided_at: repair.call.decision.unwrap().decided_at,
        required_slot: repair.call.required_slot,
        original: None,
        range: span(1, 1),
        records: one.records,
    });
    assert!(matches!(
        target.store.submit(install, target.now),
        Ok(Started::Pending(_))
    ));
    deliver(&mut target, link(repair.source, true), reply);
    assert_eq!(
        target.receive(origin(LinkClass::Control, 77), repair.call),
        Err(RangeError::Unfinished)
    );
}

#[test]
fn a_spare_without_a_free_reader_turns_away_a_check_as_busy() {
    let (mut source, mut target) = pair(&Memory::default(), &Memory::default());
    let mut repair = request(&source, &target);
    repair.call.range = span(1, 2);
    start(&mut target, repair);
    let fetch = take_fetch(&mut target);
    let reply = serve(&mut source, &target, fetch);
    deliver(&mut target, link(repair.source, true), reply);
    done(&mut target, repair);
    target.out.clear();
    let caller = origin(LinkClass::Control, 77);
    let other = RangeCall {
        id: 2,
        range: span(1, 1),
        ..repair.call
    };
    target.send(caller, Request::Verify(repair.call));
    assert_eq!(target.replica.pending.ranges().len(), 1);
    target.send(caller, Request::Verify(other));
    assert!(
        matches!(target.out.pop(), Some(Output::Reply { reply: Reply::Range(r), .. })
        if r.call == other && r.result == Err(RangeError::Busy))
    );
    done(&mut target, repair);
}

#[test]
fn a_source_error_at_the_deadline_survives_until_the_pull_expires() {
    for tick_first in [false, true] {
        for error in [
            RangeError::Corrupt(span(1, 3)),
            RangeError::Unavailable(span(2, 3)),
        ] {
            let (source, mut target) = pair(&Memory::default(), &Memory::default());
            let repair = request(&source, &target);
            start(&mut target, repair);
            let fetch = take_fetch(&mut target);
            let reply = Reply::Range(Box::new(RangeReply {
                call: fetch.call,
                result: Err(error),
            }));
            target.now = target.replica.next_deadline().unwrap();
            if tick_first {
                target.replica.on_timeout(target.now, &mut target.out);
            }
            deliver(&mut target, link(repair.source, true), reply);
            if !tick_first {
                target.replica.on_timeout(target.now, &mut target.out);
            }
            // Once the timer answered the caller, the late reply has no
            // pull left to match. Neither order produces a second answer.
            let expected = if tick_first {
                RangeError::OutOfTime
            } else {
                error
            };
            assert_eq!(
                answer(&mut target, origin(LinkClass::Control, 77), repair),
                Err(expected)
            );
            assert!(target.out.is_empty());
            assert_eq!(target.replica.next_deadline(), None);
        }
    }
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

// Only B flushes before the original members disappear. A and C retain
// their journals and lose both records from memory. D only ever gets 2.
fn install_on_spare(disk: &Memory, lose_reply: bool) -> EpochView {
    use autobus_storage::trace::{Operation, Trace};

    let mut source = Host::new();
    source.write(2);
    source.flush();
    let trace = Trace::default();
    let mut spare = Host::start(
        disk.open_traced(Host::config(), &trace).unwrap(),
        boot(4, 8),
    );
    let mut epoch = decided();
    epoch.committed_prefix = Offset::ZERO;
    let decision = epoch.decision.as_mut().unwrap();
    decision.end = offset(2);
    decision.sources.push(Location {
        node: NodeId(2),
        range: span(1, 2),
    });
    let applied = view(epoch.clone(), 20);
    source.replica.on_view(applied.clone());
    spare.replica.on_view(applied);
    let mut repair = request(&source, &spare);
    repair.call.range = span(2, 2);
    start(&mut spare, repair);
    let pull = take_fetch(&mut spare);
    assert_eq!(pull.call.range, span(2, 2));
    let reply = serve(&mut source, &spare, pull);
    trace.take();
    spare.replica.on_reply(
        &mut spare.store,
        spare.now,
        link(source.replica.boot, true),
        reply,
        &mut spare.out,
    );
    if lose_reply {
        // Discard the answer before the next coordinator can see it.
        done(&mut spare, repair);
        spare.out.clear();
        return epoch;
    }
    // Stop during installation, after payload sync but before read-back
    // and the journal receipt. Startup has to discover the stamped block.
    for _ in 0..100 {
        assert!(spare.store.step(Worker::Flusher));
        if trace.take().iter().any(|e| {
            e.io.operation == Operation::Sync && e.io.path.ends_with(".data") && e.result.is_ok()
        }) {
            assert!(spare.out.is_empty());
            return epoch;
        }
        assert!(spare.store.poll().is_none());
    }
    panic!("copy never synced");
}

#[test]
fn a_spare_preserves_offset_two_and_its_id_after_offset_one_is_lost() {
    for lose_reply in [false, true] {
        let (a, c, d) = (Memory::default(), Memory::default(), Memory::default());
        let mut first = Host::open(&a, boot(1, 5));
        let mut third = Host::open(&c, boot(3, 7));
        first.write(2);
        third.write(2);
        let mut epoch = install_on_spare(&d, lose_reply);
        drop((first, third));
        for disk in [&a, &c, &d] {
            disk.crash();
        }
        let mut spare = Host::open(&d, boot(4, 21));
        assert!(spare.store.startup().epochs.is_empty());
        assert_eq!(spare.store.startup().copies.len(), 1);
        assert_eq!(spare.store.startup().copies[0].range, span(2, 2));
        let holder = spare.replica.boot;
        let mut first = Host::open(&a, boot(1, 22));
        let mut third = Host::open(&c, boot(3, 23));
        let boots = [holder, first.replica.boot, third.replica.boot];
        let current = |epoch, slot| {
            let mut applied = boots.into_iter().fold(view(epoch, slot), with_boot);
            Arc::make_mut(&mut Arc::make_mut(&mut applied).nodes)
                .get_mut(&NodeId(2))
                .unwrap()
                .up = false;
            applied
        };
        // C takes over from A. No original can answer for 1. The new
        // decision version keeps the same end and decision slot.
        let coordinator = Origin {
            class: LinkClass::Control,
            ..link(third.replica.boot, false)
        };
        let mut call = RangeCall {
            to: holder,
            required_slot: Slot(23),
            ..decided_call(span(2, 2))
        };
        spare.replica.on_view(current(epoch.clone(), 23));
        let lost = RangeCall {
            range: span(1, 1),
            ..call
        };
        assert_eq!(
            spare.query_from(coordinator, Request::Verify(lost)),
            Err(RangeError::Unavailable(lost.range))
        );
        let decision = epoch.decision.as_mut().unwrap();
        decision.version += 1;
        decision.losses.push(LossRange::bounded(span(1, 1)));
        decision.sources[0].range = span(2, 2);
        let applied = current(epoch.clone(), 24);
        spare.replica.on_view(applied.clone());
        assert_eq!(
            spare.query_from(coordinator, Request::Verify(call)),
            Err(RangeError::Stale)
        );
        call.decision.as_mut().unwrap().version = 2;
        call.required_slot = Slot(24);
        assert!(
            matches!(spare.query_from(coordinator, Request::Verify(call)), Ok(RangeDone::Verified(r))
            if r.holder == holder && r.decided_at == Slot(10) && r.ranges == [span(2, 2)])
        );
        let reader = link(first.replica.boot, false);
        let mut ids = fetch(call);
        ids.select = Select::Ids;
        assert_eq!(
            spare.query_from(reader, Request::Fetch(ids.clone())),
            Err(RangeError::Unavailable(span(2, 2)))
        );

        // Restore three copies from D before releasing the surviving ID.
        epoch.locations.push(Location {
            node: holder.node,
            range: call.range,
        });
        for target in [&mut first, &mut third] {
            assert_eq!(target.store.startup().epochs[0].durable, Offset::ZERO);
            target.replica.on_view(applied.clone());
            let repair = Repair {
                call: RangeCall {
                    to: target.replica.boot,
                    ..call
                },
                source: holder,
            };
            target.send(coordinator, Request::Repair(repair));
            target.drive();
            let pull = take_from(target, holder.node);
            assert_eq!(pull.call.range, span(2, 2));
            let reply = serve(&mut spare, target, pull);
            deliver(target, link(holder, true), reply);
            assert!(
                matches!(target.receive(coordinator, repair.call), Ok(RangeDone::Verified(r))
                if r.holder == target.replica.boot && r.ranges == [call.range])
            );
            epoch.locations.push(Location {
                node: repair.call.to.node,
                range: call.range,
            });
        }
        epoch.phase = Phase::Recovered;
        epoch.recovered = Some(Slot(25));
        spare.replica.on_view(current(epoch, 25));
        ids.call.required_slot = Slot(25);
        let Ok(RangeDone::Page(page)) = spare.query_from(reader, Request::Fetch(ids.clone()))
        else {
            panic!("missing ID page");
        };
        assert_eq!(page.scanned_through, offset(2));
        assert!(matches!(page.items, ReadItems::Ids(hits) if hits.len() == 1
            && hits[0].offset == offset(2) && hits[0].msg_id == vec![2]));
        let lost = RangeCall {
            range: span(1, 1),
            ..ids.call
        };
        assert_eq!(
            spare.query_from(reader, Request::Fetch(fetch(lost))),
            Err(RangeError::Unavailable(lost.range))
        );
    }
}
