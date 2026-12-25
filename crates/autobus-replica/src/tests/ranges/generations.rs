//! The epochs of a generation that is over, in the hands of nodes that run
//! in a later one. The views are made by hand.

use super::repair::{deliver, link, serve, take_fetch};
use super::*;
use autobus_core::wire::Repair;

// The numbers of the IDs do not follow the order of the generations.
const SECOND: GenerationId = GenerationId([1; 16]);
const THIRD: GenerationId = GenerationId([2; 16]);

// The slots go on from one generation to the next.
fn boot_in(generation: GenerationId, node: u64) -> Incarnation {
    let first = if generation == SECOND { 20 } else { 40 };
    Incarnation {
        generation,
        ..boot(node, first + node)
    }
}

fn from(boot: Incarnation, class: LinkClass) -> Origin {
    Origin {
        class,
        ..link(boot, false)
    }
}

// Every node has booted in the last of `later`.
fn view_after(epoch: EpochView, later: &[GenerationId], applied: u64) -> Arc<RegistryView> {
    let mut view = view(epoch, applied);
    let last = *later.last().unwrap();
    let cluster = &mut Arc::make_mut(&mut view).cluster;
    Arc::make_mut(cluster).generations.extend(later);
    for node in 1..=4 {
        view = with_boot(view, boot_in(last, node));
    }
    view
}

fn with_epoch(mut view: Arc<RegistryView>, epoch: EpochView) -> Arc<RegistryView> {
    let shard = Arc::make_mut(&mut Arc::make_mut(&mut view).shards[0]);
    shard.current = Some(epoch.key);
    shard.store_gate = Some(epoch.created);
    shard.epochs.push(Arc::new(epoch));
    view
}

// The first epoch of a shard in the second generation.
fn successor() -> EpochView {
    EpochView {
        key: EpochKey {
            generation: SECOND,
            ..member().key
        },
        sequencer: boot_in(SECOND, 1),
        replicas: (1..=3).map(|node| boot_in(SECOND, node)).collect(),
        created: Slot(28),
        ..epoch()
    }
}

fn closing() -> EpochView {
    EpochView {
        phase: Phase::Closing,
        superseded: Some(Slot(19)),
        ..epoch()
    }
}

// What the member of the first generation left behind.
fn written(clean: bool) -> Memory {
    let image = Memory::default();
    let mut host = Host::open(&image, member().replica);
    host.write(3);
    host.send(origin(LinkClass::Data, 1), commit(2));
    host.flush();
    if clean {
        host.store.submit(StoreOp::Shutdown, NOW).unwrap();
        host.drive();
    }
    drop(host);
    image.crash();
    image
}

fn seal_of(host: &mut Host, who: Origin, member: Member) -> Vec<Output> {
    host.out.clear();
    let required_slot = Slot(19);
    host.send(
        who,
        Request::Seal(Seal {
            member,
            required_slot,
        }),
    );
    host.drive();
    std::mem::take(&mut host.out)
}

#[test]
fn a_later_generation_seals_a_member_of_an_earlier_one_in_its_own_name() {
    for clean in [true, false] {
        let image = written(clean);
        let mut before: Option<SealAnswer> = None;
        for (later, applied) in [(&[SECOND][..], 29), (&[SECOND, THIRD], 49)] {
            let last = *later.last().unwrap();
            let me = boot_in(last, 2);
            let mut host = Host::open(&image, me);
            host.replica.on_view(view_after(closing(), later, applied));
            let caller = from(boot_in(last, 1), LinkClass::Control);
            let replies = seal_of(&mut host, caller, member());
            let answer = |reply| Output::Reply {
                origin: caller,
                reply,
            };
            let [
                _,
                Output::Reply {
                    reply: Reply::Sealed(sealed),
                    ..
                },
            ] = &replies[..]
            else {
                panic!("expected a fence and a tail, got {replies:?}");
            };
            // It is fenced once, and each boot says so for itself.
            let fence = FenceReceipt {
                key: member().key,
                member: member().replica,
                answered_by: me,
                applied: Slot(29),
            };
            assert_eq!(sealed.fence, fence);
            assert_eq!(replies[0], answer(Reply::Fenced(fence)));
            assert_eq!(replies[1], answer(Reply::Sealed(sealed.clone())));
            let tail = sealed.tail.as_ref().unwrap();
            assert_eq!((tail.clean, tail.tail), (clean, offset(3)));
            assert_eq!(tail.committed, offset(2));
            if let Some(before) = before {
                assert_eq!(sealed.tail, before.tail);
            }
            before = Some(sealed.clone());
            drop(host);
            image.crash();
        }
    }
}

#[test]
fn only_the_store_of_a_member_answers_for_it() {
    let image = written(true);
    let me = boot_in(SECOND, 2);
    let mut host = Host::open(&image, me);
    host.replica.on_view(view_after(closing(), &[SECOND], 29));
    let caller = from(boot_in(SECOND, 1), LinkClass::Control);
    let other = Member {
        replica: boot(3, 7),
        ..member()
    };
    // It was never in the epoch.
    let lost = Member {
        replica: boot(2, 19),
        ..member()
    };
    let renamed = Member {
        replica: Incarnation {
            generation: SECOND,
            ..member().replica
        },
        ..member()
    };
    for wrong in [other, lost, renamed] {
        assert_eq!(seal_of(&mut host, caller, wrong), []);
    }
    // One that a later boot has taken over from does not speak any more.
    let mut current = successor();
    current.replicas[1].boot_slot = Slot(27);
    current.superseded = Some(Slot(28));
    current.phase = Phase::Closing;
    let taken = Member {
        key: current.key,
        sequencer: current.sequencer,
        replica: current.replicas[1],
    };
    let view = view_after(closing(), &[SECOND], 30);
    host.replica.on_view(with_epoch(view, current));
    assert_eq!(seal_of(&mut host, caller, taken), []);
    assert_eq!(seal_of(&mut host, caller, member()).len(), 2);
}

// The decision can be from before the generation, or from after it.
#[test]
fn nodes_of_a_later_generation_check_copy_and_serve_an_epoch_of_an_earlier_one() {
    for decided_at in [10, 25] {
        let image = written(true);
        let mut source = Host::open(&image, boot_in(SECOND, 2));
        let copies = Memory::default();
        let mut spare = Host::open(&copies, boot_in(SECOND, 4));
        let mut old = decided();
        old.decision.as_mut().unwrap().decided_at = Slot(decided_at);
        let view = view_after(old.clone(), &[SECOND], 26);
        source.replica.on_view(view.clone());
        spare.replica.on_view(view);
        let call_to = |to, required| {
            let mut call = decided_call(span(1, 3));
            call.to = to;
            call.required_slot = Slot(required);
            call.decision.as_mut().unwrap().decided_at = Slot(decided_at);
            call
        };
        let caller = from(boot_in(SECOND, 1), LinkClass::Control);
        let holds = |host: &mut Host| {
            let call = call_to(host.replica.boot, 26);
            let RangeDone::Verified(receipt) =
                host.query_from(caller, Request::Verify(call)).unwrap()
            else {
                panic!("expected a receipt");
            };
            assert_eq!(receipt.key, member().key);
            assert_eq!(receipt.holder, host.replica.boot);
            assert_eq!(receipt.ranges, [span(1, 3)]);
        };
        holds(&mut source);

        let repair = Repair {
            call: call_to(spare.replica.boot, 26),
            source: source.replica.boot,
        };
        spare.out.clear();
        spare.send(caller, Request::Repair(repair));
        spare.drive();
        for _ in 0..2 {
            let fetch = take_fetch(&mut spare);
            let reply = serve(&mut source, &spare, fetch);
            deliver(&mut spare, link(source.replica.boot, true), reply);
        }
        assert!(matches!(
            spare.receive(caller, repair.call),
            Ok(RangeDone::Verified(receipt)) if receipt.holder == spare.replica.boot
        ));

        // Both have it still in the generation after that.
        drop((source, spare));
        old.phase = Phase::Recovered;
        old.recovered = Some(Slot(26));
        old.locations = [2, 4]
            .map(|node| Location {
                node: NodeId(node),
                range: span(1, 3),
            })
            .into();
        for (image, node) in [(image, 2), (copies, 4)] {
            image.crash();
            let me = boot_in(THIRD, node);
            let mut host = Host::open(&image, me);
            host.replica
                .on_view(view_after(old.clone(), &[SECOND, THIRD], 50));
            let caller = from(boot_in(THIRD, 1), LinkClass::Bulk);
            let page = Request::Fetch(fetch(call_to(me, 50)));
            let Ok(RangeDone::Page(page)) = host.query_from(caller, page) else {
                panic!("expected a page");
            };
            assert_eq!(page.scanned_through, offset(3));
            assert!(matches!(page.items, ReadItems::Records(of) if of.len() == 3));
        }
    }
}

#[test]
fn a_new_epoch_takes_records_once_the_last_one_of_the_old_generation_is_decided() {
    let image = written(true);
    let me = boot_in(SECOND, 2);
    let mut host = Host::open(&image, me);
    let new = successor();
    let Request::Store(mut store) = append(1) else {
        unreachable!()
    };
    store.member = Member {
        key: new.key,
        sequencer: new.sequencer,
        replica: me,
    };
    store.committed = offset(1);
    store.records = vec![Record::new(RecordFields {
        position: Position::new(SECOND, Epoch::FIRST, offset(1)).unwrap(),
        queue: QueueName::new("orders").unwrap(),
        headers: Default::default(),
        timestamp_ms: 10,
        msg_id: None,
        payload: vec![1; 128].into(),
    })];
    let caller = from(boot_in(SECOND, 1), LinkClass::Data);
    let mut ask = |host: &mut Host, old: EpochView, applied, required| {
        let view = view_after(old, &[SECOND], applied);
        host.replica.on_view(with_epoch(view, new.clone()));
        store.required_slot = Slot(required);
        host.out.clear();
        host.send(caller, Request::Store(store.clone()));
        host.drive();
        match host.out.pop() {
            Some(Output::Reply {
                reply: Reply::Store { answer, .. },
                ..
            }) => answer,
            other => panic!("expected an answer, got {other:?}"),
        }
    };
    let mut old = decided();
    old.decision.as_mut().unwrap().decided_at = Slot(33);
    let refused = StoreAnswer::Refused(Refusal::Invalid);
    assert_eq!(ask(&mut host, closing(), 32, 32), refused);
    // The one who asks has not heard of the decision yet.
    assert_eq!(ask(&mut host, old.clone(), 34, 32), refused);
    let stored = StoreAnswer::Stored { tail: offset(1) };
    assert_eq!(ask(&mut host, old.clone(), 34, 33), stored);

    // Nobody reads it before the old one is recovered, and one who asks has
    // to know that it is.
    let mut call = call(span(1, 1));
    call.to = me;
    call.key = new.key;
    let caller = from(boot_in(SECOND, 1), LinkClass::Bulk);
    let mut read = |host: &mut Host, required| {
        call.required_slot = Slot(required);
        host.query_from(caller, Request::Fetch(fetch(call)))
    };
    let hidden = Err(RangeError::Unavailable(span(1, 1)));
    assert_eq!(read(&mut host, 34), hidden);
    old.phase = Phase::Recovered;
    old.recovered = Some(Slot(35));
    let view = view_after(old, &[SECOND], 36);
    host.replica.on_view(with_epoch(view, new.clone()));
    assert_eq!(read(&mut host, 34), Err(RangeError::Stale));
    assert!(matches!(read(&mut host, 35), Ok(RangeDone::Page(_))));
}
