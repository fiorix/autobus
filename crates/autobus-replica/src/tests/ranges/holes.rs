use super::repair::{deliver, link, request, serve, start, take_fetch, update};
use super::*;
use autobus_core::wire::Repair;

// Each record in a block of its own.
fn written(disk: &Memory, boot: Incarnation) -> Host {
    let mut host = Host::open(disk, boot);
    for n in 1..=3 {
        let Request::Store(mut store) = append(n) else {
            unreachable!()
        };
        store.member.replica = boot;
        host.send(origin(LinkClass::Data, 1), Request::Store(store));
        host.drive();
        host.flush();
    }
    host
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Hit {
    // Nobody can tell any more what was in the block.
    Header,
    Payload,
}

fn hurt(disk: &Memory, block: usize, hit: Hit) {
    let files = (1..50).map(|part| format!("log/p-{part:08}.data"));
    let files = files.filter_map(|path| disk.bytes(&path).map(|bytes| (path, bytes)));
    let mut blocks = files.flat_map(|(path, bytes)| {
        let places = (0..bytes.len()).step_by(4096);
        let is_block = |at: &usize| {
            let start = &bytes[*at..];
            start.starts_with(b"ABDATA04") || start.starts_with(b"ABCOPY05")
        };
        let payload = |at: usize| bytes[at..].windows(64).position(|of| of == [1; 64]);
        let hits = places.filter(is_block);
        let hits = hits.map(|at| (path.clone(), at, at + payload(at).unwrap()));
        hits.collect::<Vec<_>>()
    });
    let (path, header, payload) = blocks.nth(block).unwrap();
    disk.corrupt(&path, payload, 0x80).unwrap();
    // A store that runs can still find a record without that.
    if hit == Hit::Header {
        disk.corrupt(&path, header, 0x80).unwrap();
    }
}

fn lacks(host: &Host) -> Vec<OffsetRange> {
    host.store.lacks(member().key, &[span(1, 3)])
}

// Brings `target` what it lacks, and returns what it asked for. It has no
// more time than until its answer is out.
fn repaired(source: &mut Host, target: &mut Host) -> Vec<OffsetRange> {
    let repair = request(source, target);
    start(target, repair);
    let mut asked = Vec::new();
    loop {
        let fetch = take_fetch(target);
        asked.push(fetch.call.range);
        let reply = serve(source, target, fetch);
        let from = link(source.replica.boot, true);
        let (store, now, out) = (&mut target.store, target.now, &mut target.out);
        target.replica.on_reply(store, now, from, reply, out);
        while target.out.is_empty() {
            let is_busy = target.store.step(Worker::Flusher) || target.store.step(Worker::Cold(0));
            let event = target.store.poll();
            assert!(is_busy || event.is_some());
            if let Some(event) = event {
                let (store, now, out) = (&mut target.store, target.now, &mut target.out);
                target.replica.on_store_event(store, now, event, out);
            }
        }
        if let [Output::Reply { reply, .. }] = target.out.as_slice() {
            let Reply::Range(reply) = reply else {
                panic!("{reply:?}")
            };
            let Ok(RangeDone::Verified(receipt)) = &reply.result else {
                panic!("{reply:?}")
            };
            assert_eq!(receipt.ranges, [repair.call.range]);
            return asked;
        }
    }
}

// The next boot has all of it, and needs nobody for that.
fn has_all_after_a_crash(disk: &Memory, source: &mut Host, target: Host) {
    let Incarnation {
        node, boot_slot, ..
    } = target.replica.boot;
    drop(target);
    disk.crash();
    let mut target = Host::open(disk, boot(node.0, boot_slot.0 + 10));
    assert_eq!(lacks(&target), []);
    update(source, &mut target);
    let Repair { call, .. } = request(source, &target);
    let checked = target.query(Request::Verify(call));
    assert!(
        matches!(&checked, Ok(RangeDone::Verified(r)) if r.ranges == [call.range]),
        "{checked:?}"
    );
    assert_eq!((lacks(&target), target.damage), (vec![], 0));
}

#[test]
fn a_copy_into_a_hole_brings_only_what_is_lacking() {
    let cases = [true, false].into_iter().flat_map(|is_member| {
        let hits = [Hit::Header, Hit::Payload].into_iter();
        hits.flat_map(move |hit| [true, false].map(|known| (is_member, hit, known)))
    });
    for (is_member, hit, starts_with_it) in cases {
        println!("member {is_member}, {hit:?}, starts with it {starts_with_it}");
        let (src, dst) = (Memory::default(), Memory::default());
        let mut source = written(&src, member().replica);
        let mut target = if is_member {
            written(&dst, boot(3, 7))
        } else {
            Host::open(&dst, boot(4, 8))
        };
        update(&mut source, &mut target);
        let mut hole = span(2, 2);
        if !is_member {
            assert_eq!(repaired(&mut source, &mut target), [span(1, 3), span(3, 3)]);
            target.drive();
            hole = span(1, 2);
        }
        assert_eq!(lacks(&target), []);
        hurt(&dst, usize::from(is_member), hit);
        if starts_with_it {
            let node = target.replica.boot.node.0;
            drop(target);
            target = Host::open(&dst, boot(node, 12));
            update(&mut source, &mut target);
            assert_eq!(lacks(&target), [hole]);
        } else {
            // It has not looked yet.
            assert_eq!(lacks(&target), []);
        }
        assert_eq!(repaired(&mut source, &mut target), [hole]);
        assert_eq!(lacks(&target), []);
        assert_eq!(target.damage, u32::from(!starts_with_it));
        has_all_after_a_crash(&dst, &mut source, target);
    }
}

// As after an old disk was put back, or an empty one.
#[test]
fn an_epoch_that_a_store_does_not_know_is_brought_whole() {
    for boot in [boot(3, 12), boot(4, 12)] {
        let dst = Memory::default();
        let mut source = written(&Memory::default(), member().replica);
        let mut target = Host::open(&dst, boot);
        update(&mut source, &mut target);
        assert_eq!(lacks(&target), [span(1, 3)]);
        assert_eq!(repaired(&mut source, &mut target), [span(1, 3), span(3, 3)]);
        assert_eq!(lacks(&target), []);
        has_all_after_a_crash(&dst, &mut source, target);
    }
}

#[test]
fn whoever_asks_a_damaged_source_learns_what_is_damaged_there() {
    let cases = [Hit::Header, Hit::Payload].into_iter();
    for (hit, starts_with_it) in cases.flat_map(|hit| [true, false].map(|known| (hit, known))) {
        println!("{hit:?}, starts with it {starts_with_it}");
        let src = Memory::default();
        let mut source = written(&src, member().replica);
        let mut target = Host::open(&Memory::default(), boot(4, 8));
        hurt(&src, 1, hit);
        if starts_with_it {
            drop(source);
            source = Host::open(&src, boot(2, 12));
        }
        update(&mut source, &mut target);
        let repair = request(&source, &target);
        start(&mut target, repair);
        let from = link(source.replica.boot, true);
        // What is in front of the damage is good.
        let fetch = take_fetch(&mut target);
        let reply = serve(&mut source, &target, fetch);
        deliver(&mut target, from, reply);
        assert_eq!(lacks(&target), [span(2, 3)]);
        let fetch = take_fetch(&mut target);
        assert_eq!(fetch.call.range, span(2, 3));
        let reply = serve(&mut source, &target, fetch);
        assert_eq!(lacks(&source), [span(2, 2)]);
        assert_eq!(source.damage, u32::from(!starts_with_it));
        deliver(&mut target, from, reply);
        let told = target.receive(origin(LinkClass::Control, 77), repair.call);
        // A start cannot tell what a block without a header was, only that
        // something is not there.
        let expected = match (hit, starts_with_it) {
            (Hit::Header, true) => RangeError::Unavailable(span(2, 2)),
            _ => RangeError::Corrupt(span(2, 2)),
        };
        assert_eq!(told, Err(expected));
        // The asker has lost nothing by that.
        assert_eq!((lacks(&target), target.damage), (vec![span(2, 3)], 0));
    }
}
