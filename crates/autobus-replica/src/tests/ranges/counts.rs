use super::*;
use autobus_core::codec::Encode;
use autobus_core::hash::shard_of;
use autobus_core::peer::{MAX_CHUNKED, PeerMessage};
use autobus_core::wire::RangeReply;

fn orders() -> QueueName {
    QueueName::new("orders").unwrap()
}

fn names() -> CountOf {
    CountOf::Names {
        after: None,
        max_items: 100,
        max_bytes: 50_000,
    }
}

fn of_orders(call: RangeCall) -> Count {
    Count {
        call,
        of: CountOf::Queue(orders()),
    }
}

fn counted(span: OffsetRange) -> CountPage {
    CountPage {
        queues: vec![QueueCount {
            queue: orders(),
            span,
            records: span.len(),
        }],
        more: false,
        trimmed: None,
        missing: Vec::new(),
        scanned_through: span.last(),
    }
}

#[test]
fn a_count_is_of_what_is_released_here() {
    let mut host = Host::new();
    host.write(3);
    host.send(origin(LinkClass::Data, 1), commit(2));
    let all = call(span(1, 3));
    for of in [CountOf::Queue(orders()), names()] {
        let count = |call| Count {
            call,
            of: of.clone(),
        };
        assert_eq!(host.count(count(all)), Ok(counted(span(1, 2))));
        host.flush();
        assert_eq!(host.count(count(all)), Ok(counted(span(1, 2))));
        assert_eq!(host.count(count(call(span(2, 2)))), Ok(counted(span(2, 2))));
        assert_eq!(
            host.count(count(call(span(3, 3)))),
            Err(RangeError::Unavailable(span(3, 3)))
        );
    }
    let nothing = Count {
        call: all,
        of: CountOf::Names {
            after: Some(orders()),
            max_items: 100,
            max_bytes: 50_000,
        },
    };
    let nothing = host.count(nothing).unwrap();
    assert_eq!((nothing.queues.len(), nothing.more), (0, false));
    assert_eq!(nothing.scanned_through, offset(2));
}

#[test]
fn a_count_that_nobody_may_ask_for_never_gets_to_the_store() {
    let mut host = Host::new();
    host.write(3);
    host.send(origin(LinkClass::Data, 1), commit(3));
    let good = call(span(1, 3));
    let other_boot = RangeCall {
        to: boot(2, 7),
        ..good
    };
    let later = RangeCall {
        required_slot: Slot(9),
        ..good
    };
    let no_time = RangeCall {
        timeout_ms: 0,
        ..good
    };
    for (call, error) in [
        (other_boot, RangeError::Stale),
        (
            decided_call(span(1, 3)),
            RangeError::Behind { applied: Slot(8) },
        ),
        (later, RangeError::Behind { applied: Slot(8) }),
        (no_time, RangeError::Invalid),
    ] {
        assert_eq!(host.count(of_orders(call)), Err(error), "{call:?}");
    }
    let limited = |max_items, max_bytes| Count {
        call: good,
        of: CountOf::Names {
            after: None,
            max_items,
            max_bytes,
        },
    };
    assert_eq!(host.count(limited(0, 50_000)), Err(RangeError::Invalid));
    let required = QueueCount::MAX_BYTES as u64;
    assert_eq!(
        host.count(limited(1, required - 1)),
        Err(RangeError::TooLarge { required })
    );
    assert_eq!(host.count(limited(1, required)), Ok(counted(span(1, 3))));

    // With more shards the queue belongs to another one.
    let mut shards = view(epoch(), 8);
    let cluster = &mut Arc::make_mut(&mut shards).cluster;
    let is_away = |shards: &u32| shard_of(&orders(), *shards) != ShardId(0);
    Arc::make_mut(cluster).shard_count = (2..).find(is_away).unwrap();
    host.replica.on_view(shards);
    assert_eq!(host.count(of_orders(good)), Err(RangeError::Invalid));
    let all = Count {
        call: good,
        of: names(),
    };
    assert_eq!(host.count(all), Ok(counted(span(1, 3))));
}

#[test]
fn the_store_counts_for_one_and_the_next_one_is_to_ask_again() {
    let mut host = Host::new();
    host.write(3);
    host.flush();
    host.replica.on_view(view(recovered(), 11));
    let call = decided_call(span(1, 3));
    let (first, second) = (origin(LinkClass::Bulk, 1), origin(LinkClass::Bulk, 2));
    host.out.clear();
    host.send(first, Request::Count(of_orders(call)));
    assert!(host.out.is_empty());
    host.send(second, Request::Count(of_orders(call)));
    let busy = Reply::Range(Box::new(RangeReply {
        call,
        result: Err(RangeError::Busy),
    }));
    let expected = Output::Reply {
        origin: second,
        reply: busy,
    };
    assert_eq!(std::mem::take(&mut host.out), [expected]);
    assert_eq!(
        host.receive(first, call),
        Ok(RangeDone::Counted(counted(span(1, 3))))
    );
    assert_eq!(host.count(of_orders(call)), Ok(counted(span(1, 3))));
}

#[test]
fn an_answer_is_held_to_what_is_known_when_it_comes() {
    let link = origin(LinkClass::Bulk, 18);
    let call = decided_call(span(1, 3));
    let late = |change: &dyn Fn(&mut Host)| {
        let mut host = Host::new();
        host.write(3);
        host.flush();
        host.replica.on_view(view(recovered(), 11));
        host.out.clear();
        host.send(link, Request::Count(of_orders(call)));
        assert!(host.out.is_empty());
        change(&mut host);
        host.receive(link, call)
    };
    assert_eq!(late(&|_| {}), Ok(RangeDone::Counted(counted(span(1, 3)))));
    let trimmed = |host: &mut Host| {
        let trimmed = EpochView {
            floor: offset(1),
            ..recovered()
        };
        host.replica.on_view(view(trimmed, 12));
    };
    assert_eq!(
        late(&trimmed),
        Err(RangeError::Trimmed { floor: offset(1) })
    );
    let decided_again = |host: &mut Host| {
        let mut updated = recovered();
        updated.decision.as_mut().unwrap().version += 1;
        host.replica.on_view(view(updated, 12));
    };
    assert_eq!(late(&decided_again), Err(RangeError::Stale));
    // Another copy took the place of this one.
    let less = |host: &mut Host| {
        let mut less = recovered();
        less.locations[0].range = span(1, 1);
        host.replica.on_view(view(less, 12));
    };
    assert_eq!(late(&less), Err(RangeError::Unavailable(span(2, 3))));
    let too_late = |host: &mut Host| {
        host.now = MonoTime::from_millis(call.timeout_ms + 1);
        host.store.advance(host.now, 0);
    };
    assert_eq!(late(&too_late), Err(RangeError::OutOfTime));
}

// A page ends in front of the first record that is not there.
#[test]
fn a_count_names_what_the_store_lacks_and_counts_the_rest() {
    let mut host = Host::new();
    host.write(2);
    host.flush();
    host.replica.on_view(view(recovered(), 11));
    let expected = CountPage {
        missing: vec![span(3, 3)],
        scanned_through: offset(3),
        ..counted(span(1, 2))
    };
    let call = decided_call(span(1, 3));
    assert_eq!(host.count(of_orders(call)), Ok(expected.clone()));
    let all = Count { call, of: names() };
    assert_eq!(host.count(all), Ok(expected));
    let page = host.query(Request::Fetch(fetch(call)));
    assert!(matches!(page, Ok(RangeDone::Page(page)) if page.scanned_through == offset(2)));
}

#[test]
fn the_largest_answer_crosses_a_link() {
    let far = span(7, 100_000_000);
    let mut largest = decided_call(far);
    largest.id = u64::MAX;
    let request = Count {
        call: largest,
        of: CountOf::Names {
            after: Some(orders()),
            max_items: u32::MAX,
            max_bytes: u64::MAX,
        },
    };
    let op = crate::range::count_request(request, far.last(), NOW);
    // The store bounds its work. All of the stretch goes to it.
    assert_eq!((op.after, op.through), (offset(6), far.last()));
    let CountOf::Names { max_bytes, .. } = op.of else {
        panic!("another question");
    };
    let longest = QueueCount {
        queue: QueueName::new(&"q".repeat(QueueName::MAX_BYTES)).unwrap(),
        span: far,
        records: far.len(),
    };
    assert_eq!(longest.encoded_len(), QueueCount::MAX_BYTES);
    let fits = max_bytes as usize / QueueCount::MAX_BYTES;
    let page = CountPage {
        queues: vec![longest; fits],
        more: true,
        trimmed: Some(far),
        missing: vec![far; CountPage::MAX_MISSING],
        scanned_through: far.last(),
    };
    let reply = Reply::Range(Box::new(RangeReply {
        call: largest,
        result: Ok(RangeDone::Counted(page)),
    }));
    let bytes = PeerMessage::Reply(reply).to_bytes().len();
    let spare = max_bytes as usize % QueueCount::MAX_BYTES;
    assert!(bytes + spare <= MAX_CHUNKED, "{bytes} and {spare}");
    // Not much more than what is needed is set aside for the rest.
    assert!(bytes + spare + 8 > MAX_CHUNKED, "{bytes} and {spare}");
}
