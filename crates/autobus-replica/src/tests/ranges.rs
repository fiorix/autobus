use super::*;
use autobus_core::range::{LossRange, OffsetRange};
use autobus_core::registry::{Decision, Location};
use autobus_core::store::{CountOf, CountPage, QueueCount, ReadItems, ReadPage, Select};
use autobus_core::wire::{Count, DecisionRef, Fetch, RangeCall, RangeDone, RangeError};
use autobus_storage::Fault;

fn span(first: u64, last: u64) -> OffsetRange {
    OffsetRange::new(offset(first), offset(last)).unwrap()
}

fn call(range: OffsetRange) -> RangeCall {
    RangeCall {
        id: 314,
        to: member().replica,
        key: member().key,
        required_slot: Slot(8),
        decision: None,
        range,
        timeout_ms: 100,
    }
}

fn decided_call(range: OffsetRange) -> RangeCall {
    RangeCall {
        required_slot: Slot(11),
        decision: Some(DecisionRef {
            decided_at: Slot(10),
            version: 1,
        }),
        ..call(range)
    }
}

fn fetch(call: RangeCall) -> Fetch {
    Fetch {
        call,
        select: Select::Queue(QueueName::new("orders").unwrap()),
        start_ms: None,
        max_items: 100,
        max_bytes: 50_000,
    }
}

fn decided() -> EpochView {
    EpochView {
        superseded: Some(Slot(9)),
        phase: Phase::Decided,
        committed_prefix: offset(3),
        decision: Some(Decision {
            decided_at: Slot(10),
            version: 1,
            end: offset(3),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: Some(0),
        }),
        ..epoch()
    }
}

fn recovered() -> EpochView {
    EpochView {
        phase: Phase::Recovered,
        recovered: Some(Slot(11)),
        locations: vec![Location {
            node: member().replica.node,
            range: span(1, 3),
        }],
        ..decided()
    }
}

impl Host {
    fn write(&mut self, count: u64) {
        for i in 1..=count {
            let Request::Store(mut store) = append(i) else {
                unreachable!()
            };
            store.member.replica = self.replica.boot;
            self.send(origin(LinkClass::Data, 1), Request::Store(store));
            self.drive();
            assert!(matches!(
                self.out.pop(),
                Some(Output::Reply {
                    reply: Reply::Store {
                        answer: StoreAnswer::Stored { .. },
                        ..
                    },
                    ..
                })
            ));
        }
    }

    fn flush(&mut self) {
        self.store.submit(StoreOp::Flush, self.now).unwrap();
        self.drive();
    }

    fn receive(&mut self, expected: Origin, call: RangeCall) -> Result<RangeDone, RangeError> {
        self.drive();
        let replies: Vec<_> = self
            .out
            .iter()
            .filter_map(|output| match output {
                Output::Reply { origin, reply } => {
                    assert_eq!(*origin, expected);
                    let Reply::Range(answer) = reply else {
                        panic!("unexpected reply {reply:?}")
                    };
                    assert_eq!(answer.call, call);
                    Some(answer.result.clone())
                }
                _ => None,
            })
            .collect();
        assert!(self.replica.pending.is_empty());
        assert_eq!(self.replica.pending.ranges().len(), 0);
        assert_eq!(replies.len(), 1);
        replies.into_iter().next().unwrap()
    }

    fn query(&mut self, request: Request) -> Result<RangeDone, RangeError> {
        self.query_from(origin(request.class(), 90), request)
    }

    fn query_from(&mut self, link: Origin, request: Request) -> Result<RangeDone, RangeError> {
        let call = match &request {
            Request::Verify(call) => *call,
            Request::Fetch(fetch) => fetch.call,
            Request::Count(count) => count.call,
            _ => unreachable!(),
        };
        self.out.clear();
        self.send(link, request);
        self.receive(link, call)
    }

    // A count of the same stretch goes as far, and is refused there for the
    // same reason.
    fn page(&mut self, request: Fetch) -> Result<ReadPage, RangeError> {
        if let Select::Queue(queue) = &request.select
            && request.max_items > 0
        {
            let count = Count {
                call: request.call,
                of: CountOf::Queue(queue.clone()),
            };
            let paged = self.goes_to(Request::Fetch(request.clone()));
            // A record can be too large for a page and still count.
            if !matches!(paged, (_, Some(RangeError::TooLarge { .. }))) {
                assert_eq!(self.goes_to(Request::Count(count)), paged);
            }
        }
        match self.query(Request::Fetch(request))? {
            RangeDone::Page(page) => Ok(page),
            other => panic!("expected a page and not {other:?}"),
        }
    }

    // Asks again behind each answer. Returns where the last one ends, and
    // what is said behind that if it is not all of the stretch.
    fn goes_to(&mut self, mut request: Request) -> (Option<Offset>, Option<RangeError>) {
        let mut end = None;
        loop {
            let through = match self.query(request.clone()) {
                Ok(RangeDone::Page(page)) => page.scanned_through,
                Ok(RangeDone::Counted(page)) => page.scanned_through,
                Ok(other) => panic!("neither a page nor a count: {other:?}"),
                Err(error) => return (end, Some(error)),
            };
            end = Some(through);
            let (Request::Fetch(Fetch { call, .. }) | Request::Count(Count { call, .. })) =
                &mut request
            else {
                unreachable!()
            };
            let Some(rest) = OffsetRange::after(through, call.range.last()) else {
                return (end, None);
            };
            assert!(rest.first() > call.range.first());
            call.range = rest;
        }
    }

    fn count(&mut self, request: Count) -> Result<CountPage, RangeError> {
        match self.query(Request::Count(request))? {
            RangeDone::Counted(page) => Ok(page),
            other => panic!("expected a count and not {other:?}"),
        }
    }

    // The page ends right in front of `gap` with nothing of it, and whoever
    // goes on from there is refused.
    fn page_ends_at(&mut self, mut request: Fetch, gap: OffsetRange) {
        let last = offset(gap.first().get() - 1);
        let page = self.page(request.clone()).unwrap();
        assert_eq!(page.scanned_through, last);
        let offsets: Vec<Offset> = match page.items {
            ReadItems::Records(records) => records.iter().map(|r| r.position().offset()).collect(),
            ReadItems::Ids(hits) => hits.iter().map(|hit| hit.offset).collect(),
        };
        let served = OffsetRange::new(request.call.range.first(), last).unwrap();
        assert!(offsets.iter().all(|at| served.contains(*at)), "{offsets:?}");
        assert_eq!(offsets.len() as u64, served.len());
        request.call.range = OffsetRange::new(gap.first(), request.call.range.last()).unwrap();
        assert_eq!(self.page(request), Err(RangeError::Unavailable(gap)));
    }
}

#[test]
fn no_read_beyond_commit_even_when_flushed_and_no_commit_regression() {
    let mut host = Host::new();
    host.write(1);
    let Request::Store(mut more) = append(2) else {
        unreachable!()
    };
    more.committed = offset(1);
    host.send(origin(LinkClass::Data, 1), Request::Store(more));
    host.drive();
    host.flush();
    let mut request = fetch(call(span(1, 2)));
    assert_eq!(host.replica.open_committed(request.call.key), offset(1));
    host.page_ends_at(request.clone(), span(2, 2));
    host.send(origin(LinkClass::Data, 1), commit(2));
    host.send(origin(LinkClass::Data, 1), commit(1));
    assert_eq!(host.replica.open_committed(request.call.key), offset(2));
    request.max_items = 1;
    let page = host.page(request.clone()).unwrap();
    assert_eq!(page.scanned_through, offset(1));
    let ReadItems::Records(records) = page.items else {
        panic!()
    };
    assert_eq!(records.len(), 1);
    let required = records[0].encoded_len() as u64;
    request.max_bytes = required - 1;
    assert_eq!(
        host.page(request.clone()),
        Err(RangeError::TooLarge { required })
    );
    request.max_bytes = required;
    request.start_ms = Some(20);
    let page = host.page(request.clone()).unwrap();
    assert_eq!(page.scanned_through, offset(2));
    assert!(
        matches!(page.items, ReadItems::Records(r) if r.len() == 1 && r[0].position().offset() == offset(2))
    );
    request.start_ms = Some(21);
    let page = host.page(request).unwrap();
    assert_eq!(page.scanned_through, offset(2));
    assert_eq!(page.items, ReadItems::Records(Vec::new()));
}

#[test]
fn checks_boot_lag_decision_version_end_and_authority_before_io() {
    let mut host = Host::new();
    let good = decided_call(span(1, 2));
    let mut request = good;
    request.to = boot(2, 77);
    assert_eq!(host.query(Request::Verify(request)), Err(RangeError::Stale));
    assert_eq!(
        host.query(Request::Verify(good)),
        Err(RangeError::Behind { applied: Slot(8) })
    );
    assert!(host.out.contains(&Output::CatchUp { through: Slot(11) }));
    assert_eq!(
        host.query(Request::Verify(call(good.range))),
        Err(RangeError::Invalid)
    );
    host.replica.on_view(view(decided(), 11));
    for decision in [
        None,
        Some(DecisionRef {
            decided_at: Slot(9),
            version: 1,
        }),
        Some(DecisionRef {
            decided_at: Slot(10),
            version: 0,
        }),
    ] {
        let stale = RangeCall { decision, ..good };
        assert_eq!(host.query(Request::Verify(stale)), Err(RangeError::Stale));
        assert_eq!(host.page(fetch(stale)), Err(RangeError::Stale));
    }
    assert_eq!(
        host.query(Request::Verify(decided_call(span(3, 4)))),
        Err(RangeError::Unavailable(span(4, 4)))
    );
    let mut other = decided();
    other.replicas.remove(1);
    host.replica.on_view(view(other, 12));
    assert_eq!(
        host.query(Request::Verify(good)),
        Err(RangeError::Unavailable(good.range))
    );
    assert!(host.replica.pending.is_empty());
}

#[test]
fn a_late_member_fences_flushes_verifies_and_replies_only_after_sync() {
    let image = Memory::default();
    let mut host = Host::open(&image, member().replica);
    host.write(3);
    host.replica.on_view(view(decided(), 11));
    let call = decided_call(span(1, 3));
    let link = origin(LinkClass::Control, 51);
    host.send(link, Request::Verify(call));
    assert!(host.out.is_empty());
    let RangeDone::Verified(receipt) = host.receive(link, call).unwrap() else {
        panic!()
    };
    assert_eq!(receipt.holder, host.replica.boot);
    assert_eq!(receipt.decided_at, Slot(10));
    assert_eq!(receipt.ranges, vec![call.range]);
    assert!(host.out.contains(&Output::Report {
        to: member().sequencer.node,
        reply: Reply::Durable {
            member: member(),
            through: offset(3)
        },
    }));
    // The next verification has a persisted fence and seal. Its only
    // journal write is the completion, which must precede the receipt.
    image.inject(Fault::MetaSync);
    assert_eq!(host.query(Request::Verify(call)), Err(RangeError::Io));
}

// Whoever comes first, the fence is synced once for both.
#[test]
fn a_seal_and_a_check_that_meet_at_the_fence_are_both_answered() {
    let (one, other) = (coordinators()[0], coordinators()[1]);
    let call = decided_call(span(1, 1));
    for (is_seal_first, to_the_fence) in [(true, false), (false, false), (true, true)] {
        let mut host = closing();
        host.replica.on_view(view(
            EpochView {
                committed_prefix: offset(1),
                decision: decided().decision.map(|of| Decision {
                    end: offset(1),
                    ..of
                }),
                ..decided()
            },
            11,
        ));
        let mut both = [(one, seal()), (other, Request::Verify(call))];
        if !is_seal_first {
            both.reverse();
        }
        for (link, request) in both {
            host.send(link, request);
            if to_the_fence {
                host.drive_to_the_fence();
            }
        }
        host.drive();
        let checked = host.out.extract_if(.., |output| {
            matches!(
                output,
                Output::Reply {
                    reply: Reply::Range(_),
                    ..
                }
            )
        });
        let checked: Vec<_> = checked.collect();
        assert!(
            matches!(&checked[..], [Output::Reply { origin, reply: Reply::Range(answer) }]
                if *origin == other && matches!(answer.result, Ok(RangeDone::Verified(_)))),
            "{checked:?}"
        );
        assert_eq!(host.told_of_the_end(), (vec![one], vec![one]));
        assert!(host.replica.pending.is_empty() && host.replica.pending.ranges().len() == 0);
    }
}

#[test]
fn loss_hides_the_unrecovered_suffix_and_ids_require_complete_location_coverage() {
    let mut host = Host::new();
    host.write(3);
    let mut epoch = decided();
    epoch.decision.as_mut().unwrap().losses = vec![LossRange::bounded(span(2, 2))];
    host.replica.on_view(view(epoch, 11));
    assert!(host.page(fetch(decided_call(span(1, 1)))).is_ok());
    for range in [span(2, 2), span(3, 3)] {
        assert_eq!(
            host.page(fetch(decided_call(range))),
            Err(RangeError::Unavailable(range))
        );
    }
    assert_eq!(
        host.query(Request::Verify(decided_call(span(1, 3)))),
        Err(RangeError::Unavailable(span(2, 2)))
    );
    let mut ids = fetch(decided_call(span(1, 3)));
    ids.select = Select::Ids;
    let mut epoch = recovered();
    epoch.locations[0].range = span(1, 1);
    epoch.locations.push(Location {
        node: NodeId(3),
        range: span(2, 3),
    });
    host.replica.on_view(view(epoch.clone(), 12));
    host.page_ends_at(ids.clone(), span(2, 3));
    epoch.locations.insert(
        0,
        Location {
            node: NodeId(2),
            range: span(2, 3),
        },
    );
    host.replica.on_view(view(epoch, 13));
    ids.start_ms = Some(0);
    assert_eq!(host.page(ids.clone()), Err(RangeError::Invalid));
    ids.start_ms = None;
    ids.max_items = 2;
    let page = host.page(ids).unwrap();
    assert_eq!(page.scanned_through, offset(2));
    assert!(
        matches!(page.items, ReadItems::Ids(hits) if hits.len() == 2 && hits[1].msg_id == vec![2])
    );
}

// Nobody asks for what is trimmed, so a loss in there is in nobody's way.
#[test]
fn a_loss_that_is_trimmed_ends_no_page_of_what_is_left() {
    let mut host = Host::new();
    host.write(20);
    let mut epoch = EpochView {
        floor: offset(10),
        committed_prefix: offset(18),
        ..decided()
    };
    let asked = span(11, 20);
    for (applied, (losses, gap)) in (11..).zip([
        (vec![span(1, 5)], span(19, 20)),
        (vec![span(1, 5), span(8, 10)], span(19, 20)),
        (vec![span(1, 5), span(13, 14)], span(13, 20)),
        (vec![span(12, 12)], span(12, 20)),
        (vec![span(8, 11)], asked),
        (vec![span(1, 5), span(11, 11)], asked),
    ]) {
        let decision = epoch.decision.as_mut().unwrap();
        decision.end = offset(20);
        decision.losses = losses.into_iter().map(LossRange::bounded).collect();
        host.replica.on_view(view(epoch.clone(), applied));
        let request = fetch(decided_call(asked));
        match gap == asked {
            true => assert_eq!(host.page(request), Err(RangeError::Unavailable(gap))),
            false => host.page_ends_at(request, gap),
        }
    }
}

#[test]
fn a_dirty_restart_caps_reads_but_can_verify_the_whole_surviving_range() {
    let image = Memory::default();
    let mut host = Host::open(&image, member().replica);
    host.write(3);
    host.send(origin(LinkClass::Data, 1), commit(1));
    host.flush();
    drop(host);
    image.crash();
    let mut host = Host::open(&image, boot(2, 12));
    let saved = &host.store.startup().epochs[0];
    assert!(!saved.clean);
    assert_eq!(saved.saved_commit, offset(1));
    host.replica
        .on_view(with_boot(view(decided(), 12), host.replica.boot));
    let mut call = decided_call(span(1, 1));
    call.to = host.replica.boot;
    assert!(host.page(fetch(call)).is_ok());
    call.range = span(1, 3);
    host.page_ends_at(fetch(call), span(2, 3));
    assert!(
        matches!(host.query(Request::Verify(call)), Ok(RangeDone::Verified(r)) if r.holder == host.replica.boot)
    );
    host.replica
        .on_view(with_boot(view(recovered(), 13), host.replica.boot));
    assert!(host.page(fetch(call)).is_ok());
}

#[test]
fn rechecks_version_trim_and_deadline_before_returning_a_cold_page() {
    let mut host = Host::new();
    host.write(3);
    host.flush();
    let call = decided_call(span(1, 3));
    let link = origin(LinkClass::Bulk, 18);
    host.replica.on_view(view(recovered(), 11));
    host.out.clear();
    host.send(link, Request::Fetch(fetch(call)));
    assert!(host.out.is_empty());
    host.now = MonoTime::from_millis(call.timeout_ms);
    assert!(matches!(host.receive(link, call), Ok(RangeDone::Page(_))));
    host.out.clear();
    host.send(link, Request::Fetch(fetch(call)));
    let trimmed = EpochView {
        floor: offset(1),
        ..recovered()
    };
    host.replica.on_view(view(trimmed, 12));
    assert_eq!(
        host.receive(link, call),
        Err(RangeError::Trimmed { floor: offset(1) })
    );
    let call = decided_call(span(2, 3));
    host.out.clear();
    host.send(link, Request::Fetch(fetch(call)));
    let mut updated = recovered();
    updated.decision.as_mut().unwrap().version += 1;
    host.replica.on_view(view(updated, 13));
    assert_eq!(host.receive(link, call), Err(RangeError::Stale));
}

#[test]
fn a_loss_applied_during_verification_withholds_the_old_receipt() {
    let mut host = Host::new();
    host.write(3);
    host.replica.on_view(view(decided(), 11));
    let call = decided_call(span(1, 3));
    host.query(Request::Verify(call)).unwrap();
    host.out.clear();
    let link = origin(LinkClass::Control, 64);
    host.send(link, Request::Verify(call));
    while host.store.step(Worker::Cold(0)) {}
    assert!(host.out.is_empty());
    let mut newer = decided();
    let d = newer.decision.as_mut().unwrap();
    d.version += 1;
    d.losses.push(LossRange::bounded(span(2, 2)));
    host.replica.on_view(view(newer, 12));
    assert_eq!(host.receive(link, call), Err(RangeError::Stale));
}

#[test]
fn an_open_epoch_goes_on_beside_a_damaged_record() {
    let image = Memory::default();
    let mut host = Host::open(&image, member().replica);
    let link = origin(LinkClass::Data, 1);
    for n in 1..=3 {
        host.send(link, append(n));
        host.flush();
    }
    host.send(link, commit(3));
    let reads = |host: &mut Host, first, last| {
        let done = host.query(Request::Fetch(fetch(call(span(first, last)))))?;
        let RangeDone::Page(page) = done else {
            panic!("{done:?}")
        };
        Ok(page.scanned_through)
    };
    let path = "log/p-00000001.data";
    let block = image.bytes(path).unwrap().split_off(4096);
    let payload = block.windows(64).position(|of| of == [1; 64]);
    let payload = payload.expect("the second record is there");
    image.corrupt(path, 4096 + payload, 1).unwrap();
    let lost = Err(RangeError::Corrupt(span(2, 2)));
    assert_eq!(reads(&mut host, 2, 3), lost);
    // Nothing else changes: what is committed is served, and it takes more.
    let key = member().key;
    assert_eq!(host.replica.open_committed(key), offset(3));
    assert_eq!(reads(&mut host, 1, 3), Ok(offset(1)));
    assert_eq!(reads(&mut host, 3, 3), Ok(offset(3)));
    host.out.clear();
    host.send(link, append(4));
    host.flush();
    let durable = Output::Report {
        to: member().sequencer.node,
        reply: Reply::Durable {
            member: member(),
            through: offset(4),
        },
    };
    assert!(host.out.contains(&durable), "{:?}", host.out);
    host.send(link, commit(4));
    assert_eq!(host.replica.open_committed(key), offset(4));
    host.seal(origin(LinkClass::Control, 3));
    let Some(Output::Reply {
        reply: Reply::Sealed(answer),
        ..
    }) = host.out.last()
    else {
        panic!("{:?}", host.out)
    };
    let said = answer.tail.clone().unwrap();
    assert_eq!((said.clean, said.tail), (false, offset(1)));
    assert_eq!(said.beyond, [span(3, 4)]);
    assert_eq!(said.unavailable, [span(2, 2)]);
}

#[test]
fn a_hole_is_reported_exactly_and_a_damaged_seal_does_not_hide_an_intact_range() {
    let image = Memory::default();
    let mut host = Host::open(&image, member().replica);
    host.write(1);
    host.flush();
    host.send(origin(LinkClass::Data, 1), append(2));
    host.drive();
    host.replica.on_view(view(decided(), 11));
    let request = |first, last| Request::Verify(decided_call(span(first, last)));
    assert_eq!(
        host.query(request(1, 3)),
        Err(RangeError::Unavailable(span(3, 3)))
    );
    image.corrupt("log/p-00000001.data", 0, 1).unwrap();
    assert_eq!(
        host.query(request(1, 1)),
        Err(RangeError::Corrupt(span(1, 1)))
    );
    assert!(
        matches!(host.query(request(2, 2)), Ok(RangeDone::Verified(r)) if r.ranges == [span(2, 2)])
    );
}

#[test]
fn an_unresolved_predecessor_keeps_later_committed_bytes_hidden() {
    let mut host = Host::new();
    host.write(1);
    host.send(origin(LinkClass::Data, 1), commit(1));
    let mut view = view(epoch(), 11);
    let mut before = decided();
    before.key.generation = GenerationId([9; 16]);
    let v = Arc::make_mut(&mut view);
    Arc::make_mut(&mut v.cluster)
        .generations
        .insert(0, before.key.generation);
    Arc::make_mut(&mut v.shards[0])
        .epochs
        .insert(0, Arc::new(before));
    host.replica.on_view(view);
    assert_eq!(
        host.page(fetch(call(span(1, 1)))),
        Err(RangeError::Unavailable(span(1, 1)))
    );
}

#[test]
fn a_page_reserves_the_largest_envelope_and_bounds_empty_scans() {
    use autobus_core::peer::MAX_RECORD_BYTES;

    for call in [call(span(7, 100_000)), decided_call(span(7, 100_000))] {
        let mut req = fetch(call);
        req.max_bytes = u64::MAX;
        let op = crate::range::page_request(req, NOW);
        assert_eq!(op.after, offset(6));
        assert_eq!(op.through, offset(6 + 4096));
        assert_eq!(op.max_bytes, MAX_RECORD_BYTES as u64);
    }
}

#[test]
fn a_page_of_a_copy_goes_as_far_as_its_items_and_no_peer_can_ask_for_more() {
    for (max_items, len) in [(1, 1), (5_000, 5_000), (16_384, 16_384), (u32::MAX, 16_384)] {
        let mut req = fetch(decided_call(span(7, 100_000)));
        req.max_items = max_items;
        for (select, len) in [(Select::Copy, len), (Select::Ids, 4096)] {
            req.select = select;
            let op = crate::range::page_request(req.clone(), NOW);
            assert_eq!((op.after, op.through), (offset(6), offset(6 + len)));
        }
        // It ends with what was asked for all the same.
        req.select = Select::Copy;
        req.call.range = span(7, 7);
        assert_eq!(crate::range::page_request(req, NOW).through, offset(7));
    }
}

mod checks;
mod counts;
mod generations;
mod holes;
mod repair;
