use super::*;
use autobus_core::codec::Encode;
use autobus_core::ingress::MAX_MSG_ID_BYTES;
use autobus_core::peer::{MAX_CHUNKED, MAX_RECORD_BYTES, PAGE_ENVELOPE, PeerMessage};
use autobus_core::registry::{MAX_PAYLOAD, RepairReceipt};
use autobus_core::store::{IdHit, Startup};
use autobus_core::wire::{RangeReply, Repair};

#[test]
fn both_endpoints_must_be_present_current_and_allowed_through_completion() {
    for node in [NodeId(1), NodeId(2)] {
        for change in 0..6 {
            let mut host = Host::new();
            host.write(3);
            host.flush();
            host.replica.on_view(view(decided(), 11));
            let call = decided_call(span(1, 3));
            let mut newer = view(decided(), 12);
            let inner = Arc::make_mut(&mut newer);
            let nodes = Arc::make_mut(&mut inner.nodes);
            match change {
                0 => {
                    nodes.remove(&node);
                }
                1 => nodes.get_mut(&node).unwrap().boot = Some(Slot(12)),
                2 => nodes.get_mut(&node).unwrap().state = NodeState::Blocked,
                3 => nodes.get_mut(&node).unwrap().state = NodeState::Removed,
                4 => {
                    let entry = nodes.get_mut(&node).unwrap();
                    entry.banned.push(Incarnation {
                        node,
                        boot_slot: entry.boot.unwrap(),
                        generation: GENERATION,
                    });
                }
                _ => Arc::make_mut(&mut inner.cluster)
                    .generations
                    .push(GenerationId([9; 16])),
            }
            host.out.clear();
            host.send(origin(LinkClass::Bulk, 1), Request::Fetch(fetch(call)));
            host.send(origin(LinkClass::Control, 2), Request::Verify(call));
            assert_eq!(host.replica.pending.ranges().len(), 2);
            host.replica.on_view(newer);
            host.drive();
            assert!(host.replica.pending.is_empty());
            assert_eq!(host.out.len(), 2);
            for answer in host.out.drain(..) {
                assert!(
                    matches!(answer,Output::Reply{reply:Reply::Range(r),..} if r.result==Err(RangeError::Stale))
                );
            }
            assert_eq!(host.query(Request::Verify(call)), Err(RangeError::Stale));
            assert_eq!(host.page(fetch(call)), Err(RangeError::Stale));
        }
    }
}

#[test]
fn local_tail_cannot_extend_the_decision_or_fill_a_declared_gap() {
    let mut host = Host::new();
    host.write(4);
    host.replica.on_view(view(decided(), 11));
    assert_eq!(
        host.query(Request::Verify(decided_call(span(1, 4)))),
        Err(RangeError::Unavailable(span(4, 4)))
    );
    assert_eq!(
        host.page(fetch(decided_call(span(4, 4)))),
        Err(RangeError::Unavailable(span(4, 4)))
    );
    assert!(
        host.query(Request::Verify(decided_call(span(1, 3))))
            .is_ok()
    );
    let mut epoch = recovered();
    epoch
        .decision
        .as_mut()
        .unwrap()
        .losses
        .push(LossRange::bounded(span(2, 2)));
    host.replica.on_view(view(epoch, 12));
    host.page_ends_at(fetch(decided_call(span(1, 3))), span(2, 2));
    for at in [1, 3] {
        assert!(host.page(fetch(decided_call(span(at, at)))).is_ok());
    }
}

#[test]
fn a_page_gives_out_no_more_than_may_be_when_it_is_read() {
    let mut host = Host::new();
    host.write(3);
    host.flush();
    host.send(origin(LinkClass::Data, 1), commit(3));
    let link = origin(LinkClass::Bulk, 1);
    let request = fetch(call(span(1, 3)));
    assert!(host.page(request.clone()).is_ok());
    // The disk is at it when the epoch closes with less on record.
    host.out.clear();
    host.send(link, Request::Fetch(request.clone()));
    assert_eq!(host.replica.pending.len(), 1);
    let mut closing = epoch();
    closing.superseded = Some(Slot(9));
    closing.phase = Phase::Closing;
    closing.committed_prefix = offset(1);
    host.replica.on_view(view(closing, 9));
    assert_eq!(
        host.receive(link, request.call),
        Err(RangeError::Unavailable(span(2, 3)))
    );
}

#[test]
fn pages_require_the_right_shard_slot_selection_and_member() {
    let mut host = Host::new();
    host.write(3);
    let mut request = fetch(call(span(1, 3)));
    request.select = Select::Ids;
    assert_eq!(
        host.page(request.clone()),
        Err(RangeError::Unavailable(span(1, 3)))
    );
    host.send(origin(LinkClass::Data, 1), commit(3));
    let mut wrong = fetch(call(span(1, 1)));
    wrong.max_items = 0;
    assert_eq!(host.page(wrong.clone()), Err(RangeError::Invalid));
    wrong.max_items = 1;
    wrong.call.required_slot = Slot(7);
    assert_eq!(host.page(wrong.clone()), Err(RangeError::Invalid));
    let mut two = view(epoch(), 8);
    Arc::make_mut(&mut Arc::make_mut(&mut two).cluster).shard_count = 2;
    host.replica.on_view(two);
    wrong.call.required_slot = Slot(8);
    let other = (0..100)
        .map(|n| QueueName::new(&format!("q{n}")).unwrap())
        .find(|q| autobus_core::hash::shard_of(q, 2) == ShardId(1))
        .unwrap();
    wrong.select = Select::Queue(other);
    assert_eq!(host.page(wrong), Err(RangeError::Invalid));

    let mut closing = epoch();
    closing.superseded = Some(Slot(9));
    closing.phase = Phase::Closing;
    closing.committed_prefix = offset(1);
    host.replica.on_view(view(closing.clone(), 9));
    host.page_ends_at(fetch(call(span(1, 3))), span(2, 3));
    assert!(host.page(fetch(call(span(1, 1)))).is_ok());
    closing.replicas.remove(1);
    host.replica.on_view(view(closing, 10));
    assert_eq!(
        host.page(fetch(call(span(1, 1)))),
        Err(RangeError::Unavailable(span(1, 1)))
    );
    host.replica.on_view(view(decided(), 11));
    request.call = decided_call(span(1, 3));
    assert_eq!(
        host.page(request.clone()),
        Err(RangeError::Unavailable(span(1, 3)))
    );
    request.call.required_slot = Slot(9);
    assert_eq!(host.page(request.clone()), Err(RangeError::Invalid));
    host.replica.on_view(view(recovered(), 12));
    request.call.required_slot = Slot(10);
    assert_eq!(host.page(request), Err(RangeError::Stale));
}

#[test]
fn failed_appends_wrong_commit_senders_and_a_fault_cannot_raise_release() {
    let mut host = Host::new();
    host.write(1);
    let key = member().key;
    let Request::Store(mut gap) = append(3) else {
        unreachable!()
    };
    gap.committed = offset(3);
    host.send(origin(LinkClass::Data, 1), Request::Store(gap));
    let mut wrong = origin(LinkClass::Data, 2);
    wrong.peer.boot = Some(Slot(3));
    host.send(wrong, commit(1));
    assert_eq!(host.replica.open_committed(key), Offset::ZERO);
    host.send(origin(LinkClass::Data, 1), commit(1));
    assert_eq!(host.replica.open_committed(key), offset(1));
    host.replica.on_store_event(
        &mut host.store,
        NOW,
        StoreEvent::Fault {
            key,
            last_durable: Offset::ZERO,
            error: StoreError::Io,
        },
        &mut host.out,
    );
    assert_eq!(host.replica.open_committed(key), Offset::ZERO);
    assert_eq!(
        host.page(fetch(call(span(1, 1)))),
        Err(RangeError::Unavailable(span(1, 1)))
    );
    host.replica.on_view(view(decided(), 11));
    assert!(
        host.query(Request::Verify(decided_call(span(1, 1))))
            .is_ok()
    );
}

/// The sequencer can be gone before it says that the last ones are committed,
/// and they were acknowledged as soon as every member had them in memory.
#[test]
fn what_is_stored_and_not_known_to_be_committed_can_be_told() {
    let mut host = Host::new();
    let key = member().key;
    let known = |host: &Host| {
        let replica = &host.replica;
        [replica.open_committed(key), replica.open_stored(key)].map(Offset::get)
    };
    assert_eq!(known(&host), [0, 0]);
    host.write(3);
    assert_eq!(known(&host), [0, 3]);
    host.send(origin(LinkClass::Data, 1), commit(2));
    assert_eq!(known(&host), [2, 3]);
    // A hole is refused, and what comes again is no news.
    host.send(origin(LinkClass::Data, 1), append(9));
    host.send(origin(LinkClass::Data, 1), append(1));
    host.drive();
    assert_eq!(known(&host), [2, 3]);
    host.send(origin(LinkClass::Data, 1), commit(3));
    assert_eq!(known(&host), [3, 3]);
    // With the store gone nothing is committed here, and there is something
    // to ask for.
    let fault = StoreEvent::Fault {
        key,
        last_durable: Offset::ZERO,
        error: StoreError::Io,
    };
    host.replica
        .on_store_event(&mut host.store, NOW, fault, &mut host.out);
    assert_eq!(known(&host), [0, 3]);
    let mut other = key;
    other.shard = ShardId(1);
    assert_eq!(host.replica.open_stored(other), Offset::ZERO);
    host.replica.on_view(view(decided(), 11));
    assert_eq!(known(&host), [0, 0]);
}

#[test]
fn a_late_store_completion_cannot_displace_the_next_epochs_commit() {
    let mut host = Host::new();
    let Request::Store(mut first) = append(1) else {
        unreachable!()
    };
    first.committed = offset(1);
    host.send(origin(LinkClass::Data, 1), Request::Store(first));
    assert_eq!(host.replica.pending.len(), 1);
    host.replica.note_stored(member().key, offset(4));
    let mut next = epoch();
    next.key.epoch = Epoch::new(2).unwrap();
    let key = next.key;
    let mut view = view(next, 12);
    Arc::make_mut(&mut Arc::make_mut(&mut view).shards[0])
        .epochs
        .insert(0, Arc::new(recovered()));
    host.replica.on_view(view);
    host.replica.note_commit(key, offset(5));
    // What the epoch before has says nothing about this one.
    assert_eq!(host.replica.open_stored(key), Offset::ZERO);
    host.replica.note_stored(key, offset(6));
    host.drive();
    assert_eq!(host.replica.open_committed(member().key), Offset::ZERO);
    assert_eq!(host.replica.open_committed(key), offset(5));
    assert_eq!(host.replica.open_stored(member().key), Offset::ZERO);
    assert_eq!(host.replica.open_stored(key), offset(6));
}

#[test]
fn trim_order_uses_generation_history_and_is_rechecked_after_a_sync() {
    for generation in [GENERATION, GenerationId([9; 16])] {
        let mut host = Host::new();
        host.write(3);
        host.replica.on_view(view(decided(), 11));
        let link = origin(LinkClass::Control, 9);
        let mut call = decided_call(span(1, 3));
        assert!(host.query(Request::Verify(call)).is_ok());
        host.out.clear();
        host.send(link, Request::Verify(call));
        // The epoch that was asked for is gone, and the next is the oldest.
        let mut next = epoch();
        next.key.epoch = Epoch::new(2).unwrap();
        let mut trimmed = view(next, 12);
        Arc::make_mut(&mut Arc::make_mut(&mut trimmed).cluster)
            .generations
            .insert(0, GenerationId([9; 16]));
        host.replica.on_view(trimmed);
        let trimmed = Err(RangeError::Trimmed { floor: Offset::MAX });
        assert_eq!(host.receive(link, call), trimmed);
        call.key.generation = generation;
        assert_eq!(host.query(Request::Verify(call)), trimmed);
        call.key.generation = GenerationId([6; 16]);
        assert_eq!(host.query(Request::Verify(call)), Err(RangeError::Stale));
    }
}

struct Recorder {
    startup: Startup,
    ops: Vec<StoreOp>,
}

impl Recorder {
    fn complete(
        &mut self,
        replica: &mut Replica,
        now: MonoTime,
        ticket: u64,
        result: Result<StoreReply, StoreError>,
        out: &mut Vec<Output>,
    ) {
        replica.on_store_event(
            self,
            now,
            StoreEvent::Complete {
                ticket: Ticket(ticket),
                result,
            },
            out,
        );
    }
}

impl LocalStore for Recorder {
    fn startup(&self) -> &Startup {
        &self.startup
    }
    fn submit(&mut self, op: StoreOp, _: MonoTime) -> Result<Started, StoreError> {
        self.ops.push(op);
        Ok(Started::Pending(Ticket(self.ops.len() as u64)))
    }
    fn poll(&mut self) -> Option<StoreEvent> {
        None
    }
    // It only writes down what it is asked to do, and has nothing.
    fn lacks(&self, _: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        ranges.to_vec()
    }
    fn advance(&mut self, _: MonoTime, _: u64) {}
}
fn recorder() -> (Replica, Recorder) {
    let host = Host::new();
    (
        Replica::new(member().replica, view(decided(), 11)),
        Recorder {
            startup: host.store.startup().clone(),
            ops: Vec::new(),
        },
    )
}

#[test]
fn a_queued_repair_checks_again_after_an_earlier_read_succeeds() {
    let (_, mut store) = recorder();
    let to = boot(4, 8);
    let mut replica = Replica::new(to, view(decided(), 11));
    let mut out = Vec::new();
    let first = RangeCall {
        to,
        ..decided_call(span(1, 3))
    };
    let check = RangeCall { id: 1, ..first };
    let second = RangeCall { id: 2, ..first };
    let y = origin(LinkClass::Control, 1);
    let x = Origin {
        peer: PeerId {
            node: NodeId(3),
            boot: Some(Slot(7)),
        },
        ..origin(LinkClass::Control, 2)
    };
    let repair = |call, source| Request::Repair(Repair { call, source });
    replica.on_request(
        &mut store,
        NOW,
        y,
        repair(first, member().replica),
        &mut out,
    );
    // The first read succeeded and its journal sync is still pending.
    let receipt = RepairReceipt {
        key: first.key,
        decided_at: Slot(10),
        holder: to,
        ranges: vec![first.range],
    };
    replica.on_request(&mut store, NOW, x, Request::Verify(check), &mut out);
    let damage = Err(StoreError::Corrupt(first.range));
    store.complete(&mut replica, NOW, 2, damage.clone(), &mut out);
    assert!(
        matches!(out.pop(), Some(Output::Reply { origin, reply: Reply::Range(r) })
        if origin == x && r.call == check && r.result == Err(RangeError::Corrupt(first.range)))
    );
    let source = boot(3, 7);
    replica.on_request(&mut store, NOW, x, repair(second, source), &mut out);
    assert_eq!(store.ops.len(), 2);
    store.complete(
        &mut replica,
        NOW,
        1,
        Ok(StoreReply::Verified(receipt)),
        &mut out,
    );
    assert!(
        matches!(out.as_slice(), [Output::Reply { origin, reply: Reply::Range(r) }]
        if *origin == y && r.call == first && matches!(r.result, Ok(RangeDone::Verified(_))))
    );
    assert!(
        matches!(store.ops.get(2), Some(StoreOp::Verify { range, .. }) if *range == second.range)
    );
    out.clear();
    store.complete(&mut replica, NOW, 3, damage, &mut out);
    assert!(
        matches!(out.as_slice(), [Output::Ask { request: Request::Fetch(fetch), .. }]
        if fetch.call.to == source && fetch.call.range == second.range)
    );
}

#[test]
fn a_pull_checks_the_id_before_handing_the_page_to_the_store() {
    let source = member().replica;
    let to = boot(4, 8);
    let call = RangeCall {
        to,
        ..decided_call(span(1, 1))
    };
    for (max_payload, id, valid) in [
        (64, MAX_MSG_ID_BYTES, true),
        (512, MAX_MSG_ID_BYTES + 1, false),
    ] {
        let mut view = with_boot(view(decided(), 11), to);
        Arc::make_mut(&mut Arc::make_mut(&mut view).cluster).max_payload = max_payload;
        let mut replica = Replica::new(to, view);
        let (_, mut store) = recorder();
        let mut out = Vec::new();
        replica.on_request(
            &mut store,
            NOW,
            origin(LinkClass::Control, 1),
            Request::Repair(Repair { call, source }),
            &mut out,
        );
        replica.on_store_event(
            &mut store,
            NOW,
            StoreEvent::Complete {
                ticket: Ticket(1),
                result: Err(StoreError::Unavailable(call.range)),
            },
            &mut out,
        );
        let Some(Output::Ask {
            request: Request::Fetch(fetch),
            ..
        }) = out.pop()
        else {
            panic!("expected a pull")
        };
        let from = Origin {
            peer: PeerId {
                node: source.node,
                boot: Some(source.boot_slot),
            },
            dialed: true,
            ..origin(LinkClass::Bulk, 2)
        };
        let record = Record::new(RecordFields {
            position: Position::new(GENERATION, Epoch::FIRST, offset(1)).unwrap(),
            queue: QueueName::new("q").unwrap(),
            headers: Default::default(),
            timestamp_ms: 1,
            msg_id: Some(vec![b'a'; id].into()),
            payload: vec![0; 64].into(),
        });
        let result = Ok(RangeDone::Page(ReadPage {
            items: ReadItems::Records(vec![record.clone()]),
            scanned_through: offset(1),
        }));
        let reply = Reply::Range(Box::new(RangeReply {
            call: fetch.call,
            result,
        }));
        replica.on_reply(&mut store, NOW, from, reply, &mut out);
        if valid {
            assert!(
                matches!(store.ops.as_slice(), [StoreOp::Verify { .. }, StoreOp::Install(page)]
                if page.records == [record])
            );
        } else {
            assert!(matches!(store.ops.as_slice(), [StoreOp::Verify { .. }]));
            assert!(
                matches!(out.as_slice(), [Output::Reply { reply: Reply::Range(answer), .. }]
                if answer.result == Err(RangeError::Invalid))
            );
        }
    }
}

#[test]
fn damage_that_an_install_ran_into_is_asked_for_and_not_told_of_the_source() {
    let (_, mut store) = recorder();
    let (to, source) = (boot(4, 8), member().replica);
    let mut replica = Replica::new(to, with_boot(view(decided(), 11), to));
    let mut out = Vec::new();
    let call = RangeCall {
        to,
        ..decided_call(span(1, 2))
    };
    let repair = Request::Repair(Repair { call, source });
    let caller = origin(LinkClass::Control, 1);
    replica.on_request(&mut store, NOW, caller, repair, &mut out);
    let from = Origin {
        peer: PeerId {
            node: source.node,
            boot: Some(source.boot_slot),
        },
        dialed: true,
        ..origin(LinkClass::Bulk, 2)
    };
    // The check, the page, the install that fails, and the check again.
    let gaps = [
        StoreError::Unavailable(span(1, 2)),
        StoreError::Corrupt(span(1, 1)),
    ];
    for (round, gap) in gaps.into_iter().enumerate() {
        let is_check =
            |op: &StoreOp| matches!(op, StoreOp::Verify { range, .. } if *range == call.range);
        assert_eq!(store.ops.len(), 1 + 2 * round);
        assert!(is_check(store.ops.last().unwrap()));
        let ticket = store.ops.len() as u64;
        store.complete(&mut replica, NOW, ticket, Err(gap), &mut out);
        let [
            Output::Ask {
                request: Request::Fetch(fetch),
                ..
            },
        ] = out.as_slice()
        else {
            panic!("{out:?}")
        };
        let fetch = fetch.clone();
        out.clear();
        assert_eq!(fetch.call.range, [call.range, span(1, 1)][round]);
        let last = fetch.call.range.last();
        let records = (1..=last.get()).map(|n| {
            Record::new(RecordFields {
                position: Position::new(GENERATION, Epoch::FIRST, offset(n)).unwrap(),
                queue: QueueName::new("q").unwrap(),
                headers: Default::default(),
                timestamp_ms: n,
                msg_id: None,
                payload: vec![0; 64].into(),
            })
        });
        let result = Ok(RangeDone::Page(ReadPage {
            items: ReadItems::Records(records.collect()),
            scanned_through: last,
        }));
        let reply = RangeReply {
            call: fetch.call,
            result,
        };
        replica.on_reply(
            &mut store,
            NOW,
            from,
            Reply::Range(Box::new(reply)),
            &mut out,
        );
        assert!(matches!(store.ops.last(), Some(StoreOp::Install(_))));
        let refused = Err(StoreError::Corrupt(span(1, 1)));
        store.complete(&mut replica, NOW, ticket + 1, refused, &mut out);
        assert!(out.is_empty(), "{out:?}");
    }
}

// Of a member that has lost the third record of four.
fn damaged_seal() -> Result<StoreReply, StoreError> {
    Ok(StoreReply::Sealed(autobus_core::registry::TailReport {
        clean: false,
        floor: Offset::ZERO,
        tail: offset(2),
        beyond: vec![span(4, 4)],
        unavailable: vec![span(3, 3)],
        committed: offset(2),
        retained_bytes: 200,
        newest_ms: 40,
    }))
}

#[test]
fn only_a_matching_final_receipt_can_survive_expiry() {
    for change in 0..5 {
        let (mut replica, mut store) = recorder();
        let mut out = Vec::new();
        let link = origin(LinkClass::Control, 1);
        let call = decided_call(span(1, 2));
        replica.on_request(&mut store, NOW, link, Request::Verify(call), &mut out);
        let mut receipt = RepairReceipt {
            key: call.key,
            holder: call.to,
            decided_at: Slot(10),
            ranges: vec![call.range],
        };
        match change {
            1 => receipt.holder = boot(2, 9),
            2 => receipt.key.shard = ShardId(7),
            3 => receipt.decided_at = Slot(9),
            4 => receipt.ranges = vec![span(1, 1)],
            _ => {}
        }
        let fence = FenceReceipt {
            key: call.key,
            member: call.to,
            answered_by: call.to,
            applied: Slot(11),
        };
        for (ticket, result) in [
            (1, Ok(StoreReply::Fenced(fence))),
            (2, damaged_seal()),
            (3, Ok(StoreReply::Verified(receipt))),
        ] {
            let now = if ticket == 3 {
                MonoTime::from_millis(101)
            } else {
                NOW
            };
            replica.on_store_event(
                &mut store,
                now,
                StoreEvent::Complete {
                    ticket: Ticket(ticket),
                    result,
                },
                &mut out,
            );
        }
        assert!(replica.pending.is_empty());
        let [
            Output::Reply {
                origin,
                reply: Reply::Range(result),
            },
        ] = out.as_slice()
        else {
            panic!()
        };
        assert_eq!(*origin, link);
        if change == 0 {
            assert!(matches!(result.result, Ok(RangeDone::Verified(_))));
        } else {
            assert_eq!(result.result, Err(RangeError::Invalid));
        }
    }
}

#[test]
fn wrong_links_and_expired_fences_start_no_further_work() {
    let (mut replica, mut store) = recorder();
    let mut out = Vec::new();
    let link = origin(LinkClass::Control, 1);
    let call = decided_call(span(1, 2));
    for bad in [
        Origin {
            dialed: true,
            ..link
        },
        Origin {
            peer: PeerId {
                boot: None,
                ..link.peer
            },
            ..link
        },
        origin(LinkClass::Bulk, 1),
    ] {
        replica.on_request(&mut store, NOW, bad, Request::Verify(call), &mut out);
    }
    replica.on_request(&mut store, NOW, link, Request::Fetch(fetch(call)), &mut out);
    assert!(out.is_empty() && store.ops.is_empty());
    replica.on_request(
        &mut store,
        NOW,
        link,
        Request::Verify(RangeCall {
            timeout_ms: 0,
            ..call
        }),
        &mut out,
    );
    assert!(
        matches!(out.pop(),Some(Output::Reply{reply:Reply::Range(r),..}) if r.result==Err(RangeError::Invalid))
    );
    replica.on_request(&mut store, NOW, link, Request::Verify(call), &mut out);
    let result = Ok(StoreReply::Fenced(FenceReceipt {
        key: call.key,
        member: call.to,
        answered_by: call.to,
        applied: Slot(11),
    }));
    replica.on_store_event(
        &mut store,
        MonoTime::from_millis(100),
        StoreEvent::Complete {
            ticket: Ticket(1),
            result,
        },
        &mut out,
    );
    assert_eq!(store.ops.len(), 1);
    assert!(replica.pending.is_empty());
    assert!(
        matches!(out.pop(),Some(Output::Reply{reply:Reply::Range(r),..}) if r.result==Err(RangeError::OutOfTime))
    );
}

#[test]
fn a_store_short_of_room_after_accepting_a_read_cannot_answer_busy() {
    let (_, mut store) = recorder();
    let to = boot(4, 8);
    let mut replica = Replica::new(to, view(decided(), 11));
    let mut out = Vec::new();
    let mut call = RangeCall {
        to,
        ..decided_call(span(1, 2))
    };
    let link = origin(LinkClass::Control, 1);
    let deadline = MonoTime::from_millis(call.timeout_ms);
    for (now, error, expected) in [
        (NOW, StoreError::Busy, RangeError::Unfinished),
        (NOW, StoreError::Full, RangeError::Unfinished),
        (deadline, StoreError::Busy, RangeError::OutOfTime),
    ] {
        call.id += 1;
        replica.on_request(&mut store, NOW, link, Request::Verify(call), &mut out);
        let ticket = store.ops.len() as u64;
        store.complete(&mut replica, now, ticket, Err(error), &mut out);
        assert!(
            matches!(out.pop(), Some(Output::Reply { reply: Reply::Range(r), .. })
            if r.call == call && r.result == Err(expected))
        );
    }
}

#[test]
fn a_check_that_is_held_up_after_a_seal_cannot_end_as_busy() {
    let (mut replica, mut store) = recorder();
    let mut out = Vec::new();
    let call = decided_call(span(1, 2));
    let repair = Repair {
        call,
        source: boot(3, 7),
    };
    replica.on_request(
        &mut store,
        NOW,
        origin(LinkClass::Control, 1),
        Request::Repair(repair),
        &mut out,
    );
    let fence = FenceReceipt {
        key: call.key,
        member: call.to,
        answered_by: call.to,
        applied: Slot(11),
    };
    let fenced = Ok(StoreReply::Fenced(fence));
    store.complete(&mut replica, NOW, 1, fenced, &mut out);
    store.complete(&mut replica, NOW, 2, damaged_seal(), &mut out);
    assert!(matches!(store.ops.last(), Some(StoreOp::Verify { .. })));
    store.complete(&mut replica, NOW, 3, Err(StoreError::Busy), &mut out);
    assert!(
        matches!(out.as_slice(), [Output::Reply { reply: Reply::Range(r), .. }]
        if r.call == call && r.result == Err(RangeError::Unfinished))
    );
}

#[test]
fn a_slow_seal_leaves_time_to_verify_on_the_longer_retry() {
    let (mut replica, mut store) = recorder();
    let mut out = Vec::new();
    let link = origin(LinkClass::Control, 1);
    let mut call = decided_call(span(1, 2));
    let fence = FenceReceipt {
        key: call.key,
        member: call.to,
        answered_by: call.to,
        applied: Slot(11),
    };
    let mut now = NOW;
    for timeout in [10_000, 20_000] {
        call.id += 1;
        call.timeout_ms = timeout;
        replica.on_request(&mut store, now, link, Request::Verify(call), &mut out);
        let ticket = store.ops.len() as u64;
        store.complete(
            &mut replica,
            now,
            ticket,
            Ok(StoreReply::Fenced(fence)),
            &mut out,
        );
        // It has to flush first. Damage outside this range is no matter.
        now = now + std::time::Duration::from_millis(10_100);
        store.complete(&mut replica, now, ticket + 1, damaged_seal(), &mut out);
        if timeout == 10_000 {
            assert!(
                matches!(out.pop(), Some(Output::Reply { reply: Reply::Range(r), .. })
                if r.call == call && r.result == Err(RangeError::OutOfTime))
            );
            assert!(replica.pending.is_empty());
        } else {
            assert!(matches!(store.ops.last(), Some(StoreOp::Verify { .. })));
            let receipt = RepairReceipt {
                key: call.key,
                decided_at: Slot(10),
                holder: call.to,
                ranges: vec![call.range],
            };
            store.complete(
                &mut replica,
                now,
                ticket + 2,
                Ok(StoreReply::Verified(receipt)),
                &mut out,
            );
            assert!(
                matches!(out.pop(), Some(Output::Reply { reply: Reply::Range(r), .. })
                if r.call == call && matches!(r.result, Ok(RangeDone::Verified(_))))
            );
        }
    }
    assert!(replica.pending.is_empty() && out.is_empty());
}

#[test]
fn only_the_newest_waiting_check_runs_and_it_reads_for_itself() {
    let (_, mut store) = recorder();
    let to = boot(4, 8);
    let mut replica = Replica::new(to, view(decided(), 11));
    let mut out = Vec::new();
    let call = |id| RangeCall {
        id,
        to,
        ..decided_call(span(1, 3))
    };
    let link = |id| origin(LinkClass::Control, id);
    // A retry can arrive on a new connection before a lower-numbered
    // request reaches the replica.
    for id in [1, 2, 4, 4, 3] {
        replica.on_request(
            &mut store,
            NOW,
            link(id),
            Request::Verify(call(id)),
            &mut out,
        );
    }
    assert_eq!(store.ops.len(), 1);
    assert_eq!(out.len(), 2);
    for (reply, id) in out.drain(..).zip([2, 3]) {
        assert!(
            matches!(reply, Output::Reply { origin, reply: Reply::Range(r) }
            if origin == link(id) && r.call == call(id) && r.result == Err(RangeError::Busy))
        );
    }
    let late = MonoTime::from_millis(700_000);
    let receipt = RepairReceipt {
        key: call(1).key,
        holder: to,
        decided_at: Slot(10),
        ranges: vec![call(1).range],
    };
    store.complete(
        &mut replica,
        late,
        1,
        Ok(StoreReply::Verified(receipt)),
        &mut out,
    );
    assert!(
        matches!(out.pop(), Some(Output::Reply { origin, reply: Reply::Range(r) })
        if origin == link(1) && r.call == call(1) && matches!(r.result, Ok(RangeDone::Verified(_))))
    );
    assert!(matches!(
        store.ops.as_slice(),
        [StoreOp::Verify { .. }, StoreOp::Verify { .. }]
    ));
    let bad = call(4).range;
    store.complete(
        &mut replica,
        late,
        2,
        Err(StoreError::Corrupt(bad)),
        &mut out,
    );
    assert!(
        matches!(out.pop(), Some(Output::Reply { origin, reply: Reply::Range(r) })
        if origin == link(4) && r.call == call(4) && r.result == Err(RangeError::Corrupt(bad)))
    );
    assert!(out.is_empty() && replica.pending.is_empty());
}

#[test]
fn a_waiting_check_is_revalidated_before_starting() {
    let (mut replica, mut store) = recorder();
    let mut out = Vec::new();
    for id in [1, 2] {
        let call = RangeCall {
            id,
            ..decided_call(span(1, 3))
        };
        replica.on_request(
            &mut store,
            NOW,
            origin(LinkClass::Control, id),
            Request::Verify(call),
            &mut out,
        );
    }
    let mut epoch = decided();
    epoch.decision.as_mut().unwrap().version += 1;
    replica.on_view(view(epoch, 12));
    store.complete(&mut replica, NOW, 1, Err(StoreError::Busy), &mut out);
    assert_eq!(store.ops.len(), 1);
    assert_eq!(out.len(), 2);
    for (reply, id) in out.into_iter().zip([1, 2]) {
        assert!(matches!(reply, Output::Reply { reply: Reply::Range(r), .. }
            if r.call.id == id && r.result == Err(RangeError::Stale)));
    }
}

#[test]
fn concurrent_calls_are_bounded_and_halt_releases_each_waiter_once() {
    let (mut replica, mut store) = recorder();
    let mut out = Vec::new();
    let mut epoch = decided();
    epoch.decision.as_mut().unwrap().end = offset(65);
    replica.on_view(view(epoch, 12));
    for id in 1..=65 {
        let call = RangeCall {
            id,
            ..decided_call(span(id, id))
        };
        replica.on_request(
            &mut store,
            NOW,
            origin(LinkClass::Control, id),
            Request::Verify(call),
            &mut out,
        );
    }
    assert_eq!(store.ops.len(), 64);
    assert!(
        matches!(out.pop(),Some(Output::Reply{reply:Reply::Range(r),..}) if r.result==Err(RangeError::Busy))
    );
    // Nor is there room for a count of what may be read.
    let count = Count {
        call: decided_call(span(1, 1)),
        of: CountOf::Queue(QueueName::new("orders").unwrap()),
    };
    let link = origin(LinkClass::Bulk, 67);
    replica.on_request(&mut store, NOW, link, Request::Count(count), &mut out);
    assert_eq!(store.ops.len(), 64);
    assert!(
        matches!(out.pop(),Some(Output::Reply{reply:Reply::Range(r),..}) if r.result==Err(RangeError::Busy))
    );
    let retry = RangeCall {
        id: 66,
        ..decided_call(span(1, 1))
    };
    replica.on_request(
        &mut store,
        NOW,
        origin(LinkClass::Control, 65),
        Request::Verify(retry),
        &mut out,
    );
    assert!(out.is_empty());
    replica.on_store_event(&mut store, NOW, StoreEvent::Halted, &mut out);
    assert_eq!(out.len(), 65);
    for (i, answer) in out.iter().enumerate() {
        assert!(
            matches!(answer,Output::Reply{origin,reply:Reply::Range(r)} if origin.link==1+i as u64 && r.result==Err(RangeError::Io))
        );
    }
    assert!(replica.pending.is_empty() && replica.pending.ranges().len() == 0);
}

#[test]
fn page_budgets_saturate_at_the_last_offset_and_the_largest_deadline() {
    let call = RangeCall {
        timeout_ms: u64::MAX,
        range: OffsetRange::new(Offset::MAX, Offset::MAX).unwrap(),
        ..decided_call(span(1, 1))
    };
    let (mut replica, mut store) = recorder();
    let mut epoch = recovered();
    epoch.decision.as_mut().unwrap().end = Offset::MAX;
    epoch.locations[0].range = call.range;
    replica.on_view(view(epoch, 12));
    let mut out = Vec::new();
    replica.on_request(
        &mut store,
        MonoTime::from_millis(1),
        origin(LinkClass::Bulk, 12),
        Request::Fetch(fetch(call)),
        &mut out,
    );
    let [StoreOp::Read(op)] = store.ops.as_slice() else {
        panic!()
    };
    assert_eq!(op.through, Offset::MAX);
    assert_eq!(op.deadline.as_nanos(), u64::MAX);
    replica.on_store_event(&mut store, NOW, StoreEvent::Halted, &mut out);
    assert!(replica.pending.is_empty());
}

// Room for the largest page, and for many records in one block.
pub(super) fn roomy(max_payload: u32) -> Config {
    Config {
        shards: 1,
        max_payload,
        buffer_bytes: 16 << 20,
        tail_bytes: 0,
        segment_bytes: 16 << 20,
        partition_bytes: 16 << 20,
        index_bytes: 64 << 20,
        allocation_step: 4096,
        cold_slots: 1,
        ..Config::default()
    }
}

fn page_source(max_payload: u32, records: Vec<Record>) -> Host {
    let boot = member().replica;
    let mut initial = view(epoch(), 8);
    Arc::make_mut(&mut Arc::make_mut(&mut initial).cluster).max_payload = max_payload;
    let mut host = Host {
        replica: Replica::new(boot, initial),
        store: Memory::default().open(roomy(max_payload)).unwrap(),
        out: Vec::new(),
        now: NOW,
        damage: 0,
    };
    host.store.submit(StoreOp::BeginBoot(boot), NOW).unwrap();
    host.drive();
    let last = records.len() as u64;
    for record in records {
        host.send(
            origin(LinkClass::Data, 1),
            Request::Store(Store {
                member: member(),
                required_slot: Slot(8),
                committed: Offset::ZERO,
                records: vec![record],
            }),
        );
        host.drive();
    }
    host.flush();
    let mut epoch = recovered();
    epoch.decision.as_mut().unwrap().end = offset(last);
    epoch.committed_prefix = offset(last);
    epoch.locations[0].range = span(1, last);
    let mut updated = view(epoch, 11);
    Arc::make_mut(&mut Arc::make_mut(&mut updated).cluster).max_payload = max_payload;
    host.replica.on_view(updated);
    host
}

#[test]
fn a_maximum_record_fills_a_queue_or_copy_page_alone() {
    let queue = QueueName::new(&"q".repeat(QueueName::MAX_BYTES)).unwrap();
    let record = |n, size| {
        Record::new(RecordFields {
            position: Position::new(GENERATION, Epoch::FIRST, offset(n)).unwrap(),
            queue: queue.clone(),
            headers: Default::default(),
            timestamp_ms: n,
            msg_id: Some(vec![n as u8; MAX_MSG_ID_BYTES].into()),
            payload: vec![9; size].into(),
        })
    };
    let first = record(1, MAX_PAYLOAD as usize);
    assert_eq!(first.encoded_len(), MAX_RECORD_BYTES);
    let next = record(2, 1);
    let mut host = page_source(MAX_PAYLOAD, vec![first.clone(), next.clone()]);
    for select in [Select::Queue(queue), Select::Copy] {
        let call = decided_call(span(1, 2));
        let mut req = fetch(call);
        req.select = select;
        req.max_bytes = u64::MAX;
        let page = host.page(req.clone()).unwrap();
        assert_eq!(page.scanned_through, offset(1));
        assert_eq!(page.items, ReadItems::Records(vec![first.clone()]));
        let reply = PeerMessage::Reply(Reply::Range(Box::new(RangeReply {
            call,
            result: Ok(RangeDone::Page(page)),
        })));
        assert_eq!(reply.to_bytes().len(), MAX_CHUNKED);
        req.call.range = span(2, 2);
        assert_eq!(
            host.page(req).unwrap().items,
            ReadItems::Records(vec![next.clone()])
        );
    }
}

#[test]
fn record_and_id_pages_fill_their_respective_byte_budgets() {
    let call = decided_call(span(1, 4));
    let queue = QueueName::new(&"q".repeat(QueueName::MAX_BYTES)).unwrap();
    let hit = IdHit {
        offset: offset(1),
        queue: queue.clone(),
        msg_id: vec![1; MAX_MSG_ID_BYTES].into(),
    };
    let records = (0..4)
        .map(|i| {
            let size = MAX_RECORD_BYTES / 4 + usize::from(i < MAX_RECORD_BYTES % 4);
            Record::new(RecordFields {
                position: Position::new(GENERATION, Epoch::FIRST, offset(i as u64 + 1)).unwrap(),
                queue: queue.clone(),
                headers: Default::default(),
                timestamp_ms: i as u64,
                msg_id: Some(vec![i as u8 + 1; MAX_MSG_ID_BYTES].into()),
                payload: vec![9; size - Record::max_encoded_len(0)].into(),
            })
        })
        .collect();
    let mut host = page_source(1 << 20, records);
    // Legal IDs hit the scan limit before the link limit. Give the
    // caller exactly enough room for three of the four hits.
    for (select, credit, through) in [
        (Select::Queue(queue), MAX_RECORD_BYTES, 4),
        (Select::Ids, 3 * hit.encoded_len(), 3),
    ] {
        let mut request = fetch(call);
        request.select = select.clone();
        request.max_bytes = credit as u64;
        let page = host.page(request).unwrap();
        assert_eq!(page.scanned_through, offset(through));
        match (select, &page.items) {
            (Select::Queue(_), ReadItems::Records(records)) => assert_eq!(records.len(), 4),
            (Select::Ids, ReadItems::Ids(hits)) => {
                assert_eq!(hits.len(), 3);
                assert_eq!(hits[0], hit);
            }
            _ => panic!("wrong page selection"),
        }
        let answer = PeerMessage::Reply(Reply::Range(Box::new(RangeReply {
            call,
            result: Ok(RangeDone::Page(page)),
        })));
        assert_eq!(answer.to_bytes().len(), PAGE_ENVELOPE + credit);
    }
}

#[test]
fn simultaneous_verifications_on_different_links_each_get_one_answer() {
    let mut host = Host::new();
    host.write(3);
    host.replica.on_view(view(decided(), 11));
    let call = decided_call(span(1, 3));
    host.query(Request::Verify(call)).unwrap();
    host.out.clear();
    for link in [7, 8] {
        host.send(origin(LinkClass::Control, link), Request::Verify(call));
    }
    host.drive();
    let mut links: Vec<_> = host
        .out
        .iter()
        .map(|output| {
            let Output::Reply {
                origin: from,
                reply: Reply::Range(answer),
            } = output
            else {
                panic!()
            };
            assert_eq!(answer.call, call);
            assert!(matches!(
                answer.result,
                Ok(RangeDone::Verified(_)) | Err(RangeError::Busy)
            ));
            assert_eq!(*from, origin(LinkClass::Control, from.link));
            from.link
        })
        .collect();
    links.sort_unstable();
    assert_eq!(links, [7, 8]);
    assert!(host.replica.pending.is_empty() && host.replica.pending.ranges().len() == 0);
}
