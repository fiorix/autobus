//! The replica against the model store: what it answers to stores, commits,
//! fences and seals, and what it leaves durable.

use std::sync::Arc;

use autobus_core::id::{Member, NodeId, Slot};
use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::registry::{FenceReceipt, Phase, RegistryView};
use autobus_core::store::{LocalStore, StoreOp};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Commit, Lag, Refusal, Reply, Request, Seal, Store, StoreAnswer};

use crate::replica::{Output, Replica};
use autobus_core::id::Offset;
use autobus_core::registry::{Decision, TailReport};
use autobus_core::store::Marker;

use crate::model::{ModelStore, epoch_view, incarnation, key, offset, record, view};

const SEQUENCER: u64 = 1;
const COORDINATOR: NodeId = NodeId(9);

fn member(epoch: u32, boot_slot: u64) -> Member {
    Member {
        key: key(0, epoch),
        sequencer: incarnation(SEQUENCER, 5),
        replica: incarnation(2, boot_slot),
    }
}

// Node 2, booted at slot 6, replica of epoch 1 created at slot 8.
fn open_epoch(applied: u64) -> Arc<RegistryView> {
    let epoch = epoch_view(
        1,
        incarnation(SEQUENCER, 5),
        &[incarnation(2, 6)],
        8,
        Phase::Open,
    );
    view(applied, vec![epoch])
}

fn booted(boot_slot: u64, view: Arc<RegistryView>) -> (Replica, ModelStore) {
    let mut store = ModelStore::new();
    boot(&mut store, boot_slot);
    (Replica::new(incarnation(2, boot_slot), view), store)
}

fn boot(store: &mut ModelStore, boot_slot: u64) {
    store
        .submit(
            StoreOp::BeginBoot(incarnation(2, boot_slot)),
            MonoTime::ZERO,
        )
        .expect("boot accepted");
    store.settle();
    while store.poll().is_some() {}
}

fn store_request(epoch: u32, required: u64, offsets: std::ops::RangeInclusive<u64>) -> Request {
    Request::Store(Store {
        member: member(epoch, 6),
        required_slot: Slot(required),
        committed: Offset::ZERO,
        records: offsets
            .map(|at| record(key(0, epoch), at, "orders", None))
            .collect(),
    })
}

// The link a request of `node` arrives on. The sequencer's boot is the one
// the epochs of these tests name; any other peer is some booted node.
fn via(node: NodeId, class: LinkClass) -> Origin {
    let boot = if node == NodeId(SEQUENCER) { 5 } else { 1 };
    Origin {
        peer: PeerId {
            node,
            boot: Some(Slot(boot)),
        },
        class,
        dialed: false,
        link: 1,
    }
}

fn ask(
    replica: &mut Replica,
    store: &mut ModelStore,
    from: NodeId,
    request: Request,
    out: &mut Vec<Output>,
) {
    let origin = via(from, request.class());
    replica.on_request(store, MonoTime::ZERO, origin, request, out);
}

// Feeds completed store events back into the replica.
fn pump(replica: &mut Replica, store: &mut ModelStore, out: &mut Vec<Output>) {
    let mut turns = 0..10;
    loop {
        assert!(turns.next().is_some(), "the store does not come to rest");
        store.settle();
        let mut any = false;
        while let Some(event) = store.poll() {
            any = true;
            replica.on_store_event(store, MonoTime::ZERO, event, out);
        }
        if !any && store.pending() == 0 {
            return;
        }
    }
}

fn answers(out: &[Output]) -> Vec<StoreAnswer> {
    out.iter()
        .filter_map(|output| match output {
            Output::Reply {
                reply: Reply::Store { answer, .. },
                ..
            } => Some(*answer),
            _ => None,
        })
        .collect()
}

#[test]
fn the_first_store_waits_for_the_open_marker_and_later_ones_do_not() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    let from = NodeId(SEQUENCER);

    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 1..=2),
        &mut out,
    );
    assert!(out.is_empty(), "no reply before the open marker is synced");
    assert_eq!(store.marker(key(0, 1)), Marker::Empty);
    pump(&mut replica, &mut store, &mut out);
    assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(2) }]);
    assert_eq!(store.marker(key(0, 1)), Marker::Open);

    out.clear();
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 3..=3),
        &mut out,
    );
    assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(3) }]);
    assert_eq!(store.pending(), 0, "a steady store touches memory only");
    // Nothing is durable until a flush.
    assert_eq!(store.synced(key(0, 1)), 0);
}

#[test]
fn a_repeat_is_acknowledged_and_a_hole_or_conflict_is_refused() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    let from = NodeId(SEQUENCER);
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 1..=3),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    out.clear();

    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 2..=3),
        &mut out,
    );
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 5..=5),
        &mut out,
    );
    // Offset 3 again, but for another queue than the stored record.
    let request = Request::Store(Store {
        member: member(1, 6),
        required_slot: Slot(8),
        committed: Offset::ZERO,
        records: vec![record(key(0, 1), 3, "invoices", None)],
    });
    ask(&mut replica, &mut store, from, request, &mut out);
    assert_eq!(
        answers(&out),
        [
            StoreAnswer::Stored { tail: offset(3) },
            StoreAnswer::Refused(Refusal::Hole {
                expected: offset(4)
            }),
            StoreAnswer::Refused(Refusal::Conflict),
        ]
    );
}

#[test]
fn a_store_ahead_of_the_applied_registry_is_answered_behind() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    ask(
        &mut replica,
        &mut store,
        NodeId(SEQUENCER),
        store_request(1, 12, 1..=1),
        &mut out,
    );
    assert_eq!(out[0], Output::CatchUp { through: Slot(12) });
    assert_eq!(
        answers(&out),
        [StoreAnswer::Lag(Lag::Behind { applied: Slot(8) })]
    );
    assert_eq!(store.pending(), 0, "nothing reached the store");

    // Once caught up the same request is stored.
    replica.on_view(open_epoch(12));
    out.clear();
    ask(
        &mut replica,
        &mut store,
        NodeId(SEQUENCER),
        store_request(1, 12, 1..=1),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(1) }]);
}

#[test]
fn a_later_boot_never_resumes_the_assignment_of_an_earlier_one() {
    // The view still names boot 6 as the replica; this process is boot 20.
    let (mut replica, mut store) = booted(20, open_epoch(21));
    let mut out = Vec::new();
    ask(
        &mut replica,
        &mut store,
        NodeId(SEQUENCER),
        store_request(1, 8, 1..=1),
        &mut out,
    );
    assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Stale)]);
}

#[test]
fn a_successor_stores_only_once_every_earlier_end_is_fixed() {
    let sequencer = incarnation(SEQUENCER, 5);
    let replicas = [incarnation(2, 6)];
    let with_predecessor = |phase: Phase| {
        let mut old = epoch_view(1, sequencer, &replicas, 8, phase);
        if matches!(phase, Phase::Decided | Phase::Recovered) {
            old.decision = Some(Decision {
                decided_at: Slot(11),
                version: 0,
                end: offset(3),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
        }
        view(
            12,
            vec![old, epoch_view(2, sequencer, &replicas, 9, Phase::Open)],
        )
    };
    for (phase, expected) in [
        (Phase::Closing, Some(StoreAnswer::Refused(Refusal::Invalid))),
        (Phase::Fenced, Some(StoreAnswer::Refused(Refusal::Invalid))),
        (Phase::Decided, None),
        (Phase::Recovered, None),
    ] {
        let (mut replica, mut store) = booted(6, with_predecessor(phase));
        let mut out = Vec::new();
        ask(
            &mut replica,
            &mut store,
            NodeId(SEQUENCER),
            store_request(2, 11, 1..=1),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        let stored = StoreAnswer::Stored { tail: offset(1) };
        assert_eq!(answers(&out), [expected.unwrap_or(stored)], "{phase:?}");

        // The decided predecessor itself takes nothing more.
        if expected.is_none() {
            out.clear();
            ask(
                &mut replica,
                &mut store,
                NodeId(SEQUENCER),
                store_request(1, 8, 1..=1),
                &mut out,
            );
            assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Fenced)]);
        }
    }
}

fn seal(epoch: u32, boot_slot: u64, required: u64) -> Request {
    Request::Seal(Seal {
        member: member(epoch, boot_slot),
        required_slot: Slot(required),
    })
}

fn superseded(applied: u64) -> Arc<RegistryView> {
    let sequencer = incarnation(SEQUENCER, 5);
    view(
        applied,
        vec![epoch_view(
            1,
            sequencer,
            &[incarnation(2, 6)],
            8,
            Phase::Closing,
        )],
    )
}

fn sealed(out: &[Output]) -> (Vec<FenceReceipt>, Vec<TailReport>) {
    let mut fences = Vec::new();
    let mut tails = Vec::new();
    for output in out {
        match output {
            Output::Reply {
                origin,
                reply: Reply::Fenced(receipt),
            } => {
                assert_eq!(origin.peer.node, COORDINATOR);
                fences.push(*receipt);
            }
            Output::Reply {
                origin,
                reply: Reply::Sealed(answer),
            } => {
                assert_eq!(origin.peer.node, COORDINATOR);
                tails.push(answer.tail.clone().expect("a sealed answer has a tail"));
            }
            _ => {}
        }
    }
    (fences, tails)
}

#[test]
fn a_seal_fences_first_and_then_reports_the_flushed_tail() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    let from = NodeId(SEQUENCER);
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 1..=3),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    let commit = Request::Commit(Commit {
        member: member(1, 6),
        committed: offset(2),
    });
    ask(&mut replica, &mut store, from, commit, &mut out);
    out.clear();

    // The replica has not applied the superseding slot yet.
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    assert_eq!(
        out,
        [
            Output::CatchUp { through: Slot(9) },
            Output::Reply {
                origin: via(COORDINATOR, LinkClass::Control),
                reply: Reply::SealBehind {
                    member: member(1, 6),
                    applied: Slot(8)
                },
            },
        ]
    );

    replica.on_view(superseded(9));
    out.clear();
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    // Admission is closed at once, before the fence is synced.
    let mut late = Vec::new();
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 4..=4),
        &mut late,
    );
    assert_eq!(answers(&late), [StoreAnswer::Refused(Refusal::Fenced)]);

    // One step syncs the fence: the receipt leaves before the tail does.
    store.step();
    let event = store.poll().expect("fence completion");
    replica.on_store_event(&mut store, MonoTime::ZERO, event, &mut out);
    let (fences, tails) = sealed(&out);
    assert_eq!(fences.len(), 1);
    assert!(tails.is_empty());
    assert_eq!(fences[0].member, incarnation(2, 6));
    assert_eq!(fences[0].answered_by, incarnation(2, 6));
    assert_eq!(fences[0].applied, Slot(9));

    pump(&mut replica, &mut store, &mut out);
    let (_, tails) = sealed(&out);
    assert_eq!(tails.len(), 1);
    assert!(tails[0].clean);
    assert_eq!(tails[0].tail, offset(3));
    assert_eq!(tails[0].committed, offset(2));
    assert!(tails[0].retained_bytes > 0);
    assert_eq!(store.marker(key(0, 1)), Marker::Sealed);

    // A repeated seal returns the persisted evidence.
    out.clear();
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    let (fences_again, tails_again) = sealed(&out);
    assert_eq!(fences_again, fences);
    assert_eq!(tails_again, tails);
}

#[test]
fn an_epoch_that_never_stored_is_fenced_and_clean_at_zero() {
    let (mut replica, mut store) = booted(6, superseded(9));
    let mut out = Vec::new();
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    let (fences, tails) = sealed(&out);
    assert_eq!(fences.len(), 1);
    assert!(tails[0].clean);
    assert_eq!(tails[0].tail, Offset::ZERO);
}

// Stores three records in epoch 1, flushes the first two, then stops
// the process cleanly or not and boots again at slot 20.
fn restarted(clean: bool) -> (Replica, ModelStore) {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    let from = NodeId(SEQUENCER);
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 1..=2),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    store
        .submit(StoreOp::Flush, MonoTime::ZERO)
        .expect("flush accepted");
    pump(&mut replica, &mut store, &mut out);
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 3..=3),
        &mut out,
    );
    if clean {
        store
            .submit(StoreOp::Shutdown, MonoTime::ZERO)
            .expect("shutdown accepted");
        store.settle();
    } else {
        store.crash();
    }
    boot(&mut store, 20);
    (Replica::new(incarnation(2, 20), superseded(21)), store)
}

#[test]
fn a_later_boot_seals_for_the_old_member_after_a_clean_stop() {
    let (mut replica, mut store) = restarted(true);
    assert!(store.startup().clean_shutdown);
    assert_eq!(store.startup().last_boot, Some(incarnation(2, 6)));
    assert_eq!(store.startup().highest_slot, Slot(8));
    let mut out = Vec::new();
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    let (fences, tails) = sealed(&out);
    assert_eq!(fences[0].member, incarnation(2, 6));
    assert_eq!(fences[0].answered_by, incarnation(2, 20));
    assert!(tails[0].clean);
    assert_eq!(tails[0].tail, offset(3));
}

#[test]
fn a_later_boot_reports_a_dirty_prefix_after_an_unclean_stop() {
    let (mut replica, mut store) = restarted(false);
    assert!(!store.startup().clean_shutdown);
    let survivor = &store.startup().epochs[0];
    assert!(!survivor.clean);
    assert_eq!(survivor.durable, offset(2));
    let mut out = Vec::new();
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    let (fences, tails) = sealed(&out);
    assert_eq!(fences[0].answered_by, incarnation(2, 20));
    assert!(!tails[0].clean, "an interrupted open epoch is never clean");
    assert_eq!(tails[0].tail, offset(2));
}

#[test]
fn a_failed_seal_flush_leaves_the_epoch_dirty() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    let from = NodeId(SEQUENCER);
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 1..=3),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    replica.on_view(superseded(9));
    out.clear();
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 9),
        &mut out,
    );
    store.step();
    store.fail_next_sync = true;
    pump(&mut replica, &mut store, &mut out);
    let (fences, tails) = sealed(&out);
    assert_eq!(fences.len(), 1, "the refusal survives the failed flush");
    assert!(!tails[0].clean);
    assert_eq!(tails[0].tail, Offset::ZERO);
}

#[test]
fn durable_progress_is_reported_to_the_sequencer() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    let from = NodeId(SEQUENCER);
    ask(
        &mut replica,
        &mut store,
        from,
        store_request(1, 8, 1..=2),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    out.clear();
    store
        .submit(StoreOp::Flush, MonoTime::ZERO)
        .expect("flush accepted");
    pump(&mut replica, &mut store, &mut out);
    assert_eq!(
        out,
        [Output::Report {
            to: NodeId(SEQUENCER),
            reply: Reply::Durable {
                member: member(1, 6),
                through: offset(2)
            },
        }]
    );
}

#[test]
fn a_seal_for_another_node_or_an_open_epoch_gets_no_answer() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    // The epoch is not superseded.
    ask(
        &mut replica,
        &mut store,
        COORDINATOR,
        seal(1, 6, 8),
        &mut out,
    );
    assert!(out.is_empty());
    // The member names another node.
    replica.on_view(superseded(9));
    let mut other = member(1, 6);
    other.replica = incarnation(3, 7);
    let request = Request::Seal(Seal {
        member: other,
        required_slot: Slot(9),
    });
    ask(&mut replica, &mut store, COORDINATOR, request, &mut out);
    assert!(out.is_empty());
    assert_eq!(store.pending(), 0);
}

#[test]
fn a_store_must_come_from_the_sequencer_and_name_at_least_the_gate() {
    let (mut replica, mut store) = booted(6, open_epoch(8));
    let mut out = Vec::new();
    // Another node sends a store that names the right member.
    ask(
        &mut replica,
        &mut store,
        NodeId(7),
        store_request(1, 8, 1..=1),
        &mut out,
    );
    assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Stale)]);
    // So with a commit: it is not passed on.
    let commit = Request::Commit(Commit {
        member: member(1, 6),
        committed: offset(1),
    });
    ask(&mut replica, &mut store, NodeId(7), commit, &mut out);
    // The sequencer names a slot below the one that created the epoch.
    out.clear();
    ask(
        &mut replica,
        &mut store,
        NodeId(SEQUENCER),
        store_request(1, 7, 1..=1),
        &mut out,
    );
    assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Invalid)]);
    assert_eq!(store.pending(), 0, "nothing reached the store");
    assert_eq!(store.marker(key(0, 1)), Marker::Empty);
}

#[test]
fn a_superseded_epoch_keeps_the_gate_of_the_decisions_before_it() {
    // Epoch 2 was created at slot 9 and became writable when the end
    // of epoch 1 was fixed at slot 12. It was superseded at 14, and
    // this member has not fenced it yet.
    let sequencer = incarnation(SEQUENCER, 5);
    let replicas = [incarnation(2, 6)];
    let mut first = epoch_view(1, sequencer, &replicas, 8, Phase::Decided);
    first.decision = Some(Decision {
        decided_at: Slot(12),
        version: 0,
        end: offset(3),
        losses: Vec::new(),
        sources: Vec::new(),
        retained_bytes: Some(0),
    });
    let mut second = epoch_view(2, sequencer, &replicas, 9, Phase::Closing);
    second.superseded = Some(Slot(14));
    let third = epoch_view(3, sequencer, &replicas, 14, Phase::Open);
    let (mut replica, mut store) = booted(6, view(14, vec![first, second, third]));
    let mut out = Vec::new();
    // A store that requires only the creation would have the open
    // marker record a slot from before the epoch could be written.
    ask(
        &mut replica,
        &mut store,
        NodeId(SEQUENCER),
        store_request(2, 9, 1..=1),
        &mut out,
    );
    assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Invalid)]);
    assert_eq!(store.marker(key(0, 2)), Marker::Empty);
    // One that requires the decision is taken.
    out.clear();
    ask(
        &mut replica,
        &mut store,
        NodeId(SEQUENCER),
        store_request(2, 12, 1..=1),
        &mut out,
    );
    pump(&mut replica, &mut store, &mut out);
    assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(1) }]);
}
