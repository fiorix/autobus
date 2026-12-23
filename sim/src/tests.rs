use crate::check::Run;
use crate::model::{Entry, Event, Event::*, Model, Outcome, Outcome::*, Phase, Rule, WINDOW};
use crate::registry::{Node, Node::*, TIMEOUT};
use crate::schedule;

const ABC: [Node; 3] = [A, B, C];

fn start() -> Run {
    Run::new(Model::new(Rule::Decided, ABC.to_vec()))
}

fn send(run: &mut Run, event: Event) -> Outcome {
    run.step(event).unwrap_or_else(|err| panic!("{err}"))
}

fn apply(run: &mut Run, events: &[Event]) {
    for &event in events {
        assert_eq!(send(run, event), Applied, "{event:?}\n{}", run.trace());
    }
}

fn publish(run: &mut Run, id: Option<u8>, reply: bool) {
    let e = run.model.active();
    let Assigned(p) = send(run, Publish(e, id)) else {
        panic!("{}", run.trace());
    };
    for n in run.model.epochs[e].members.clone() {
        assert_eq!(send(run, Store(e, n)), Stored(p));
        if reply {
            send(run, Reply(e, n, p.offset));
        }
    }
    if reply {
        assert_eq!(run.model.epochs[e].committed, p.offset);
    }
}

fn seal(run: &mut Run, e: usize, nodes: &[Node]) {
    for &n in nodes {
        apply(run, &[Fence(e, n), Seal(e, n, false)]);
    }
}

#[test]
fn same_handoff_schedules_catch_a_fence_only_gate() {
    let counts = schedule::explore().expect("bounded schedules");
    assert_eq!((counts.schedules, counts.inversions), (7920, 1));
}

#[test]
fn seed_replays_byte_for_byte() {
    for seed in [0, 1, 2, 42, 2189] {
        let a = schedule::fault_run(seed).expect("first pass").trace();
        let b = schedule::fault_run(seed).expect("second pass").trace();
        assert_eq!(a, b);
    }
}

#[test]
fn clean_tail_is_not_a_commit_or_a_repair_receipt_from_other_stores() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(
        &mut run,
        &[Commit(0, A), Flush(0, A), Flush(0, B), Flush(0, C)],
    );
    let Assigned(pos) = send(&mut run, Publish(0, Some(7))) else {
        panic!()
    };
    assert_eq!(send(&mut run, Store(0, A)), Stored(pos));
    apply(&mut run, &[Rotate([B, C, D], 3)]);
    seal(&mut run, 0, &[A]);
    apply(&mut run, &[Decide(0), Crash(A)]);
    assert_eq!(run.model.epochs[0].end, Some(2));
    assert_eq!(run.model.read().0.len(), 1);
    for event in [Rebuild, Publish(1, Some(7)), Repair(0, D), Recover(0)] {
        assert_eq!(send(&mut run, event), Refused);
    }
    apply(&mut run, &[ForceEnd(0)]);
    assert_eq!(run.model.epochs[0].end, Some(2));
    seal(&mut run, 0, &[B, C]);
    apply(&mut run, &[Recover(0), Restart(A), Rebuild]);
    assert_eq!(run.model.read().0.last(), Some(&Entry::Loss(pos)));
    assert_eq!(send(&mut run, Publish(1, Some(7))), Refused);
    apply(&mut run, &[Wait(WINDOW), StartBarrier, FinishBarrier]);
    publish(&mut run, Some(7), true);
}

#[test]
fn repair_uses_original_r_and_each_members_sync_floor() {
    for silent in [true, false] {
        for reported in [true, false] {
            let mut run = start();
            publish(&mut run, None, true);
            for n in ABC {
                apply(&mut run, &[Flush(0, n)]);
                if reported {
                    apply(&mut run, &[ReportSync(0, n)]);
                }
            }
            publish(&mut run, None, true);
            apply(
                &mut run,
                &[Commit(0, A), Crash(B), Crash(C), Rotate([A, B, C], 1)],
            );
            seal(&mut run, 0, &[A]);
            if !silent {
                apply(&mut run, &[Restart(B), Restart(C)]);
                seal(&mut run, 0, &[B, C]);
            }
            apply(&mut run, &[Decide(0)]);
            assert_eq!(
                run.model.epochs[0].repair_from(),
                usize::from(reported || !silent)
            );
            apply(&mut run, &[Repair(0, D)]);
            assert_eq!(send(&mut run, Recover(0)), Refused);
            if silent {
                apply(&mut run, &[Restart(B), Fence(0, B)]);
            }
            apply(&mut run, &[Repair(0, B), Recover(0)]);
            assert_eq!(run.model.read().0.len(), 2);
        }
    }
}

#[test]
fn later_commit_report_cannot_raise_a_missing_sync_floor() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(&mut run, &[Commit(0, B), Rotate(ABC, 3)]);
    seal(&mut run, 0, &[A]);
    apply(&mut run, &[Decide(0)]);
    assert_eq!(run.model.epochs[0].proven, 0);
    seal(&mut run, 0, &[B]);
    assert_eq!(run.model.epochs[0].proven, 1);
    assert_eq!(run.model.epochs[0].repair_from(), 0);
    assert_eq!(send(&mut run, Recover(0)), Refused);
    apply(&mut run, &[Repair(0, D), Recover(0)]);
}

#[test]
fn discard_excess_ids_on_fast_and_ordinary_paths() {
    for fast in [true, false] {
        let mut run = start();
        publish(&mut run, None, true);
        let Assigned(pos) = send(&mut run, Publish(0, Some(7))) else {
            panic!()
        };
        assert_eq!(send(&mut run, Store(0, A)), Stored(pos));
        apply(&mut run, &[Rotate(ABC, 3)]);
        seal(&mut run, 0, &[B, C]);
        if fast {
            assert_eq!(send(&mut run, SealClean(0)), Refused);
            seal(&mut run, 0, &[A]);
            apply(&mut run, &[SealClean(0)]);
        } else {
            apply(&mut run, &[Decide(0)]);
            seal(&mut run, 0, &[A]);
            apply(&mut run, &[Recover(0)]);
        }
        apply(&mut run, &[Rebuild]);
        assert_eq!(run.model.epochs[0].end, Some(1));
        publish(&mut run, Some(7), true);
    }
}

#[test]
fn flushed_pending_id_starts_window_at_recovery() {
    let mut run = start();
    publish(&mut run, Some(9), false);
    let pos = run.model.epochs[0].pos(1);
    assert_eq!(send(&mut run, Publish(0, Some(9))), Joined(pos));
    for n in ABC {
        apply(&mut run, &[Flush(0, n)]);
    }
    apply(&mut run, &[Wait(180_000), Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    apply(
        &mut run,
        &[
            SealClean(0),
            Rebuild,
            Wait(1_000),
            StartBarrier,
            FinishBarrier,
        ],
    );
    assert_eq!(send(&mut run, Publish(1, Some(9))), Duplicate(pos));
    apply(&mut run, &[Wait(WINDOW), StartBarrier, FinishBarrier]);
    publish(&mut run, Some(9), true);
}

#[test]
fn lazy_journal_marker_and_racing_store() {
    for (marker, race, dirty) in [
        (false, false, true),
        (true, false, false),
        (true, true, true),
    ] {
        let mut run = Run::new(Model::new(Rule::Decided, vec![A]));
        for _ in 0..4 {
            publish(&mut run, None, true);
            apply(&mut run, &[Flush(0, A), Wait(1_000)]);
            assert_eq!(send(&mut run, Quiesce(0, A)), Refused);
        }
        assert_eq!(run.model.epochs[0].stores[0].opens, 1);
        apply(&mut run, &[Wait(30_000)]);
        if marker {
            apply(&mut run, &[Quiesce(0, A)]);
        }
        if race {
            apply(&mut run, &[StartBarrier, FinishBarrier]);
            publish(&mut run, None, true);
            assert_eq!(run.model.epochs[0].stores[0].opens, 2);
        }
        apply(&mut run, &[Crash(A), Restart(A), Rotate(ABC, 3)]);
        seal(&mut run, 0, &[A]);
        assert_eq!(run.model.epochs[0].stores[0].dirty, dirty);
        assert_eq!(send(&mut run, SealClean(0)), Outcome::from(!dirty));
    }
}

#[test]
fn refusal_survives_crash_and_failed_seal_flush() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(&mut run, &[Rotate(ABC, 3)]);
    assert_eq!(send(&mut run, ForceEnd(0)), Refused);
    apply(
        &mut run,
        &[
            Fence(0, A),
            Crash(A),
            Restart(A),
            Seal(0, A, false),
            Fence(0, B),
            Seal(0, B, true),
        ],
    );
    assert!(run.model.epochs[0].stores[0].fence);
    assert!(run.model.epochs[0].stores[0].dirty);
    assert!(run.model.epochs[0].stores[1].dirty);
    assert_eq!(send(&mut run, Decide(0)), Refused);
    seal(&mut run, 0, &[C]);
    assert_eq!(send(&mut run, SealClean(0)), Refused);
    apply(
        &mut run,
        &[Decide(0), Repair(0, A), Repair(0, B), Recover(0)],
    );
    assert_eq!(run.model.read().0.len(), 1);
}

#[test]
fn all_dirty_preserves_longest_verified_prefix_and_records_gap() {
    let mut run = start();
    publish(&mut run, Some(1), true);
    apply(&mut run, &[Flush(0, A)]);
    publish(&mut run, Some(2), true);
    for n in ABC {
        apply(&mut run, &[Crash(n), Restart(n)]);
    }
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    apply(
        &mut run,
        &[Decide(0), Repair(0, B), Repair(0, D), Recover(0), Rebuild],
    );
    let e = &run.model.epochs[0];
    assert_eq!(e.end, Some(1));
    assert_eq!(
        run.model.read().0,
        vec![Entry::Data(e.pos(1), e.log[0]), Entry::Loss(e.pos(2))]
    );
    assert_eq!(send(&mut run, Publish(1, Some(2))), Refused);
}

#[test]
fn delayed_ack_and_out_of_order_decisions() {
    let mut run = start();
    publish(&mut run, None, false);
    apply(&mut run, &[Rotate(ABC, 3), Fence(0, A), Rotate(ABC, 3)]);
    seal(&mut run, 1, &ABC);
    apply(&mut run, &[SealClean(1)]);
    assert_eq!(send(&mut run, Publish(2, None)), Refused);
    apply(&mut run, &[Seal(0, A, false), Decide(0)]);
    publish(&mut run, None, true);
    assert!(run.model.read().0.is_empty());
    for n in ABC {
        send(&mut run, Reply(0, n, 1));
    }
    assert_eq!(run.model.epochs[0].committed, 1);
    assert!(run.model.read().0.is_empty());
    seal(&mut run, 0, &[B, C]);
    apply(&mut run, &[Recover(0)]);
    assert_eq!(run.model.read().0.len(), 2);
}

#[test]
fn budget_spans_successors_until_the_oldest_recovers() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &[A]);
    apply(&mut run, &[Decide(0)]);
    for _ in 0..63 {
        publish(&mut run, None, true);
    }
    apply(&mut run, &[Rotate(ABC, 3)]);
    assert_eq!(send(&mut run, Publish(2, None)), Refused);
    seal(&mut run, 1, &ABC);
    apply(&mut run, &[SealClean(1)]);
    publish(&mut run, None, true);
    assert_eq!(send(&mut run, Publish(2, None)), Refused);
    seal(&mut run, 0, &[B, C]);
    apply(&mut run, &[Recover(0)]);
    publish(&mut run, None, true);
}

#[test]
fn repeated_tick_and_delayed_barrier_do_not_refresh_ingress() {
    let mut run = start();
    apply(
        &mut run,
        &[
            Wait(1_000),
            ProposeTick(false),
            StartBarrier,
            Wait(TIMEOUT),
            ProposeTick(true),
            ApplyTick(0),
        ],
    );
    assert_eq!(send(&mut run, ApplyTick(1)), Refused);
    assert_eq!(run.model.clock.registry, 1_000);
    assert_eq!(send(&mut run, FinishBarrier), Refused);
    assert_eq!(send(&mut run, Publish(0, None)), Refused);
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    apply(
        &mut run,
        &[SealClean(0), StartBarrier, Wait(TIMEOUT - 1), FinishBarrier],
    );
    publish(&mut run, None, true);
    apply(&mut run, &[Wait(1)]);
    assert_eq!(send(&mut run, Publish(1, None)), Refused);
}

#[test]
fn offline_loss_can_reuse_numeric_sequence_only_across_a_visible_boundary() {
    let mut run = start();
    publish(&mut run, Some(8), true);
    apply(
        &mut run,
        &[
            Disaster { forgotten_from: 0 },
            Rebuild,
            StartBarrier,
            FinishBarrier,
        ],
    );
    assert_eq!(send(&mut run, Publish(1, Some(8))), Refused);
    assert_eq!(send(&mut run, Reply(0, A, 1)), Refused);
    publish(&mut run, None, true);
    let old = run.model.epochs[0].pos(1);
    let new = run.model.epochs[1].pos(1);
    assert_eq!((old.epoch, old.offset), (new.epoch, new.offset));
    assert_ne!(old.generation, new.generation);
    assert_eq!(run.model.read().0[0], Entry::Boundary(2));
    assert_eq!(run.model.epochs[1].phase, Phase::Writing);
    apply(&mut run, &[Wait(WINDOW), StartBarrier, FinishBarrier]);
    publish(&mut run, Some(8), true);
}

#[test]
fn abandonment_needs_external_evidence_and_bans_the_old_owners() {
    let mut run = start();
    publish(&mut run, Some(9), true);
    apply(
        &mut run,
        &[Crash(A), Crash(B), Crash(C), Rotate([D, A, B], 1)],
    );
    for event in [
        Decide(0),
        ForceEnd(0),
        Abandon {
            epoch: 0,
            externally_fenced: false,
        },
    ] {
        assert_eq!(send(&mut run, event), Refused);
    }
    apply(
        &mut run,
        &[
            Abandon {
                epoch: 0,
                externally_fenced: true,
            },
            Rebuild,
        ],
    );
    assert_eq!(
        run.model.read().0,
        vec![Entry::Loss(run.model.epochs[0].pos(1))]
    );
    assert_eq!(send(&mut run, Restart(B)), Refused);
    assert_eq!(send(&mut run, Publish(1, Some(9))), Refused);
    publish(&mut run, None, true);
    apply(&mut run, &[Wait(WINDOW), StartBarrier, FinishBarrier]);
    publish(&mut run, Some(9), true);
}

#[test]
fn checkpoint_waits_for_release_then_a_new_barrier_then_an_accepted_tick() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &[A]);
    apply(&mut run, &[Decide(0)]);
    publish(&mut run, None, true);
    apply(&mut run, &[Wait(1_000), ProposeTick(false), Wait(59_000)]);
    assert_eq!(send(&mut run, SampleRelease), Refused);
    seal(&mut run, 0, &[B, C]);
    apply(
        &mut run,
        &[
            Recover(0),
            StartBarrier,
            SampleRelease,
            FinishBarrier,
            ApplyTick(0),
        ],
    );
    assert_eq!(run.model.clock.estimate(), 60_000);
    assert_eq!(run.model.clock.registry, 1_000);
    assert!(run.model.checkpoint.is_none());
    apply(
        &mut run,
        &[
            Wait(60_000),
            ProposeTick(false),
            StartBarrier,
            FinishBarrier,
        ],
    );
    assert_eq!(send(&mut run, ApplyTick(0)), Refused);
    assert!(run.model.checkpoint.is_none());
    apply(&mut run, &[ApplyTick(1)]);
    let p = run.model.epochs[1].pos(1);
    assert_eq!(run.model.checkpoint, Some((p, 61_000)));
    apply(&mut run, &[Wait(72 * 3_600_000)]);
    let (_, start) = run.model.checkpoint.expect("persisted checkpoint");
    assert_eq!(run.model.clock.registry - start, 0);
    apply(&mut run, &[ProposeTick(true), ApplyTick(2)]);
    assert_eq!(run.model.clock.registry - start, 60_000);
}

#[test]
fn capped_writes_age_only_on_accepted_ticks() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &[A]);
    apply(&mut run, &[Decide(0)]);
    for i in 0..10 {
        apply(
            &mut run,
            &[
                Wait(60_000),
                ProposeTick(false),
                StartBarrier,
                FinishBarrier,
            ],
        );
        publish(&mut run, None, true);
        apply(&mut run, &[ApplyTick(i)]);
    }
    assert_eq!(send(&mut run, Publish(1, None)), Refused);
    seal(&mut run, 0, &[B, C]);
    apply(&mut run, &[Recover(0)]);
    publish(&mut run, None, true);
}
