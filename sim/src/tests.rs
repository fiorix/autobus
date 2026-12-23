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
        &[
            Commit(0, A),
            Flush(0, A, false),
            Flush(0, B, false),
            Flush(0, C, false),
        ],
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
    apply(
        &mut run,
        &[StopSequencer(0), Recover(0), Restart(A), Rebuild],
    );
    assert_eq!(run.model.read().0.last(), Some(&Entry::Loss(pos, Some(2))));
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
                apply(&mut run, &[Flush(0, n, false)]);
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
        apply(&mut run, &[Flush(0, n, false)]);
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
            apply(&mut run, &[Flush(0, A, false), Wait(1_000)]);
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
    apply(&mut run, &[Flush(0, A, false)]);
    publish(&mut run, Some(2), true);
    for n in ABC {
        apply(&mut run, &[Crash(n), Restart(n)]);
    }
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    apply(
        &mut run,
        &[
            Decide(0),
            Repair(0, B),
            Repair(0, D),
            StopSequencer(0),
            Recover(0),
            Rebuild,
        ],
    );
    let e = &run.model.epochs[0];
    assert_eq!(e.end, Some(1));
    assert_eq!(
        run.model.read().0,
        vec![Entry::Data(e.pos(1), e.log[0]), Entry::Loss(e.pos(2), None)]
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
        vec![Entry::Loss(run.model.epochs[0].pos(1), None)]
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

#[test]
fn out_of_order_loss_recovery_preserves_earlier_surviving_ids_and_hold() {
    let mut run = start();
    // Uncommitted pending ID 7 flushed on all replicas in epoch 0 at t = 0.
    publish(&mut run, Some(7), false);
    let pos0 = run.model.epochs[0].pos(1);
    for n in ABC {
        apply(&mut run, &[Flush(0, n, false)]);
    }
    apply(&mut run, &[Wait(1_000), Rotate(ABC, 3)]);
    seal(&mut run, 0, &[A]);
    apply(&mut run, &[Decide(0)]);
    // Capped non-ID write in epoch 1, then all-dirty crash and rotate to epoch 2.
    publish(&mut run, None, true);
    for n in ABC {
        apply(&mut run, &[Crash(n), Restart(n)]);
    }
    apply(
        &mut run,
        &[Wait(2_000), StartBarrier, FinishBarrier, Rotate(ABC, 3)],
    );
    // Epoch 1 recovers FIRST with loss at t = 3_000.
    seal(&mut run, 1, &ABC);
    apply(&mut run, &[Decide(1), StopSequencer(1), Recover(1)]);
    assert_eq!(run.model.hold_until, 3_000 + WINDOW);
    // Wait 50s, then epoch 0 recovers SECOND cleanly at t = 53_000 (accepting ID 7).
    apply(&mut run, &[Wait(50_000), StartBarrier, FinishBarrier]);
    seal(&mut run, 0, &[B, C]);
    apply(&mut run, &[Recover(0), Rebuild]);
    // Loss hold extends through full predecessor recovery (53_000 + WINDOW).
    assert_eq!(run.model.hold_until, 53_000 + WINDOW);
    // At t = 123_000 (70s after epoch 0 recovered), ID 7 must STILL be withheld.
    apply(&mut run, &[Wait(70_000), StartBarrier, FinishBarrier]);
    assert_eq!(send(&mut run, Publish(2, Some(7))), Refused);
    // At t = 173_000 (WINDOW after epoch 0 recovery), ID 7 has expired cleanly.
    apply(&mut run, &[Wait(50_000), StartBarrier, FinishBarrier]);
    publish(&mut run, Some(7), true);
    assert_ne!(run.model.epochs[2].pos(1), pos0);
}

#[test]
fn normal_flush_io_error_marks_epoch_dirty() {
    let mut run = start();
    publish(&mut run, None, true);
    apply(&mut run, &[Flush(0, A, true), Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    assert!(run.model.epochs[0].stores[0].dirty);
    assert_eq!(send(&mut run, SealClean(0)), Refused);
    apply(&mut run, &[Decide(0), Repair(0, A), Recover(0)]);
    assert_eq!(run.model.read().0.len(), 1);
}

#[test]
fn post_recovery_force_end_adds_loss_range_and_fresh_id_hold() {
    let mut run = start();
    publish(&mut run, Some(5), true);
    publish(&mut run, None, true);
    apply(&mut run, &[Rotate([D, A, B], 1)]);
    seal(&mut run, 0, &ABC);
    apply(&mut run, &[SealClean(0), Rebuild]);
    let pos = run.model.epochs[0].pos(1);
    assert_eq!(run.model.read().0.len(), 2);
    // All copies of recovered epoch 0 go down permanently; ForceEnd adds loss.
    for n in ABC {
        apply(&mut run, &[Crash(n)]);
    }
    assert_eq!(send(&mut run, ForceEnd(0)), Refused);
    apply(&mut run, &[StopSequencer(0), ForceEnd(0)]);
    assert_eq!(run.model.epochs[0].end, Some(2));
    assert_eq!(run.model.epochs[0].losses.get(&1), Some(&Some(2)));
    // Even if nodes restart later, a late copy cannot fill the declared gap.
    for n in ABC {
        apply(&mut run, &[Restart(n)]);
    }
    assert_eq!(run.model.read().0, vec![Entry::Loss(pos, Some(2))]);
    apply(
        &mut run,
        &[
            SampleRelease,
            StartBarrier,
            FinishBarrier,
            Wait(1_000),
            ProposeTick(false),
            ApplyTick(0),
        ],
    );
    assert_eq!(
        run.model.checkpoint,
        Some((run.model.epochs[0].pos(2), 1_000))
    );
    assert_eq!(send(&mut run, Publish(1, Some(5))), Refused);
    apply(&mut run, &[Wait(WINDOW), StartBarrier, FinishBarrier]);
    publish(&mut run, Some(5), true);
}

#[test]
fn disaster_preserves_resolved_prefix_before_generation_boundary() {
    let mut run = start();
    publish(&mut run, Some(1), true);
    apply(&mut run, &[Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    apply(&mut run, &[SealClean(0), Rebuild]);
    publish(&mut run, Some(2), true);
    apply(
        &mut run,
        &[
            Disaster { forgotten_from: 1 },
            Rebuild,
            StartBarrier,
            FinishBarrier,
        ],
    );
    publish(&mut run, None, true);
    let entries = run.model.read().0;
    assert_eq!(
        entries,
        vec![
            Entry::Data(run.model.epochs[0].pos(1), run.model.epochs[0].log[0]),
            Entry::Boundary(2),
            Entry::Data(run.model.epochs[2].pos(1), run.model.epochs[2].log[0]),
        ]
    );
}

#[test]
fn lossy_handoff_waits_for_old_sequencer_before_starting_id_hold() {
    for reply_first in [false, true] {
        let mut run = start();
        publish(&mut run, Some(7), false);
        assert_eq!(send(&mut run, StopSequencer(0)), Refused);
        apply(
            &mut run,
            &[Reply(0, A, 1), Reply(0, B, 1), Rotate([B, C, D], 3)],
        );
        for n in ABC {
            apply(&mut run, &[Fence(0, n), Seal(0, n, true)]);
        }
        apply(&mut run, &[Decide(0), Wait(1_000)]);
        assert_eq!(send(&mut run, Recover(0)), Refused);
        if reply_first {
            let p = run.model.epochs[0].pos(1);
            assert_eq!(send(&mut run, Reply(0, C, 1)), AckThrough(p));
        }
        apply(
            &mut run,
            &[
                StopSequencer(0),
                Recover(0),
                Rebuild,
                Wait(WINDOW - 1_000),
                StartBarrier,
                FinishBarrier,
            ],
        );
        assert_eq!(send(&mut run, Publish(1, Some(7))), Refused);
        apply(&mut run, &[Wait(1_000)]);
        assert_eq!(send(&mut run, Reply(0, C, 1)), Refused);
        publish(&mut run, Some(7), true);
    }
}

#[test]
fn disaster_preserves_sealed_data_but_retires_its_sequencer() {
    let mut run = start();
    publish(&mut run, Some(7), false);
    apply(&mut run, &[Reply(0, A, 1), Reply(0, B, 1), Rotate(ABC, 3)]);
    seal(&mut run, 0, &ABC);
    apply(&mut run, &[SealClean(0), Disaster { forgotten_from: 1 }]);
    assert_eq!(send(&mut run, Reply(0, C, 1)), Refused);
    assert_eq!(run.model.epochs[0].committed, 0);
    assert!(matches!(
        run.model.read().0.as_slice(),
        [Entry::Data(..), Entry::Boundary(2)]
    ));
}

#[test]
fn force_end_preserves_repaired_suffix_and_its_ids() {
    let mut run = start();
    publish(&mut run, Some(7), true);
    for n in ABC {
        apply(
            &mut run,
            &[Commit(0, n), Flush(0, n, false), ReportSync(0, n)],
        );
    }
    publish(&mut run, Some(8), true);
    apply(&mut run, &[Rotate([D, B, C], 1)]);
    seal(&mut run, 0, &[A, B]);
    apply(
        &mut run,
        &[
            Decide(0),
            Repair(0, D),
            Recover(0),
            StopSequencer(0),
            Crash(A),
            Crash(B),
            Crash(C),
        ],
    );
    assert!(!run.model.read().1);
    apply(&mut run, &[ForceEnd(0)]);
    assert_eq!(send(&mut run, ForceEnd(0)), Refused);
    let e = &run.model.epochs[0];
    let second = e.pos(2);
    let expected = vec![
        Entry::Loss(e.pos(1), Some(1)),
        Entry::Data(second, e.log[1]),
    ];
    assert_eq!(run.model.read(), (expected, true));
    apply(
        &mut run,
        &[Wait(WINDOW), StartBarrier, FinishBarrier, Rebuild],
    );
    assert_eq!(send(&mut run, Publish(1, Some(8))), Duplicate(second));
    publish(&mut run, Some(7), true);
}

#[test]
fn post_recovery_loss_while_an_earlier_epoch_is_unresolved() {
    let mut run = Run::new(Model::new(Rule::Decided, vec![C]));
    publish(&mut run, Some(7), false);
    apply(
        &mut run,
        &[Rotate(ABC, 1), Fence(0, C), Seal(0, C, false), Decide(0)],
    );
    publish(&mut run, None, true);
    apply(
        &mut run,
        &[
            Rotate([D, A, B], 1),
            Fence(1, A),
            Seal(1, A, false),
            SealClean(1),
            Crash(A),
            StopSequencer(1),
            ForceEnd(1),
            Wait(WINDOW - 1_000),
            Recover(0),
            Rebuild,
            Wait(1_000),
            StartBarrier,
            FinishBarrier,
        ],
    );
    assert_eq!(send(&mut run, Publish(2, Some(8))), Refused);
    apply(
        &mut run,
        &[Wait(WINDOW - 1_000), StartBarrier, FinishBarrier],
    );
    publish(&mut run, Some(8), true);
}

#[test]
fn incomplete_history_allows_id_writes_after_a_full_window() {
    let mut run = Run::new(Model::new(Rule::Decided, vec![A]));
    publish(&mut run, Some(7), true);
    apply(
        &mut run,
        &[
            Rotate([D, A, B], 1),
            Fence(0, A),
            Seal(0, A, false),
            SealClean(0),
            Crash(A),
            Wait(WINDOW - 1),
            StartBarrier,
            FinishBarrier,
        ],
    );
    assert_eq!(send(&mut run, Rebuild), Refused);
    publish(&mut run, None, true);
    apply(&mut run, &[Wait(1), Rebuild]);
    publish(&mut run, Some(7), true);
    assert!(!run.model.read().1);
    apply(&mut run, &[Restart(A)]);
    assert_eq!(run.model.read().0.len(), 3);
}

#[test]
fn missing_members_seal_cannot_substitute_for_a_current_receipt() {
    for before_decision in [false, true] {
        let mut run = start();
        publish(&mut run, Some(7), false);
        apply(&mut run, &[Flush(0, A, false), ReportSync(0, A)]);
        assert!(matches!(send(&mut run, Publish(0, None)), Assigned(_)));
        assert!(matches!(send(&mut run, Store(0, A)), Stored(_)));
        apply(
            &mut run,
            &[Rotate([B, C, D], 3), Fence(0, A), Seal(0, A, true)],
        );
        if before_decision {
            apply(&mut run, &[Crash(A)]);
        }
        seal(&mut run, 0, &[B, C]);
        apply(&mut run, &[Decide(0)]);
        if !before_decision {
            apply(&mut run, &[Crash(A)]);
        }
        assert_eq!(run.model.epochs[0].repair_from(), 0);
        assert_eq!(send(&mut run, Recover(0)), Refused);
        apply(&mut run, &[Repair(0, D), Recover(0)]);
    }
}

#[test]
fn fault_schedules_retry_previously_used_ids() {
    for seed in [
        839, 259477, 268979, 274331, 347795, 514667, 516433, 539488, 573671, 587738, 620295, 836319,
    ] {
        schedule::fault_run(seed).unwrap_or_else(|err| panic!("seed {seed}\n{err}"));
    }
}
