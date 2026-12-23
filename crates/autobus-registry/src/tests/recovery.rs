//! From closing to recovered: decisions, repair floors, loss and holds.

use autobus_core::id::{EpochKey, NodeId, Offset, Slot};
use autobus_core::range::LossRange;
use autobus_core::registry::{
    Applied, Command, ExpectedState, IdHold, Location, Phase, Rejected, StopEvidence, WriteCap,
};

use super::*;

/// Three replicas on nodes that are easy to name, and a spare.
struct Shard {
    rig: Rig,
    key: EpochKey,
    members: [u64; 3],
    spare: u64,
}

impl std::ops::Deref for Shard {
    type Target = Rig;
    fn deref(&self) -> &Rig {
        &self.rig
    }
}

impl std::ops::DerefMut for Shard {
    fn deref_mut(&mut self) -> &mut Rig {
        &mut self.rig
    }
}

/// An epoch of R = 3 that a reseat superseded with `committed` proven.
fn closing(committed: u64) -> Shard {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let nodes: Vec<u64> = rig.epoch(key).replicas.iter().map(|r| r.node.0).collect();
    let members = nodes.try_into().expect("three replicas");
    let spare = (1..=4)
        .find(|n| !nodes_contain(&members, *n))
        .expect("a spare");
    rig.reseat(&[], committed).expect("reseat");
    Shard {
        rig,
        key,
        members,
        spare,
    }
}

fn nodes_contain(nodes: &[u64; 3], node: u64) -> bool {
    nodes.contains(&node)
}

fn unknown_tail(first: u64) -> LossRange {
    LossRange::unknown_tail(offset(first)).expect("positive")
}

fn at(node: u64, first: u64, last: u64) -> Location {
    Location {
        node: NodeId(node),
        range: range(first, last),
    }
}

fn wrong(phase: Phase, version: Option<u32>) -> Outcome {
    Err(Rejected::WrongState { phase, version })
}

#[test]
fn seal_clean_ends_at_the_lowest_tail_without_copying() {
    let mut s = closing(90);
    let [a, b, c] = s.members;
    let key = s.key;
    let tails = [
        (a, tail(true, 101, 95)),
        (b, tail(true, 100, 0)),
        (c, tail(true, 100, 0)),
    ];
    // Two clean answers are not all of them, and a dirty one is not clean.
    let command = s.seal_clean(key, &tails[..2]);
    let missing = Err(Rejected::IncompleteEvidence {
        missing: vec![NodeId(c)],
    });
    assert_eq!(s.run(command), missing);
    let dirty = [tails[0].clone(), tails[1].clone(), (c, tail(false, 100, 0))];
    let command = s.seal_clean(key, &dirty);
    assert_eq!(s.run(command), missing);

    let command = s.seal_clean(key, &tails);
    let end = offset(100);
    let decided_at = s.registry.next_slot();
    assert_eq!(
        s.run(command.clone()),
        Ok(Applied::SealClean { decided_at, end })
    );
    let epoch = s.epoch(key);
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(epoch.committed_prefix, offset(95));
    assert_eq!(epoch.durable_prefix(), end);
    assert_eq!(epoch.recovered, Some(decided_at));
    let decision = epoch.decision.expect("decided");
    assert_eq!((decision.version, decision.end), (0, end));
    assert_eq!(decision.retained_bytes, 10_000);
    let copies = [at(a, 1, 100), at(b, 1, 100), at(c, 1, 100)];
    assert_eq!(epoch.locations, copies);
    let shard = s.shard();
    assert_eq!(shard.store_gate, Some(decided_at));
    assert_eq!((shard.write_cap, shard.id_hold), (None, None));
    assert_eq!(s.run(command), wrong(Phase::Recovered, Some(0)));
}

#[test]
fn a_seal_recorded_earlier_does_not_stand_in_for_a_clean_answer() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(true, 5, 0))]);
    assert_eq!(
        s.run(Command::Fenced { key, answers }),
        Ok(Applied::Fenced {
            phase: Phase::Fenced
        })
    );
    let command = s.seal_clean(key, &[(b, tail(true, 5, 0)), (c, tail(true, 5, 0))]);
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence {
            missing: vec![NodeId(a)]
        })
    );
}

#[test]
fn an_empty_epoch_recovers_with_no_locations() {
    let mut s = closing(0);
    let tails = s.members.map(|n| (n, tail(true, 0, 0)));
    let command = s.seal_clean(s.key, &tails);
    s.run(command).expect("sealed");
    let epoch = s.epoch(s.key);
    assert_eq!(epoch.decision.expect("decided").end, Offset::ZERO);
    assert!(epoch.locations.is_empty());
}

#[test]
fn repair_starts_at_the_lowest_proven_offset_and_uses_the_original_r() {
    // B and C once proved 50. Whether they answer dirty or stay silent, the
    // records after 50 need three copies.
    for silent in [true, false] {
        let mut s = closing(100);
        let [a, b, c] = s.members;
        let (key, spare) = (s.key, s.spare);
        let mut tails = vec![(a, tail(true, 100, 100))];
        let mut durable = Vec::new();
        if silent {
            durable = vec![s.durable(key, b, 50), s.durable(key, c, 50)];
        } else {
            tails.push((b, tail(false, 50, 0)));
            tails.push((c, tail(false, 50, 0)));
        }
        let command = Command::Decided {
            key,
            answers: s.answers(key, &tails),
            commits: Vec::new(),
            durable,
        };
        let decided_at = s.registry.next_slot();
        assert_eq!(
            s.run(command),
            Ok(Applied::Decided {
                decided_at,
                version: 0,
                end: offset(100),
                losses: Vec::new(),
                repair: vec![range(51, 100)],
            })
        );
        assert_eq!(s.epoch(key).repair_from(), offset(50));

        let whole = [range(51, 100)];
        let short = |have, first, last| {
            Err(Rejected::InsufficientCopies {
                range: range(first, last),
                have,
                need: 3,
            })
        };
        let command = s.recovered(key, &[]);
        assert_eq!(s.run(command), short(0, 51, 100));
        // The same node twice is still one copy.
        let command = s.recovered(key, &[(a, &whole), (spare, &whole), (a, &whole)]);
        assert_eq!(s.run(command), short(2, 51, 100));
        // The first stretch that falls short, not the whole range.
        let command = s.recovered(
            key,
            &[
                (a, &whole),
                (spare, &whole),
                (b, &[range(51, 60), range(71, 100)]),
            ],
        );
        assert_eq!(s.run(command), short(2, 61, 70));

        let command = s.recovered(key, &[(a, &whole), (spare, &whole), (b, &whole)]);
        assert_eq!(
            s.run(command),
            Ok(Applied::Recovered {
                all_recovered: true
            })
        );
        // History before the repair range comes from the seal reports.
        let mut expected = vec![at(a, 1, 100), at(spare, 51, 100)];
        if silent {
            expected.push(at(b, 51, 100));
        } else {
            expected.extend([at(b, 1, 100), at(c, 1, 50)]);
        }
        expected.sort_by_key(|location| location.node);
        assert_eq!(s.epoch(key).locations, expected);
    }
}

#[test]
fn a_member_without_evidence_puts_the_whole_tail_in_repair() {
    let mut s = closing(100);
    let [a, b, _] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(true, 100, 100))]);
    let durable = vec![s.durable(key, b, 100)];
    let command = Command::Decided {
        key,
        answers,
        commits: Vec::new(),
        durable,
    };
    let Ok(Applied::Decided { repair, .. }) = s.run(command) else {
        panic!("decided");
    };
    assert_eq!(repair, [range(1, 100)]);
}

#[test]
fn commit_and_durability_advance_independently() {
    let mut s = closing(10);
    let [a, b, c] = s.members;
    let key = s.key;
    let command = s.decided(key, &[(a, tail(true, 100, 0))]);
    s.run(command).expect("decided");
    assert_eq!(s.epoch(key).repair_from(), Offset::ZERO);

    let advance = |commits, durable| Command::AdvanceProven {
        key,
        commits,
        durable,
    };
    let command = advance(vec![s.commit(key, 100)], vec![s.durable(key, b, 100)]);
    assert_eq!(
        s.run(command),
        Ok(Applied::AdvanceProven {
            committed_prefix: offset(100),
            // Nothing proves C, whatever the sequencer committed.
            durable_prefix: Offset::ZERO,
            repair: vec![range(1, 100)],
        })
    );
    let command = advance(Vec::new(), vec![s.durable(key, c, 50)]);
    assert_eq!(
        s.run(command),
        Ok(Applied::AdvanceProven {
            committed_prefix: offset(100),
            durable_prefix: offset(50),
            repair: vec![range(51, 100)],
        })
    );
    // An older report moves nothing back, and one beyond the end is capped.
    let command = advance(
        vec![s.commit(key, 3)],
        vec![s.durable(key, b, 4), s.durable(key, c, 400)],
    );
    assert_eq!(
        s.run(command),
        Ok(Applied::AdvanceProven {
            committed_prefix: offset(100),
            durable_prefix: offset(100),
            repair: Vec::new(),
        })
    );
    let command = s.recovered(key, &[]);
    s.run(command).expect("nothing is left to repair");
    let command = advance(Vec::new(), Vec::new());
    assert_eq!(s.run(command), wrong(Phase::Recovered, Some(0)));
}

#[test]
fn evidence_from_before_the_decision_outlives_its_member() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    // A answers dirty with the longest prefix and is not heard of again.
    let answers = s.answers(key, &[(a, tail(false, 80, 60))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let command = s.decided(key, &[(b, tail(false, 40, 0))]);
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence {
            missing: vec![NodeId(c)]
        })
    );
    let command = s.decided(key, &[(b, tail(false, 40, 0)), (c, tail(false, 50, 0))]);
    let decided_at = s.registry.next_slot();
    assert_eq!(
        s.run(command),
        Ok(Applied::Decided {
            decided_at,
            version: 0,
            end: offset(80),
            losses: vec![unknown_tail(81)],
            repair: vec![range(41, 80)],
        })
    );
    // Its report proves progress but is no current copy.
    let command = s.recovered(key, &[(b, &[range(41, 80)]), (c, &[range(41, 80)])]);
    assert_eq!(
        s.run(command),
        Err(Rejected::InsufficientCopies {
            range: range(41, 80),
            have: 2,
            need: 3
        })
    );
}

#[test]
fn all_dirty_keeps_the_longest_prefix_and_waits_for_the_sequencer() {
    let mut s = closing(120);
    let [a, b, c] = s.members;
    let key = s.key;
    let mut longest = tail(false, 90, 100);
    // Evidence above the end is recorded and does not move it.
    longest.beyond = vec![range(95, 99)];
    longest.unavailable = vec![range(91, 94)];
    let mut holed = tail(false, 40, 0);
    holed.beyond = vec![range(60, 92)];
    let command = s.decided(key, &[(a, longest), (b, holed), (c, tail(false, 0, 0))]);
    let Ok(Applied::Decided {
        end,
        losses,
        repair,
        ..
    }) = s.run(command)
    else {
        panic!("decided");
    };
    assert_eq!((end, repair), (offset(90), vec![range(1, 90)]));
    assert_eq!(losses, [unknown_tail(91)]);
    let epoch = s.epoch(key);
    // The sequencer committed more than survives. The gap says so.
    assert_eq!(epoch.committed_prefix, offset(90));
    let decision = epoch.decision.expect("decided");
    assert_eq!(
        decision.sources,
        [at(a, 1, 90), at(b, 1, 40), at(b, 60, 90)]
    );
    assert_eq!(decision.retained_bytes, 9_000);

    let whole = [range(1, 90)];
    let receipts: [(u64, &[_]); 3] = [(a, &whole), (b, &whole), (c, &whole)];
    let command = s.recovered(key, &receipts);
    assert_eq!(s.run(command.clone()), Err(Rejected::StopRequired));
    let stop = s.stop(key, 130);
    assert_eq!(s.run(stop.clone()), Ok(Applied::StopSequencer));
    let before = s.state_bytes();
    assert_eq!(s.run(stop), Ok(Applied::StopSequencer));
    assert_eq!(s.state_bytes(), before);
    s.run(command).expect("recovered");

    let since = s.epoch(key).recovered.expect("recovered");
    let hold = |base_ms| {
        Some(IdHold {
            since,
            base_ms,
            window_ms: 120_000,
        })
    };
    assert_eq!(s.shard().id_hold, hold(None));
    // The first tick can carry time from before the recovery, so the window
    // starts after it.
    s.tick(60_000).expect("tick");
    assert_eq!(s.shard().id_hold, hold(Some(60_000)));
    s.elapse(119_999);
    assert_eq!(s.shard().id_hold, hold(Some(60_000)));
    s.tick(1).expect("tick");
    assert_eq!(s.shard().id_hold, None);
}

#[test]
fn a_clean_tail_below_a_proven_commit_is_a_contradiction() {
    let clean = |s: &Shard, last: u64| {
        let mut tails = s.members.map(|n| (n, tail(true, 100, 0)));
        tails[2].1 = tail(true, last, 0);
        tails
    };
    let contradiction = |s: &Shard| {
        Err(Rejected::Contradiction {
            node: NodeId(s.members[2]),
        })
    };
    // Proven by the reseat, and by a report that comes with the seal.
    for reported in [false, true] {
        let mut s = closing(if reported { 0 } else { 100 });
        let key = s.key;
        let commits = if reported {
            vec![s.commit(key, 100)]
        } else {
            Vec::new()
        };
        let answers = s.answers(key, &clean(&s, 99));
        let seal = Command::SealClean {
            key,
            answers: answers.clone(),
            commits: commits.clone(),
        };
        let decide = Command::Decided {
            key,
            answers,
            commits,
            durable: Vec::new(),
        };
        assert_eq!(s.run(seal), contradiction(&s));
        assert_eq!(s.run(decide), contradiction(&s));
        if !reported {
            // Recording the claim would block every later decision.
            let answers = s.answers(key, &clean(&s, 99));
            assert_eq!(s.run(Command::Fenced { key, answers }), contradiction(&s));
        }
        // The members that fit the commit still decide the epoch.
        let tails = clean(&s, 99);
        let command = s.decided(key, &tails[..2]);
        s.run(command).expect("decided");
        // A dirty member may well have lost what was committed.
        let commits = vec![s.commit(key, 101)];
        assert_eq!(
            s.run(Command::AdvanceProven {
                key,
                commits,
                durable: Vec::new()
            }),
            Err(Rejected::Contradiction {
                node: NodeId(s.members[0])
            })
        );
        let stop = s.stop(key, 101);
        assert!(s.run(stop).is_err());
    }
}

#[test]
fn seal_answers_are_checked_against_the_assignment() {
    let mut s = closing(0);
    let [a, b, _] = s.members;
    let (key, spare) = (s.key, s.spare);
    let fenced = |answer| Command::Fenced {
        key,
        answers: vec![answer],
    };
    assert_eq!(
        s.run(Command::Fenced {
            key,
            answers: Vec::new()
        }),
        Err(Rejected::Invalid)
    );
    let good = s.answer(key, a, None);
    assert_eq!(
        s.run(Command::Fenced {
            key,
            answers: vec![good.clone(), good.clone()]
        }),
        Err(Rejected::Invalid)
    );
    let command = fenced(s.answer(key, spare, None));
    assert_eq!(
        s.run(command),
        Err(Rejected::NotMember {
            node: NodeId(spare)
        })
    );
    let mut other_epoch = good.clone();
    other_epoch.fence.key = s.current();
    assert_eq!(s.run(fenced(other_epoch)), Err(Rejected::Invalid));

    let contradiction = Err(Rejected::Contradiction { node: NodeId(a) });
    // Before the supersession, or in a slot nobody has applied yet.
    let superseded = s.epoch(key).superseded.expect("superseded");
    let mut answer = good.clone();
    answer.fence.applied = Slot(superseded.0 - 1);
    assert_eq!(s.run(fenced(answer)), contradiction);
    let mut answer = good.clone();
    answer.fence.applied = s.registry.next_slot();
    assert_eq!(s.run(fenced(answer)), contradiction);
    // Another node, and a boot that does not exist.
    let mut answer = good.clone();
    answer.fence.answered_by = s.incarnation(b);
    assert_eq!(s.run(fenced(answer)), contradiction);
    let mut answer = good.clone();
    answer.fence.answered_by.boot_slot = s.applied();
    assert_eq!(s.run(fenced(answer)), contradiction);

    // A later boot on the same store answers for the member it replaced.
    s.boot(a);
    let answer = s.answer(key, a, None);
    assert_ne!(answer.fence.member, answer.fence.answered_by);
    s.run(fenced(answer)).expect("fenced");
    assert_eq!(s.epoch(key).fenced, [NodeId(a)]);
}

#[test]
fn tail_reports_must_agree_with_themselves_and_their_past() {
    let mut s = closing(0);
    let [a, ..] = s.members;
    let key = s.key;
    let report = |s: &mut Shard, report: TailReport| {
        let answers = s.answers(key, &[(a, report)]);
        s.run(Command::Fenced { key, answers })
    };
    let contradiction = Err(Rejected::Contradiction { node: NodeId(a) });
    type Edit = fn(&mut TailReport);
    let edits: [Edit; 10] = [
        |t| t.floor = offset(1),
        |t| t.retained_bytes = 0,
        |t| t.beyond = vec![range(9, 10)],
        |t| t.beyond = vec![range(11, 12)],
        |t| t.beyond = vec![range(12, 14), range(14, 15)],
        |t| t.unavailable = vec![range(10, 11)],
        |t| {
            t.beyond = vec![range(13, 14)];
            t.unavailable = vec![range(11, 13)];
        },
        |t| {
            t.clean = true;
            t.beyond = vec![range(12, 14)];
        },
        |t| {
            t.clean = true;
            t.unavailable = vec![range(11, 11)];
        },
        |t| {
            t.tail = Offset::ZERO;
        },
    ];
    for (index, edit) in edits.into_iter().enumerate() {
        let mut tail = tail(false, 10, 0);
        edit(&mut tail);
        assert_eq!(report(&mut s, tail), contradiction, "edit {index}");
    }

    report(&mut s, tail(true, 10, 0)).expect("clean");
    report(&mut s, tail(true, 10, 0)).expect("a repeat");
    assert_eq!(report(&mut s, tail(true, 11, 0)), contradiction);
    assert_eq!(report(&mut s, tail(false, 11, 0)), contradiction);
    // Damage found later withdraws the clean claim for good.
    report(&mut s, tail(false, 7, 0)).expect("damaged");
    assert_eq!(report(&mut s, tail(true, 10, 0)), contradiction);
    // The sync itself stays history.
    assert_eq!(s.epoch(key).durable[0], offset(10));
}

#[test]
fn a_clean_tail_cannot_end_below_what_the_member_proved() {
    let mut s = closing(0);
    let [a, ..] = s.members;
    let key = s.key;
    let durable = vec![s.durable(key, a, 20)];
    let advance = |durable| Command::AdvanceProven {
        key,
        commits: Vec::new(),
        durable,
    };
    s.run(advance(durable)).expect("recorded before any fence");
    let contradiction = Err(Rejected::Contradiction { node: NodeId(a) });
    let command = s.decided(key, &[(a, tail(true, 19, 0))]);
    assert_eq!(s.run(command), contradiction);
    let command = s.decided(key, &[(a, tail(true, 20, 0))]);
    s.run(command).expect("decided");
    let durable = vec![s.durable(key, a, 21)];
    assert_eq!(s.run(advance(durable)), contradiction);
}

#[test]
fn reports_of_strangers_are_refused() {
    let mut s = closing(0);
    let (key, spare) = (s.key, s.spare);
    let not_member = Err(Rejected::NotMember {
        node: NodeId(spare),
    });
    let mut commit = s.commit(key, 1);
    commit.sequencer = s.incarnation(spare);
    let mut durable = s.durable(key, s.members[0], 1);
    durable.member = s.incarnation(spare);
    for (commits, durable) in [(vec![commit], Vec::new()), (Vec::new(), vec![durable])] {
        assert_eq!(
            s.run(Command::AdvanceProven {
                key,
                commits,
                durable
            }),
            not_member
        );
    }
    let sequencer = s.incarnation(spare);
    assert_eq!(
        s.run(Command::StopSequencer {
            key,
            sequencer,
            evidence: StopEvidence::Stopped {
                committed: Offset::ZERO
            }
        }),
        not_member
    );
}

#[test]
fn a_process_exit_is_attested_by_the_next_boot_of_that_node() {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer;
    let node = sequencer.node.0;
    let other = if node == 1 { 2 } else { 1 };
    rig.reseat(&[], 0).expect("reseat");
    let exited = |attested_by| Command::StopSequencer {
        key,
        sequencer,
        evidence: StopEvidence::ProcessExited { attested_by },
    };
    // The process itself is alive, and another node cannot know.
    assert_eq!(
        rig.run(exited(sequencer)),
        Err(Rejected::Contradiction {
            node: sequencer.node
        })
    );
    let command = exited(rig.incarnation(other));
    assert_eq!(rig.run(command), Err(Rejected::Invalid));
    let second = rig.boot(node);
    let third = rig.boot(node);
    assert_eq!(
        rig.by(other, exited(second)),
        Err(Rejected::StaleIncarnation {
            current: Some(third.boot_slot)
        })
    );
    assert_eq!(rig.by(other, exited(third)), Ok(Applied::StopSequencer));
}

#[test]
fn stores_wait_for_every_end_in_whatever_order_they_are_fixed() {
    let mut s = closing(0);
    let first = s.key;
    let second = s.current();
    s.tick(30_000).expect("the reseat leaves the cooldown");
    s.reseat(&[], 0).expect("reseat");
    let third = s.current();
    assert_eq!(s.shard().store_gate, None);

    let members: Vec<u64> = s.epoch(second).replicas.iter().map(|r| r.node.0).collect();
    let tails: Vec<_> = members.iter().map(|n| (*n, tail(true, 3, 3))).collect();
    let command = s.seal_clean(second, &tails);
    s.run(command).expect("the later epoch first");
    assert_eq!(s.shard().store_gate, None);
    assert_eq!(s.epoch(third).phase, Phase::Open);

    let command = s.decided(first, &[(s.members[0], tail(true, 2, 0))]);
    let decided_at = s.registry.next_slot();
    s.run(command).expect("decided");
    // The gate is the latest decision, which is the older epoch's.
    assert_eq!(s.shard().store_gate, Some(decided_at));
    assert_eq!(
        s.shard().unresolved().map(|e| e.key).collect::<Vec<_>>(),
        [first]
    );
}

#[test]
fn the_write_budget_spans_successors_until_none_is_unresolved() {
    let mut s = closing(0);
    let first = s.key;
    let second = s.current();
    let cap = |used_bytes| {
        Some(WriteCap {
            since_ms: 0,
            used_bytes,
        })
    };
    assert_eq!(s.shard().write_cap, cap(Some(0)));
    let command = s.decided(first, &[(s.members[0], tail(true, 2, 0))]);
    s.run(command).expect("decided");
    s.tick(30_000).expect("tick");

    // The successor's sequencer reports what it admitted.
    let epoch = s.epoch(second);
    s.apply(
        Some(epoch.sequencer),
        Command::Reseat {
            key: second,
            sequencer: epoch.sequencer,
            timed_out: Vec::new(),
            committed: Offset::ZERO,
            durable: Vec::new(),
            unreleased_bytes: 640,
        },
    )
    .expect("reseat");
    let third = s.current();
    assert_eq!(s.shard().write_cap, cap(Some(640)));

    // The next one crashes and reports nothing, which leaves no budget.
    let crashed = s.epoch(third).sequencer.node.0;
    s.boot(crashed);
    assert_eq!(s.shard().write_cap, cap(None));

    // A decision replaces the report with what is retained.
    for (key, last) in [(second, 5), (third, 3)] {
        let members: Vec<u64> = s.epoch(key).replicas.iter().map(|r| r.node.0).collect();
        let tails: Vec<_> = members.iter().map(|n| (*n, tail(true, last, 0))).collect();
        let command = s.seal_clean(key, &tails);
        s.run(command).expect("sealed");
    }
    assert_eq!(s.shard().write_cap, cap(Some(800)));
    let whole = [range(1, 2)];
    let [a, b, c] = s.members;
    let command = s.recovered(first, &[(a, &whole), (b, &whole), (c, &whole)]);
    s.run(command).expect("recovered");
    assert_eq!(s.shard().write_cap, None);
}

fn force(s: &Shard, range: Option<OffsetRange>, gone: &[u64], request: u8) -> Command {
    let epoch = s.epoch(s.key);
    Command::ForceEnd {
        request_id: [request; 16],
        by: ADMIN,
        key: s.key,
        expect: ExpectedState {
            phase: epoch.phase,
            version: epoch.decision.map(|d| d.version),
        },
        range,
        gone: gone.iter().map(|n| s.incarnation(*n)).collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "disk destroyed".to_owned(),
    }
}

fn edited(mut command: Command, edit: impl FnOnce(&mut Command)) -> Command {
    edit(&mut command);
    command
}

#[test]
fn force_end_needs_a_fence_and_the_missing_members_declared_gone() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let command = force(&s, None, &[b, c], 1);
    assert_eq!(s.run(command), wrong(Phase::Closing, None));
    let answers = s.answers(key, &[(a, tail(false, 30, 0))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");

    let command = force(&s, None, &[b], 1);
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence {
            missing: vec![NodeId(c)]
        })
    );
    let good = force(&s, None, &[c, b], 1);
    let edits: [fn(&mut Command); 5] = [
        |c| set(c, |f| *f.accept_loss = false),
        |c| set(c, |f| f.reason.clear()),
        |c| set(c, |f| *f.range = Some(range(1, 2))),
        |c| set(c, |f| f.gone.push(f.gone[0])),
        |c| set(c, |f| f.expect.version = Some(0)),
    ];
    for (index, edit) in edits.into_iter().enumerate() {
        let expected = if index == 4 {
            wrong(Phase::Fenced, None)
        } else {
            Err(Rejected::Invalid)
        };
        assert_eq!(s.run(edited(good.clone(), edit)), expected, "edit {index}");
    }
    let by_stranger = edited(good.clone(), |c| {
        set(c, |f| *f.by = autobus_core::id::ClientKey([3; 32]));
    });
    assert_eq!(s.run(by_stranger), Err(Rejected::NotPermitted));
    let contradictory = edited(good.clone(), |c| {
        let answer = s.answer(key, b, None);
        set(c, |f| f.answers.push(answer));
    });
    assert_eq!(s.run(contradictory), Err(Rejected::Invalid));

    let applied = Ok(Applied::ForceEnd {
        version: 0,
        losses: vec![unknown_tail(31)],
    });
    assert_eq!(s.run(good.clone()), applied);
    assert_eq!(s.epoch(key).phase, Phase::Decided);

    // A relay retry gets the first answer although the state moved on. The
    // same identifier with another request does not.
    let before = s.state_bytes();
    assert_eq!(s.run(good.clone()), applied);
    assert_eq!(s.state_bytes(), before);
    let other = edited(good, |c| set(c, |f| f.reason.push('!')));
    assert_eq!(s.run(other), Err(Rejected::NonceConflict));
}

struct ForceFields<'a> {
    by: &'a mut autobus_core::id::ClientKey,
    expect: &'a mut ExpectedState,
    range: &'a mut Option<OffsetRange>,
    gone: &'a mut Vec<Incarnation>,
    answers: &'a mut Vec<SealAnswer>,
    accept_loss: &'a mut bool,
    reason: &'a mut String,
}

fn set(command: &mut Command, edit: impl FnOnce(&mut ForceFields<'_>)) {
    let Command::ForceEnd {
        by,
        expect,
        range,
        gone,
        answers,
        accept_loss,
        reason,
        ..
    } = command
    else {
        panic!("a forced end");
    };
    edit(&mut ForceFields {
        by,
        expect,
        range,
        gone,
        answers,
        accept_loss,
        reason,
    });
}

#[test]
fn a_destroyed_member_supplies_neither_the_end_nor_a_source() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(false, 80, 0)), (b, tail(false, 30, 0))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let command = force(&s, None, &[a, c], 1);
    s.run(command).expect("forced");
    let decision = s.epoch(key).decision.expect("decided");
    assert_eq!(decision.end, offset(30));
    assert_eq!(decision.losses, [unknown_tail(31)]);
    assert_eq!(decision.sources, [at(b, 1, 30)]);
}

#[test]
fn a_declared_loss_keeps_the_end_and_the_copies_around_it() {
    // A was the only source of 1 and 2. A spare holds a repaired 2 when A
    // is destroyed.
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let (key, spare) = (s.key, s.spare);
    let command = s.decided(key, &[(a, tail(true, 2, 0))]);
    s.run(command).expect("decided");
    let receipts = s.recovered(key, &[(b, &[range(1, 2)]), (c, &[range(2, 2)])]);

    let command = force(&s, Some(range(1, 1)), &[b], 1);
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence {
            missing: vec![NodeId(a)]
        })
    );
    let command = force(&s, Some(range(1, 3)), &[a], 1);
    assert_eq!(s.run(command), Err(Rejected::Invalid), "beyond the end");
    let command = force(&s, None, &[a], 1);
    assert_eq!(s.run(command), Err(Rejected::Invalid), "no range");
    let good = force(&s, Some(range(1, 1)), &[a], 1);
    let decided = s.epoch(key).decision.expect("decided");
    let gap = LossRange::bounded(range(1, 1));
    assert_eq!(
        s.run(good),
        Ok(Applied::ForceEnd {
            version: 1,
            losses: vec![gap]
        })
    );
    let command = force(&s, Some(range(1, 2)), &[a], 2);
    assert_eq!(s.run(command), Err(Rejected::Invalid), "already lost");
    let after = s.epoch(key).decision.expect("decided");
    assert_eq!(
        (after.end, after.decided_at),
        (decided.end, decided.decided_at)
    );
    assert_eq!(after.sources, [at(a, 2, 2)]);

    // Receipts bind to the decision and survive the new version. What they
    // say about the gap no longer counts.
    assert_eq!(s.run(receipts), wrong(Phase::Decided, Some(1)));
    let command = s.stop(key, 0);
    s.run(command).expect("stopped");
    let suffix = [range(2, 2)];
    let command = s.recovered(key, &[(b, &[range(1, 2)]), (c, &suffix)]);
    assert_eq!(
        s.run(command),
        Err(Rejected::InsufficientCopies {
            range: range(2, 2),
            have: 2,
            need: 3
        })
    );
    let command = s.recovered(key, &[(b, &[range(1, 2)]), (c, &suffix), (spare, &suffix)]);
    s.run(command).expect("recovered");
    let mut copies = [at(b, 2, 2), at(c, 2, 2), at(spare, 2, 2)];
    copies.sort_by_key(|copy| copy.node);
    assert_eq!(s.epoch(key).locations, copies);
}

#[test]
fn a_silent_member_with_proven_history_must_be_declared_too() {
    let mut s = closing(0);
    let [a, b, _] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(true, 10, 0))]);
    let durable = vec![s.durable(key, b, 5)];
    s.run(Command::Decided {
        key,
        answers,
        commits: Vec::new(),
        durable,
    })
    .expect("decided");
    let command = force(&s, Some(range(5, 6)), &[a], 1);
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence {
            missing: vec![NodeId(b)]
        })
    );
    // B never proved anything from 6 on.
    let command = force(&s, Some(range(6, 7)), &[a], 1);
    s.run(command).expect("forced");
}

#[test]
fn loss_after_recovery_needs_a_stop_and_starts_a_fresh_hold() {
    let mut s = closing(0);
    let key = s.key;
    let tails = s.members.map(|n| (n, tail(true, 9, 9)));
    let command = s.seal_clean(key, &tails);
    s.run(command).expect("sealed");
    let members = s.members;
    let command = force(&s, Some(range(3, 4)), &members, 1);
    assert_eq!(s.run(command.clone()), Err(Rejected::StopRequired));
    let stop = s.stop(key, 9);
    s.run(stop).expect("stopped");
    let recovered = s.epoch(key).recovered;
    let since = s.registry.next_slot();
    s.run(command).expect("forced");
    let epoch = s.epoch(key);
    assert_eq!(
        (epoch.phase, epoch.recovered),
        (Phase::Recovered, recovered)
    );
    assert_eq!(epoch.decision.expect("decided").end, offset(9));
    assert_eq!(epoch.locations.len(), 6, "both sides of the gap on each");
    let hold = s.shard().id_hold.expect("held");
    assert_eq!((hold.since, hold.base_ms), (since, None));

    // Another loss restarts a hold that was already running.
    s.elapse(100_000);
    let since = s.registry.next_slot();
    let command = force(&s, Some(range(6, 6)), &members, 2);
    s.run(command).expect("forced");
    let hold = s.shard().id_hold.expect("held");
    assert_eq!((hold.since, hold.base_ms), (since, None));
}

#[test]
fn a_hold_waits_for_the_last_unresolved_epoch() {
    let mut s = closing(0);
    let first = s.key;
    let second = s.current();
    s.tick(30_000).expect("tick");
    s.reseat(&[], 0).expect("reseat");

    // The later epoch loses data and recovers first.
    let members: Vec<u64> = s.epoch(second).replicas.iter().map(|r| r.node.0).collect();
    let tails: Vec<_> = members.iter().map(|n| (*n, tail(false, 0, 0))).collect();
    let command = s.decided(second, &tails);
    s.run(command).expect("decided");
    let command = s.stop(second, 4);
    s.run(command).expect("stopped");
    let command = s.recovered(second, &[]);
    assert_eq!(
        s.run(command),
        Ok(Applied::Recovered {
            all_recovered: false
        })
    );
    assert_eq!(s.shard().id_hold, None);
    s.elapse(200_000);

    let tails = s.members.map(|n| (n, tail(true, 1, 0)));
    let command = s.seal_clean(first, &tails);
    s.run(command).expect("sealed");
    let hold = s.shard().id_hold.expect("held");
    assert_eq!(hold.since, s.applied());
}

#[test]
fn a_running_hold_is_hidden_but_not_forgotten_by_a_clean_handoff() {
    let mut s = closing(0);
    let tails = s.members.map(|n| (n, tail(false, 0, 0)));
    let command = s.decided(s.key, &tails);
    s.run(command).expect("decided");
    let command = s.stop(s.key, 0);
    s.run(command).expect("stopped");
    let command = s.recovered(s.key, &[]);
    s.run(command).expect("recovered");
    s.elapse(60_000);
    let hold = s.shard().id_hold.expect("held");

    let second = s.current();
    s.reseat(&[], 0).expect("reseat");
    assert_eq!(s.shard().id_hold, None);
    let members: Vec<u64> = s.epoch(second).replicas.iter().map(|r| r.node.0).collect();
    let tails: Vec<_> = members.iter().map(|n| (*n, tail(true, 0, 0))).collect();
    let command = s.seal_clean(second, &tails);
    s.run(command).expect("sealed");
    assert_eq!(s.shard().id_hold, Some(hold));
    s.elapse(120_000);
    assert_eq!(s.shard().id_hold, None);
}

#[test]
fn receipts_must_be_current_and_match_the_decision() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let command = s.decided(key, &[(a, tail(true, 4, 0))]);
    s.run(command).expect("decided");
    let whole = [range(1, 4)];
    let good = s.recovered(key, &[(a, &whole), (b, &whole), (c, &whole)]);
    let edit = |edit: fn(&mut RepairReceipt)| {
        let mut command = good.clone();
        if let Command::Recovered { receipts, .. } = &mut command {
            edit(&mut receipts[0]);
        }
        command
    };
    assert_eq!(
        s.run(edit(|r| r.decided_at = Slot(0))),
        Err(Rejected::Invalid)
    );
    assert_eq!(
        s.run(edit(|r| r.key.shard = ShardId(7))),
        Err(Rejected::Invalid)
    );
    assert_eq!(
        s.run(edit(|r| r.ranges = vec![range(1, 5)])),
        Err(Rejected::Contradiction { node: NodeId(a) })
    );
    assert_eq!(
        s.run(edit(|r| r.holder.node = NodeId(9))),
        Err(Rejected::UnknownNode)
    );
    for (slot, version) in [(Slot(0), 0), (s.applied(), 1)] {
        let mut command = good.clone();
        if let Command::Recovered {
            decided_at,
            version: v,
            ..
        } = &mut command
        {
            (*decided_at, *v) = (slot, version);
        }
        assert_eq!(s.run(command), wrong(Phase::Decided, Some(0)));
    }
    // A receipt from a boot that has been replaced has to be renewed.
    let by = if b == 1 { c } else { 1 };
    let current = s.boot(b).boot_slot;
    assert_eq!(
        s.by(by, good),
        Err(Rejected::StaleIncarnation {
            current: Some(current)
        })
    );
}

#[test]
fn a_lossy_restart_of_a_lone_node_recovers_in_three_steps() {
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer;
    let attested_by = rig.boot(1);
    let command = rig.decided(key, &[(1, tail(false, 6, 4))]);
    rig.run(command).expect("decided");
    assert_eq!(rig.epoch(key).repair_from(), offset(4));
    let stop = Command::StopSequencer {
        key,
        sequencer,
        evidence: StopEvidence::ProcessExited { attested_by },
    };
    let recover = rig.recovered(key, &[(1, &[range(5, 6)])]);
    let entry = rig.entry(Some(attested_by), vec![stop, recover]);
    assert_eq!(
        entry.outcomes,
        [
            Ok(Applied::StopSequencer),
            Ok(Applied::Recovered {
                all_recovered: true
            })
        ]
    );
    assert_eq!(entry.changed.shards, [ShardId(0)]);
    assert_eq!(rig.epoch(key).locations, [at(1, 1, 6)]);
    assert!(rig.shard().id_hold.is_some());
}
