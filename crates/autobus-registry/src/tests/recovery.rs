//! From closing to recovered: decisions, repair floors, loss and holds.

use std::collections::BTreeSet;

use autobus_core::id::{Epoch, EpochKey, NodeId, Offset, Slot};
use autobus_core::range::LossRange;
use autobus_core::registry::{
    Applied, Command, EpochView, ExpectedState, IdHold, Location, Phase, Rejected, ReviewedEnd,
    StopEvidence, TailReport, WriteCap, window_over_ms,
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
    assert_eq!(decision.retained_bytes, Some(10_000));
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
fn a_clean_handoff_goes_by_the_report_that_is_on_record() {
    // One that is running has said that it lost something. A boot gives
    // one report, so another in its name is none.
    let mut s = closing(0);
    let [a, ..] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(false, 3, 0))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let tails = s.members.map(|node| (node, tail(true, 5, 0)));
    let seal = s.seal_clean(key, &tails);
    let missing = vec![NodeId(a)];
    assert_eq!(s.run(seal), Err(Rejected::IncompleteEvidence { missing }));
}

/// Every member has answered clean, and then `spoil` happens to one of
/// them and says why its word no longer counts for a clean handoff.
fn no_clean_handoff_after(spoil: impl Fn(&mut Shard, u64) -> Rejected) {
    for at in 0..3 {
        let mut s = closing(5);
        let (key, by) = (s.key, s.spare);
        let tails = s.members.map(|node| (node, tail(true, 5, 0)));
        let seal = s.seal_clean(key, &tails);
        let answers = s.answers(key, &tails);
        let decide = s.decided(key, &tails);
        let node = s.members[at];
        let refused = spoil(&mut s, node);
        assert_eq!(s.by(by, seal), Err(refused), "member {at}");
        // What it said is evidence all the same where the copies are
        // verified before the epoch is recovered, unless nobody talks to it
        // any more. Then the others are enough, as they are clean.
        let phase = Phase::Fenced;
        let fenced = s.by(by, Command::Fenced { key, answers });
        if s.view().nodes[&NodeId(node)].state == NodeState::Blocked {
            assert_eq!(fenced, Err(Rejected::NotPermitted));
            assert_eq!(s.by(by, decide), Err(Rejected::NotPermitted));
            let others: Vec<_> = tails.into_iter().filter(|(id, _)| *id != node).collect();
            let decide = s.decided(key, &others);
            s.by(by, decide).expect("an end");
        } else {
            assert_eq!(fenced, Ok(Applied::Fenced { phase }));
            s.by(by, decide).expect("an end");
        }
        let epoch = s.epoch(key);
        assert_eq!(epoch.decision.expect("decided").end, offset(5));
        assert_eq!(epoch.phase, Phase::Decided);
    }
}

#[test]
fn a_clean_handoff_does_not_take_the_word_of_a_boot_that_is_over() {
    no_clean_handoff_after(|s, node| {
        let current = Some(s.boot(node).boot_slot);
        Rejected::StaleIncarnation { current }
    });
}

#[test]
fn a_clean_handoff_does_not_take_the_word_of_a_blocked_node() {
    no_clean_handoff_after(|s, node| {
        s.set_state(node, NodeState::Blocked);
        Rejected::NotPermitted
    });
}

#[test]
fn members_that_boot_again_or_drain_can_still_hand_over_clean() {
    let mut s = closing(5);
    let (key, by) = (s.key, s.spare);
    let [again, drained, _] = s.members;
    s.boot(again);
    s.set_state(drained, NodeState::Draining);
    let tails = s.members.map(|node| (node, tail(true, 5, 0)));
    let seal = s.seal_clean(key, &tails);
    s.by(by, seal).expect("all of them run");
    assert_eq!(s.epoch(key).phase, Phase::Recovered);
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
        // History before the repair range is where the members said so when
        // they answered, or proved it before if they never did.
        let mut expected = vec![at(a, 1, 100), at(b, 1, 100), at(c, 1, 50)];
        expected.push(at(spare, 51, 100));
        expected.sort_by_key(|location| location.node);
        assert_eq!(s.epoch(key).locations, expected);
    }
}

#[test]
fn a_member_is_listed_with_what_it_reported_and_not_with_what_it_once_proved() {
    let mut s = closing(100);
    let [a, b, c] = s.members;
    let (key, spare) = (s.key, s.spare);
    // B has lost most of what it had synced. C never says a word, and had
    // synced less than all three have in common otherwise.
    let command = Command::Decided {
        key,
        answers: s.answers(key, &[(a, tail(true, 100, 100)), (b, tail(false, 10, 0))]),
        commits: Vec::new(),
        durable: vec![s.durable(key, b, 80), s.durable(key, c, 60)],
    };
    let Ok(Applied::Decided { repair, .. }) = s.run(command) else {
        panic!("decided");
    };
    assert_eq!(repair, [range(61, 100)]);
    let whole = [range(61, 100)];
    let command = s.recovered(key, &[(a, &whole), (spare, &whole), (c, &whole)]);
    s.run(command).expect("recovered");
    let mut expected = vec![at(a, 1, 100), at(b, 1, 10), at(c, 1, 100)];
    expected.push(at(spare, 61, 100));
    expected.sort_by_key(|location| location.node);
    assert_eq!(s.epoch(key).locations, expected);
    // So whoever declares that history lost has to give up C as well.
    let gone = s.epoch(key).may_hold(range(20, 30));
    assert_eq!(gone, BTreeSet::from([a, c].map(NodeId)));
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
fn all_dirty_keeps_what_any_of_them_has_and_waits_for_the_sequencer() {
    let mut s = closing(120);
    let [a, b, c] = s.members;
    let key = s.key;
    let mut longest = tail(false, 90, 100);
    // Nobody has 93 and 94. What lies beyond is kept all the same.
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
    let kept = [range(1, 92), range(95, 99)];
    assert_eq!((end, &repair[..]), (offset(99), &kept[..]));
    let hole = LossRange::bounded(range(93, 94));
    assert_eq!(losses, [hole, unknown_tail(100)]);
    let epoch = s.epoch(key);
    // The sequencer committed more than survives. The gaps say so.
    assert_eq!(epoch.committed_prefix, offset(99));
    let decision = epoch.decision.expect("decided");
    assert_eq!(
        decision.sources,
        [at(a, 1, 90), at(a, 95, 99), at(b, 1, 40), at(b, 60, 92)]
    );

    // Both sides of the hole need their copies, and the hole needs none.
    let receipts: [(u64, &[_]); 3] = [(a, &kept), (b, &kept), (c, &kept[..1])];
    let command = s.recovered(key, &receipts);
    let short = Err(Rejected::InsufficientCopies {
        range: range(95, 99),
        have: 2,
        need: 3,
    });
    assert_eq!(s.run(command), short);
    let receipts: [(u64, &[_]); 3] = [(a, &kept), (b, &kept), (c, &kept)];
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
    // The clock of a sequencer can be a little slower than the registry's.
    let over = window_over_ms(120_000);
    assert!(over > 120_000);
    s.elapse(over - 1);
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

    let clean = s.answers(key, &[(a, tail(true, 10, 0))]);
    let repeat = Command::Fenced {
        key,
        answers: clean,
    };
    s.run(repeat.clone()).expect("clean");
    s.run(repeat.clone()).expect("a repeat");
    // The next boot can have less, and nothing that joined a clean tail.
    s.boot(a);
    assert_eq!(report(&mut s, tail(true, 11, 0)), contradiction);
    assert_eq!(report(&mut s, tail(false, 11, 0)), contradiction);
    // With less it can be clean, on a copy of the disk. The member itself is
    // not heard any more then, and its node can be back with all it had.
    for (clean, end) in [(true, 9), (false, 7), (true, 10), (true, 7)] {
        let said = tail(clean, end, 0);
        report(&mut s, said.clone()).expect("what it has now");
        assert_eq!(reported(&s, a), (said, s.incarnation(a).boot_slot));
        s.boot(a);
    }
    // That it had more before stays true, and changes nothing.
    let last = reported(&s, a);
    s.run(repeat).expect("true when it was said");
    assert_eq!(reported(&s, a), last);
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
    durable.member.replica = s.incarnation(spare);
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
                key,
                sequencer,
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
    let command = Command::ForceEnd {
        request_id: [request; 16],
        by: ADMIN,
        key: s.key,
        expect: ExpectedState {
            phase: epoch.phase,
            version: epoch.decision.map(|d| d.version),
        },
        range,
        reviewed: None,
        gone: gone.iter().map(|n| s.incarnation(*n)).collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "disk destroyed".to_owned(),
    };
    if range.is_none() && epoch.phase == Phase::Fenced {
        s.review(command)
    } else {
        command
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
        |c| set(c, |f| *f.reason = "x".repeat(1_025)),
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

#[test]
fn a_repeated_report_leaves_the_record_as_it_was() {
    let mut s = closing(0);
    let [a, ..] = s.members;
    let key = s.key;
    let mut split = tail(false, 10, 0);
    split.beyond = vec![range(20, 21), range(22, 24)];
    split.unavailable = vec![range(14, 15), range(11, 13)];
    let answers = s.answers(key, &[(a, split)]);
    let command = Command::Fenced { key, answers };
    s.run(command.clone()).expect("the first report");
    let evidence = s.epoch(key).evidence;
    let known = evidence.members.iter().find_map(|m| m.tail.as_ref());
    let known = known.expect("a tail on record");
    assert_eq!(known.beyond, [range(20, 24)]);
    assert_eq!(known.unavailable, [range(11, 15)]);
    let before = s.state_bytes();
    s.run(command).expect("the same again");
    assert_eq!(s.state_bytes(), before);
}

#[test]
fn an_end_can_be_forced_without_a_reason() {
    for reason in [String::new(), "x".repeat(1_024)] {
        let mut s = closing(0);
        let [a, b, c] = s.members;
        let key = s.key;
        let answers = s.answers(key, &[(a, tail(false, 30, 0))]);
        s.run(Command::Fenced { key, answers }).expect("fenced");
        let with_reason = |command| edited(command, |c| set(c, |f| f.reason.clone_from(&reason)));
        let command = with_reason(force(&s, None, &[b, c], 1));
        s.run(command).expect("forced");
        let command = with_reason(force(&s, Some(range(3, 4)), &[a, b, c], 2));
        s.run(command).expect("declared lost");
        let forced = s.epoch(key).evidence.forced.clone();
        let reasons = forced.iter().map(|forced| &forced.reason);
        assert_eq!(reasons.collect::<Vec<_>>(), [&reason, &reason]);
    }
}

struct ForceFields<'a> {
    by: &'a mut autobus_core::id::ClientKey,
    expect: &'a mut ExpectedState,
    range: &'a mut Option<OffsetRange>,
    reviewed: &'a mut Option<ReviewedEnd>,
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
        reviewed,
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
        reviewed,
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
fn a_copy_of_a_rejected_loss_declares_nothing_later() {
    let mut s = closing(0);
    let key = s.key;
    let tails = s.members.map(|n| (n, tail(true, 9, 9)));
    let command = s.seal_clean(key, &tails);
    s.run(command).expect("sealed");
    let members = s.members;
    let loss = force(&s, Some(range(3, 4)), &members, 1);
    let named = |seq| Proposal {
        id: ProposalId { seq, ..ID },
        ..by_first(&s, loss.clone())
    };
    let (first, second) = (named(700), named(701));
    let slot = s.registry.next_slot();
    let entry = s.registry.apply(slot, &first).expect("next");
    let rejected = [Err(Rejected::StopRequired)];
    assert_eq!(entry.outcomes, rejected);
    let stop = Proposal {
        id: ProposalId { seq: 702, ..ID },
        ..by_first(&s, s.stop(key, 9))
    };
    let next = s.registry.next_slot();
    let entry = s.registry.apply(next, &stop).expect("next");
    assert!(entry.outcomes[0].is_ok());

    // Now it could be declared, and the first voter was only slow. It makes
    // no difference whether the registry was restarted meanwhile.
    let before = effects(&s.registry);
    let restored = Registry::from_snapshot(&s.registry.snapshot()).expect("own snapshot");
    for mut registry in [s.registry.clone(), restored] {
        let entries = registry
            .apply_slot(registry.next_slot(), std::slice::from_ref(&first))
            .expect("next");
        let settled = entries.settled[0].as_ref().expect("known");
        assert_eq!((settled.slot, &settled.outcomes[..]), (slot, &rejected[..]));
        assert_eq!(entries.changed, Default::default());
        assert_eq!(effects(&registry), before);
        // The same request made anew is another matter.
        let entry = registry.apply(registry.next_slot(), &second).expect("next");
        assert!(entry.outcomes[0].is_ok());
    }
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
    s.elapse(window_over_ms(120_000));
    assert_eq!(s.shard().id_hold, None);
}

#[test]
fn a_loss_of_a_shorter_window_never_cuts_short_what_is_left_of_a_longer_one() {
    let mut rig = Rig::new(3, 1, 4);
    let first = rig.current();
    rig.registry
        .edit(|state| state.cluster.settings.dedup_window_ms = 5_000);
    rig.restored = rig.registry.clone();
    rig.reseat(&[], 0).expect("reseat");
    let second = rig.current();
    let lose = |rig: &mut Rig, key| {
        let members = rig.epoch(key).replicas;
        let tails = members
            .iter()
            .map(|member| (member.node.0, tail(false, 0, 0)));
        let command = rig.decided(key, &tails.collect::<Vec<_>>());
        rig.run(command).expect("decided");
        let command = rig.stop(key, 0);
        rig.run(command).expect("stopped");
        let command = rig.recovered(key, &[]);
        rig.run(command).expect("recovered");
        rig.shard().id_hold.expect("a loss holds IDs back")
    };
    let long = lose(&mut rig, first);
    assert_eq!(long.window_ms, 120_000);
    // The window is over by the registry's clock, and not yet by the slowest
    // one that a sequencer can have.
    rig.elapse(1);
    rig.elapse(120_000);
    rig.reseat(&[], 0).expect("reseat");
    assert_eq!(rig.epoch(second).dedup_window_ms, 5_000);
    let next = lose(&mut rig, second);
    assert!(next.since > long.since);
    assert_eq!((next.window_ms, next.base_ms), (120_000, None));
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
    let stale = Err(Rejected::StaleIncarnation {
        current: Some(current),
    });
    assert_eq!(s.by(by, good), stale);
    assert!(s.epoch(key).locations.is_empty(), "all or nothing");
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

/// Two superseded epochs of different shards with the same sequencer and
/// the same members.
pub(super) fn twins() -> (Rig, EpochKey, EpochKey) {
    let mut rig = Rig::new(3, 8, 3);
    let view = rig.view();
    let first: Vec<_> = view.shards.iter().filter_map(|s| s.current()).collect();
    let (x, y) = first
        .iter()
        .enumerate()
        .find_map(|(i, x)| {
            let twin = first[i + 1..].iter().find(|y| y.sequencer == x.sequencer);
            twin.map(|y| (x.key, y.key))
        })
        .expect("eight shards on three nodes");
    rig.reseat_shard(x.shard, &[], 0).expect("reseat");
    rig.reseat_shard(y.shard, &[], 0).expect("reseat");
    (rig, x, y)
}

#[test]
fn reports_count_only_for_the_epoch_they_name() {
    let (mut rig, x, y) = twins();
    let commits = |rig: &Rig, key| vec![rig.commit(key, 100)];
    let durable = |rig: &Rig, key| {
        let reports = (1..=3).map(|n| rig.durable(key, n, 100));
        reports.collect::<Vec<_>>()
    };
    let advance = |key, commits, durable| Command::AdvanceProven {
        key,
        commits,
        durable,
    };
    let invalid = Err(Rejected::Invalid);
    let (own_commits, other_commits) = (commits(&rig, y), commits(&rig, x));
    let (own_durable, other_durable) = (durable(&rig, y), durable(&rig, x));
    // One wrong value among right ones is enough, wherever it stands.
    let mut mixed = own_durable.clone();
    mixed[2] = other_durable[2];
    let mut both = own_commits.clone();
    both.extend(&other_commits);
    let answers = rig.answers(y, &[1, 2, 3].map(|n| (n, tail(true, 100, 0))));
    let decided = |commits: &[CommitReport], durable: &[DurableReport]| Command::Decided {
        key: y,
        answers: answers.clone(),
        commits: commits.to_vec(),
        durable: durable.to_vec(),
    };
    for command in [
        advance(y, other_commits.clone(), Vec::new()),
        advance(y, both, Vec::new()),
        advance(y, Vec::new(), other_durable.clone()),
        advance(y, own_commits.clone(), mixed.clone()),
        advance(x, own_commits.clone(), own_durable.clone()),
        decided(&other_commits, &own_durable),
        decided(&own_commits, &mixed),
        Command::SealClean {
            key: y,
            answers: answers.clone(),
            commits: other_commits,
        },
    ] {
        assert_eq!(rig.run(command.clone()), invalid, "{command:?}");
    }
    // The epoch, the sequencer and the replica each have to match.
    let edits: [fn(&mut DurableReport); 3] = [
        |r| r.member.key.epoch = r.member.key.epoch.next().expect("epoch"),
        |r| r.member.sequencer.boot_slot.0 += 1,
        |r| r.member.replica.boot_slot.0 += 1,
    ];
    for edit in edits {
        let mut durable = own_durable.clone();
        edit(&mut durable[1]);
        assert_eq!(rig.run(advance(y, Vec::new(), durable)), invalid);
    }

    // The same rule holds for what a reseat carries.
    let open = rig.view().shards[y.shard.0 as usize].clone();
    let open = open.current().expect("assigned");
    let command = Command::Reseat {
        key: open.key,
        sequencer: open.sequencer,
        timed_out: Vec::new(),
        committed: Offset::ZERO,
        durable: vec![own_durable[0]],
        unreleased_bytes: 0,
    };
    assert_eq!(rig.apply(Some(open.sequencer), command), invalid);

    rig.run(decided(&[], &[])).expect("decided");
    assert_eq!(rig.epoch(y).committed_prefix, Offset::ZERO);
    rig.run(advance(y, own_commits, own_durable))
        .expect("its own reports");
    assert_eq!(rig.epoch(y).repair_from(), offset(100));
}

#[test]
fn a_stop_receipt_stops_only_the_epoch_it_names() {
    let (mut rig, x, y) = twins();
    let tails = [1, 2, 3].map(|n| (n, tail(false, 0, 0)));
    let command = rig.decided(y, &tails);
    rig.run(command).expect("decided");
    let Command::StopSequencer {
        sequencer,
        evidence,
        ..
    } = rig.stop(x, 0)
    else {
        panic!("a stop");
    };
    let command = Command::StopSequencer {
        key: y,
        sequencer,
        evidence,
    };
    assert_eq!(rig.run(command), Err(Rejected::Invalid));
    let recover = rig.recovered(y, &[]);
    assert_eq!(rig.run(recover.clone()), Err(Rejected::StopRequired));

    // The receipt names its sequencer as well.
    let mut other = sequencer;
    other.boot_slot.0 += 1;
    for (outer, inner) in [(sequencer, other), (other, sequencer)] {
        let command = Command::StopSequencer {
            key: y,
            sequencer: outer,
            evidence: StopEvidence::Stopped {
                key: y,
                sequencer: inner,
                committed: Offset::ZERO,
            },
        };
        assert_eq!(rig.run(command), Err(Rejected::Invalid));
    }
    let command = rig.stop(y, 0);
    rig.run(command).expect("its own receipt");
    rig.run(recover).expect("recovered");
}

#[test]
fn a_delayed_forced_end_never_declares_more_than_was_reviewed() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(false, 100, 0))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let delayed = force(&s, None, &[b, c], 1);

    // A restarts with damage while the request waits at a relay.
    s.boot(a);
    let mut shorter = tail(false, 30, 0);
    shorter.unavailable = vec![range(31, 100)];
    let answers = s.answers(key, &[(a, shorter)]);
    s.run(Command::Fenced { key, answers }).expect("damaged");
    let now = |end: u64| {
        Err(Rejected::ReviewChanged {
            now: ReviewedEnd {
                end: offset(end),
                losses: vec![unknown_tail(end + 1)],
            },
        })
    };
    assert_eq!(s.run(delayed.clone()), now(30));
    assert_eq!(s.epoch(key).phase, Phase::Fenced);

    // The answers of the command itself count too, here of one more boot.
    s.boot(a);
    let mut answered = force(&s, None, &[b, c], 1);
    let answer = s.answer(key, a, Some(tail(false, 20, 0)));
    set(&mut answered, |f| f.answers.push(answer));
    assert_eq!(s.run(answered), now(20));
    // So does a loss that differs while the end is the same.
    let good = force(&s, None, &[b, c], 1);
    for losses in [vec![], vec![LossRange::bounded(range(31, 100))]] {
        let command = edited(good.clone(), |c| {
            set(c, |f| {
                f.reviewed.as_mut().expect("reviewed").losses = losses
            });
        });
        assert_eq!(s.run(command), now(30));
    }
    let unreviewed = edited(good.clone(), |c| set(c, |f| *f.reviewed = None));
    assert_eq!(s.run(unreviewed), Err(Rejected::Invalid));

    // A rejection is not remembered, so the same request can be reviewed
    // again.
    assert_eq!(
        s.run(good.clone()),
        Ok(Applied::ForceEnd {
            version: 0,
            losses: vec![unknown_tail(31)]
        })
    );
    // Once the end is fixed there is nothing to review.
    let command = edited(force(&s, Some(range(1, 1)), &[a, b, c], 2), |c| {
        let Command::ForceEnd { reviewed, .. } = good else {
            panic!("a forced end");
        };
        set(c, |f| *f.reviewed = reviewed);
    });
    assert_eq!(s.run(command), Err(Rejected::Invalid));
}

#[test]
fn a_delayed_copy_of_an_earlier_report_brings_nothing_back() {
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    rig.reseat(&[], 100).expect("reseat");
    let first = rig.answers(key, &[(1, tail(false, 100, 100))]);
    let fenced = |answers| Command::Fenced { key, answers };
    rig.run(fenced(first.clone())).expect("fenced");
    rig.boot(1);
    let mut damaged = tail(false, 30, 100);
    damaged.beyond = vec![range(51, 60)];
    damaged.unavailable = vec![range(31, 40)];
    let answers = rig.answers(key, &[(1, damaged)]);
    rig.run(fenced(answers)).expect("damaged");
    rig.run(fenced(first)).expect("a copy that was delayed");
    let held = |rig: &Rig| {
        let state = rig.registry.state().expect("state");
        let member = &state.shards[0].epochs[0].members[0];
        let tail = member.tail.clone().expect("reported");
        (tail.tail, tail.beyond, tail.unavailable, member.durable)
    };
    let expected = (
        offset(30),
        vec![range(51, 60)],
        vec![range(31, 40)],
        offset(100),
    );
    assert_eq!(held(&rig), expected);

    let command = rig.decided(key, &[]);
    rig.run(command).expect("decided");
    let decision = rig.epoch(key).decision.expect("decided");
    assert_eq!(decision.end, offset(60));
    // What was missing without a word is as lost as what was named.
    let hole = LossRange::bounded(range(31, 50));
    assert_eq!(decision.losses, [hole, unknown_tail(61)]);
    assert_eq!(decision.sources, [at(1, 1, 30), at(1, 51, 60)]);
}

#[test]
fn an_end_that_no_member_reaches_unbroken_has_no_size_of_its_own() {
    // The second epoch of a chain ends on copies that are put together.
    // The report of a member covers what it has up to its first hole, so
    // nobody has said how large the whole is.
    for admitted in [None, Some(640)] {
        let mut s = closing(0);
        let second = s.current();
        let epoch = s.epoch(second);
        s.tick(30_000).expect("tick");
        if let Some(unreleased_bytes) = admitted {
            let command = Command::Reseat {
                key: second,
                sequencer: epoch.sequencer,
                timed_out: Vec::new(),
                committed: Offset::ZERO,
                durable: Vec::new(),
                unreleased_bytes,
            };
            s.apply(Some(epoch.sequencer), command).expect("reseat");
        } else {
            s.boot(epoch.sequencer.node.0);
        }
        let used = |s: &Shard| s.shard().write_cap.expect("unresolved").used_bytes;
        assert_eq!(used(&s), admitted);
        let mut holed = tail(false, 2, 0);
        holed.beyond = vec![range(4, 5)];
        let nodes = epoch.replicas.iter().map(|member| member.node.0);
        let tails = [holed, tail(false, 3, 0), tail(false, 0, 0)];
        let tails: Vec<_> = nodes.zip(tails).collect();
        let command = s.decided(second, &tails);
        s.run(command).expect("decided");
        let decision = s.epoch(second).decision.expect("decided");
        assert_eq!(decision.end, offset(5));
        // What the sequencer admitted is as much as it can be. Without
        // that nothing says how much of the budget is left.
        assert_eq!(used(&s), admitted);
        assert_eq!(decision.retained_bytes, admitted);
    }
}

#[test]
fn a_member_that_was_given_up_is_not_listed_with_what_it_once_proved() {
    let mut s = closing(100);
    let [a, b, c] = s.members;
    let (key, spare) = (s.key, s.spare);
    let durable = vec![s.durable(key, b, 80), s.durable(key, c, 60)];
    s.run(Command::AdvanceProven {
        key,
        commits: Vec::new(),
        durable,
    })
    .expect("advanced");
    let answers = s.answers(key, &[(a, tail(false, 100, 100)), (b, tail(false, 90, 0))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let command = force(&s, None, &[c], 1);
    s.run(command).expect("forced");
    let stop = s.stop(key, 100);
    s.run(stop).expect("stopped");
    let rest = [range(61, 100)];
    let command = s.recovered(key, &[(a, &rest), (b, &rest), (spare, &rest)]);
    s.run(command).expect("recovered");
    let mut expected = vec![at(a, 1, 100), at(b, 1, 100), at(spare, 61, 100)];
    expected.sort_by_key(|location| location.node);
    assert_eq!(s.epoch(key).locations, expected);
}

/// The tail on record of member `node`, and the boot that reported it.
fn reported(s: &Shard, node: u64) -> (TailReport, Slot) {
    let epoch = s.epoch(s.key);
    let known = epoch.evidence_of(NodeId(node)).expect("a member");
    let by = known.reported_by.expect("a boot");
    (known.tail.clone().expect("a report"), by)
}

#[test]
fn a_later_boot_may_report_more_and_an_earlier_one_changes_nothing() {
    let mut s = closing(0);
    let [a, ..] = s.members;
    let key = s.key;
    // What the member says in three boots. Nothing it lacks in one of them
    // was named as damaged, so it can be back in the next.
    let mut said = Vec::new();
    for through in [10, 4, 25] {
        let by = s.incarnation(a).boot_slot;
        said.push((
            tail(false, through, 0),
            by,
            s.answers(key, &[(a, tail(false, through, 0))]),
        ));
        s.boot(a);
    }
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut s = Shard {
            rig: s.rig.clone(),
            ..s
        };
        let (mut latest, mut most) = (0, 0);
        for at in order.into_iter().chain(order) {
            let answers = said[at].2.clone();
            s.run(Command::Fenced { key, answers }).expect("true");
            latest = latest.max(at);
            most = most.max(said[at].0.tail.get());
            let (report, by, _) = &said[latest];
            assert_eq!(reported(&s, a), (report.clone(), *by), "{order:?}");
            // That a sync was proved once counts whoever says it.
            assert_eq!(s.epoch(key).durable[0], offset(most), "{order:?}");
        }
    }
    // The commit that an earlier boot knew of counts as well.
    let (mut early, _, _) = said.swap_remove(0);
    early.committed = offset(3);
    s.boot(a);
    let now = s.answers(key, &[(a, tail(false, 10, 0))]);
    s.run(Command::Fenced { key, answers: now })
        .expect("fenced");
    let on_record = reported(&s, a);
    let mut answers = said.swap_remove(0).2;
    answers[0].tail = Some(early);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    assert_eq!(reported(&s, a), on_record);
    assert_eq!(s.epoch(key).committed_prefix, offset(3));
}

#[test]
fn a_short_report_that_comes_late_gives_up_no_record() {
    // A read failed when the member was asked first, and it told of four
    // records. In its next boot it reads all eight again. The others have
    // less, and nobody is clean.
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let early = s.answers(key, &[(a, tail(false, 4, 0))]);
    s.boot(a);
    let tails = [(a, tail(false, 8, 0)), (b, tail(false, 3, 0))];
    let answers = s.answers(key, &tails);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let late = Command::Fenced {
        key,
        answers: early,
    };
    s.run(late).expect("true when it was said");
    let command = s.decided(key, &[(c, tail(false, 2, 0))]);
    s.run(command).expect("decided");
    let decision = s.epoch(key).decision.expect("decided");
    assert_eq!(decision.end, offset(8));
    assert_eq!(decision.losses, [unknown_tail(9)]);
    assert_eq!(decision.sources, [at(a, 1, 8), at(b, 1, 3), at(c, 1, 2)]);
}

#[test]
fn a_long_report_that_comes_late_does_not_end_the_epoch_where_nobody_is() {
    // The member had eight records when it was asked first, and has lost
    // half of them since.
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let early = s.answers(key, &[(a, tail(false, 8, 0))]);
    s.boot(a);
    let tails = [(a, tail(false, 4, 0)), (b, tail(false, 3, 0))];
    let answers = s.answers(key, &tails);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let late = Command::Fenced {
        key,
        answers: early,
    };
    s.run(late).expect("true when it was said");
    let command = s.decided(key, &[(c, tail(false, 2, 0))]);
    s.run(command).expect("decided");
    let decision = s.epoch(key).decision.expect("decided");
    assert_eq!(
        (decision.end, decision.losses),
        (offset(4), vec![unknown_tail(5)])
    );
}

#[test]
fn a_forced_end_needs_every_member_even_beside_a_clean_tail() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let key = s.key;
    let answers = s.answers(key, &[(a, tail(true, 30, 0))]);
    s.run(Command::Fenced { key, answers }).expect("fenced");
    let command = force(&s, None, &[b], 1);
    let missing = vec![NodeId(c)];
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence { missing })
    );
    // The ordinary decision needs no more than the clean tail.
    let command = s.decided(key, &[]);
    assert!(
        s.registry
            .clone()
            .apply(s.registry.next_slot(), &by_first(&s, command))
            .is_ok_and(|entry| entry.outcomes[0].is_ok())
    );
    let command = force(&s, None, &[b, c], 1);
    s.run(command).expect("forced");
    let decision = s.epoch(key).decision.expect("decided");
    assert_eq!((decision.end, decision.losses), (offset(30), Vec::new()));
}

fn by_first(rig: &Rig, command: Command) -> Proposal {
    Proposal {
        version: 1,
        id: ID,
        from: Some(rig.incarnation(1)),
        commands: vec![command],
    }
}

#[test]
fn a_final_commit_counts_after_another_proof_of_the_stop() {
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer;
    rig.reseat(&[], 38).expect("reseat");
    let attested_by = rig.boot(1);
    let durable = vec![rig.durable(key, 1, 40)];
    let answers = rig.answers(key, &[(1, tail(false, 40, 38))]);
    rig.run(Command::Decided {
        key,
        answers,
        commits: Vec::new(),
        durable,
    })
    .expect("decided");
    let exited = StopEvidence::ProcessExited { attested_by };
    let command = Command::StopSequencer {
        key,
        sequencer,
        evidence: exited.clone(),
    };
    rig.run(command.clone()).expect("exited");
    assert_eq!(rig.epoch(key).repair_from(), offset(38));

    let receipt = rig.stop(key, 40);
    rig.run(receipt.clone()).expect("the delayed receipt");
    assert_eq!(rig.epoch(key).repair_from(), offset(40));
    let state = |rig: &Rig| rig.registry.state().expect("state").shards[0].epochs[0].clone();
    assert_eq!(state(&rig).stop, Some(exited));
    // Repeats of either change nothing, and there is only one final commit.
    let before = rig.state_bytes();
    rig.run(receipt).expect("a repeat");
    rig.run(command).expect("a repeat");
    assert_eq!(rig.state_bytes(), before);
    for other in [39, 41] {
        let command = rig.stop(key, other);
        assert_eq!(
            rig.run(command),
            Err(Rejected::Contradiction { node: NodeId(1) })
        );
    }
    let command = rig.recovered(key, &[]);
    rig.run(command).expect("nothing is left to repair");
}

#[test]
fn receipts_are_kept_as_they_were_given() {
    let mut s = closing(0);
    let [a, b, c] = s.members;
    let (key, spare) = (s.key, s.spare);
    let command = s.decided(key, &[(a, tail(true, 6, 0))]);
    s.run(command).expect("decided");
    let command = s.recovered(
        key,
        &[
            (spare, &[range(4, 6), range(1, 2)]),
            (b, &[range(1, 6)]),
            (a, &[range(3, 6)]),
            (a, &[range(1, 3)]),
            (spare, &[range(3, 3)]),
            (c, &[]),
        ],
    );
    let mut holders = [a, b, spare];
    holders.sort_unstable();
    let expected = holders.map(|node| crate::state::Receipt {
        holder: s.incarnation(node),
        ranges: vec![range(1, 6)],
    });
    s.run(command).expect("recovered");
    let receipts = |s: &Shard| {
        let state = s.registry.state().expect("state");
        state.shards[0].epochs[0].receipts.clone()
    };
    assert_eq!(receipts(&s), expected);

    // A later boot of a holder and a later loss change what can be read,
    // not what was proven.
    s.boot(spare);
    let command = s.stop(key, 0);
    s.run(command).expect("stopped");
    let command = force(&s, Some(range(2, 6)), &[a, b, c, spare], 1);
    s.run(command).expect("forced");
    assert!(
        s.epoch(key)
            .locations
            .iter()
            .all(|l| l.range == range(1, 1))
    );
    assert_eq!(receipts(&s), expected);
}

#[test]
fn a_tail_above_the_decided_end_counts_for_nothing() {
    // A holds a record that B never had, and C says nothing. It makes no
    // difference who of the two is heard first.
    for early in [None, Some(0), Some(1)] {
        let mut s = closing(95);
        let [a, b, c] = s.members;
        let key = s.key;
        let mut tails = vec![(a, tail(true, 101, 95)), (b, tail(true, 100, 95))];
        if let Some(early) = early {
            let answers = s.answers(key, &[tails.remove(early)]);
            s.run(Command::Fenced { key, answers }).expect("fenced");
        }
        let command = s.decided(key, &tails);
        let Ok(Applied::Decided { end, losses, .. }) = s.run(command) else {
            panic!("decided");
        };
        assert_eq!((end, losses), (offset(100), Vec::new()));

        // Neither another report nor a copy brings the record back. It was
        // never committed, or B would have it.
        let fixed = s.epoch(key);
        let report = |s: &Shard, committed| Command::Fenced {
            key,
            answers: s.answers(key, &[(a, tail(true, 101, committed))]),
        };
        let contradiction = Err(Rejected::Contradiction { node: NodeId(b) });
        let command = report(&s, 101);
        assert_eq!(s.run(command), contradiction);
        let command = report(&s, 95);
        let phase = Phase::Decided;
        assert_eq!(s.run(command), Ok(Applied::Fenced { phase }));
        let epoch = s.epoch(key);
        assert_eq!(epoch.decision, fixed.decision);
        assert_eq!(epoch.durable, fixed.durable);
        assert_eq!(epoch.committed_prefix, fixed.committed_prefix);
        let through = |last| [range(1, last)];
        let command = s.recovered(key, &[(a, &through(101)), (b, &through(100))]);
        assert_eq!(
            s.run(command),
            Err(Rejected::Contradiction { node: NodeId(a) })
        );
        let copies = through(100);
        let command = s.recovered(key, &[a, b, c].map(|n| (n, &copies[..])));
        s.run(command).expect("recovered");
        let mut expected = [a, b, c].map(|n| at(n, 1, 100));
        expected.sort_by_key(|location| location.node);
        assert_eq!(s.epoch(key).locations, expected);
        // Nothing was lost, so the identifier of the record can come back
        // at once.
        assert_eq!(s.shard().id_hold, None);
    }
}

/// An epoch that ended at 7 on the clean tails of two members, the third
/// of which was never heard.
fn ended_at_seven() -> (Shard, EpochView) {
    let mut s = closing(5);
    let [a, b, _] = s.members;
    let key = s.key;
    let command = s.decided(key, &[(a, tail(true, 7, 5)), (b, tail(true, 7, 5))]);
    s.run(command).expect("decided");
    let decided = s.epoch(key);
    (s, decided)
}

/// What a member says that has lost the fifth of seven records.
fn without_the_fifth() -> TailReport {
    let mut holed = tail(false, 4, 5);
    holed.beyond = vec![range(6, 7)];
    holed.unavailable = vec![range(5, 5)];
    holed
}

#[test]
fn a_member_takes_back_what_it_lost_after_the_end_was_fixed() {
    let (mut s, decided) = ended_at_seven();
    let [a, b, c] = s.members;
    let key = s.key;
    let early = s.answers(key, &[(a, tail(true, 7, 5))]);
    let fifth = range(5, 5);
    let both = BTreeSet::from([NodeId(a), NodeId(b)]);
    assert_eq!(decided.may_hold(fifth), both);

    s.boot(a);
    let answers = s.answers(key, &[(a, without_the_fifth())]);
    let phase = Phase::Decided;
    let said = s.run(Command::Fenced { key, answers });
    assert_eq!(said, Ok(Applied::Fenced { phase }));
    // The end, its losses, its sources and its version stay, and so does
    // what each member once proved.
    let epoch = s.epoch(key);
    assert_eq!(epoch.decision, decided.decision);
    assert_eq!(epoch.durable, decided.durable);
    assert_eq!(epoch.committed_prefix, decided.committed_prefix);
    assert_eq!(epoch.last_transition_ms, decided.last_transition_ms);
    assert_eq!(epoch.may_hold(fifth), BTreeSet::from([NodeId(b)]));
    assert_eq!(epoch.may_hold(range(4, 5)), both);

    // What the member said before does not come true again.
    let delayed = Command::Fenced {
        key,
        answers: early,
    };
    let before = s.state_bytes();
    assert_eq!(s.run(delayed), Ok(Applied::Fenced { phase }));
    assert_eq!(s.state_bytes(), before);
    // But what was proved before still counts.
    let proved = Command::AdvanceProven {
        key,
        commits: vec![s.commit(key, 7)],
        durable: vec![s.durable(key, a, 7), s.durable(key, b, 7)],
    };
    s.run(proved).expect("as good as before");
    assert_eq!(s.epoch(key).committed_prefix, offset(7));

    // The other one loses it too. Then nobody has to be given up for it.
    let command = force(&s, Some(fifth), &[a, c], 1);
    let missing = vec![NodeId(b)];
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence { missing })
    );
    s.boot(b);
    let answers = s.answers(key, &[(b, without_the_fifth())]);
    s.run(Command::Fenced { key, answers }).expect("on record");
    let command = force(&s, Some(fifth), &[], 2);
    let losses = vec![LossRange::bounded(fifth)];
    assert_eq!(s.run(command), Ok(Applied::ForceEnd { version: 1, losses }));
}

#[test]
fn a_member_that_speaks_up_after_the_end_was_fixed_has_to_be_given_up() {
    // One was silent when the end was fixed on the word of the others, and
    // one had been given up to fix it. Both come back with the record.
    let (silent, _) = ended_at_seven();
    let mut given_up = closing(5);
    let [a, b, c] = given_up.members;
    let key = given_up.key;
    let tails = [(a, tail(false, 7, 5)), (b, tail(false, 7, 5))];
    let answers = given_up.answers(key, &tails);
    given_up
        .run(Command::Fenced { key, answers })
        .expect("fenced");
    let command = force(&given_up, None, &[c], 1);
    given_up.run(command).expect("ended");
    for mut s in [silent, given_up] {
        let sixth = range(6, 6);
        for node in s.members {
            s.boot(node);
        }
        let lost = |node| {
            let mut left = tail(false, 5, 5);
            left.unavailable = vec![range(6, 7)];
            (node, left)
        };
        let answers = s.answers(key, &[lost(a), lost(b), (c, tail(true, 7, 5))]);
        s.run(Command::Fenced { key, answers }).expect("on record");
        assert_eq!(s.epoch(key).may_hold(sixth), BTreeSet::from([NodeId(c)]));
        let command = force(&s, Some(sixth), &[], 2);
        let missing = vec![NodeId(c)];
        assert_eq!(
            s.run(command),
            Err(Rejected::IncompleteEvidence { missing })
        );
    }
}

/// An epoch that ended at 7. Since then one member told that it lost the
/// fifth record, another was heard for the first time, and the commit
/// became known.
fn told_after_the_end() -> Shard {
    let (mut s, _) = ended_at_seven();
    let [a, _, c] = s.members;
    let key = s.key;
    s.boot(a);
    let answers = s.answers(key, &[(a, without_the_fifth()), (c, tail(true, 9, 5))]);
    s.run(Command::Fenced { key, answers }).expect("on record");
    assert_eq!(s.epoch(key).durable, [offset(7); 3]);
    // With the commit nobody owes a copy of anything any more.
    let proved = Command::AdvanceProven {
        key,
        commits: vec![s.commit(key, 7)],
        durable: Vec::new(),
    };
    s.run(proved).expect("no contradiction");
    assert_eq!(s.epoch(key).repair_from(), offset(7));
    s
}

/// The copies on record of the epoch of `s`, by their node.
fn listed(s: &Shard) -> BTreeSet<(u64, OffsetRange)> {
    let copies = s.epoch(s.key).locations;
    copies
        .iter()
        .map(|copy| (copy.node.0, copy.range))
        .collect()
}

#[test]
fn a_recovered_epoch_lists_what_its_members_said_last() {
    let mut s = told_after_the_end();
    let [a, b, c] = s.members;
    let key = s.key;
    let command = s.recovered(key, &[]);
    s.run(command).expect("recovered");
    // Nothing is listed past the end, whoever has it.
    let whole = range(1, 7);
    let left = [(a, range(1, 4)), (a, range(6, 7)), (b, whole), (c, whole)];
    assert_eq!(listed(&s), BTreeSet::from(left));
    // Nothing is taken back once the epoch is recovered.
    let answers = s.answers(key, &[(b, without_the_fifth())]);
    let command = Command::Fenced { key, answers };
    assert_eq!(s.run(command), wrong(Phase::Recovered, Some(0)));
}

#[test]
fn a_copy_made_after_the_damage_was_told_has_to_be_given_up_like_any_other() {
    let mut s = told_after_the_end();
    let [a, b, c] = s.members;
    let key = s.key;
    let fifth = range(5, 5);
    let holders = |nodes: &[u64]| nodes.iter().copied().map(NodeId).collect::<BTreeSet<_>>();
    assert_eq!(s.epoch(key).may_hold(fifth), holders(&[b, c]));
    // It gets a copy in the same boot in which it told of the damage.
    let command = s.recovered(key, &[(a, &[fifth])]);
    s.run(command).expect("recovered");
    let whole = range(1, 7);
    let all = [(a, whole), (b, whole), (c, whole)];
    assert_eq!(listed(&s), BTreeSet::from(all));

    let stop = s.stop(key, 7);
    s.run(stop).expect("stopped");
    assert_eq!(s.epoch(key).may_hold(fifth), holders(&[a, b, c]));
    let command = force(&s, Some(fifth), &[b, c], 1);
    let missing = vec![NodeId(a)];
    assert_eq!(
        s.run(command),
        Err(Rejected::IncompleteEvidence { missing })
    );
    let command = force(&s, Some(fifth), &[a, b, c], 2);
    s.run(command).expect("all of them are given up");
}

/// An epoch that ended at 7, all of whose members lost the fifth record
/// afterwards and said so.
fn without_a_fifth() -> Shard {
    let (mut s, _) = ended_at_seven();
    let key = s.key;
    let members = s.members;
    for node in members {
        s.boot(node);
    }
    let answers = s.answers(key, &members.map(|node| (node, without_the_fifth())));
    s.run(Command::Fenced { key, answers }).expect("on record");
    assert_eq!(s.epoch(key).may_hold(range(5, 5)), BTreeSet::new());
    s
}

/// Copies on record: what each boot vouched for, and which node has what.
type OnRecord = (
    Vec<(Incarnation, Vec<OffsetRange>)>,
    BTreeSet<(u64, OffsetRange)>,
);

/// What is on record of the copies of the epoch of `s`.
fn on_record(s: &Shard) -> OnRecord {
    let epoch = s.epoch(s.key);
    let receipts = epoch.evidence.receipts.iter();
    let told = receipts.map(|told| (told.holder, told.ranges.clone()));
    (told.collect(), listed(s))
}

#[test]
fn a_copy_that_was_told_of_has_to_be_given_up_before_its_record_is_lost() {
    let mut s = without_a_fifth();
    let (key, spare) = (s.key, s.spare);
    let fifth = range(5, 5);
    let before = s.epoch(key);
    let command = s.repaired(key, &[(spare, &[range(4, 5)])]);
    assert_eq!(s.run(command.clone()), Ok(Applied::Repaired));

    // It joins the locations, and nothing else changes.
    let epoch = s.epoch(key);
    let holder = s.incarnation(spare);
    let copy = range(4, 5);
    let told = (vec![(holder, vec![copy])], BTreeSet::from([(spare, copy)]));
    assert_eq!(on_record(&s), told);
    let mut evidence = (*epoch.evidence).clone();
    evidence.receipts.clear();
    let mut same = epoch.clone();
    same.locations.clear();
    same.evidence = Arc::new(evidence);
    assert_eq!(format!("{same:?}"), format!("{before:?}"));

    // The node goes down, and is the one that has to be named.
    s.down(spare).expect("down");
    let without = force(&s, Some(fifth), &[], 1);
    let missing = vec![NodeId(spare)];
    let refused = Err(Rejected::IncompleteEvidence { missing });
    assert_eq!(s.run(without), refused);
    let gone = force(&s, Some(fifth), &[spare], 2);
    s.run(gone).expect("it is given up");
    let left = BTreeSet::from([(spare, range(4, 4))]);
    assert_eq!(on_record(&s), (told.0.clone(), left));

    // Told of again it fills no gap, and there is nothing else to add.
    let bytes = s.state_bytes();
    let from = s.incarnation(1);
    let changed = s.entry(Some(from), vec![command]);
    assert_eq!(changed.outcomes, [Ok(Applied::Repaired)]);
    assert!(changed.changed.shards.is_empty());
    assert_eq!(s.state_bytes(), bytes);
    let command = s.repaired(key, &[(1, &[fifth])]);
    assert_eq!(s.run(command), Ok(Applied::Repaired));
    assert_eq!(s.state_bytes(), bytes);
}

#[test]
fn copies_are_told_of_in_any_order_and_as_often_as_it_takes() {
    let start = without_a_fifth();
    let (key, spare) = (start.key, start.spare);
    let [a, b, _] = start.members;
    let commands = [
        start.repaired(key, &[(spare, &[range(5, 5)])]),
        start.repaired(key, &[(spare, &[range(6, 7)]), (a, &[range(5, 5)])]),
        start.repaired(key, &[(b, &[range(4, 5)]), (spare, &[range(4, 6)])]),
    ];
    let holders = |s: &Shard| {
        let mut told = vec![
            (s.incarnation(a), vec![range(5, 5)]),
            (s.incarnation(b), vec![range(4, 5)]),
            (s.incarnation(spare), vec![range(4, 7)]),
        ];
        told.sort_unstable();
        told
    };
    let copies = [(a, range(5, 5)), (b, range(4, 5)), (spare, range(4, 7))];
    for order in [
        [0, 1, 2, 0],
        [0, 2, 1, 2],
        [1, 0, 2, 1],
        [1, 2, 0, 0],
        [2, 0, 1, 1],
        [2, 1, 0, 2],
    ] {
        let mut s = without_a_fifth();
        for at in order {
            let told = s.run(commands[at].clone());
            assert_eq!(told, Ok(Applied::Repaired), "{order:?}");
        }
        assert_eq!(on_record(&s), (holders(&s), BTreeSet::from(copies)));
        // A later boot vouches for itself, beside what the earlier one said.
        let earlier = s.incarnation(spare);
        s.boot(spare);
        let command = s.repaired(key, &[(spare, &[range(5, 5)])]);
        s.run(command).expect("on record");
        let mut told = holders(&s);
        told.retain(|(holder, _)| holder.node != earlier.node);
        told.push((earlier, vec![range(4, 7)]));
        told.push((s.incarnation(spare), vec![range(5, 5)]));
        told.sort_unstable();
        assert_eq!(on_record(&s), (told, BTreeSet::from(copies)));
    }
}

#[test]
fn a_copy_that_was_told_of_outlives_the_recovery_and_does_not_count_for_it() {
    let (mut s, _) = ended_at_seven();
    let (key, spare) = (s.key, s.spare);
    let [a, b, c] = s.members;
    let whole = range(1, 7);
    let command = s.repaired(key, &[(spare, &[whole])]);
    s.run(command).expect("on record");

    // As many as the epoch had members have to vouch for it now. What is on
    // record can be gone.
    let command = s.recovered(key, &[(a, &[whole]), (b, &[whole])]);
    let few = Err(Rejected::InsufficientCopies {
        range: whole,
        have: 2,
        need: 3,
    });
    assert_eq!(s.run(command), few);

    // Once the commit is known and everybody proved it, nobody has to. The
    // copy outside of the members is still one.
    let proved = Command::AdvanceProven {
        key,
        commits: vec![s.commit(key, 7)],
        durable: vec![s.durable(key, c, 7)],
    };
    s.run(proved).expect("no contradiction");
    let command = s.recovered(key, &[]);
    s.run(command).expect("recovered");
    let copies = [a, b, c, spare].map(|node| (node, whole));
    let told = vec![(s.incarnation(spare), vec![whole])];
    assert_eq!(on_record(&s), (told, BTreeSet::from(copies)));
}

#[test]
fn a_member_that_comes_back_after_the_recovery_has_to_be_given_up_as_well() {
    let (mut s, _) = ended_at_seven();
    let (key, spare) = (s.key, s.spare);
    let [a, b, c] = s.members;
    let (whole, fifth) = (range(1, 7), range(5, 5));
    let stop = s.stop(key, 7);
    s.run(stop).expect("stopped");
    let holders = [a, b, spare];
    let copy = [whole];
    let command = s.recovered(key, &holders.map(|node| (node, &copy[..])));
    s.run(command).expect("recovered");
    s.elapse(10);
    let before = s.epoch(key);
    assert_eq!(
        listed(&s),
        BTreeSet::from(holders.map(|node| (node, whole)))
    );
    // An operator is shown who has the fifth record. Then the member that
    // was never heard is back.
    let reviewed = force(&s, Some(fifth), &holders, 1);
    s.boot(c);
    let command = s.repaired(key, &[(c, &[whole])]);
    let shard = s.shard();
    assert_eq!(s.run(command.clone()), Ok(Applied::Repaired));

    // It joins the others, and nothing else changes.
    let all = [a, b, c, spare].map(|node| (node, whole));
    let epoch = s.epoch(key);
    assert_eq!(listed(&s), BTreeSet::from(all));
    let mut evidence = (*epoch.evidence).clone();
    let told = evidence.receipts.iter().map(|receipt| receipt.holder);
    assert!(told.eq((1..=4).map(|node| s.incarnation(node))));
    evidence.receipts.retain(|told| told.holder.node.0 != c);
    let mut same = epoch.clone();
    same.locations.retain(|copy| copy.node.0 != c);
    same.evidence = Arc::new(evidence);
    assert_eq!(format!("{same:?}"), format!("{before:?}"));
    let others = |shard: &ShardView| (shard.id_hold, shard.write_cap, shard.store_gate);
    assert_eq!(others(&s.shard()), others(&shard));

    // The version is the one that was reviewed, but it is named as missing.
    let missing = vec![NodeId(c)];
    let refused = Err(Rejected::IncompleteEvidence { missing });
    assert_eq!(s.run(reviewed), refused);
    let gone = force(&s, Some(fifth), &[a, b, c, spare], 2);
    s.run(gone).expect("all of them are given up");

    // Told of again, also by the next boot, it fills no gap.
    let bytes = s.state_bytes();
    let from = s.incarnation(1);
    let repeated = s.entry(Some(from), vec![command]);
    assert_eq!(repeated.outcomes, [Ok(Applied::Repaired)]);
    assert!(repeated.changed.shards.is_empty());
    assert_eq!(s.state_bytes(), bytes);
    s.boot(c);
    let command = s.repaired(key, &[(c, &[fifth])]);
    assert_eq!(s.run(command), Ok(Applied::Repaired));
    let command = s.repaired(key, &[(c, &[whole])]);
    assert_eq!(s.run(command), Ok(Applied::Repaired));
    let left = |node| [(node, range(1, 4)), (node, range(6, 7))];
    let left = [a, b, c, spare].into_iter().flat_map(left);
    assert_eq!(listed(&s), left.collect());
}

#[test]
fn it_does_not_matter_whether_a_copy_is_told_of_before_the_recovery() {
    let whole = [range(1, 7)];
    let mut records = Vec::new();
    for order in 0..3 {
        let (mut s, _) = ended_at_seven();
        let (key, spare) = (s.key, s.spare);
        let told = s.repaired(key, &[(spare, &whole)]);
        let recovered = s.recovered(key, &s.members.map(|node| (node, &whole[..])));
        let entries = match order {
            0 => vec![vec![told], vec![recovered]],
            1 => vec![vec![recovered], vec![told]],
            _ => vec![vec![recovered, told]],
        };
        for entry in entries {
            let from = s.incarnation(1);
            let outcomes = s.entry(Some(from), entry).outcomes;
            assert!(outcomes.iter().all(Result::is_ok), "{outcomes:?}");
        }
        assert_eq!(s.epoch(key).phase, Phase::Recovered);
        assert_eq!(listed(&s).len(), 4);
        records.push(on_record(&s));
    }
    assert!(records.iter().all(|record| *record == records[0]));
}

#[test]
fn a_copy_is_told_of_under_the_same_terms_before_the_recovery_and_after_it() {
    let whole = [range(1, 7)];
    for phase in [Phase::Decided, Phase::Recovered] {
        let (mut s, _) = ended_at_seven();
        let (key, spare) = (s.key, s.spare);
        let [a, b, c] = s.members;
        if phase == Phase::Recovered {
            let holders = [a, b, c].map(|node| (node, &whole[..]));
            let command = s.recovered(key, &holders);
            s.run(command).expect("recovered");
        }
        // The first receipt is good, and is not taken without the second.
        let two = s.repaired(key, &[(a, &[range(1, 3)]), (spare, &whole)]);
        let told = |edit: &dyn Fn(&mut RepairReceipt)| {
            edited(two.clone(), |command| match command {
                Command::Repaired { receipts, .. } => edit(&mut receipts[1]),
                other => unreachable!("{other:?}"),
            })
        };
        let earlier = s.incarnation(spare);
        let current = Some(s.boot(spare).boot_slot);
        let two_now = s.repaired(key, &[(a, &[range(1, 3)]), (spare, &whole)]);
        let before = s.state_bytes();
        let past = Rejected::Contradiction {
            node: NodeId(spare),
        };
        let nobody = Command::Repaired {
            key,
            receipts: Vec::new(),
        };
        let elsewhere = EpochKey {
            epoch: Epoch::new(77).expect("an epoch"),
            ..key
        };
        let unknown = Command::Repaired {
            key: elsewhere,
            receipts: Vec::new(),
        };
        let now = s.incarnation(spare);
        for (command, refusal) in [
            (told(&|_| {}), Rejected::StaleIncarnation { current }),
            (
                told(&|r| (r.holder, r.decided_at) = (now, Slot(0))),
                Rejected::Invalid,
            ),
            (
                told(&|r| (r.holder, r.key.shard) = (now, ShardId(7))),
                Rejected::Invalid,
            ),
            (
                told(&|r| (r.holder, r.ranges) = (now, vec![range(1, 8)])),
                past,
            ),
            (told(&|r| r.holder.node = NodeId(9)), Rejected::UnknownNode),
            (nobody, Rejected::Invalid),
            (unknown.clone(), Rejected::UnknownEpoch),
        ] {
            let outcome = s.run(command.clone());
            assert_eq!(outcome, Err(refusal), "{phase:?}: {command:?}");
        }
        assert!(earlier.boot_slot < now.boot_slot);

        // Nor is anything taken from a node that takes no part any more.
        let by = if spare == 1 { a } else { 1 };
        for state in [NodeState::Blocked, NodeState::Removed] {
            let mut aside = s.clone();
            aside.set_state(spare, state);
            let outcome = aside.by(by, two_now.clone());
            let refused = Err(Rejected::NotPermitted);
            assert_eq!(outcome, refused, "{phase:?}: {state:?}");
        }
        assert_eq!(s.state_bytes(), before);
        // It is once it does. What is refused beside it stops nothing.
        let from = s.incarnation(by);
        let outcomes = s.entry(Some(from), vec![unknown, two_now]).outcomes;
        let expected = [Err(Rejected::UnknownEpoch), Ok(Applied::Repaired)];
        assert_eq!(outcomes, expected, "{phase:?}");
        assert!(listed(&s).contains(&(spare, whole[0])));
    }
}

#[test]
fn the_first_of_two_decisions_stands() {
    for first in [0, 1] {
        let mut s = closing(95);
        let [a, b, c] = s.members;
        let key = s.key;
        let ends = [101, 100];
        // Both were made before either applied, each from the only answer
        // that its coordinator had.
        let commands = [
            s.decided(key, &[(a, tail(true, ends[0], 95))]),
            s.decided(key, &[(b, tail(true, ends[1], 95))]),
        ];
        let decided_at = s.registry.next_slot();
        let Ok(Applied::Decided { end, repair, .. }) = s.run(commands[first].clone()) else {
            panic!("decided");
        };
        assert_eq!(end, offset(ends[first]));
        assert_eq!(repair, [range(1, ends[first])]);
        let before = s.state_bytes();
        let late = commands[1 - first].clone();
        assert_eq!(s.run(late), wrong(Phase::Decided, Some(0)));
        assert_eq!(s.state_bytes(), before);
        assert_eq!(s.shard().store_gate, Some(decided_at));

        let copies = [range(1, ends[first])];
        let command = s.recovered(key, &[a, b, c].map(|n| (n, &copies[..])));
        s.run(command).expect("recovered");
    }
}

#[test]
fn every_epoch_keeps_the_settings_it_was_assigned_with() {
    for (before, after) in [(3, 1), (1, 3)] {
        let mut rig = Rig::new(before, 1, 4);
        let first = rig.current();
        rig.registry.edit(|state| {
            state.cluster.settings.replication = after;
            state.cluster.settings.dedup_window_ms = 60_000;
        });
        rig.restored = rig.registry.clone();
        rig.reseat(&[], 0).expect("reseat");
        let second = rig.current();
        rig.tick(30_000).expect("the reseat leaves the cooldown");
        rig.reseat(&[], 0).expect("reseat");

        for (key, need, window_ms) in [(first, before, 120_000), (second, after, 60_000)] {
            let epoch = rig.epoch(key);
            let members = epoch.replicas.iter().map(|r| r.node.0).collect::<Vec<_>>();
            assert_eq!(members.len(), usize::from(need));
            assert_eq!(epoch.dedup_window_ms, window_ms);
            // All of them are dirty, so what follows the end is lost.
            let tails = members.iter().map(|n| (*n, tail(false, 9, 0)));
            let command = rig.decided(key, &tails.collect::<Vec<_>>());
            rig.run(command).expect("decided");
            let command = rig.stop(key, 0);
            rig.run(command).expect("stopped");
            let whole = [range(1, 9)];
            let receipts = (1..=u64::from(need)).map(|n| (n, &whole[..]));
            let receipts = receipts.collect::<Vec<_>>();
            let command = rig.recovered(key, &receipts[1..]);
            let have = u32::from(need) - 1;
            assert_eq!(
                rig.run(command),
                Err(Rejected::InsufficientCopies {
                    range: whole[0],
                    have,
                    need: u32::from(need),
                })
            );
            let command = rig.recovered(key, &receipts);
            rig.run(command).expect("recovered");
        }
        // The longer window of the two is owed. It counts from the first
        // tick after the recovery.
        rig.elapse(1);
        rig.elapse(window_over_ms(120_000) - 1);
        assert!(rig.shard().id_hold.is_some());
        rig.elapse(1);
        assert_eq!(rig.shard().id_hold, None);
    }
}

#[test]
fn a_member_that_was_blocked_can_be_declared_gone() {
    for decided in [false, true] {
        let mut s = closing(0);
        // Node 1 speaks for the operator, so it is not the one that goes.
        s.members.sort_unstable();
        let [a, b, c] = s.members;
        let key = s.key;
        let answers = s.answers(key, &[(a, tail(false, 30, 0)), (b, tail(false, 20, 0))]);
        s.run(Command::Fenced { key, answers }).expect("fenced");
        if decided {
            let command = s.decided(key, &[(c, tail(true, 40, 0))]);
            s.run(command).expect("decided");
        }
        s.set_state(c, NodeState::Blocked);

        // The boot has to be the last one all the same. A later one could
        // still answer.
        let lost = decided.then(|| range(31, 40));
        let stale = edited(force(&s, lost, &[c], 1), |command| {
            set(command, |fields| fields.gone[0].boot_slot = Slot(0));
        });
        let current = Some(s.incarnation(c).boot_slot);
        assert_eq!(s.run(stale), Err(Rejected::StaleIncarnation { current }));
        let command = force(&s, lost, &[c], 1);
        let Ok(Applied::ForceEnd { losses, .. }) = s.run(command) else {
            panic!("decided: {decided}");
        };
        let expected = lost.map_or_else(|| unknown_tail(31), LossRange::bounded);
        assert_eq!(losses, [expected]);
    }
}

#[test]
fn only_an_admin_with_a_reason_confirms_a_stop_that_is_on_record() {
    let mut s = closing(0);
    let sequencer = s.epoch(s.key).sequencer;
    let confirm = |by, reason: &str| Command::StopSequencer {
        key: s.key,
        sequencer,
        evidence: StopEvidence::Operator {
            key: by,
            reason: reason.to_owned(),
        },
    };
    let stranger = confirm(autobus_core::id::ClientKey([3; 32]), "pulled the plug");
    let silent = confirm(ADMIN, "");
    let first = confirm(ADMIN, "pulled the plug");
    let again = confirm(ADMIN, "it is in the skip");

    for recorded in [false, true] {
        assert_eq!(
            s.run(stranger.clone()),
            Err(Rejected::NotPermitted),
            "on record: {recorded}"
        );
        assert_eq!(s.run(silent.clone()), Err(Rejected::Invalid));
        assert_eq!(s.epoch(s.key).stopped, recorded);
        // The first proof stays, whatever a later one says.
        let before = s.state_bytes();
        let command = if recorded { &again } else { &first };
        assert_eq!(s.run(command.clone()), Ok(Applied::StopSequencer));
        assert_eq!(s.state_bytes() == before, recorded);
    }
}

#[test]
fn what_a_later_boot_has_stands_for_the_node() {
    // Whatever comes first, also if it says the same as the member itself. It
    // cannot have more: nothing joins a clean tail.
    for (own, late) in [(8, 8), (8, 6), (6, 8)] {
        for first in [0, 1] {
            let mut s = closing(0);
            let [a, ..] = s.members;
            let key = s.key;
            let old = s.answers(key, &[(a, tail(true, own, 0))]);
            let boot = s.boot(a).boot_slot;
            let new = s.answers(key, &[(a, tail(true, late, 0))]);
            let mut said = [old, new].map(|answers| Command::Fenced { key, answers });
            said.rotate_left(first);
            let [one, other] = said;
            s.run(one).expect("the first");
            let outcome = s.run(other);
            if late > own {
                let refused = Err(Rejected::Contradiction { node: NodeId(a) });
                assert_eq!(outcome, refused, "{first}");
                continue;
            }
            outcome.expect("both can be true");
            assert_eq!(reported(&s, a), (tail(true, late, 0), boot), "{first}");
        }
    }
}

/// What an epoch ends with through `committed` proven, by what its members
/// say: each itself, or a later process of its node. If that is not enough, by
/// position whose word is missing.
fn end_by(committed: u64, said: &[(bool, TailReport)]) -> Result<ReviewedEnd, Vec<usize>> {
    let mut s = closing(committed);
    let (key, by, members) = (s.key, s.spare, s.members);
    let mut answers = Vec::new();
    for (node, (is_own, tail)) in members.into_iter().zip(said) {
        if !is_own {
            s.boot(node);
        }
        answers.extend(s.answers(key, &[(node, tail.clone())]));
    }
    let outcome = s.by(
        by,
        Command::Decided {
            key,
            answers,
            commits: Vec::new(),
            durable: Vec::new(),
        },
    );
    match outcome {
        Ok(_) => {
            let decision = s.epoch(key).decision.expect("decided");
            let (end, losses) = (decision.end, decision.losses);
            Ok(ReviewedEnd { end, losses })
        }
        Err(Rejected::IncompleteEvidence { missing }) => {
            let is_missing = |at: &usize| missing.contains(&NodeId(members[*at]));
            Err((0..3).filter(is_missing).collect())
        }
        Err(refused) => panic!("{refused:?} for {said:?}"),
    }
}

/// The disk of a node can be a copy from before the last records, which is
/// clean where the epoch had been quiet. Only the process that took the records
/// knows that it has all of them. Of the others at most one runs on a copy.
#[test]
fn one_clean_tail_of_a_later_process_does_not_end_an_epoch() {
    let own = |last| (true, tail(true, last, 0));
    let later = |last| (false, tail(true, last, 0));
    let dirty = |last| (false, tail(false, last, 0));
    let whole = |last| {
        let (end, losses) = (offset(last), Vec::new());
        Ok(ReviewedEnd { end, losses })
    };
    let lossy = |last: u64| {
        let (end, losses) = (offset(last), vec![unknown_tail(last + 1)]);
        Ok(ReviewedEnd { end, losses })
    };
    let cases = [
        // The member itself decides, whatever a later process of another has.
        (0, vec![own(8)], whole(8)),
        (0, vec![own(8), later(3)], whole(8)),
        (0, vec![later(3), own(9), own(8)], whole(8)),
        (0, vec![later(3), dirty(9), own(8)], whole(8)),
        // One other is not enough, and two are.
        (0, vec![later(8)], Err(vec![1, 2])),
        (0, vec![later(3), dirty(8)], Err(vec![2])),
        (0, vec![later(3), later(8)], whole(8)),
        (0, vec![later(8), later(3)], whole(8)),
        (0, vec![later(9), later(3), later(8)], whole(8)),
        (0, vec![dirty(9), later(3), later(8)], whole(8)),
        // With one of them all have to report. What the copy lacks is with the
        // others, and nobody knows whether more followed.
        (0, vec![later(3), dirty(8), dirty(6)], lossy(8)),
        (0, vec![later(8), dirty(3), dirty(6)], lossy(8)),
        // One that ends before what is proved is a copy and none of the two.
        // With a single other one all have to report as well.
        (5, vec![later(3), later(8)], Err(vec![2])),
        (5, vec![later(3), later(9), later(8)], whole(9)),
        (5, vec![later(3), dirty(9), later(8)], lossy(9)),
        (5, vec![later(3), later(4)], Err(vec![2])),
        (5, vec![later(3), later(4), later(8)], lossy(8)),
        (5, vec![later(3), later(4), dirty(8)], lossy(8)),
        (5, vec![later(3), dirty(4), dirty(4)], lossy(4)),
    ];
    for (committed, said, end) in cases {
        assert_eq!(end_by(committed, &said), end, "{committed} of {said:?}");
    }
}

/// The member itself was heard before its node came back with less. So its word
/// is known to be of a copy and is none of the two that have to agree.
#[test]
fn a_known_copy_says_nothing_about_the_others() {
    for (is_known, end) in [(false, 6), (true, 7)] {
        let mut s = closing(0);
        let (key, by) = (s.key, s.spare);
        let [a, b, c] = s.members;
        if is_known {
            let answers = s.answers(key, &[(a, tail(true, 7, 0))]);
            s.by(by, Command::Fenced { key, answers }).expect("fenced");
        }
        for node in s.members {
            s.boot(node);
        }
        // The copy has a record that none of the others got.
        let tails = [(a, 6), (b, 5), (c, 7)].map(|(node, end)| (node, tail(true, end, 0)));
        let decide = s.decided(key, &tails);
        s.by(by, decide).expect("decided");
        let decision = s.epoch(key).decision.expect("decided");
        assert_eq!((decision.end, decision.losses), (offset(end), Vec::new()));
    }
}

/// The other member that spoke can run on a copy as well. So the epoch waits for
/// the third, and if that one is gone an operator ends it. Nobody knows then
/// whether more had followed.
#[test]
fn an_operator_ends_what_a_known_copy_and_one_other_leave_open() {
    let mut s = closing(5);
    let (key, by) = (s.key, s.spare);
    let [a, b, c] = s.members;
    s.boot(a);
    s.boot(b);
    let tails = [(a, 3), (b, 8)].map(|(node, end)| (node, tail(true, end, 0)));
    let decide = s.decided(key, &tails);
    let missing = vec![NodeId(c)];
    assert_eq!(
        s.by(by, decide),
        Err(Rejected::IncompleteEvidence { missing })
    );
    let answers = s.answers(key, &tails);
    s.by(by, Command::Fenced { key, answers }).expect("fenced");
    let command = force(&s, None, &[c], 1);
    s.by(by, command).expect("forced");
    let decision = s.epoch(key).decision.expect("decided");
    assert_eq!(
        (decision.end, decision.losses),
        (offset(8), vec![unknown_tail(9)])
    );
}

/// Its answers can overtake each other, and what it says last is that it lacks
/// something. Then it has no part in a clean handoff, which nobody repairs, and
/// it is on record with what it has left.
#[test]
fn a_boot_that_found_damage_is_not_clean_again() {
    for order in [[true, false], [false, true]] {
        let mut s = closing(0);
        let (key, by) = (s.key, s.spare);
        let [a, b, c] = s.members;
        let whole = tail(true, 8, 0);
        for is_clean in order {
            let said = if is_clean { 8 } else { 4 };
            let answers = s.answers(key, &[(a, tail(is_clean, said, 0))]);
            s.by(by, Command::Fenced { key, answers }).expect("true");
        }
        let seal = s.seal_clean(key, &[a, b, c].map(|node| (node, whole.clone())));
        let missing = vec![NodeId(a)];
        assert_eq!(
            s.by(by, seal),
            Err(Rejected::IncompleteEvidence { missing })
        );
        let decide = s.decided(key, &[(b, whole.clone()), (c, whole)]);
        s.by(by, decide).expect("the others have it all");
        let epoch = s.epoch(key);
        let decision = epoch.decision.clone().expect("decided");
        assert_eq!((decision.end, decision.losses), (offset(8), Vec::new()));
        let mut listed = vec![at(a, 1, 4), at(b, 1, 8), at(c, 1, 8)];
        listed.sort_unstable_by_key(|copy| copy.node);
        assert_eq!(decision.sources, listed);
        let mut copies = epoch.copies();
        copies.sort_unstable_by_key(|copy| copy.node);
        assert_eq!(copies, listed);
    }
}

/// The word of the member itself is on record, and its disk is a copy by now.
/// Nobody repairs an epoch after a clean handoff.
#[test]
fn a_clean_handoff_needs_the_whole_epoch_with_everybody_who_answers() {
    for is_on_record in [true, false] {
        let mut s = closing(0);
        let (key, by) = (s.key, s.spare);
        let [a, ..] = s.members;
        if is_on_record {
            let answers = s.answers(key, &[(a, tail(true, 8, 0))]);
            s.by(by, Command::Fenced { key, answers }).expect("fenced");
        }
        s.boot(a);
        let tails = |last| {
            let mut tails = s.members.map(|node| (node, tail(true, 8, 0)));
            tails[0].1 = tail(true, last, 0);
            tails
        };
        let (short, whole) = (tails(7), tails(8));
        let seal = s.seal_clean(key, &short);
        let missing = vec![NodeId(a)];
        assert_eq!(
            s.by(by, seal),
            Err(Rejected::IncompleteEvidence { missing })
        );
        // It ends all the same where the copies are verified.
        let mut other = s.rig.clone();
        let decide = other.decided(key, &short);
        other.by(by, decide).expect("decided");
        let epoch = other.epoch(key);
        assert_eq!(epoch.phase, Phase::Decided);
        assert_eq!(epoch.decision.expect("decided").end, offset(8));

        let seal = s.seal_clean(key, &whole);
        s.by(by, seal).expect("all of them have it");
        assert_eq!(s.epoch(key).phase, Phase::Recovered);
    }
}

/// A cluster that was stopped in order comes back, and nobody has to repair
/// anything, although one had taken a record that the others had not.
#[test]
fn an_epoch_of_later_processes_alone_is_handed_over_clean() {
    let mut s = closing(100);
    let (key, by) = (s.key, s.spare);
    for node in s.members {
        s.boot(node);
    }
    let [a, b, c] = s.members;
    let tails = [(a, 101), (b, 100), (c, 100)].map(|(node, end)| (node, tail(true, end, 0)));
    let seal = s.seal_clean(key, &tails);
    s.by(by, seal).expect("all of them have it");
    let epoch = s.epoch(key);
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(epoch.decision.expect("decided").end, offset(100));
}

/// Then no word gives the end, and what follows it is lost. That is no clean
/// handoff, although each of them is clean and has all that is left.
#[test]
fn a_clean_handoff_loses_nothing() {
    for members in [1, 3] {
        let mut rig = Rig::new(members, 1, 3);
        let key = rig.current();
        rig.reseat(&[], 5).expect("reseat");
        let nodes: Vec<u64> = rig.epoch(key).replicas.iter().map(|r| r.node.0).collect();
        for node in &nodes {
            rig.boot(*node);
        }
        let tails: Vec<_> = nodes.iter().map(|node| (*node, tail(true, 4, 0))).collect();
        let seal = rig.seal_clean(key, &tails);
        let refused = rig.run(seal);
        assert!(
            matches!(refused, Err(Rejected::IncompleteEvidence { .. })),
            "{refused:?}: {:?}",
            rig.epoch(key)
        );
        let decide = rig.decided(key, &tails);
        rig.run(decide).expect("decided");
        let epoch = rig.epoch(key);
        assert_eq!(epoch.phase, Phase::Decided);
        let decision = epoch.decision.expect("decided");
        assert_eq!(
            (decision.end, decision.losses),
            (offset(4), vec![unknown_tail(5)])
        );
    }
}

/// A copy ends before what the member had proved, and that is no contradiction.
/// Whichever is told first, both stay on record.
#[test]
fn what_is_proven_can_be_more_than_a_later_process_has() {
    for first in [0, 1] {
        for is_commit in [true, false] {
            let mut s = closing(0);
            let (key, by) = (s.key, s.spare);
            let [a, b, c] = s.members;
            let (commits, durable) = match is_commit {
                true => (vec![s.commit(key, 5)], Vec::new()),
                false => (Vec::new(), vec![s.durable(key, a, 5)]),
            };
            let boot = s.boot(a).boot_slot;
            let answers = s.answers(key, &[(a, tail(true, 3, 0))]);
            let mut both = [
                Command::Fenced { key, answers },
                Command::AdvanceProven {
                    key,
                    commits,
                    durable,
                },
            ];
            both.rotate_left(first);
            for command in both {
                s.by(by, command).expect("both can be true");
            }
            assert_eq!(reported(&s, a), (tail(true, 3, 0), boot));
            let epoch = s.epoch(key);
            let proven = match is_commit {
                true => epoch.committed_prefix,
                false => epoch.durable[0],
            };
            assert_eq!(proven, offset(5));
            // Of the others one can still be a copy that nobody knows of.
            s.boot(b);
            s.boot(c);
            let decide = s.decided(key, &[(b, tail(true, 8, 0))]);
            let missing = vec![NodeId(c)];
            assert_eq!(
                s.by(by, decide),
                Err(Rejected::IncompleteEvidence { missing })
            );
            let tails = [(b, 8), (c, 9)].map(|(node, end)| (node, tail(true, end, 0)));
            let decide = s.decided(key, &tails);
            s.by(by, decide).expect("two are no known copies");
            assert_eq!(s.epoch(key).decision.expect("decided").end, offset(9));
        }
    }
}

#[test]
fn an_answer_that_is_on_record_changes_nothing() {
    let mut rig = Rig::new(3, 1, 3);
    let key = rig.current();
    rig.reseat(&[], 4).expect("reseat");
    let tails = [(1, tail(false, 6, 4)), (2, tail(false, 5, 4))];
    let from = Some(rig.incarnation(1));
    let command = Command::Fenced {
        key,
        answers: rig.answers(key, &tails),
    };
    // Its time passes, but it is not told anew.
    let told = rig.entry(from, vec![command.clone()]);
    assert_eq!(told.changed.shards, [ShardId(0)]);
    rig.tick(500).expect("ticks");
    let (bytes, before) = (rig.state_bytes(), rig.view());
    let again = rig.entry(from, vec![command]);
    assert_eq!(again.outcomes, told.outcomes);
    assert_eq!(again.changed, Default::default());
    assert_eq!(rig.state_bytes(), bytes);
    assert!(Arc::ptr_eq(&before.shards[0], &rig.view().shards[0]));
}
