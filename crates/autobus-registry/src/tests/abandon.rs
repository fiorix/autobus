//! Giving up an epoch that nobody can fence, and what its incarnations are
//! told from then on.

use autobus_core::id::{EpochKey, Paths, TokenId};
use autobus_core::range::LossRange;
use autobus_core::registry::{
    Abandoned, Applied, Command, Decision, EpochEvidence, ExpectedState, ForcedLoss, IdHold,
    MemberEvidence, Phase, Rejected, StopEvidence,
};

use super::recovery::twins;
use super::*;

const REASON: &str = "the rack burned";

fn abandon(rig: &Rig, key: EpochKey) -> Command {
    let epoch = rig.epoch(key);
    Command::AbandonEpoch {
        request_id: [7; 16],
        by: ADMIN,
        key,
        sequencer: epoch.sequencer,
        members: epoch.replicas,
        waive_order: true,
        accept_loss: true,
        reason: REASON.to_owned(),
    }
}

/// The parts of an abandonment that tests change.
struct Fields<'a> {
    request_id: &'a mut [u8; 16],
    by: &'a mut ClientKey,
    key: &'a mut EpochKey,
    sequencer: &'a mut Incarnation,
    members: &'a mut Vec<Incarnation>,
    waive_order: &'a mut bool,
    accept_loss: &'a mut bool,
    reason: &'a mut String,
}

fn edited(mut command: Command, edit: impl FnOnce(Fields<'_>)) -> Command {
    let Command::AbandonEpoch {
        request_id,
        by,
        key,
        sequencer,
        members,
        waive_order,
        accept_loss,
        reason,
    } = &mut command
    else {
        panic!("an abandonment");
    };
    edit(Fields {
        request_id,
        by,
        key,
        sequencer,
        members,
        waive_order,
        accept_loss,
        reason,
    });
    command
}

fn everything_lost() -> Vec<LossRange> {
    LossRange::unknown_tail(offset(1)).into_iter().collect()
}

/// The sequencer and the members of `key`, each once and in order.
fn owners(rig: &Rig, key: EpochKey) -> Vec<Incarnation> {
    let epoch = rig.epoch(key);
    let mut owners = epoch.replicas;
    owners.push(epoch.sequencer);
    owners.sort_unstable();
    owners.dedup();
    owners
}

fn wrong(phase: Phase, version: Option<u32>) -> Outcome {
    Err(Rejected::WrongState { phase, version })
}

#[test]
fn an_abandoned_epoch_is_lost_whole_and_its_incarnations_are_banned() {
    let mut rig = Rig::new(3, 1, 7);
    let key = rig.current();
    let banned = owners(&rig, key);
    let nodes: Vec<u64> = banned.iter().map(|owner| owner.node.0).collect();
    let relay = (1..=7).find(|node| !nodes.contains(node)).expect("a spare");
    rig.reseat(&[], 38).expect("reseat");
    let next = rig.current();
    assert!(
        owners(&rig, next)
            .iter()
            .any(|owner| banned.contains(owner)),
        "the next epoch is on some of the same nodes"
    );
    assert_eq!(rig.epoch(key).committed_prefix, offset(38));

    let command = abandon(&rig, key);
    let slot = rig.registry.next_slot();
    let from = rig.incarnation(relay);
    let entry = rig.entry(Some(from), vec![command.clone()]);
    let applied = Ok(Applied::AbandonEpoch {
        banned: banned.clone(),
    });
    assert_eq!(entry.outcomes, std::slice::from_ref(&applied));
    let changed: Vec<u64> = entry.changed.nodes.iter().map(|node| node.0).collect();
    assert_eq!(changed, nodes);

    let epoch = rig.epoch(key);
    assert_eq!(
        (epoch.phase, epoch.recovered),
        (Phase::Recovered, Some(slot))
    );
    let decision = Decision {
        decided_at: slot,
        version: 0,
        end: Offset::ZERO,
        losses: everything_lost(),
        sources: Vec::new(),
        retained_bytes: Some(0),
    };
    assert_eq!(epoch.decision, Some(decision));
    assert_eq!(epoch.committed_prefix, Offset::ZERO);
    assert!(epoch.stopped && epoch.fenced.is_empty() && epoch.locations.is_empty());
    let evidence = EpochEvidence {
        members: vec![MemberEvidence::default(); 3],
        reported_bytes: Some(0),
        stop: Some(StopEvidence::Operator {
            key: ADMIN,
            reason: REASON.to_owned(),
        }),
        abandoned: Some(Abandoned {
            slot,
            by: ADMIN,
            banned: banned.clone(),
            reason: REASON.to_owned(),
        }),
        ..EpochEvidence::default()
    };
    assert_eq!(*epoch.evidence, evidence);
    for (id, node) in rig.view().nodes.iter() {
        let own: Vec<_> = banned.iter().filter(|b| b.node == *id).copied().collect();
        assert_eq!(node.up, own.is_empty(), "{id:?}");
        assert_eq!(node.banned, own);
    }

    // The next epoch was on banned boots as well, so there is another one,
    // and the wait for message IDs begins only when that is recovered.
    let shard = rig.shard();
    let current = shard.current.expect("four nodes are left");
    assert_ne!(current, next);
    assert!(owners(&rig, current).iter().all(|o| !banned.contains(o)));
    assert_eq!(rig.epoch(next).phase, Phase::Closing);
    assert_eq!((shard.id_hold, shard.store_gate), (None, None));

    // The nodes come back, and what they still hold of it counts again.
    for node in &nodes {
        rig.boot(*node);
        assert!(rig.view().nodes[&NodeId(*node)].up);
        assert_eq!(rig.view().nodes[&NodeId(*node)].banned.len(), 1);
    }
    // For the abandoned epoch itself they come too late.
    let members = rig.epoch(key).replicas;
    let tails = members.iter().map(|m| (m.node.0, tail(true, 38, 38)));
    let tails: Vec<_> = tails.collect();
    let before = rig.state_bytes();
    let answers = rig.answers(key, &tails);
    let late = Command::Fenced { key, answers };
    assert_eq!(rig.run(late), wrong(Phase::Recovered, Some(0)));
    assert_eq!(rig.state_bytes(), before);
    let members = rig.epoch(next).replicas;
    let tails = members.iter().map(|m| (m.node.0, tail(true, 0, 0)));
    let tails: Vec<_> = tails.collect();
    let sealed = rig.registry.next_slot();
    let seal = rig.seal_clean(next, &tails);
    rig.run(seal).expect("sealed by later boots");
    let hold = IdHold {
        since: sealed,
        base_ms: None,
        window_ms: rig.epoch(key).dedup_window_ms,
    };
    assert_eq!(rig.shard().id_hold, Some(hold));

    // The same request is answered the same, whoever passes it on and in
    // whatever order it names the members. Another one is not.
    let again = edited(command.clone(), |fields| fields.members.reverse());
    let before = rig.state_bytes();
    for node in 1..=7 {
        assert_eq!(rig.by(node, again.clone()), applied);
    }
    assert_eq!(rig.state_bytes(), before);
    let other = edited(command.clone(), |fields| fields.reason.push('!'));
    assert_eq!(rig.run(other), Err(Rejected::NonceConflict));
    let later = edited(command, |fields| fields.request_id[0] = 8);
    assert_eq!(rig.run(later), wrong(Phase::Recovered, Some(0)));
}

#[test]
fn the_wait_for_ids_begins_at_once_if_nothing_else_is_unresolved() {
    let mut rig = Rig::new(1, 1, 2);
    let key = rig.current();
    let gone = rig.epoch(key).sequencer.node.0;
    rig.down(gone).expect("superseded");
    let command = abandon(&rig, key);
    let slot = rig.registry.next_slot();
    rig.by(3 - gone, command).expect("abandoned");
    let shard = rig.shard();
    let hold = shard.id_hold.expect("a wait");
    let window_ms = rig.epoch(key).dedup_window_ms;
    assert_eq!((hold.since, hold.window_ms), (slot, window_ms));
    assert_eq!((shard.store_gate, shard.write_cap), (Some(slot), None));
    assert_eq!(shard.epochs.len(), 2, "the next epoch goes on");
}

#[test]
fn an_abandonment_needs_the_exact_owners_and_both_waivers() {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let open = edited(abandon(&rig, key), |fields| fields.request_id[0] = 1);
    assert_eq!(rig.run(open), wrong(Phase::Open, None));
    rig.reseat(&[], 0).expect("reseat");

    let good = abandon(&rig, key);
    let [a, b, c] = rig.epoch(key).replicas[..] else {
        panic!("three replicas");
    };
    let sequencer = rig.epoch(key).sequencer;
    let spare = (1..=4).map(|node| rig.incarnation(node));
    let spare = spare.into_iter().find(|i| ![a, b, c].contains(i));
    let spare = spare.expect("a spare");
    let later = Incarnation {
        boot_slot: rig.applied(),
        ..b
    };
    let stranger = Err(Rejected::NotMember { node: spare.node });
    let missing = |node| {
        Err(Rejected::IncompleteEvidence {
            missing: vec![node],
        })
    };
    type Edit<'a> = Box<dyn Fn(Fields<'_>) + 'a>;
    let bad: Vec<(Outcome, Edit<'_>)> = vec![
        (
            Err(Rejected::NotPermitted),
            Box::new(|f| *f.by = ClientKey([3; 32])),
        ),
        (Err(Rejected::Invalid), Box::new(|f| *f.waive_order = false)),
        (Err(Rejected::Invalid), Box::new(|f| *f.accept_loss = false)),
        (
            Err(Rejected::Invalid),
            Box::new(|f| *f.reason = "x".repeat(1_025)),
        ),
        (
            Err(Rejected::UnknownEpoch),
            Box::new(|f| f.key.generation = GenerationId([9; 16])),
        ),
        (
            Err(Rejected::Invalid),
            Box::new(|f| f.sequencer.boot_slot = later.boot_slot),
        ),
        (stranger.clone(), Box::new(|f| *f.sequencer = spare)),
        (stranger.clone(), Box::new(|f| f.members[1] = spare)),
        (stranger, Box::new(|f| f.members.push(spare))),
        (
            Err(Rejected::NotMember { node: b.node }),
            Box::new(|f| f.members[1] = later),
        ),
        (Err(Rejected::Invalid), Box::new(|f| f.members.push(b))),
        (missing(b.node), Box::new(|f| f.members.retain(|m| *m != b))),
    ];
    for (index, (refusal, edit)) in bad.into_iter().enumerate() {
        let command = edited(good.clone(), edit);
        assert_eq!(rig.run(command), refusal, "edit {index}");
    }
    // None of them has used the request up.
    let mut banned = vec![a, b, c, sequencer];
    banned.sort_unstable();
    banned.dedup();
    assert_eq!(rig.run(good), Ok(Applied::AbandonEpoch { banned }));
}

#[test]
fn only_a_stop_that_an_operator_confirms_needs_a_reason() {
    for reason in [String::new(), "x".repeat(1_024)] {
        let (mut rig, x, y) = twins();
        let command = edited(abandon(&rig, x), |f| f.reason.clone_from(&reason));
        rig.run(command).expect("abandoned");
        // What the operator said is on record as it was said.
        let evidence = rig.epoch(x).evidence;
        let stated = evidence.abandoned.as_ref().map(|a| &a.reason);
        assert_eq!(stated, Some(&reason));
        let operator = StopEvidence::Operator {
            key: ADMIN,
            reason: reason.clone(),
        };
        assert_eq!(evidence.stop, Some(operator.clone()));

        rig.boot(1);
        let stop = Command::StopSequencer {
            key: y,
            sequencer: rig.epoch(y).sequencer,
            evidence: operator,
        };
        let expected = if reason.is_empty() {
            Err(Rejected::Invalid)
        } else {
            Ok(Applied::StopSequencer)
        };
        assert_eq!(rig.run(stop), expected);
    }
}

#[test]
fn one_fence_is_enough_to_refuse_an_abandonment() {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let members: Vec<u64> = rig.epoch(key).replicas.iter().map(|r| r.node.0).collect();
    rig.reseat(&[], 0).expect("reseat");
    let command = abandon(&rig, key);
    // The fence alone, without a word on the tail.
    let answers = vec![rig.answer(key, members[1], None)];
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    assert_eq!(rig.run(command.clone()), wrong(Phase::Fenced, None));

    // Then an end can be forced.
    let answers = rig.answers(key, &[(members[1], tail(false, 6, 0))]);
    let gone = [members[0], members[2]].map(|node| rig.incarnation(node));
    let force = rig.review(Command::ForceEnd {
        request_id: [8; 16],
        by: ADMIN,
        key,
        expect: ExpectedState {
            phase: Phase::Fenced,
            version: None,
        },
        range: None,
        reviewed: None,
        gone: gone.to_vec(),
        answers,
        accept_loss: true,
        reason: REASON.to_owned(),
    });
    rig.run(force).expect("forced");
    assert_eq!(rig.run(command.clone()), wrong(Phase::Decided, Some(0)));
    let whole = [range(1, 6)];
    let stop = rig.stop(key, 0);
    rig.run(stop).expect("stopped");
    let holders: Vec<_> = members.iter().map(|node| (*node, &whole[..])).collect();
    let recovered = rig.recovered(key, &holders);
    rig.run(recovered).expect("recovered");
    assert_eq!(rig.run(command), wrong(Phase::Recovered, Some(0)));
    assert!(rig.view().nodes.values().all(|node| node.banned.is_empty()));
}

/// `x` is abandoned and `y`, on the same three nodes, waits for its end.
/// The node that speaks and the sequencer's have booted again, the third
/// one has not.
struct Aftermath {
    rig: Rig,
    x: EpochKey,
    y: EpochKey,
    speaker: u64,
    sequencer: u64,
    silent: u64,
    /// The banned boots, by node.
    old: Vec<Incarnation>,
}

fn aftermath(prepare: impl FnOnce(&mut Rig, EpochKey, [u64; 3])) -> Aftermath {
    let (mut rig, x, y) = twins();
    let sequencer = rig.epoch(x).sequencer.node.0;
    let others: Vec<u64> = (1..=3).filter(|node| *node != sequencer).collect();
    let (speaker, silent) = (others[0], others[1]);
    let old: Vec<_> = (1..=3).map(|node| rig.incarnation(node)).collect();
    assert_eq!(owners(&rig, y), old);
    prepare(&mut rig, y, [speaker, sequencer, silent]);
    let command = abandon(&rig, x);
    // The relay is one of those that it bans.
    rig.by(speaker, command).expect("abandoned");
    assert!(
        rig.view()
            .shards
            .iter()
            .all(|shard| shard.current.is_none())
    );
    rig.boot(speaker);
    Aftermath {
        rig,
        x,
        y,
        speaker,
        sequencer,
        silent,
        old,
    }
}

#[test]
fn nothing_is_taken_from_a_banned_incarnation() {
    const REFUSED: Outcome = Err(Rejected::NotPermitted);
    let Aftermath {
        mut rig,
        x,
        y,
        speaker,
        sequencer,
        silent,
        old,
    } = aftermath(|_, _, _| {});
    let boot = |node: u64| old[node as usize - 1];
    let said = |rig: &Rig, node: u64, tail| {
        let mut answer = rig.answer(y, node, Some(tail));
        answer.fence.answered_by = boot(node);
        answer
    };
    let command_before = rig.state_bytes();

    // Its own proposals, whatever they ask for.
    let from = Some(boot(silent));
    let base_seq = rig.view().tick_seq;
    let answers = vec![said(&rig, silent, tail(true, 5, 0))];
    let token = Command::TokenCreate {
        by: ADMIN,
        token: TokenId([7; 16]),
        secret_sha256: [8; 32],
        expires_ms: 600_000,
        uses: 1,
        roles: Roles::ALL,
    };
    let (target, seq) = (rig.incarnation(speaker), 1);
    for command in [
        Command::Tick {
            base_seq,
            delta_ms: 10,
        },
        Command::Down {
            incarnation: boot(silent),
        },
        Command::Fenced { key: y, answers },
        Command::Suspect {
            target,
            seq,
            failed: Paths::PROBE,
        },
        Command::Unsuspect { target, seq },
        token,
    ] {
        assert_eq!(rig.apply(from, command.clone()), REFUSED, "{command:?}");
    }

    // Its word that another node passes on. It makes no difference whether
    // the node has booted again.
    for node in 1..=3 {
        let answers = vec![said(&rig, node, tail(true, 5, 0))];
        let durable = vec![rig.durable(y, node, 5)];
        for command in [
            Command::Fenced {
                key: y,
                answers: answers.clone(),
            },
            Command::Decided {
                key: y,
                answers,
                commits: Vec::new(),
                durable: Vec::new(),
            },
            Command::AdvanceProven {
                key: y,
                commits: Vec::new(),
                durable,
            },
        ] {
            assert_eq!(rig.by(speaker, command.clone()), REFUSED, "{command:?}");
        }
    }
    let commits = vec![rig.commit(y, 5)];
    let seal = Command::SealClean {
        key: y,
        answers: (1..=3).map(|n| said(&rig, n, tail(true, 5, 0))).collect(),
        commits: Vec::new(),
    };
    let exited = |attested_by| Command::StopSequencer {
        key: y,
        sequencer: boot(sequencer),
        evidence: StopEvidence::ProcessExited { attested_by },
    };
    for command in [
        Command::AdvanceProven {
            key: y,
            commits,
            durable: Vec::new(),
        },
        seal,
        rig.stop(y, 5),
        rig.stop(x, 5),
        exited(boot(sequencer)),
        // Nor does anybody have to say whether it is silent.
        Command::Suspect {
            target: boot(silent),
            seq,
            failed: Paths::PROBE,
        },
        Command::Unsuspect {
            target: boot(silent),
            seq,
        },
    ] {
        assert_eq!(rig.by(speaker, command.clone()), REFUSED, "{command:?}");
    }
    // The answers for the abandoned epoch itself come too late for anybody.
    let mut late = rig.answer(x, silent, Some(tail(true, 5, 0)));
    late.fence.answered_by = boot(silent);
    let late = Command::Fenced {
        key: x,
        answers: vec![late],
    };
    assert_eq!(rig.by(speaker, late), wrong(Phase::Recovered, Some(0)));

    // The process cannot learn from a repeat of its boot that it runs.
    let state = rig.registry.state().expect("state");
    let current = state.nodes[&NodeId(silent)].boot.clone().expect("booted");
    let repeat = Command::Boot {
        generation: GENERATION,
        node: NodeId(silent),
        expected_prev: current.expected_prev,
        nonce: current.nonce,
        binary_version: current.binary_version,
        max_cluster_version: current.max_cluster_version,
    };
    assert_eq!(rig.apply(None, repeat), REFUSED);
    assert_eq!(rig.state_bytes(), command_before);

    // Later boots of the same nodes are heard.
    let second = rig.boot(sequencer);
    rig.by(speaker, exited(second)).expect("the exit");
    let tails = [(speaker, tail(true, 6, 0)), (sequencer, tail(true, 6, 0))];
    let command = rig.decided(y, &tails);
    rig.by(speaker, command).expect("decided");
    let epoch = rig.epoch(y);
    let heard = epoch.evidence_of(NodeId(sequencer)).expect("on record");
    assert_eq!(heard.reported_by, Some(second.boot_slot));
    let whole = [range(1, 6)];
    let nodes = [speaker, sequencer, silent].map(|node| (node, &whole[..]));
    for command in [rig.recovered(y, &nodes), rig.repaired(y, &nodes)] {
        assert_eq!(rig.by(speaker, command), REFUSED, "a copy of a banned boot");
    }
    rig.boot(silent);
    let command = rig.recovered(y, &nodes);
    rig.by(speaker, command).expect("recovered");
}

#[test]
fn a_banned_boot_tells_of_no_copy_and_an_abandoned_epoch_takes_none() {
    let Aftermath {
        mut rig,
        x,
        y,
        speaker,
        silent,
        ..
    } = aftermath(|rig, y, [speaker, sequencer, silent]| {
        let clean = |node| (node, tail(true, 6, 0));
        let command = rig.decided(y, &[clean(speaker), clean(sequencer)]);
        rig.run(command).expect("decided");
        let proved = Command::AdvanceProven {
            key: y,
            commits: vec![rig.commit(y, 6)],
            durable: vec![rig.durable(y, silent, 6)],
        };
        rig.run(proved).expect("no contradiction");
        // It has lost the fifth record since.
        let mut holed = tail(false, 4, 0);
        holed.beyond = vec![range(6, 6)];
        holed.unavailable = vec![range(5, 5)];
        let answers = rig.answers(y, &[(silent, holed)]);
        let command = Command::Fenced { key: y, answers };
        rig.run(command).expect("on record");
    });
    let command = rig.recovered(y, &[]);
    rig.by(speaker, command).expect("nobody owes a copy");
    let listed = |rig: &Rig| {
        let copies = rig.epoch(y).locations.into_iter();
        let own = copies.filter(|copy| copy.node == NodeId(silent));
        own.map(|copy| copy.range).collect::<Vec<_>>()
    };
    assert_eq!(listed(&rig), [range(1, 4), range(6, 6)]);

    // The copy that it got is taken from its next boot.
    let fifth = [range(5, 5)];
    let told = rig.repaired(y, &[(silent, &fifth)]);
    assert_eq!(rig.by(speaker, told), Err(Rejected::NotPermitted));
    rig.boot(silent);
    let told = rig.repaired(y, &[(silent, &fifth)]);
    assert_eq!(rig.by(speaker, told), Ok(Applied::Repaired));
    assert_eq!(listed(&rig), [range(1, 6)]);

    // Nothing of the epoch that was given up is retained, whoever has it.
    let before = rig.state_bytes();
    let told = rig.repaired(x, &[(silent, &fifth)]);
    let node = NodeId(silent);
    let refused = Err(Rejected::Contradiction { node });
    assert_eq!(rig.by(speaker, told), refused);
    assert_eq!(rig.state_bytes(), before);
}

#[test]
fn what_a_banned_incarnation_said_before_stays_on_record() {
    let mut said = Vec::new();
    let Aftermath {
        mut rig,
        y,
        speaker,
        sequencer,
        silent,
        old,
        ..
    } = aftermath(|rig, y, [_, _, silent]| {
        let answers = rig.answers(y, &[(silent, tail(false, 9, 0))]);
        said.clone_from(&answers);
        rig.run(Command::Fenced { key: y, answers })
            .expect("fenced");
    });
    let evidence = rig.epoch(y);
    let evidence = evidence.evidence_of(NodeId(silent)).expect("a member");
    assert_eq!(evidence.fence, Some(said[0].fence));
    assert_eq!(evidence.tail, said[0].tail);

    // Its boot is the last one of its node, so it can be named as gone. An
    // answer of another banned one counts here as little as elsewhere.
    let force = |answers, gone: &[u64]| Command::ForceEnd {
        request_id: [8; 16],
        by: ADMIN,
        key: y,
        expect: ExpectedState {
            phase: Phase::Fenced,
            version: None,
        },
        range: None,
        reviewed: None,
        gone: gone.iter().map(|n| old[*n as usize - 1]).collect(),
        answers,
        accept_loss: true,
        reason: REASON.to_owned(),
    };
    let own = (speaker, tail(false, 4, 0));
    let answers = rig.answers(y, &[own.clone(), (sequencer, tail(false, 5, 0))]);
    let command = rig.review(force(answers, &[silent]));
    assert_eq!(rig.by(speaker, command), Err(Rejected::NotPermitted));
    let answers = rig.answers(y, &[own]);
    let command = rig.review(force(answers, &[sequencer, silent]));
    rig.by(speaker, command).expect("forced");
    assert_eq!(rig.epoch(y).decision.expect("decided").end, offset(4));
}

#[test]
fn a_banned_incarnation_attests_no_exit_even_if_the_stop_is_on_record() {
    let Aftermath {
        mut rig,
        y,
        speaker,
        sequencer,
        old,
        ..
    } = aftermath(|rig, y, _| {
        let stop = Command::StopSequencer {
            key: y,
            sequencer: rig.epoch(y).sequencer,
            evidence: StopEvidence::Operator {
                key: ADMIN,
                reason: REASON.to_owned(),
            },
        };
        rig.run(stop).expect("stopped");
    });
    let stopped = rig.epoch(y).evidence.stop.clone();
    let assigned = rig.epoch(y).sequencer;
    let exited = |attested_by| Command::StopSequencer {
        key: y,
        sequencer: assigned,
        evidence: StopEvidence::ProcessExited { attested_by },
    };
    let banned = old[sequencer as usize - 1];
    assert_eq!(rig.by(speaker, exited(banned)), Err(Rejected::NotPermitted));
    // A later boot is heard, and its word stays good when the next one has
    // taken its place.
    let later = rig.boot(sequencer);
    let recorded = Ok(Applied::StopSequencer);
    assert_eq!(rig.by(speaker, exited(later)), recorded);
    rig.boot(sequencer);
    assert_eq!(rig.by(speaker, exited(later)), recorded);
    assert_eq!(rig.epoch(y).evidence.stop, stopped);
}

#[test]
fn a_stop_from_before_an_abandonment_stays_on_record() {
    let (mut rig, x, _) = twins();
    let stop = rig.stop(x, 5);
    rig.run(stop).expect("stopped");
    let before = rig.epoch(x).evidence.stop.clone();
    assert!(matches!(before, Some(StopEvidence::Stopped { .. })));
    let command = abandon(&rig, x);
    rig.run(command).expect("abandoned");
    let epoch = rig.epoch(x);
    assert_eq!(epoch.evidence.stop, before);
    assert_eq!(epoch.decision.expect("decided").end, Offset::ZERO);
}

#[test]
fn an_abandonment_and_a_forced_end_share_their_request_ids() {
    let (mut rig, x, y) = twins();
    let first = abandon(&rig, x);
    let second = edited(abandon(&rig, y), |fields| fields.request_id[0] = 9);
    let id = |command: &Command| match command {
        Command::AbandonEpoch { request_id, .. } => *request_id,
        _ => panic!("an abandonment"),
    };
    rig.run(first.clone()).expect("abandoned");
    rig.boot(1);
    let force = Command::ForceEnd {
        request_id: id(&first),
        by: ADMIN,
        key: y,
        expect: ExpectedState {
            phase: Phase::Closing,
            version: None,
        },
        range: None,
        reviewed: None,
        gone: Vec::new(),
        answers: Vec::new(),
        accept_loss: true,
        reason: REASON.to_owned(),
    };
    assert_eq!(rig.run(force), Err(Rejected::NonceConflict));
    // The same boots can be banned with a second epoch that they held.
    let banned = owners(&rig, y);
    assert_eq!(rig.run(second), Ok(Applied::AbandonEpoch { banned }));
    let nodes = rig.view().nodes.clone();
    assert!(nodes.values().all(|node| node.banned.len() == 1));
    assert!(nodes[&NodeId(1)].up, "its later boot is not concerned");
}

#[test]
fn the_view_shows_everything_that_was_recorded_of_an_epoch() {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let epoch = rig.epoch(key);
    assert_eq!(epoch.evidence.members, vec![MemberEvidence::default(); 3]);
    let sequencer = epoch.sequencer;
    let reseat = Command::Reseat {
        key,
        sequencer,
        timed_out: Vec::new(),
        committed: offset(2),
        durable: Vec::new(),
        unreleased_bytes: 900,
    };
    rig.apply(Some(sequencer), reseat).expect("reseat");
    let [a, b, c] = [0, 1, 2].map(|index| epoch.replicas[index].node.0);
    // One member answers after a restart.
    let later = rig.boot(b);

    let mut damaged = tail(false, 5, 2);
    damaged.beyond = vec![range(7, 8)];
    damaged.unavailable = vec![range(6, 6)];
    let fenced = rig.answer(key, b, None);
    assert_eq!(fenced.fence.answered_by, later);
    let answers = vec![fenced.clone()];
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    let decided_at = rig.registry.next_slot();
    let mut answers = rig.answers(
        key,
        &[(a, damaged), (b, tail(false, 4, 2)), (c, tail(false, 3, 0))],
    );
    rig.run(Command::Decided {
        key,
        answers: answers.clone(),
        commits: Vec::new(),
        durable: Vec::new(),
    })
    .expect("decided");
    // The first fence of a member is the one that counts.
    answers[1].fence = fenced.fence;
    let exited = StopEvidence::Operator {
        key: ADMIN,
        reason: "powered off".to_owned(),
    };
    rig.run(Command::StopSequencer {
        key,
        sequencer,
        evidence: exited.clone(),
    })
    .expect("confirmed");
    let stop = rig.stop(key, 4);
    rig.run(stop).expect("its own receipt");
    let whole = [range(1, 5), range(7, 8)];
    let command = rig.recovered(key, &[a, b, c].map(|node| (node, &whole[..])));
    rig.run(command.clone()).expect("recovered");
    let Command::Recovered { mut receipts, .. } = command else {
        panic!("a recovery");
    };
    receipts.sort_by_key(|receipt| receipt.holder);
    assert!(receipts.iter().all(|r| r.decided_at == decided_at));

    let mut gone: Vec<_> = (1..=4).map(|node| rig.incarnation(node)).collect();
    let slot = rig.registry.next_slot();
    rig.run(Command::ForceEnd {
        request_id: [8; 16],
        by: ADMIN,
        key,
        expect: ExpectedState {
            phase: Phase::Recovered,
            version: Some(0),
        },
        range: Some(range(4, 5)),
        reviewed: None,
        gone: gone.iter().rev().copied().collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: REASON.to_owned(),
    })
    .expect("forced");
    gone.sort_unstable();

    let members = answers.into_iter().map(|answer| MemberEvidence {
        reported_by: answer
            .tail
            .as_ref()
            .map(|_| answer.fence.answered_by.boot_slot),
        fence: Some(answer.fence),
        tail: answer.tail,
    });
    let expected = EpochEvidence {
        members: members.collect(),
        reported_bytes: Some(900),
        stop: Some(exited),
        final_commit: Some(offset(4)),
        receipts,
        forced: vec![ForcedLoss {
            slot,
            by: ADMIN,
            range: Some(range(4, 5)),
            gone,
            reason: REASON.to_owned(),
        }],
        abandoned: None,
    };
    assert_eq!(*rig.epoch(key).evidence, expected);
}
