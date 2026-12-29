//! What an operator names as destroyed when the cluster is recovered is given
//! up everywhere and for good, and only admins are served to begin with.

use autobus_core::id::Permissions;
use autobus_core::registry::{Decision, Location, Phase, TailReport};

use super::moves::undrain;
use super::retention::{hand_over, members};
use super::rewrite::{plan, recovered};
use super::shut_out::unblock;
use super::voters::promote;
use super::*;
use crate::{Plan, SnapshotError};

const THIRD: GenerationId = GenerationId([0x33; 16]);

/// `rig` in the next generation, with all nodes up that are left.
fn begun(rig: &Rig, plan: &Plan) -> Rig {
    let (mut rig, _) = recovered(rig, plan);
    let view = rig.view();
    let left = view.nodes.iter().filter(|(_, node)| node.state.is_member());
    for (id, _) in left {
        rig.boot(id.0);
    }
    rig
}

/// Those of `rig` that are not in `destroyed`, and vote.
fn others(rig: &Rig, destroyed: &[u64]) -> Vec<u64> {
    let view = rig.view();
    let left = view.nodes.keys().map(|id| id.0);
    left.filter(|id| !destroyed.contains(id)).collect()
}

fn without_nodes(rig: &Rig, destroyed: &[u64]) -> Rig {
    begun(rig, &plan(&others(rig, destroyed), destroyed))
}

fn decision(rig: &Rig, key: EpochKey) -> Decision {
    rig.epoch(key).decision.expect("decided")
}

fn lost_after(end: u64) -> LossRange {
    LossRange::unknown_tail(offset(end + 1)).expect("a tail")
}

#[test]
fn nobody_waits_for_a_destroyed_member() {
    let rig = Rig::new(3, 1, 6);
    let old = rig.current();
    let nodes = members(&rig, old);
    let mut rig = without_nodes(&rig, &nodes[..1]);
    // The others have to report all the same.
    let clean = |at: usize, end| (nodes[at], tail(true, end, 4));
    let command = rig.decided(old, &[clean(1, 9)]);
    let missing = vec![NodeId(nodes[2])];
    let refused = Err(Rejected::IncompleteEvidence { missing });
    assert_eq!(rig.run(command), refused);
    // It can have been the one that had less, and that ended the epoch.
    let command = rig.decided(old, &[clean(1, 9), clean(2, 8)]);
    rig.run(command).expect("decided");
    let decision = decision(&rig, old);
    assert_eq!(
        (decision.end, decision.losses),
        (offset(4), vec![lost_after(4)])
    );
    assert!(rig.epoch(old).evidence.forced.is_empty());
}

/// It had reported before the disaster. Nobody can copy anything from it.
#[test]
fn a_destroyed_member_is_no_source_of_copies() {
    let mut rig = Rig::new(3, 1, 6);
    let old = rig.current();
    let nodes = members(&rig, old);
    rig.reseat(&[], 0).expect("reseat");
    let dirty = |at: usize, end| (nodes[at], tail(false, end, 4));
    let answers = rig.answers(old, &[dirty(0, 9)]);
    rig.run(Command::Fenced { key: old, answers })
        .expect("fenced");
    let mut rig = without_nodes(&rig, &nodes[..1]);
    let command = rig.decided(old, &[dirty(1, 3), dirty(2, 4)]);
    rig.run(command).expect("decided");
    let decision = decision(&rig, old);
    assert_eq!(decision.end, offset(4));
    let mut from: Vec<_> = decision.sources.iter().map(|copy| copy.node.0).collect();
    from.sort_unstable();
    let mut left = nodes[1..].to_vec();
    left.sort_unstable();
    assert_eq!(from, left);
}

#[test]
fn an_epoch_of_which_nobody_is_left_ends_without_a_word() {
    let mut rig = Rig::new(3, 1, 6);
    let old = rig.current();
    let nodes = members(&rig, old);
    super::retention::release(&mut rig, old, 6).expect("noted");
    let proved = rig.epoch(old).committed_prefix;
    let mut rig = without_nodes(&rig, &nodes);
    let command = rig.decided(old, &[]);
    rig.run(command).expect("decided");
    let decision = decision(&rig, old);
    assert_eq!((decision.end, decision.losses.len()), (proved, 1));
}

/// An admin who gives up one more node need not name those again.
#[test]
fn a_forced_end_counts_the_destroyed_nodes_as_gone() {
    let rig = Rig::new(3, 1, 6);
    let old = rig.current();
    let nodes = members(&rig, old);
    let mut rig = without_nodes(&rig, &nodes[..1]);
    let answers = rig.answers(old, &[(nodes[2], tail(true, 8, 4))]);
    rig.run(Command::Fenced { key: old, answers })
        .expect("fenced");
    let command = rig.without(old, &nodes[1..2], Vec::new());
    rig.run(command).expect("forced");
    assert_eq!(decision(&rig, old).end, offset(4));
    let forced = &rig.epoch(old).evidence.forced[0];
    assert_eq!(forced.gone, [rig.incarnation(nodes[1])]);
}

/// `prepare` tells by the version which shards lose something.
#[test]
fn what_only_destroyed_nodes_have_on_record_is_lost_with_them() {
    let mut rig = Rig::new(3, 1, 6);
    let key = rig.current();
    let nodes = members(&rig, key);
    rig.reseat(&[], 0).expect("reseat");
    let short = TailReport {
        beyond: vec![range(6, 6)],
        ..tail(false, 3, 2)
    };
    let tails = [
        (nodes[0], tail(false, 9, 2)),
        (nodes[1], short),
        (nodes[2], tail(false, 3, 2)),
    ];
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    let before = decision(&rig, key);
    assert_eq!((before.version, before.end), (0, offset(9)));

    // Two ranges, and still one new version.
    let without = without_nodes(&rig, &nodes[..1]);
    let after = decision(&without, key);
    let lost = [range(4, 5), range(7, 9)].map(LossRange::bounded);
    let lost = [&lost[..], &before.losses].concat();
    assert_eq!((after.version, after.losses.clone()), (1, lost));
    assert_eq!(after.end, before.end);
    // Nobody has to say it again, and nothing is lost twice.
    let again = Plan {
        generation: THIRD,
        ..plan(&others(&without, &nodes[..1]), &[])
    };
    assert_eq!(decision(&begun(&without, &again), key), after);

    // Somebody else has all that these two hold.
    let without = without_nodes(&rig, &nodes[1..]);
    assert_eq!(decision(&without, key), before);
}

/// The first one is still on record as a holder when the last one goes.
#[test]
fn copies_that_go_one_disaster_after_another_are_lost_with_the_last() {
    let mut rig = Rig::new(3, 1, 6);
    let key = rig.current();
    let nodes = members(&rig, key);
    rig.reseat(&[], 0).expect("reseat");
    let ends = [9, 9, 5];
    let tails: Vec<_> = (0..3)
        .map(|at| (nodes[at], tail(false, ends[at], 2)))
        .collect();
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    let before = decision(&rig, key);
    let first = without_nodes(&rig, &nodes[..1]);
    assert_eq!(decision(&first, key), before);
    let again = Plan {
        generation: THIRD,
        ..plan(&others(&first, &nodes[..2]), &nodes[1..2])
    };
    let after = decision(&begun(&first, &again), key);
    let lost = vec![LossRange::bounded(range(6, 9)), lost_after(9)];
    assert_eq!((after.version, after.losses), (1, lost));
}

/// It is on record as a holder until the epoch is trimmed, and nobody names it
/// as destroyed when the others go.
#[test]
fn copies_of_a_node_that_was_removed_count_for_nothing_after_a_disaster() {
    let mut rig = Rig::new(3, 1, 6);
    let key = rig.current();
    let nodes = members(&rig, key);
    let removed = *nodes.iter().max().expect("three");
    rig.drain(removed, true).expect("drains");
    rig.reseat(&[], 0).expect("reseat");
    let answers: Vec<_> = nodes.iter().map(|node| (*node, tail(true, 9, 9))).collect();
    let command = rig.decided(key, &answers);
    rig.run(command).expect("decided");
    let has = [range(1, 9)];
    let copies = nodes.iter().map(|node| (*node, &has[..]));
    let command = rig.recovered(key, &Vec::from_iter(copies));
    rig.run(command).expect("recovered");
    let left = self::others(&rig, &nodes);
    let votes: Vec<u32> = left.iter().map(|id| *id as u32).collect();
    rig.compare_all();
    rig.hand_votes(&votes);
    rig.remove(removed, true).expect("removed");
    let others: Vec<u64> = nodes.iter().copied().filter(|id| *id != removed).collect();
    let before = decision(&rig, key);

    let one = begun(&rig, &plan(&left, &others[..1]));
    assert_eq!(decision(&one, key), before);
    let mut both = begun(&rig, &plan(&left, &others));
    let after = decision(&both, key);
    assert_eq!((after.version, after.end), (1, before.end));
    assert_eq!(after.losses, [LossRange::bounded(range(1, 9))]);
    // It was named by nobody, and stays what it was.
    let view = both.view();
    assert_eq!(view.nodes[&NodeId(removed)].state, NodeState::Removed);
    assert!(!view.cluster.destroyed.contains(&NodeId(removed)));
    both.boot(left[0]);
}

/// One member was shut out before it could say how far it had the epoch, and
/// the others made their copies without it. Once these are destroyed, only that
/// one can still have the records.
#[test]
fn what_a_blocked_member_may_still_have_is_not_given_up_for_it() {
    let mut rig = Rig::new(3, 1, 7);
    let key = rig.current();
    let nodes = members(&rig, key);
    let (blocked, left) = (nodes[2], &nodes[..2]);
    rig.reseat(&[], 0).expect("reseat");
    let durable = vec![rig.durable(key, blocked, 5)];
    rig.run(Command::AdvanceProven {
        key,
        commits: Vec::new(),
        durable,
    })
    .expect("it had them");
    rig.block(blocked, true).expect("the operator insists");
    let clean = |node| (node, tail(true, 5, 4));
    let answers = rig.answers(key, &[clean(left[0]), clean(left[1])]);
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    let command = rig.without(key, &[blocked], Vec::new());
    rig.run(command).expect("forced");
    let copies = [range(1, 5)];
    let spare = others(&rig, &nodes)[0];
    let holders = [left[0], left[1], spare];
    let command = rig.recovered(key, &holders.map(|node| (node, &copies[..])));
    rig.run(command).expect("copied");
    let before = decision(&rig, key);

    let voters = others(&rig, &[&holders[..], &[blocked]].concat());
    let mut rig = begun(&rig, &plan(&voters, &holders));
    let epoch = rig.epoch(key);
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(epoch.decision, Some(before));
    // Those that are destroyed stay on record.
    let mut may_hold = epoch.may_hold(range(1, 5));
    may_hold.retain(|node| !holders.contains(&node.0));
    assert_eq!(Vec::from_iter(may_hold), [NodeId(blocked)]);
    let changed = rig.view().nodes[&NodeId(blocked)].changed;
    rig.by(voters[0], unblock(blocked, changed))
        .expect("let in");
    rig.boot(blocked);
    let command = rig.repaired(key, &[(blocked, &copies)]);
    rig.by(voters[0], command).expect("it has them");
    let listed = |copy: &Location| (copy.node.0, copy.range) == (blocked, range(1, 5));
    assert!(rig.epoch(key).locations.iter().any(listed));
}

#[test]
fn an_epoch_that_was_handed_over_can_be_lost_as_well() {
    let mut rig = Rig::new(3, 1, 6);
    let key = hand_over(&mut rig, 5);
    let holders = members(&rig, key);
    let before = decision(&rig, key);
    let without = without_nodes(&rig, &holders[1..]);
    assert_eq!(decision(&without, key), before);
    let without = without_nodes(&rig, &holders);
    let after = decision(&without, key);
    let lost = [LossRange::bounded(range(1, 5))];
    assert_eq!((after.version, &after.losses[..]), (1, &lost[..]));
    assert_eq!(without.epoch(key).phase, Phase::Recovered);
}

/// A member that lost it since took it back. The operator has said nothing of
/// that, and somebody can still find a copy.
#[test]
fn what_nobody_has_on_record_is_left_alone() {
    let mut rig = Rig::new(3, 1, 6);
    let key = rig.current();
    let nodes = members(&rig, key);
    rig.reseat(&[], 0).expect("reseat");
    let ends = [9, 5, 5];
    let tails: Vec<_> = (0..3)
        .map(|at| (nodes[at], tail(false, ends[at], 2)))
        .collect();
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    rig.boot(nodes[0]);
    let answers = rig.answers(key, &[(nodes[0], tail(false, 5, 2))]);
    rig.run(Command::Fenced { key, answers }).expect("noted");
    let before = decision(&rig, key);
    let without = without_nodes(&rig, &nodes[..1]);
    assert_eq!(decision(&without, key), before);
}

/// Epochs of both generations are without an end, and each loses another one
/// of its members.
#[test]
fn a_second_disaster_ends_what_the_first_one_left() {
    let rig = Rig::new(3, 1, 7);
    let first = rig.current();
    let gone = members(&rig, first)[0];
    let rig = without_nodes(&rig, &[gone]);
    let second = rig.current();
    let both = members(&rig, second);
    let next = both
        .iter()
        .find(|node| !members(&rig, first).contains(node));
    let next = *next.expect("another node");
    let left = others(&rig, &[gone, next]);
    let again = Plan {
        generation: THIRD,
        ..plan(&left, &[next])
    };
    let mut rig = begun(&rig, &again);
    assert_eq!(
        rig.view().cluster.destroyed,
        [gone, next].map(NodeId).into()
    );
    for key in [first, second] {
        assert!(rig.epoch(key).was_open());
        let names = members(&rig, key).into_iter();
        let tails = names.filter(|node| left.contains(node));
        let tails: Vec<_> = tails.map(|node| (node, tail(true, 8, 4))).collect();
        assert_eq!(tails.len(), 2);
        let command = rig.decided(key, &tails);
        rig.run(command).expect("decided");
        assert_eq!(decision(&rig, key).losses, [lost_after(4)]);
    }
}

/// Every epoch has given it up. If it came back, what it holds would
/// contradict what was told of it.
#[test]
fn a_destroyed_node_never_comes_back() {
    let mut rig = Rig::new(1, 1, 6);
    rig.hand_votes(&[1]);
    rig.block(4, true).expect("blocked");
    rig.block(5, true).expect("blocked");
    rig.finish_all();
    rig.remove(5, true).expect("removed");
    let last = [2, 5].map(|node| rig.incarnation(node));
    let rig = begun(&rig, &plan(&[1, 3], &[2, 5]));
    // The next one names another.
    let again = Plan {
        generation: THIRD,
        ..plan(&[1], &[3])
    };
    let later = begun(&rig, &again);
    for mut rig in [rig, later] {
        let now = rig.view().time_ms;
        let elected = rig.view().cluster.elected;
        let generation = rig.view().active_generation().expect("bootstrapped");
        rig.run(super::admission::token(now + 60_000, 9, Roles::ALL))
            .expect("a token");
        for (node, last) in [2, 5].into_iter().zip(last) {
            let id = NodeId(node);
            let known = rig.view().nodes[&id].clone();
            let mut admit = super::admission::admit_until(now + 60_000, 0, Roles::ALL);
            if let Command::Admit { key, .. } = &mut admit {
                *key = known.key;
            }
            let commands = [
                super::shut_out::unblock(node, known.changed),
                undrain(node, known.changed),
                promote(elected.0, &[node]),
                rig.boot_command(node),
                admit,
                Command::Rebind {
                    generation,
                    node: id,
                    expect: known.replica,
                    operation: [1; 16],
                    last_boot: Some(last),
                },
                Command::NodeGrant {
                    from: last,
                    grant: [1; 16],
                    key: ClientKey([0xab; 32]),
                    seen: rig.applied(),
                },
            ];
            for command in commands {
                rig.run(command.clone()).expect_err("it is out for good");
                let state = rig.view().nodes[&id].state;
                assert_eq!(state, known.state, "{command:?}");
            }
            assert!(!known.state.is_member() && rig.view().is_shut_out(last));
        }
        // That is not so of one that an admin has blocked before.
        rig.unblock(4).expect("let in");
        rig.boot(4);
    }
}

/// An admin had blocked it before, and that says nothing of its disks.
#[test]
fn an_epoch_ends_once_a_blocked_member_is_let_in() {
    let mut rig = Rig::new(3, 1, 6);
    let old = rig.current();
    let nodes = members(&rig, old);
    rig.block(nodes[0], true).expect("blocked");
    let mut rig = begun(&rig, &plan(&others(&rig, &nodes[..1]), &[]));
    let clean = |at: usize| (nodes[at], tail(true, 8, 4));
    let command = rig.decided(old, &[clean(1), clean(2)]);
    let missing = vec![NodeId(nodes[0])];
    let refused = Err(Rejected::IncompleteEvidence { missing });
    assert_eq!(rig.run(command), refused);
    rig.unblock(nodes[0]).expect("let in");
    rig.boot(nodes[0]);
    let command = rig.decided(old, &[clean(0), clean(1), clean(2)]);
    rig.run(command).expect("decided");
    assert_eq!(decision(&rig, old).end, offset(8));
}

/// The state can be older than what admins changed last. So one of them looks
/// at it before anybody else is served.
#[test]
fn only_an_admin_lets_the_clients_in() {
    let mut rig = Rig::new(3, 1, 3);
    let user = ClientKey([0xae; 32]);
    rig.set_key(ADMIN, user, Permissions::READ).expect("set");
    let now = rig.view().time_ms;
    rig.run(super::admission::token(now + 60_000, 9, Roles::ALL))
        .expect("a token");
    let admit = |by, generation| Command::AdmitClients { by, generation };
    // In a cluster that was never recovered they are in.
    assert!(!rig.view().cluster.admins_only);
    let before = rig.view().cluster.clone();
    assert_eq!(rig.run(admit(ADMIN, GENERATION)), Ok(Applied::AdmitClients));
    assert!(Arc::ptr_eq(&rig.view().cluster, &before));
    let mut never = rig.registry.clone();
    never.edit(|state| state.cluster.admins_only = true);
    let refused = Registry::from_snapshot(&never.snapshot()).err();
    let what = "clients kept out without a recovery";
    assert_eq!(refused, Some(SnapshotError::Inconsistent(what)));

    let mut rig = begun(&rig, &plan(&[1, 2, 3], &[]));
    let next = rig.view().active_generation().expect("bootstrapped");
    let is_shut = |rig: &Rig| rig.view().cluster.admins_only;
    assert!(is_shut(&rig) && rig.view().tokens.is_empty());
    assert_eq!(rig.run(admit(user, next)), Err(Rejected::NotPermitted));
    assert_eq!(rig.run(admit(ADMIN, GENERATION)), Err(Rejected::Invalid));
    assert!(is_shut(&rig));
    let mut open = rig.clone();
    for _ in 0..2 {
        assert_eq!(open.run(admit(ADMIN, next)), Ok(Applied::AdmitClients));
        assert!(!is_shut(&open));
    }

    // Whether that was lost with the next disaster or not, an admin has to
    // look again, and what was sent before does not count.
    for rig in [rig, open] {
        let again = Plan {
            generation: THIRD,
            ..plan(&[1, 2, 3], &[])
        };
        let mut rig = begun(&rig, &again);
        assert_eq!(rig.run(admit(ADMIN, next)), Err(Rejected::Invalid));
        assert!(is_shut(&rig));
        rig.run(admit(ADMIN, THIRD)).expect("let in");
        assert!(!is_shut(&rig));
    }
}
