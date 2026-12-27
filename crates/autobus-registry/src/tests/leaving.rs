//! Voters that leave, changes that are called off, and who holds what was
//! decided before the present voters.

use std::time::Duration;

use autobus_core::id::{NodeId, Paths, ReplicaId, Slot};
use autobus_core::registry::{Applied, Command, Concern, RegistryClient, RegistryEvent, Rejected};
use autobus_core::wire::RegistryMessage;

use super::cluster::{Cluster, LONG, cluster};
use super::voters::{
    FIRST, SECOND, change, decided_change, has_mark, hold_change, ids, marked, promote, rig, settle,
};
use super::*;
use crate::machine::ApplyError;
use crate::testing::network::Weather;
use crate::voters::{Decided, LEAD_TIME, most_hold_all};

pub(super) fn demote(expect: u64, node: u64) -> Command {
    Command::Demote {
        by: ADMIN,
        expect: Slot(expect),
        node: NodeId(node),
    }
}

pub(super) fn cancel(requested: Slot) -> Command {
    Command::CancelVoters {
        by: ADMIN,
        requested,
    }
}

impl Rig {
    /// Applies slots with nothing in them, of which the next one decides
    /// `voters`, until those begin. Returns the slot that they begin with.
    pub(super) fn decide(&mut self, voters: &[u32]) -> Slot {
        let slot = self.registry.next_slot();
        let from = Slot(slot.0 + LEAD_TIME);
        let decided = Decided {
            voters: ids(voters),
            from,
        };
        let entry = self.registry.apply_decided(slot, Some(&decided), &[]);
        entry.expect("somebody asked for it");
        while self.registry.next_slot() <= from {
            let slot = self.registry.next_slot();
            self.registry.apply_slot(slot, &[]).expect("next");
            let state = self.registry.state().expect("a cluster");
            state.check(slot).expect("invariants hold");
        }
        self.restored = Registry::from_snapshot(&self.registry.snapshot()).expect("restores");
        self.compare_past();
        self.past.push(self.registry.clone());
        from
    }

    fn voters(&self) -> Vec<ReplicaId> {
        self.view().cluster.voters.clone()
    }
}

#[test]
fn a_voter_leaves_only_if_a_majority_of_the_others_is_up() {
    let mut rig = rig(3, 4);
    let mut stranger = demote(0, 3);
    if let Command::Demote { by, .. } = &mut stranger {
        *by = ClientKey([0; 32]);
    }
    assert_eq!(rig.run(stranger), Err(Rejected::NotPermitted));
    let current = Slot(0);
    assert_eq!(rig.run(demote(1, 3)), Err(Rejected::Changed { current }));
    assert_eq!(rig.run(demote(0, 9)), Err(Rejected::UnknownNode));
    assert_eq!(rig.run(demote(0, 4)), Err(Rejected::Invalid), "no vote");

    rig.down(2).expect("down");
    let concerns = vec![Concern::NoMajority { left: 1, need: 2 }];
    assert_eq!(rig.run(demote(0, 3)), Err(Rejected::Unsafe { concerns }));
    assert_eq!(rig.view().cluster.change, None);
    // The one that is down can leave.
    let requested = rig.registry.next_slot();
    let voters = ids(&[1, 3]);
    let outcome = rig.run(demote(0, 2));
    assert_eq!(outcome, Ok(Applied::Demote { voters }));
    let change = rig.view().cluster.change.clone().expect("recorded");
    assert_eq!((change.requested, change.effective), (requested, None));
    assert_eq!((change.voters, change.cancelled), (ids(&[1, 3]), false));
    for next in [demote(0, 2), demote(0, 3), promote(0, &[4])] {
        assert_eq!(rig.run(next), Err(Rejected::ChangePending));
    }

    // Down to the last one, which stays.
    let from = rig.decide(&[1, 3]);
    assert_eq!(
        (rig.voters(), rig.view().cluster.change.is_none()),
        (ids(&[1, 3]), true)
    );
    assert_eq!(
        rig.run(demote(0, 2)),
        Err(Rejected::Changed { current: from })
    );
    assert_eq!(rig.run(demote(from.0, 2)), Err(Rejected::Invalid));
    rig.run(demote(from.0, 1)).expect("recorded");
    let from = rig.decide(&[3]);
    assert_eq!(rig.voters(), ids(&[3]));
    assert_eq!(rig.run(demote(from.0, 3)), Err(Rejected::Invalid));
    // From there it grows as it did in the beginning.
    rig.boot(2);
    rig.run(promote(from.0, &[1, 2])).expect("recorded");
}

#[test]
fn a_change_that_is_called_off_ends_as_consensus_says() {
    // What was asked for, and what the voters are if consensus has it so.
    let cases: [(Command, &[u32]); 2] =
        [(promote(0, &[4]), &[1, 2, 3, 4]), (demote(0, 3), &[1, 2])];
    for (asked, target) in cases {
        for (decided, is_off) in [(&[1, 2, 3][..], true), (target, false)] {
            let mut rig = rig(3, 4);
            let requested = rig.registry.next_slot();
            let nothing = Err(Rejected::Changed { current: Slot(0) });
            assert_eq!(rig.run(cancel(requested)), nothing, "none is recorded");
            let requested = rig.registry.next_slot();
            rig.run(asked.clone()).expect("recorded");
            assert_eq!(rig.run(cancel(Slot(requested.0 - 1))), nothing);

            // Nobody else decides that nothing changes.
            let mut early = rig.clone();
            let slot = early.registry.next_slot();
            let none = Decided {
                voters: ids(&[1, 2, 3]),
                from: Slot(slot.0 + LEAD_TIME),
            };
            let early = early.registry.apply_decided(slot, Some(&none), &[]);
            assert_eq!(early.expect_err("not asked for"), ApplyError::UnknownVoters);

            assert_eq!(rig.run(cancel(requested)), Ok(Applied::CancelVoters));
            let before = rig.state_bytes();
            assert_eq!(rig.run(cancel(requested)), Ok(Applied::CancelVoters));
            assert_eq!(rig.state_bytes(), before);
            let change = rig.view().cluster.change.clone().expect("recorded");
            assert_eq!((change.cancelled, change.effective), (true, None));
            assert_eq!(change.voters, ids(target));
            assert_eq!(rig.run(promote(0, &[4])), Err(Rejected::ChangePending));

            let mut decides = rig.clone();
            let from = decides.decide(decided);
            assert_eq!(decides.voters(), ids(decided));
            let cluster = decides.view().cluster.clone();
            assert_eq!((cluster.elected, &cluster.change), (from, &None));
            // Copies of all that was asked for so far come too late, also
            // when the voters are the same ones again.
            let late = Err(Rejected::Changed { current: from });
            assert_eq!(decides.run(asked.clone()), late, "{is_off}");
            assert_eq!(decides.run(cancel(requested)), late, "{is_off}");
        }
    }
}

#[test]
fn a_change_that_is_decided_cannot_be_called_off() {
    let mut rig = rig(3, 4);
    let requested = rig.registry.next_slot();
    rig.run(promote(0, &[4])).expect("recorded");
    let mut called_off = rig.clone();
    called_off.run(cancel(requested)).expect("noted");
    for (rig, outcome) in [
        (&mut rig, Err(Rejected::ChangePending)),
        // The same word once more, and it is known how that ended.
        (&mut called_off, Ok(Applied::CancelVoters)),
    ] {
        let slot = rig.registry.next_slot();
        let decided = Decided {
            voters: ids(&[1, 2, 3, 4]),
            from: Slot(slot.0 + LEAD_TIME),
        };
        let entry = rig.registry.apply_decided(slot, Some(&decided), &[]);
        entry.expect("asked for");
        rig.restored = rig.registry.clone();
        let before = rig.state_bytes();
        assert_eq!(rig.run(cancel(requested)), outcome);
        assert_eq!(rig.state_bytes(), before);
        let change = rig.view().cluster.change.clone().expect("recorded");
        assert_eq!(change.effective, Some(decided.from));
        assert_eq!(change.voters, decided.voters);
    }
}

#[test]
fn what_a_former_voter_reported_counts_no_more() {
    let mut rig = rig(3, 4);
    let target = rig.incarnation(4);
    let suspect = |seq| Command::Suspect {
        target,
        seq,
        failed: Paths::PROBE,
    };
    rig.by(1, suspect(1)).expect("reported");
    rig.by(3, suspect(7)).expect("reported");
    assert!(!rig.view().nodes[&NodeId(4)].up);
    rig.run(demote(0, 3)).expect("recorded");
    let from = rig.decide(&[1, 2]);
    // One of two is no majority.
    let node = rig.view().nodes[&NodeId(4)].clone();
    assert!(node.up);
    assert_eq!(node.suspected_by.keys().collect::<Vec<_>>(), [&NodeId(1)]);
    assert_eq!(rig.by(3, suspect(8)), Err(Rejected::NotPermitted));

    // Once it votes again it begins where it was, with nothing reported.
    rig.run(promote(from.0, &[3])).expect("recorded");
    rig.decide(&[1, 2, 3]);
    let node = rig.view().nodes[&NodeId(4)].clone();
    assert!(node.up && !node.suspected_by.contains_key(&NodeId(3)));
    assert_eq!(rig.by(3, suspect(7)), Err(Rejected::StaleReport { seq: 7 }));
    rig.by(3, suspect(8)).expect("reported");
    assert!(!rig.view().nodes[&NodeId(4)].up);
}

/// Lets `seconds` pass, in which whoever leads advances the time, as a node
/// has it.
pub(super) fn go_on(network: &mut Cluster, seconds: u32) {
    for _ in 0..seconds {
        for node in network.up() {
            if network.leads(node) {
                let tick = network.tick(node);
                network.send(node, tick);
            }
        }
        network.pass(SECOND);
    }
}

/// The same until the voters are `voters` at `node` and nothing is about to
/// change them. Registry time may stand still for no longer than it takes
/// to find another leader.
fn go_on_until(network: &mut Cluster, node: NodeId, voters: &[u32]) {
    let mut still = 0;
    for _ in 0..90 {
        let cluster = network.view(node).cluster.clone();
        if cluster.voters == ids(voters) && cluster.change.is_none() {
            return;
        }
        let before = network.view(node).time_ms;
        go_on(network, 1);
        still = if network.view(node).time_ms == before {
            still + 1
        } else {
            0
        };
        assert!(still < 15, "the time stands still at {node}");
    }
    panic!("{node}: {:?}", network.view(node).cluster);
}

fn leaders(network: &mut Cluster) -> Vec<NodeId> {
    let up = network.up().into_iter();
    up.filter(|node| network.leads(*node)).collect()
}

/// Asks for `node` to vote no longer, through `asks`.
fn ask_to_leave(network: &mut Cluster, asks: NodeId, node: NodeId) -> Slot {
    network.catch_up(asks);
    let expect = network.view(asks).cluster.elected;
    let outcome = network.submit(asks, demote(expect.0, node.0));
    assert!(matches!(outcome, Ok(Applied::Demote { .. })), "{outcome:?}");
    network.catch_up(asks);
    let change = network.view(asks).cluster.change.clone();
    change.expect("recorded").requested
}

#[test]
fn a_voter_that_leaves_goes_on_as_one_that_follows() {
    for (seed, leaves) in (0..9).zip([1, 2, 3].into_iter().cycle()) {
        let mut network = cluster(3, 1, 4, seed);
        network.set_weather(Weather {
            lost: 5,
            repeated: 5,
            ..Weather::default()
        });
        if seed > 5 {
            network.compact_after(20, 0);
        }
        network.boot_all();
        go_on(&mut network, 5);
        assert_eq!(leaders(&mut network), [FIRST]);
        let leaves = NodeId(leaves);
        let rest: Vec<u32> = (1..=3).filter(|id| u64::from(*id) != leaves.0).collect();
        let stays = NodeId(rest[0].into());
        // Any node takes the request, also the one that it is about.
        ask_to_leave(&mut network, NodeId(1 + seed % 4), leaves);
        for node in (1..=4).map(NodeId) {
            go_on_until(&mut network, node, &rest);
        }
        go_on(&mut network, 5);
        assert_eq!(leaders(&mut network), [stays], "{leaves} has left");

        // It takes in all that is decided, hands in what its client wants
        // and goes on like that after a restart.
        for _ in 0..2 {
            go_on(&mut network, 8);
            let (own, other) = (network.view(leaves), network.view(stays));
            assert!(own.time_ms + 5_000 >= other.time_ms, "{leaves} is behind");
            assert!(own.nodes[&leaves].up && !network.leads(leaves));
            let outcome = network.submit(leaves, marked(1));
            assert_eq!(outcome, Err(Rejected::TokenRefused));
            let tick = network.tick(leaves);
            assert_eq!(network.submit(leaves, tick), Err(Rejected::NotPermitted));
            network.crash(leaves);
            go_on(&mut network, 2);
            network.restart(leaves).expect("opens");
            network.catch_up(leaves);
            network.boot(leaves, 50 + network.now().as_millis());
        }

        // The others need it for nothing, and it can come back.
        network.crash(leaves);
        go_on(&mut network, 10);
        let tick = network.tick(stays);
        network.submit(stays, tick).expect("they are two");
        network.restart(leaves).expect("opens");
        network.catch_up(leaves);
        network.boot(leaves, 90);
        let voters = change(&mut network, stays, &[leaves.0]);
        assert_eq!(voters, ids(&[1, 2, 3]));
        go_on(&mut network, 5);
        network.level();
    }
}

#[test]
fn a_voter_that_is_away_leaves_and_learns_of_it_later() {
    for (seed, leaves) in (0..6).zip([1, 3].into_iter().cycle()) {
        let mut network = cluster(3, 1, 4, 20 + seed);
        if seed > 3 {
            network.compact_after(20, 0);
        }
        network.boot_all();
        let leaves = NodeId(leaves);
        let rest: Vec<u32> = (1..=3).filter(|id| u64::from(*id) != leaves.0).collect();
        let stays = NodeId(rest[0].into());
        network.crash(leaves);
        go_on(&mut network, 15);
        assert!(!network.view(stays).nodes[&leaves].up);
        ask_to_leave(&mut network, stays, leaves);
        go_on_until(&mut network, stays, &rest);
        go_on(&mut network, 5);

        // It opens as a voter of a time that is over, and leads nobody.
        network.restart(leaves).expect("opens");
        network.catch_up(leaves);
        assert_eq!(network.view(leaves).cluster.voters, ids(&rest));
        network.boot(leaves, 77);
        go_on(&mut network, 5);
        assert_eq!(leaders(&mut network), [stays]);
        network.level();
    }
}

#[test]
fn a_cluster_shrinks_to_one_voter_and_grows_again() {
    let mut network = cluster(3, 1, 4, 30);
    network.boot_all();
    let last = NodeId(3);
    for (leaves, rest) in [(1, &[2, 3][..]), (2, &[3])] {
        ask_to_leave(&mut network, last, NodeId(leaves));
        for node in (1..=4).map(NodeId) {
            go_on_until(&mut network, node, rest);
        }
    }
    for node in [1, 2, 4].map(NodeId) {
        network.crash(node);
    }
    go_on(&mut network, 15);
    let tick = network.tick(last);
    network.submit(last, tick).expect("it needs nobody");
    for node in [1, 2, 4].map(NodeId) {
        network.restart(node).expect("opens");
        network.catch_up(node);
        network.boot(node, 60 + node.0);
    }
    assert_eq!(change(&mut network, last, &[1, 4]), ids(&[1, 3, 4]));
    assert_eq!(change(&mut network, FIRST, &[2]), ids(&[1, 2, 3, 4]));
    network.crash(last);
    go_on(&mut network, 15);
    network.catch_up(FIRST);
    let tick = network.tick(FIRST);
    network.submit(FIRST, tick).expect("they are three of four");
}

/// Three voters, of which two began just now and miss a slot from before
/// that. Only the first one has it.
fn young_voters_that_miss_a_slot(seed: u64) -> Cluster {
    let mut network = cluster(1, 3, 4, seed);
    network.boot_all();
    let outcome = network.submit(FIRST, promote(0, &[2, 3]));
    assert!(outcome.is_ok(), "{outcome:?}");
    let from = decided_change(&mut network, FIRST).effective;
    let from = from.expect("decided");
    network.lose_if(|to, _, _, bytes| to != FIRST && has_mark(bytes));
    network.wait(LONG, |network| {
        network.state(FIRST).applied() >= Some(Slot(from.0 - 20))
    });
    let request = network.send(FIRST, marked(10));
    let answer = network.answer(FIRST, request);
    let Some(RegistryEvent::Completed { slot, .. }) = answer else {
        panic!("{answer:?}");
    };
    assert!(slot < from);
    assert!(network.holds_all(FIRST), "a lone voter has everything");
    settle(&mut network, FIRST);
    network
}

#[test]
fn more_than_half_of_the_voters_have_to_hold_all_that_came_before_them() {
    let mut four = rig(3, 5);
    four.by(1, promote(0, &[4])).expect("recorded");
    let first = four.decide(&[1, 2, 3, 4]).0;
    let mut three = four.clone();
    three.by(1, demote(first, 4)).expect("recorded");
    let next = three.decide(&[1, 2, 3]).0;
    let mut blocked = four.clone();
    let expect = blocked.view().nodes[&NodeId(1)].changed;
    let block = super::shut_out::block(1, expect, true);
    blocked.by(2, block).expect("three are left");

    // What each of the first nodes has applied, as far as anybody knows.
    let all = Some(first - 1);
    let less = Some(first - 2);
    let cases: [(&Rig, &[Option<u64>], bool); 12] = [
        (&four, &[all, all, all], true),
        (&four, &[Some(first), Some(first + 9), all, None], true),
        (&four, &[Some(u64::MAX), all, all, None], true),
        (&four, &[all, all, less], false),
        (&four, &[all, all, less, less], false),
        (&four, &[all, all], false),
        (&four, &[], false),
        // The fifth node has no vote.
        (&four, &[all, all, None, None, all], false),
        (&blocked, &[all, all, all], false),
        (&blocked, &[None, all, all, all], true),
        (&three, &[Some(next - 1), Some(next - 1)], true),
        (&three, &[Some(next - 1), Some(next - 2), None, all], false),
    ];
    for (at, (rig, applied, expected)) in cases.into_iter().enumerate() {
        let said = |id: NodeId| applied.get(id.0 as usize - 1).copied().flatten().map(Slot);
        assert_eq!(most_hold_all(&rig.view(), said), expected, "case {at}");
    }
}

#[test]
fn nobody_says_that_voters_hold_all_while_one_slot_is_missing() {
    let mut network = young_voters_that_miss_a_slot(8);
    let nodes = (1..=4).map(NodeId);
    network.pass(LONG);
    for node in nodes.clone() {
        // The others do not even know yet that there are three.
        assert_eq!(network.holds_all(node), node != FIRST, "{node}");
    }
    network.lose_if(|_, _, _, _| false);
    let all = |network: &mut Cluster| {
        let mut nodes = nodes.clone();
        nodes.all(|node| network.holds_all(node) && network.view(node).cluster.voters.len() == 3)
    };
    assert!(network.wait(LONG, all), "also on the one that has no vote");
}

#[test]
fn a_node_that_starts_waits_to_hear_of_enough_voters() {
    let mut network = cluster(3, 1, 4, 31);
    network.boot_all();
    network.pass(5 * SECOND);
    for node in (1..=4).map(NodeId) {
        assert!(network.holds_all(node), "{node}");
        // Alone it knows only of itself.
        for other in (1..=4).map(NodeId).filter(|other| *other != node) {
            network.cut(other, node);
        }
        network.crash(node);
        network.restart(node).expect("opens");
        network.pass(5 * SECOND);
        assert!(!network.holds_all(node), "{node}");
        network.heal();
        network.catch_up(node);
        network.boot(node, 40 + node.0);
        network.pass(5 * SECOND);
        assert!(network.holds_all(node), "{node}");
    }
}

#[test]
fn it_is_asked_again_who_holds_all_when_voters_begin() {
    let mut network = cluster(3, 2, 4, 32);
    network.boot_all();
    network.pass(5 * SECOND);
    assert!(network.holds_all(FIRST));
    for (new, voters) in [(4, 4), (5, 5)] {
        let expect = network.view(FIRST).cluster.elected;
        network
            .submit(FIRST, promote(expect.0, &[new]))
            .expect("recorded");
        let from = decided_change(&mut network, FIRST)
            .effective
            .expect("decided");
        // From here on the first one hears no more of what the others have
        // than that they lacked some of the slots before the new ones.
        network.lose_if(|to, _, message, _| {
            to == FIRST && !matches!(message, RegistryMessage::Consensus(_))
        });
        assert!(network.state(FIRST).applied() < Some(Slot(from.0 - 30)));
        settle(&mut network, FIRST);
        assert_eq!(network.view(FIRST).cluster.voters.len(), voters);
        assert!(!network.holds_all(FIRST), "it cannot know");
        network.lose_if(|_, _, _, _| false);
        network.pass(5 * SECOND);
        assert!(network.holds_all(FIRST));
    }
}

/// Whoever waits for a barrier goes by what was said last before it.
#[test]
fn no_barrier_comes_before_the_word_on_the_voters_that_it_proves() {
    for (seed, behind) in [(34, 3), (35, 5)] {
        let mut network = cluster(3, 2, 4, seed);
        network.boot_all();
        network.pass(5 * SECOND);
        let behind = NodeId(behind);
        network.lose_if(move |to, _, _, _| to == behind);
        let expect = network.view(FIRST).cluster.elected;
        network
            .submit(FIRST, promote(expect.0, &[4]))
            .expect("recorded");
        decided_change(&mut network, FIRST);
        settle(&mut network, FIRST);
        assert_eq!(network.view(FIRST).cluster.voters.len(), 4);
        assert_eq!(network.view(behind).cluster.voters.len(), 3);
        assert!(network.holds_all(behind), "of the voters that it knows");

        // It hears what was decided, and not what the others have.
        network.lose_if(move |to, _, message, _| {
            to == behind && !matches!(message, RegistryMessage::Consensus(_))
        });
        network.deaf.insert(behind);
        let now = network.now();
        let registry = network.registry(behind).expect("running");
        let barrier = registry.read_barrier(now);
        network.pass(3 * SECOND);
        let registry = network.registry(behind).expect("running");
        let events: Vec<_> = std::iter::from_fn(|| registry.poll()).collect();
        let is_barrier = |event: &RegistryEvent| matches!(event, RegistryEvent::Barrier { request, .. } if *request == barrier);
        let at = events.iter().position(is_barrier).expect("answered");
        let word = events[..at].iter().rev().find_map(|event| match event {
            RegistryEvent::VotersHoldAll(holds_all) => Some(*holds_all),
            _ => None,
        });
        assert_eq!(network.view(behind).cluster.voters.len(), 4);
        assert_eq!(word, Some(false), "{behind}: {events:?}");
    }
}

#[test]
fn a_voter_leaves_only_once_the_others_hold_what_it_has() {
    let mut network = young_voters_that_miss_a_slot(33);
    let expect = network.view(FIRST).cluster.elected;
    // The first one decides nothing alone any more, so the others vote on
    // slots of which they do not know what came before.
    let request = network.send(FIRST, demote(expect.0, 1));
    let recorded = |network: &mut Cluster| network.view(FIRST).cluster.change.is_some();
    assert!(network.wait(LONG, recorded));
    go_on(&mut network, 30);
    let change = network.view(FIRST).cluster.change.clone();
    assert_eq!(change.expect("recorded").effective, None, "it is needed");
    assert_eq!(network.view(FIRST).cluster.voters, ids(&[1, 2, 3]));
    assert!(network.answer(FIRST, request).is_some());

    network.lose_if(|_, _, _, _| false);
    for node in [1, 2, 3].map(NodeId) {
        go_on_until(&mut network, node, &[2, 3]);
    }
    network.crash(FIRST);
    go_on(&mut network, 15);
    let second = NodeId(2);
    network.catch_up(second);
    let tick = network.tick(second);
    network.submit(second, tick).expect("they hold it all");
}

/// One of four voters is to leave. Two of the others can be heard, which is
/// enough to go on without it, but not to know that what came before the four
/// is safe with them.
#[test]
fn a_voter_stays_while_too_few_of_all_are_known_to_hold_everything() {
    let mut network = cluster(3, 1, 4, 35);
    network.boot_all();
    network.pass(5 * SECOND);
    let expect = network.view(FIRST).cluster.elected;
    network
        .submit(FIRST, promote(expect.0, &[4]))
        .expect("recorded");
    decided_change(&mut network, FIRST);
    network.lose_if(|to, origin, message, _| {
        let is_health = matches!(
            message,
            RegistryMessage::Heartbeat(_)
                | RegistryMessage::HeartbeatSeen(_)
                | RegistryMessage::Probe(_)
                | RegistryMessage::ProbeSeen(_)
        );
        is_health && (to.0 > 2 || origin.peer.node.0 > 2)
    });
    settle(&mut network, FIRST);
    assert_eq!(network.view(FIRST).cluster.voters, ids(&[1, 2, 3, 4]));
    let asked = ask_to_leave(&mut network, FIRST, NodeId(4));
    go_on(&mut network, 30);
    let change = network.view(FIRST).cluster.change.clone();
    let change = change.expect("recorded");
    assert_eq!((change.requested, change.effective), (asked, None));
    // Nobody is taken for down by that: two of four hear them.
    let nodes = network.view(FIRST).nodes.clone();
    assert!(nodes.values().all(|node| node.up));

    network.lose_if(|_, _, _, _| false);
    for node in (1..=4).map(NodeId) {
        go_on_until(&mut network, node, &[1, 2, 3]);
    }
    network.level();
}

#[test]
fn a_voter_stays_while_the_others_cannot_be_heard() {
    let mut network = cluster(3, 1, 4, 34);
    network.boot_all();
    network.pass(5 * SECOND);
    hold_change(&mut network, &[1, 2, 3], 1_000 * LONG);
    let asked = ask_to_leave(&mut network, FIRST, NodeId(3));
    // The second one goes before anybody notes that.
    network.crash(NodeId(2));
    network.pass(4 * SECOND);
    hold_change(&mut network, &[1, 3], Duration::ZERO);
    go_on(&mut network, 30);
    let change = network
        .view(FIRST)
        .cluster
        .change
        .clone()
        .expect("recorded");
    assert_eq!((change.requested, change.effective), (asked, None));
    // The two that are left can still call it off.
    network.submit(FIRST, cancel(asked)).expect("noted");
    go_on_until(&mut network, FIRST, &[1, 2, 3]);
    network.restart(NodeId(2)).expect("opens");
    network.catch_up(NodeId(2));
    network.level();
}

#[test]
fn a_change_is_called_off_when_its_new_voter_is_gone() {
    for seed in 0..4 {
        let mut network = cluster(3, 2, 4, 40 + seed);
        network.boot_all();
        // Nobody hears the first one, and it goes on to propose in vain. It
        // is behind when the change is called off.
        hold_change(&mut network, &[1, 2, 3], 1_000 * LONG);
        let (second, gone) = (NodeId(2), NodeId(4));
        network.submit(second, promote(0, &[4])).expect("recorded");
        network.catch_up(FIRST);
        let asked = network
            .view(FIRST)
            .cluster
            .change
            .clone()
            .expect("recorded");
        for other in (2..=5).map(NodeId) {
            network.cut(FIRST, other);
            network.cut(other, FIRST);
        }
        network.crash(gone);
        let is_down = |network: &mut Cluster| !network.view(second).nodes[&gone].up;
        assert!(network.wait(LONG, is_down));
        hold_change(&mut network, &[1, 2, 3], Duration::ZERO);
        network.pass(10 * SECOND);
        let change = network.view(second).cluster.change.clone();
        assert_eq!(change, Some(asked.clone()), "it waits for the new one");

        network
            .submit(second, cancel(asked.requested))
            .expect("noted");
        settle(&mut network, second);
        let cluster = network.view(second).cluster.clone();
        assert_eq!(cluster.voters, ids(&[1, 2, 3]));
        assert!(cluster.elected > asked.requested);
        network.heal();
        network.catch_up(FIRST);
        network.pass(10 * SECOND);
        let first = network.view(FIRST).cluster.clone();
        assert_eq!(
            (&first.voters, first.elected),
            (&cluster.voters, cluster.elected)
        );
        assert_eq!(first.change, None);
        // The next change is nobody's old one.
        assert_eq!(
            super::voters::change(&mut network, FIRST, &[5]),
            ids(&[1, 2, 3, 5])
        );
        network.restart(gone).expect("opens");
        network.catch_up(gone);
        network.level();
    }
}

/// Calls a change off that some voter may have put to consensus by then.
/// Returns whether that came in time.
fn call_off_while_it_runs(seed: u64) -> bool {
    let mut network = cluster(3, 2, 4, 100 + seed);
    network.boot_all();
    network.pass(5 * SECOND);
    network.set_weather(Weather {
        lost: 30,
        repeated: 10,
        ..Weather::default()
    });
    let (command, target): (_, &[u32]) = if seed.is_multiple_of(2) {
        (promote(0, &[4]), &[1, 2, 3, 4])
    } else {
        (demote(0, 1), &[2, 3])
    };
    let (asks, other) = (NodeId(2), NodeId(3));
    let request = network.send(asks, command);
    let recorded = |network: &mut Cluster| network.view(other).cluster.change.is_some();
    assert!(network.wait(LONG, recorded), "seed {seed}");
    let requested = network.view(other).cluster.change.clone();
    let requested = requested.expect("recorded").requested;
    network.pass(Duration::from_millis(seed * 25));
    network.send(other, cancel(requested));
    let is_settled = |network: &mut Cluster| {
        let cluster = network.view(other).cluster.clone();
        cluster.elected > requested && cluster.change.is_none()
    };
    for _ in 0..60 {
        if is_settled(&mut network) {
            break;
        }
        go_on(&mut network, 1);
    }
    assert!(is_settled(&mut network), "seed {seed}");
    let _ = network.answer(asks, request);
    network.set_weather(Weather::default());
    for node in network.up() {
        network.catch_up(node);
    }
    network.level();
    let cluster = network.view(FIRST).cluster.clone();
    let is_off = cluster.voters == ids(&[1, 2, 3]);
    assert!(is_off || cluster.voters == ids(target), "seed {seed}");
    // Whichever it was, there is a way on from it.
    let voters = super::voters::change(&mut network, other, &[5]);
    assert_eq!(voters.len(), cluster.voters.len() + 1);
    is_off
}

#[test]
fn a_change_and_its_cancellation_end_as_one_of_the_two() {
    let batches: Vec<_> = (0..4_u64)
        .map(|batch| {
            let seeds = (0..10).map(move |seed| seed * 4 + batch);
            std::thread::spawn(move || seeds.map(call_off_while_it_runs).collect::<Vec<_>>())
        })
        .collect();
    let batches = batches.into_iter();
    let all: Vec<bool> = batches
        .flat_map(|b| b.join().expect("every race ends"))
        .collect();
    let off = all.iter().filter(|is_off| **is_off).count();
    println!("{off} of {} were called off", all.len());
    assert!((5..=all.len() - 5).contains(&off), "{off} of {}", all.len());
}

/// Each step undoes something of an earlier one, so that a copy of that would
/// have something to do again.
#[test]
fn a_late_copy_of_any_request_leaves_the_voters_as_they_are() {
    type Ask = fn(u64) -> Command;
    let mut rig = rig(3, 5);
    let steps: [(Ask, bool, &[u32]); 7] = [
        (|expect| promote(expect, &[4]), false, &[1, 2, 3, 4]),
        (|expect| demote(expect, 4), false, &[1, 2, 3]),
        // Called off in time, and too late.
        (|expect| promote(expect, &[4]), true, &[1, 2, 3]),
        (|expect| demote(expect, 3), true, &[1, 2]),
        (|expect| promote(expect, &[3]), false, &[1, 2, 3]),
        (|expect| promote(expect, &[5]), false, &[1, 2, 3, 5]),
        (|expect| demote(expect, 5), false, &[1, 2, 3]),
    ];
    let mut late = Vec::new();
    let try_all = |rig: &mut Rig, late: &[Command]| {
        let before = rig.state_bytes();
        for command in late {
            let outcome = rig.run(command.clone());
            let is_late = matches!(
                outcome,
                Err(Rejected::Changed { .. } | Rejected::ChangePending)
            );
            assert!(is_late, "{command:?}: {outcome:?}");
            assert_eq!(rig.state_bytes(), before);
        }
    };
    for (ask, is_off, voters) in steps {
        let command = ask(rig.view().cluster.elected.0);
        let requested = rig.registry.next_slot();
        rig.run(command.clone()).expect("recorded");
        try_all(&mut rig, &late);
        late.push(command);
        if is_off {
            rig.run(cancel(requested)).expect("noted");
            try_all(&mut rig, &late);
        }
        rig.decide(voters);
        late.push(cancel(requested));
        try_all(&mut rig, &late);
        assert_eq!(rig.voters(), ids(voters));
    }
}

/// How far the change is when the leader fails.
#[derive(Clone, Copy, Debug)]
enum Moment {
    Recorded,
    Proposed,
    Decided,
}

/// The leader fails while a voter is about to leave, and that can be the
/// leader itself. The others end the change by themselves.
#[test]
fn a_voter_leaves_although_the_leader_fails_on_the_way() {
    let moments = [Moment::Recorded, Moment::Proposed, Moment::Decided];
    let cases = moments.into_iter().flat_map(|at| [(at, 1), (at, 4)]);
    for (seed, (moment, leaves)) in (60..).zip(cases) {
        let mut network = cluster(4, 1, 4, seed);
        network.boot_all();
        go_on(&mut network, 5);
        assert_eq!(leaders(&mut network), [FIRST]);
        let (second, leaves) = (NodeId(2), NodeId(leaves));
        hold_change(&mut network, &[1, 2, 3, 4], 1_000 * LONG);
        let requested = ask_to_leave(&mut network, second, leaves);
        match moment {
            Moment::Recorded => {}
            Moment::Proposed => {
                network.catch_up(FIRST);
                // What it sends does not get there.
                for other in (2..=5).map(NodeId) {
                    network.cut(FIRST, other);
                }
                hold_change(&mut network, &[1], Duration::ZERO);
                assert!(network.wait(LONG, |network| network.drives(FIRST)));
            }
            Moment::Decided => {
                hold_change(&mut network, &[1], Duration::ZERO);
                decided_change(&mut network, second);
            }
        }
        network.crash(FIRST);
        network.heal();
        let change = network.view(second).cluster.change.clone();
        let change = change.expect("still on its way");
        assert_eq!(change.requested, requested);
        let is_decided = matches!(moment, Moment::Decided);
        assert_eq!(change.effective.is_some(), is_decided, "{moment:?}");

        hold_change(&mut network, &[2, 3, 4], Duration::ZERO);
        let rest: Vec<u32> = (1..=4).filter(|id| u64::from(*id) != leaves.0).collect();
        for node in [2, 3, 4, 5].map(NodeId) {
            go_on_until(&mut network, node, &rest);
        }
        go_on(&mut network, 5);
        assert_eq!(leaders(&mut network), [second]);

        network.restart(FIRST).expect("opens");
        network.catch_up(FIRST);
        network.boot(FIRST, 90);
        go_on(&mut network, 10);
        network.level();
        assert_eq!(network.view(FIRST).cluster.voters, ids(&rest));
        let leads = if leaves == FIRST { second } else { FIRST };
        assert_eq!(leaders(&mut network), [leads], "{moment:?}, {leaves}");
    }
}

/// Three of four are enough to decide that, and two of the three that are
/// left are enough to go on, without the one that has left.
#[test]
fn one_of_four_voters_leaves_while_another_is_down() {
    let mut network = cluster(4, 0, 4, 70);
    network.boot_all();
    go_on(&mut network, 5);
    let (second, third, fourth) = (NodeId(2), NodeId(3), NodeId(4));
    network.crash(third);
    go_on(&mut network, 10);
    assert!(!network.view(second).nodes[&third].up);
    ask_to_leave(&mut network, second, fourth);
    for node in [FIRST, second, fourth] {
        go_on_until(&mut network, node, &[1, 2, 3]);
    }
    network.crash(fourth);
    go_on(&mut network, 10);
    let tick = network.tick(FIRST);
    network.submit(FIRST, tick).expect("they are two of three");
    // Of two voters neither may fail, and one is down already.
    let elected = network.view(second).cluster.elected;
    let outcome = network.submit(second, demote(elected.0, 1));
    assert!(
        matches!(outcome, Err(Rejected::Unsafe { .. })),
        "{outcome:?}"
    );
    for node in [third, fourth] {
        network.restart(node).expect("opens");
        network.catch_up(node);
    }
    network.level();
    assert_eq!(network.view(third).cluster.voters, ids(&[1, 2, 3]));
}

/// Only who hears of a new voter can tell that it is ready, and that need
/// not be the leader.
#[test]
fn a_change_does_not_wait_for_a_leader_that_cannot_reach_the_new_voter() {
    let mut network = cluster(3, 1, 4, 71);
    network.boot_all();
    go_on(&mut network, 5);
    let (second, fourth) = (NodeId(2), NodeId(4));
    network.cut(FIRST, fourth);
    network.cut(fourth, FIRST);
    go_on(&mut network, 10);
    assert!(network.view(second).nodes[&fourth].up);
    let expect = network.view(second).cluster.elected;
    let outcome = network.submit(second, promote(expect.0, &[4]));
    assert!(
        matches!(outcome, Ok(Applied::Promote { .. })),
        "{outcome:?}"
    );
    go_on_until(&mut network, second, &[1, 2, 3, 4]);
    assert_eq!(leaders(&mut network), [FIRST]);
    network.heal();
    network.level();
    assert_eq!(network.view(fourth).cluster.voters.len(), 4);
}
