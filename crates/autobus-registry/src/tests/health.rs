//! Nodes that fall silent in a running cluster, and what the others make of
//! it.

use std::time::Duration;

use autobus_core::id::Paths;
use autobus_core::registry::{HaltReason, RegistryEvent};
use autobus_core::wire::RegistryMessage;

use super::cluster::{Cluster, LONG, cluster};
use super::*;

const SECOND: Duration = Duration::from_secs(1);
const FIRST: NodeId = NodeId(1);
const OTHER: NodeId = NodeId(4);

/// Three voters and as many `others` as asked for, all of them well.
fn healthy(others: usize, seed: u64) -> Cluster {
    let mut network = cluster(3, others, 4, seed);
    network.boot_all();
    network.pass(3 * SECOND);
    assert_well(&mut network);
    network
}

fn assert_well(network: &mut Cluster) {
    for node in network.up() {
        for (id, seen) in network.view(node).nodes.iter() {
            assert!(seen.up && seen.suspected_by.is_empty(), "{id}: {seen:?}");
        }
    }
}

/// Waits until `node` is up or not, as the voters that run see it, and
/// returns how long that took.
fn until(network: &mut Cluster, node: NodeId, up: bool) -> Duration {
    let start = network.now();
    let voters = network.view(FIRST).cluster.voters.clone();
    let mut observers = network.up();
    observers.retain(|id| voters.contains(&ReplicaId(id.0 as u32)));
    let done = network.wait(LONG, |network| {
        let mut all = observers.iter();
        all.all(|observer| network.view(*observer).nodes[&node].up == up)
    });
    assert!(done, "{node} is not {}", if up { "up" } else { "down" });
    network.now().saturating_since(start)
}

/// Who reports `node`, and which paths.
fn reports(network: &mut Cluster, node: NodeId) -> Vec<(u64, Paths)> {
    let view = network.view(FIRST);
    let reports = view.nodes[&node].suspected_by.iter();
    reports.map(|(voter, s)| (voter.0, s.failed)).collect()
}

fn seats(network: &mut Cluster, node: NodeId) -> usize {
    let view = network.view(FIRST);
    let open = view.shards.iter().filter_map(|shard| shard.current());
    open.filter(|epoch| epoch.sequencer.node == node || epoch.replica(node).is_some())
        .count()
}

#[test]
fn a_node_that_dies_goes_down_and_comes_back_with_its_next_boot() {
    for node in [1, 3, 5].map(NodeId) {
        let mut network = healthy(2, 1);
        assert!(seats(&mut network, node) > 0);
        network.crash(node);
        let observer = NodeId(2);
        let start = network.now();
        let down = |network: &mut Cluster| !network.view(observer).nodes[&node].up;
        assert!(network.wait(LONG, down), "{node}");
        let took = network.now().saturating_since(start);
        assert!((4 * SECOND..7 * SECOND).contains(&took), "{took:?}");
        // In that same slot the others took over what it held.
        let view = network.view(observer);
        for shard in &view.shards {
            let epoch = shard.current().expect("four nodes are enough");
            assert!(epoch.sequencer.node != node && epoch.replica(node).is_none());
        }
        network.pass(LONG);
        assert!(down(&mut network), "nothing was heard of it");
        network.restart(node).expect("opens");
        network.pass(LONG);
        assert!(down(&mut network), "it has not booted");
        network.boot(node, 50);
        network.pass(LONG);
        assert_well(&mut network);
    }
}

#[test]
fn either_path_that_fails_takes_a_node_down_for_as_long() {
    type Lost = fn(NodeId, NodeId, &RegistryMessage) -> bool;
    let cases: [(Lost, Paths); 4] = [
        (
            |from, _, message| from == OTHER && matches!(message, RegistryMessage::Heartbeat(_)),
            Paths::HEARTBEAT,
        ),
        (
            |_, to, message| to == OTHER && matches!(message, RegistryMessage::Probe(_)),
            Paths::PROBE,
        ),
        (
            |from, _, message| from == OTHER && matches!(message, RegistryMessage::ProbeSeen(_)),
            Paths::PROBE,
        ),
        (
            |from, _, _| from == OTHER,
            Paths::HEARTBEAT.union(Paths::PROBE),
        ),
    ];
    for (index, (lost, failed)) in cases.into_iter().enumerate() {
        let mut network = healthy(2, 2);
        let boot = network.boot_of(OTHER);
        network.lose_if(move |to, origin, message, _| lost(origin.peer.node, to, message));
        let took = until(&mut network, OTHER, false);
        assert!(
            (4 * SECOND..7 * SECOND).contains(&took),
            "{index}: {took:?}"
        );
        network.pass(3 * SECOND);
        let all = [1, 2, 3].map(|voter| (voter, failed));
        assert_eq!(reports(&mut network, OTHER), all, "{index}");
        assert_eq!(seats(&mut network, OTHER), 0);
        // As long as it can follow the registry it learns of it itself.
        let knows = !network.view(OTHER).nodes[&OTHER].up;
        assert_eq!(knows, index < 3, "{index}");

        network.lose_if(|_, _, _, _| false);
        let took = until(&mut network, OTHER, true);
        assert!(took < 3 * SECOND, "{index}: {took:?}");
        network.pass(3 * SECOND);
        assert_well(&mut network);
        assert_eq!(network.boot_of(OTHER), boot, "without a new boot");
    }
}

#[test]
fn an_answer_that_is_lost_is_no_sign_of_a_dead_node() {
    // The node sees that its heartbeats are not answered. For the voters
    // they arrive.
    let mut network = healthy(2, 3);
    network.lose_if(|_, _, message, _| matches!(message, RegistryMessage::HeartbeatSeen(_)));
    network.pass(LONG);
    assert_well(&mut network);
}

#[test]
fn a_voter_that_alone_cannot_reach_a_node_takes_nobody_down() {
    let mut network = healthy(2, 4);
    network.cut(FIRST, OTHER);
    network.cut(OTHER, FIRST);
    network.pass(LONG);
    let both = Paths::HEARTBEAT.union(Paths::PROBE);
    assert_eq!(reports(&mut network, OTHER), [(1, both)]);
    assert!(network.view(FIRST).nodes[&OTHER].up);
    assert!(seats(&mut network, OTHER) > 0);
    network.heal();
    network.pass(3 * SECOND);
    assert_well(&mut network);
}

#[test]
fn voters_that_were_cut_off_from_each_other_report_nobody() {
    for split in [
        // Everybody from everybody.
        &[1, 2, 3, 4, 5][..],
        // The first voter from all the others.
        &[1],
    ] {
        let mut network = healthy(2, 5);
        network.events(NodeId(2));
        let nodes: Vec<_> = network.nodes().collect();
        for a in split.iter().copied().map(NodeId) {
            for b in nodes.iter().copied().filter(|b| *b != a) {
                network.cut(a, b);
                network.cut(b, a);
            }
        }
        network.pass(LONG);
        network.heal();
        network.pass(LONG);
        assert_well(&mut network);
        // The first voter never says that the others were silent.
        let mut accused = Vec::new();
        for event in network.events(NodeId(2)) {
            if let RegistryEvent::Applied { view, .. } = event {
                for (id, node) in view.nodes.iter() {
                    let by_first = node.suspected_by.contains_key(&FIRST);
                    accused.extend((by_first || split.len() > 1 && !node.up).then_some(*id));
                }
            }
        }
        assert_eq!(accused, [], "{split:?}");
    }
}

#[test]
fn a_dead_node_stays_down_while_voters_start_again() {
    let mut network = healthy(2, 6);
    network.crash(OTHER);
    until(&mut network, OTHER, false);
    for (voter, nonce) in [1, 2, 3].map(NodeId).into_iter().zip(60..) {
        network.crash(voter);
        network.restart(voter).expect("opens");
        network.boot(voter, nonce);
        for _ in 0..20 {
            network.pass(SECOND / 2);
            assert!(!network.view(voter).nodes[&OTHER].up);
        }
    }
    network.restart(OTHER).expect("opens");
    network.boot(OTHER, 70);
    network.pass(3 * SECOND);
    assert_well(&mut network);
}

#[test]
fn a_node_that_one_voter_cannot_reach_is_up_once_there_are_three() {
    let mut network = cluster(1, 3, 4, 7);
    network.boot_all();
    network.lose_if(|to, origin, message, _| {
        let probed = matches!(message, RegistryMessage::Probe(_));
        probed && (origin.peer.node, to) == (FIRST, OTHER)
    });
    until(&mut network, OTHER, false);
    let command = Command::Promote {
        by: ADMIN,
        expect: vec![ReplicaId(1)],
        nodes: vec![NodeId(2), NodeId(3)],
    };
    network.submit(FIRST, command).expect("recorded");
    let begun = network.wait(LONG, |network| {
        let view = network.view(FIRST);
        let voters = view.cluster.voters.len();
        assert!(view.nodes[&OTHER].up == (voters == 3), "with {voters}");
        if voters == 1 {
            let command = network.tick(FIRST);
            network.send(FIRST, command);
            network.pass(SECOND / 10);
        }
        voters == 3
    });
    assert!(begun);
    // The new voters hear it.
    network.pass(LONG);
    let view = network.view(FIRST);
    assert!(view.nodes[&OTHER].up);
    assert_eq!(reports(&mut network, OTHER), [(1, Paths::PROBE)]);
}

#[test]
fn a_voter_that_is_down_does_not_lead_although_it_speaks() {
    let leads = |network: &mut Cluster| {
        [1, 2, 3].map(|node| {
            let events = network.events(NodeId(node)).into_iter();
            let leads = events.filter_map(|event| match event {
                RegistryEvent::Leads(leads) => Some(leads),
                _ => None,
            });
            leads.last()
        })
    };
    let mut network = healthy(1, 8);
    leads(&mut network);
    // Consensus still hears from it.
    network.lose_if(|_, origin, message, _| {
        origin.peer.node == FIRST && matches!(message, RegistryMessage::Heartbeat(_))
    });
    until(&mut network, FIRST, false);
    network.pass(SECOND);
    assert_eq!(leads(&mut network), [Some(false), Some(true), None]);
    network.pass(LONG);
    assert_eq!(leads(&mut network), [None; 3]);
    network.lose_if(|_, _, _, _| false);
    until(&mut network, FIRST, true);
    network.pass(SECOND);
    assert_eq!(leads(&mut network), [Some(true), Some(false), None]);
}

/// What `node` found out about the state of others, and why it halted.
fn differences(network: &mut Cluster, node: u64) -> (Vec<u64>, Option<HaltReason>) {
    let (mut told, mut halted) = (Vec::new(), None);
    for event in network.events(NodeId(node)) {
        match event {
            RegistryEvent::DigestDiffers { node, own, theirs } => {
                assert_eq!((own.through, theirs.through), (Slot(1_023), Slot(1_023)));
                assert_ne!(own.sha256, theirs.sha256);
                told.push(node.0);
            }
            RegistryEvent::Halted(reason) => halted = Some(reason),
            _ => {}
        }
    }
    told.sort_unstable();
    (told, halted)
}

#[test]
fn a_node_that_differs_from_most_voters_stops_and_otherwise_goes_on() {
    let mut network = cluster(3, 1, 1, 9);
    network.compare_no_more();
    for (node, nonce) in [1, 2, 3, 4].map(NodeId).into_iter().zip(1..) {
        network.crash(node);
        network.restart(node).expect("opens");
        network.boot(node, nonce);
    }
    network.catch_up(FIRST);
    // The third voter hears of nobody but the first.
    let (second, third) = (NodeId(2), NodeId(3));
    for (a, b) in [(second, third), (OTHER, third)] {
        network.cut(a, b);
        network.cut(b, a);
    }
    for (node, weight) in [(third, 7), (OTHER, 9)] {
        network.edit(node, |state| {
            state.nodes.get_mut(&FIRST).expect("a node").weight = weight;
        });
    }
    while network.view(FIRST).applied < Slot(1_023) {
        let command = network.tick(FIRST);
        network.submit(FIRST, command).expect("applies");
    }
    network.pass(LONG);
    let mismatch = Some(HaltReason::DigestMismatch);
    assert_eq!(differences(&mut network, 3), (vec![1], None));
    // Without a vote it is measured by the voters all the same.
    let (told, halted) = differences(&mut network, 4);
    assert_eq!((told, halted), (vec![1, 2], mismatch));
    let (told, halted) = differences(&mut network, 1);
    assert!(told.contains(&3) && !told.contains(&2) && halted.is_none());

    network.heal();
    network.pass(LONG);
    assert_eq!(differences(&mut network, 3), (vec![2], mismatch));
    assert_eq!(differences(&mut network, 1), (vec![], None));
    let command = network.tick(FIRST);
    network.submit(FIRST, command).expect("two voters go on");
}
