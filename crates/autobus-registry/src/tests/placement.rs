//! Placement: a fixed table, an independent recomputation and hold-down.

use std::cmp::Reverse;

use autobus_core::hash::rendezvous_ticket;
use autobus_core::id::{NodeId, Roles, ShardId};
use autobus_core::registry::{Applied, Bootstrap, Command, NodeState, Rejected};

use super::*;

fn node(zone: Option<&str>, weight: u32) -> TestNode {
    TestNode {
        roles: Roles::ALL,
        weight,
        zone: zone.map(str::to_owned),
    }
}

fn first_node(replication: u8, shards: u32, zone: Option<&str>, weight: u32) -> Bootstrap {
    Bootstrap {
        zone: zone.map(str::to_owned),
        weight,
        ..bootstrap(replication, shards)
    }
}

fn booted(bootstrap: Bootstrap, nodes: Vec<TestNode>) -> Rig {
    let count = nodes.len() as u64 + 1;
    let mut rig = Rig::cold(bootstrap, nodes);
    for node in 1..=count {
        rig.boot(node);
    }
    rig
}

fn seats(rig: &Rig) -> Vec<(u64, Vec<u64>)> {
    rig.view()
        .shards
        .iter()
        .map(|shard| {
            let epoch = shard.current().expect("assigned");
            let replicas = epoch.replicas.iter().map(|r| r.node.0).collect();
            (epoch.sequencer.node.0, replicas)
        })
        .collect()
}

/// A full assignment written the long way: rank all candidates again for
/// each seat, from the definition of the score.
fn recompute(shard: u32, nodes: &[(u64, Option<&str>, u32)], replication: usize) -> Vec<u64> {
    let score = |id: u64, weight: u32| {
        (0..weight)
            .map(|ticket| rendezvous_ticket(ShardId(shard), NodeId(id), ticket))
            .max()
    };
    let mut chosen: Vec<(u64, Option<&str>)> = Vec::new();
    while chosen.len() < replication {
        let mut ranked: Vec<_> = nodes
            .iter()
            .filter(|(id, _, weight)| *weight > 0 && !chosen.iter().any(|(c, _)| c == id))
            .collect();
        ranked.sort_by_key(|(id, zone, weight)| {
            let used = chosen.iter().any(|(_, taken)| taken == zone);
            (used, Reverse(score(*id, *weight)), *id)
        });
        let (id, zone, _) = ranked[0];
        chosen.push((*id, *zone));
    }
    chosen.into_iter().map(|(id, _)| id).collect()
}

#[test]
fn a_fresh_cluster_matches_the_definition() {
    let nodes = [
        (1, Some("a"), 64),
        (2, Some("a"), 1),
        (3, Some("b"), 1),
        (4, Some("c"), 0),
        (5, None, 2),
        (6, None, 3),
    ];
    let rest = nodes[1..].iter().map(|(_, z, w)| node(*z, *w)).collect();
    let rig = booted(first_node(3, 128, nodes[0].1, nodes[0].2), rest);
    for ((sequencer, replicas), shard) in seats(&rig).into_iter().zip(0..) {
        let mut expected = recompute(shard, &nodes, 3);
        let best = expected.iter().copied().max_by_key(|id| {
            let weight = nodes[*id as usize - 1].2;
            autobus_core::hash::rendezvous_score(ShardId(shard), NodeId(*id), weight)
        });
        expected.sort_unstable();
        assert_eq!(replicas, expected, "shard {shard}");
        assert_eq!(Some(sequencer), best, "shard {shard}");
        // Weight zero holds nothing. Three zones are in use, one of them
        // the zone of the nodes that name none.
        assert!(!replicas.contains(&4));
        assert!(replicas.contains(&3));
        assert!(replicas.contains(&5) != replicas.contains(&6));
    }
}

#[test]
fn placements_are_fixed_for_all_time() {
    // A change here moves data in every existing cluster on its next epoch.
    let rig = booted(bootstrap(3, 8), vec![plain_node(); 4]);
    let expected: Vec<(u64, Vec<u64>)> = FIXED
        .iter()
        .map(|(sequencer, replicas)| (*sequencer, replicas.to_vec()))
        .collect();
    assert_eq!(seats(&rig), expected);
}

const FIXED: [(u64, [u64; 3]); 8] = [
    (3, [3, 4, 5]),
    (1, [1, 3, 5]),
    (3, [3, 4, 5]),
    (3, [2, 3, 5]),
    (3, [1, 2, 3]),
    (3, [1, 3, 4]),
    (2, [1, 2, 3]),
    (2, [2, 3, 5]),
];

#[test]
fn healthy_members_stay_and_only_vacancies_are_filled() {
    let mut rig = Rig::new(3, 32, 6);
    let before = seats(&rig);
    rig.down(2).expect("down");
    for ((old_seq, old), (new_seq, new)) in before.iter().zip(seats(&rig)) {
        if old.contains(&2) {
            assert_eq!(old.iter().filter(|n| new.contains(n)).count(), 2);
        } else {
            assert_eq!(*old, new);
        }
        if *old_seq != 2 {
            assert_eq!(*old_seq, new_seq);
        }
    }
    // Coming back does not move anything by itself.
    let settled = seats(&rig);
    rig.boot(2);
    assert_eq!(seats(&rig), settled);
}

#[test]
fn draining_nodes_and_missing_roles_get_no_seat() {
    let storage_only = TestNode {
        roles: Roles::STORAGE,
        ..plain_node()
    };
    let sequencer_only = TestNode {
        roles: Roles::SEQUENCER,
        ..plain_node()
    };
    let mut boot = bootstrap(1, 16);
    boot.roles = Roles::STORAGE;
    let mut rig = Rig::cold(boot, vec![storage_only, sequencer_only, plain_node()]);
    rig.registry.edit(|state| {
        let node = state.nodes.get_mut(&NodeId(4)).expect("node");
        node.state = NodeState::Draining;
    });
    rig.restored = rig.registry.clone();
    for node in 1..=4 {
        rig.boot(node);
    }
    for (sequencer, replicas) in seats(&rig) {
        assert_eq!(sequencer, 3, "the only active sequencer");
        assert!(replicas == [1] || replicas == [2]);
    }
    // Storage alone is not writable.
    rig.down(3).expect("down");
    assert!(rig.view().shards.iter().all(|s| s.current.is_none()));
}

#[test]
fn a_cold_start_waits_for_every_active_storage_node() {
    let mut rig = Rig::cold(bootstrap(3, 4), vec![plain_node(); 3]);
    let unassigned = |rig: &Rig| rig.view().shards.iter().all(|s| s.current.is_none());
    for node in 1..=3 {
        rig.boot(node);
        assert!(unassigned(&rig), "node {node}");
    }
    rig.boot(4);
    assert!(rig.view().shards.iter().all(|s| s.current.is_some()));
    assert!(rig.registry.state().expect("state").cold_since_ms.is_none());
}

/// The first sequencer back would get every shard, as the first stores would.
#[test]
fn a_cold_start_waits_for_every_node_that_sequences() {
    let mut first = bootstrap(1, 16);
    first.roles = Roles::STORAGE;
    let sequencer = |weight| TestNode {
        roles: Roles::SEQUENCER,
        ..node(None, weight)
    };
    // The last one gets no seats, so nobody waits for it.
    let mut rig = Rig::cold(first, vec![sequencer(1), sequencer(1), sequencer(0)]);
    rig.boot(1);
    rig.boot(2);
    assert!(rig.view().shards.iter().all(|s| s.current.is_none()));
    rig.boot(3);
    let sequencers: Vec<_> = seats(&rig).iter().map(|(first, _)| *first).collect();
    assert!([2, 3].iter().all(|node| sequencers.contains(node)));
}

#[test]
fn a_cold_start_stops_waiting_after_the_holddown() {
    let mut rig = Rig::cold(bootstrap(3, 4), vec![plain_node(); 4]);
    let assigned = |rig: &Rig| rig.view().shards.iter().any(|s| s.current.is_some());
    rig.boot(1);
    rig.tick(7_000).expect("tick");
    rig.boot(2);
    // Counted from the first boot, not from the latest.
    rig.tick(22_999).expect("tick");
    rig.boot(3);
    assert!(!assigned(&rig));
    rig.tick(1).expect("tick");
    assert!(assigned(&rig));
}

#[test]
fn an_expired_holddown_does_not_start_over() {
    let mut rig = Rig::cold(bootstrap(3, 1), vec![plain_node(); 4]);
    rig.boot(1);
    rig.boot(2);
    rig.elapse(40_000);
    assert_eq!(rig.shard().current, None, "two nodes cannot hold R = 3");
    rig.boot(3);
    assert!(rig.shard().current.is_some());
}

#[test]
fn a_restart_in_a_running_cluster_is_not_a_cold_start() {
    // Node 5 never booted. Every shard still has an assignment when node 1
    // comes back, so there is nothing to wait for.
    let mut rig = Rig::cold(bootstrap(3, 8), vec![plain_node(); 4]);
    for node in 1..=4 {
        rig.boot(node);
    }
    rig.elapse(30_000);
    rig.boot(1);
    assert!(rig.view().shards.iter().all(|s| s.current.is_some()));
}

#[test]
fn exclusions_are_soft_and_expire_by_tick() {
    let mut rig = Rig::new(1, 1, 3);
    let current = |rig: &Rig| rig.epoch(rig.current()).replicas[0].node.0;
    let first = current(&rig);
    rig.reseat(&[first], 0).expect("reseat");
    let second = current(&rig);
    assert_ne!(second, first);
    // The excluded node does not come back even if the other one fails.
    rig.down(second).expect("down");
    let third = current(&rig);
    assert!(third != first && third != second);
    // With nobody else left the exclusion gives way.
    rig.down(third).expect("down");
    assert_eq!(current(&rig), first);
    let exclusions = |rig: &Rig| {
        rig.registry.state().expect("state").shards[0]
            .exclusions
            .len()
    };
    assert_eq!(exclusions(&rig), 1);
    let base_seq = rig.view().tick_seq;
    let tick = |base_seq, delta_ms| Command::Tick { base_seq, delta_ms };
    rig.by(first, tick(base_seq, 29_999)).expect("tick");
    assert_eq!(exclusions(&rig), 1);
    rig.by(first, tick(base_seq + 1, 1)).expect("tick");
    assert_eq!(exclusions(&rig), 0);
}

#[test]
fn the_oldest_exclusion_gives_way_first() {
    let mut rig = Rig::new(3, 1, 4);
    let members = |rig: &Rig| -> Vec<u64> {
        rig.epoch(rig.current())
            .replicas
            .iter()
            .map(|r| r.node.0)
            .collect()
    };
    let old = members(&rig)[0];
    rig.reseat(&[old], 0).expect("reseat");
    rig.tick(10_000).expect("tick");
    let newer = members(&rig)[1];
    rig.reseat(&[newer], 0).expect("reseat");
    let now = members(&rig);
    assert!(now.contains(&old) && !now.contains(&newer));
}

#[test]
fn a_shard_without_a_successor_reports_none() {
    let mut rig = Rig::new(3, 1, 3);
    let epoch = rig.epoch(rig.current());
    rig.registry.edit(|state| {
        for node in state.nodes.values_mut() {
            node.weight = 0;
        }
    });
    rig.restored = rig.registry.clone();
    assert_eq!(rig.reseat(&[], 0), Ok(Applied::Reseat { successor: None }));
    assert_eq!(rig.shard().store_gate, None);
    assert_eq!(
        rig.apply(
            Some(epoch.sequencer),
            Command::Reseat {
                key: epoch.key,
                sequencer: epoch.sequencer,
                timed_out: Vec::new(),
                committed: Offset::ZERO,
                durable: Vec::new(),
                unreleased_bytes: 0
            }
        ),
        Err(Rejected::WrongState {
            phase: autobus_core::registry::Phase::Closing,
            version: None
        })
    );
}
