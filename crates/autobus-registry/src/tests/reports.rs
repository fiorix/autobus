//! What becomes of a node that voters report.

use autobus_core::id::Paths;
use autobus_core::registry::Suspicion;

use super::*;
use crate::apply::Changes;
use crate::voters::Decided;

const PROBE: Paths = Paths::PROBE;

/// `nodes` nodes that have booted, of which the first `voters` vote. Every
/// one of the shards has a single replica.
fn rig(voters: usize, nodes: u64) -> Rig {
    rig_with(32, voters, nodes)
}

fn rig_with(shards: u32, voters: usize, nodes: u64) -> Rig {
    let mut rig = Rig::new(1, shards, nodes);
    for registry in [&mut rig.registry, &mut rig.restored] {
        registry.edit(|state| state.cluster.voters.truncate(voters));
    }
    rig
}

impl Rig {
    fn suspect(&mut self, voter: u64, node: u64, seq: u64) -> Outcome {
        let target = self.incarnation(node);
        let failed = PROBE;
        self.by(
            voter,
            Command::Suspect {
                target,
                seq,
                failed,
            },
        )
    }

    fn unsuspect(&mut self, voter: u64, node: u64, seq: u64) -> Outcome {
        let target = self.incarnation(node);
        self.by(voter, Command::Unsuspect { target, seq })
    }

    fn is_up(&self, node: u64) -> bool {
        self.view().nodes[&NodeId(node)].up
    }

    fn reporters(&self, node: u64) -> Vec<u64> {
        let view = self.view();
        let reports = &view.nodes[&NodeId(node)].suspected_by;
        reports.keys().map(|voter| voter.0).collect()
    }

    /// The shards whose open epoch has a seat on `node`.
    fn held(&self, node: u64) -> usize {
        let view = self.view();
        let open = view.shards.iter().filter_map(|shard| shard.current());
        open.filter(|epoch| epoch.sequencer.node == NodeId(node))
            .count()
    }
}

#[test]
fn a_node_is_down_while_more_than_half_of_the_voters_report_it() {
    for (voters, needed) in [(1, 1), (2, 2), (3, 2), (4, 3), (5, 3)] {
        let node = voters + 1;
        let mut rig = rig(voters as usize, node + 1);
        let before = rig.held(node);
        assert!(before > 0, "nothing to move");
        for voter in 1..=voters {
            let up = voter < needed;
            assert_eq!(
                rig.suspect(voter, node, 1),
                Ok(Applied::Suspect { up }),
                "{voter} of {voters}"
            );
            assert_eq!(rig.is_up(node), up);
            // What it held moves in the slot that finds it down.
            assert_eq!(rig.held(node), if up { before } else { 0 });
        }
        assert!(
            rig.view()
                .shards
                .iter()
                .all(|shard| shard.current.is_some())
        );
        for voter in 1..=voters {
            let up = voters - voter < needed;
            assert_eq!(
                rig.unsuspect(voter, node, 2),
                Ok(Applied::Unsuspect { up }),
                "{voter} of {voters}"
            );
            assert_eq!(rig.is_up(node), up);
        }
        assert!(rig.reporters(node).is_empty());
    }
}

#[test]
fn only_a_voter_reports_and_only_another_node_that_runs() {
    let mut rig = rig(3, 5);
    let command = |target, failed| Command::Suspect {
        target,
        seq: 1,
        failed,
    };
    let fourth = rig.incarnation(4);
    let earlier = rig.boot(5);
    let now = rig.boot(5);
    let stale = Err(Rejected::StaleIncarnation {
        current: Some(now.boot_slot),
    });
    let nobody = Incarnation {
        node: NodeId(9),
        ..now
    };
    let second = rig.incarnation(2);
    for (voter, target, failed, outcome) in [
        (4, now, PROBE, Err(Rejected::NotPermitted)),
        (2, second, PROBE, Err(Rejected::Invalid)),
        (2, fourth, Paths::NONE, Err(Rejected::Invalid)),
        (2, nobody, PROBE, Err(Rejected::UnknownNode)),
        (2, earlier, PROBE, stale.clone()),
    ] {
        assert_eq!(rig.by(voter, command(target, failed)), outcome);
        if failed != Paths::NONE {
            let command = Command::Unsuspect { target, seq: 1 };
            assert_eq!(rig.by(voter, command), outcome);
        }
    }
    // The word of a voter's earlier process is worth nothing either.
    let second = rig.incarnation(2);
    let current = Some(rig.boot(2).boot_slot);
    assert_eq!(
        rig.apply(Some(second), command(fourth, PROBE)),
        Err(Rejected::StaleIncarnation { current })
    );
    assert!(rig.view().nodes.values().all(|node| node.up));
}

#[test]
fn the_latest_report_of_each_voter_stands() {
    let mut rig = rig(3, 4);
    let stale = |seq| Err(Rejected::StaleReport { seq });
    rig.suspect(1, 4, 5).expect("the first");
    assert_eq!(rig.suspect(1, 4, 5), stale(5));
    assert_eq!(rig.unsuspect(1, 4, 4), stale(5));
    assert_eq!(rig.reporters(4), [1]);

    // The paths are those of the latest one.
    let target = rig.incarnation(4);
    let both = Paths::PROBE.union(Paths::HEARTBEAT);
    let command = Command::Suspect {
        target,
        seq: 6,
        failed: both,
    };
    rig.by(1, command).expect("a later one");
    let suspicion = Suspicion {
        reporter: rig.incarnation(1),
        seq: 6,
        failed: both,
    };
    let known = rig.view().nodes[&NodeId(4)].suspected_by.clone();
    assert_eq!(known, [(NodeId(1), suspicion)].into());

    // One that was taken back does not come back late.
    rig.unsuspect(1, 4, 8).expect("the latest");
    assert_eq!(rig.suspect(1, 4, 7), stale(8));
    assert!(rig.reporters(4).is_empty());

    // What a voter said before it started again stands until it says
    // something else, for which it counts from the start.
    rig.suspect(1, 4, 9).expect("the latest");
    let before = rig.incarnation(1);
    rig.boot(1);
    let known = rig.view().nodes[&NodeId(4)].suspected_by[&NodeId(1)];
    assert_eq!(known.reporter, before);
    rig.suspect(2, 4, 1).expect("the second");
    assert!(!rig.is_up(4));
    assert_eq!(rig.unsuspect(1, 4, 1), Ok(Applied::Unsuspect { up: true }));
    assert_eq!(rig.suspect(1, 4, 1), stale(1));
}

#[test]
fn a_report_counts_only_while_its_reporter_votes() {
    let mut rig = rig(3, 4);
    rig.suspect(3, 4, 1).expect("the first");
    for registry in [&mut rig.registry, &mut rig.restored] {
        registry.edit(|state| state.cluster.voters.truncate(2));
    }
    // One of the two that are left is not more than half of them.
    assert_eq!(rig.suspect(1, 4, 1), Ok(Applied::Suspect { up: true }));
    assert_eq!(rig.suspect(2, 4, 1), Ok(Applied::Suspect { up: false }));
}

#[test]
fn a_new_boot_starts_without_reports() {
    let mut rig = rig(3, 4);
    rig.suspect(1, 4, 7).expect("the first");
    rig.suspect(2, 4, 7).expect("the second");
    assert!(!rig.is_up(4));
    rig.boot(4);
    assert!(rig.is_up(4));
    assert!(rig.reporters(4).is_empty());
    // A count about the last boot says nothing about this one.
    assert_eq!(rig.suspect(1, 4, 1), Ok(Applied::Suspect { up: true }));
}

#[test]
fn a_node_that_said_it_stops_stays_down() {
    let mut rig = rig(1, 3);
    rig.suspect(1, 3, 1).expect("reported");
    rig.down(3).expect("stops");
    assert!(rig.view().nodes[&NodeId(3)].stopped);
    assert_eq!(rig.unsuspect(1, 3, 2), Ok(Applied::Unsuspect { up: false }));
    assert_eq!(rig.held(3), 0);

    rig.boot(3);
    let view = rig.view();
    let node = &view.nodes[&NodeId(3)];
    assert!(node.up && !node.stopped);
}

#[test]
fn more_voters_count_the_reports_again() {
    let mut rig = rig(1, 4);
    rig.suspect(1, 4, 1).expect("reported");
    assert_eq!((rig.is_up(4), rig.held(4)), (false, 0));
    let command = Command::Promote {
        by: ADMIN,
        expect: vec![ReplicaId(1)],
        nodes: vec![NodeId(2), NodeId(3)],
    };
    rig.run(command).expect("recorded");
    let slot = rig.registry.next_slot();
    let decided = Decided {
        voters: (1..=3).map(ReplicaId).collect(),
        from: Slot(slot.0 + 64),
    };
    let entries = rig.registry.apply_decided(slot, Some(&decided), &[]);
    assert_eq!(entries.expect("next").changed.nodes, []);
    while rig.registry.next_slot() < decided.from {
        let slot = rig.registry.next_slot();
        rig.registry.apply_slot(slot, &[]).expect("next");
        assert!(!rig.is_up(4));
    }
    // One of three does not outvote the others.
    let entries = rig.registry.apply_slot(decided.from, &[]).expect("next");
    assert_eq!(entries.changed.nodes, [NodeId(4)]);
    assert!(rig.is_up(4));
    assert_eq!(rig.reporters(4), [1]);
}

#[test]
fn nothing_moves_to_a_node_that_falls_in_the_same_slot() {
    let mut rig = rig_with(128, 3, 5);
    for node in [4, 5] {
        rig.suspect(1, node, 1).expect("reported");
    }
    // Some of what the fourth held would go to the fifth if that stayed.
    let mut alone = rig_with(128, 3, 5);
    let before = alone.held(5);
    for voter in [1, 2] {
        alone.suspect(voter, 4, 1).expect("reported");
    }
    assert!(alone.held(5) > before);

    let slot = rig.registry.next_slot();
    rig.registry.edit(|state| {
        state.cluster.voters.truncate(1);
        let all: Vec<_> = state.nodes.keys().copied().collect();
        state.count_reports(slot, &all, &mut Changes::default());
    });
    let view = rig.view();
    let fell = |id: NodeId| id == NodeId(4) || id == NodeId(5);
    for shard in &view.shards {
        assert!(!fell(shard.current().expect("assigned").sequencer.node));
        assert!(shard.epochs.len() <= 2, "it moved more than once");
    }
}

#[test]
fn the_first_node_back_does_not_take_every_shard() {
    let voter = Bootstrap {
        roles: Roles::NONE,
        ..bootstrap(1, 32)
    };
    let mut rig = Rig::cold(voter, vec![plain_node(), plain_node()]);
    for node in 1..=3 {
        rig.boot(node);
    }
    for registry in [&mut rig.registry, &mut rig.restored] {
        registry.edit(|state| state.cluster.voters.truncate(1));
    }
    for node in [2, 3] {
        rig.suspect(1, node, 1).expect("reported");
    }
    let unassigned = |rig: &Rig| rig.view().shards.iter().all(|s| s.current.is_none());
    assert!(unassigned(&rig));
    rig.unsuspect(1, 2, 2).expect("reached again");
    assert!(rig.is_up(2) && unassigned(&rig));
    rig.unsuspect(1, 3, 2).expect("reached again");
    assert!(rig.view().shards.iter().all(|s| s.current.is_some()));
}
