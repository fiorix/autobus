//! What an operator changes of a node: where it is reached, its zone, its
//! weight and its roles.

use autobus_core::registry::{Concern, NodeChange, SettingsChange};

use super::moves::{refused, too_few};
use super::shut_out::remove;
use super::*;

const SECOND_MS: u64 = 1_000;

pub(super) fn update(node: u64, expect: Slot, change: NodeChange, force: bool) -> Command {
    Command::UpdateNode {
        by: ADMIN,
        node: NodeId(node),
        expect,
        change: Box::new(change),
        force,
    }
}

pub(super) fn weight(weight: u32) -> NodeChange {
    NodeChange {
        weight: Some(weight),
        ..NodeChange::default()
    }
}

pub(super) fn roles(roles: Roles) -> NodeChange {
    NodeChange {
        roles: Some(roles),
        ..NodeChange::default()
    }
}

pub(super) fn zone(zone: Option<&str>) -> NodeChange {
    NodeChange {
        zone: Some(zone.map(str::to_owned)),
        ..NodeChange::default()
    }
}

fn url(url: &str) -> NodeChange {
    NodeChange {
        url: Some(url.to_owned()),
        ..NodeChange::default()
    }
}

/// Has a cluster at rest move `rate` shards a minute.
pub(super) fn trickles(rate: u32) -> SettingsChange {
    SettingsChange {
        trickle_rebalance_rate: Some(rate),
        ..SettingsChange::default()
    }
}

impl Rig {
    pub(super) fn update(&mut self, node: u64, change: NodeChange, force: bool) -> Outcome {
        let expect = self.changed(node);
        self.run(update(node, expect, change, force))
    }

    pub(super) fn trickle(&mut self, rate: u32) {
        self.configure(trickles(rate), false).expect("may change");
    }
}

/// What was asked for is so. That somebody else changed the node after that
/// is no reason to say anything else.
#[test]
fn a_repeated_change_is_answered_with_the_last_change_of_the_node() {
    let mut rig = Rig::new(3, 4, 5);
    let first = update(5, rig.changed(5), weight(2), false);
    let slot = rig.registry.next_slot();
    let applied = Ok(Applied::UpdateNode { changed: slot });
    assert_eq!(rig.run(first.clone()), applied);
    let slot = rig.registry.next_slot();
    let drained = Ok(Applied::Drain { changed: slot });
    assert_eq!(rig.drain(5, false), drained);
    let before = rig.state_bytes();
    let again = Ok(Applied::UpdateNode { changed: slot });
    assert_eq!(rig.run(first), again);
    assert_eq!(rig.state_bytes(), before);
}

#[test]
fn a_change_of_a_node_changes_what_it_names_and_nothing_else() {
    let mut rig = Rig::new(3, 4, 5);
    let shown = |rig: &Rig| {
        let node = rig.view().nodes[&NodeId(2)].clone();
        (node.url, node.zone, node.weight, node.roles)
    };
    let (first, ..) = shown(&rig);
    let changes = [
        (zone(Some("a")), (&*first, Some("a"), 1, Roles::ALL)),
        (weight(64), (&first, Some("a"), 64, Roles::ALL)),
        (url("wss://b"), ("wss://b", Some("a"), 64, Roles::ALL)),
        (
            roles(Roles::STORAGE),
            ("wss://b", Some("a"), 64, Roles::STORAGE),
        ),
        (zone(None), ("wss://b", None, 64, Roles::STORAGE)),
        (
            NodeChange {
                url: Some(first.clone()),
                zone: Some(Some("c".to_owned())),
                weight: Some(1),
                roles: Some(Roles::ALL),
            },
            (&first, Some("c"), 1, Roles::ALL),
        ),
    ];
    let others = rig.view().nodes.clone();
    for (change, (url, zone, weight, roles)) in changes {
        // It is the only one with a zone, so there are fewer without it.
        let changed = rig.registry.next_slot();
        let outcome = rig.update(2, change.clone(), true);
        assert_eq!(outcome, Ok(Applied::UpdateNode { changed }), "{change:?}");
        let expected = (url.to_owned(), zone.map(str::to_owned), weight, roles);
        assert_eq!(shown(&rig), expected);
        assert_eq!(rig.changed(2), changed);
        // It is so already, whatever the operator saw.
        let before = rig.state_bytes();
        for expect in [Slot(0), changed] {
            let again = rig.run(update(2, expect, change.clone(), false));
            assert_eq!(again, Ok(Applied::UpdateNode { changed }));
        }
        assert_eq!(rig.state_bytes(), before);
    }
    for (id, node) in others.iter().filter(|(id, _)| **id != NodeId(2)) {
        let now = &rig.view().nodes[id];
        assert_eq!(format!("{now:?}"), format!("{node:?}"));
    }
}

#[test]
fn a_late_copy_of_a_change_undoes_no_later_one() {
    let mut rig = Rig::new(3, 4, 5);
    let expect = rig.changed(2);
    let first = update(2, expect, weight(5), false);
    rig.run(first.clone()).expect("changes");
    let current = rig.registry.next_slot();
    rig.update(2, weight(7), false).expect("changes");
    assert_eq!(rig.run(first), Err(Rejected::Changed { current }));
    // Not even if the two are about different things.
    let stale = update(2, expect, zone(Some("a")), true);
    assert_eq!(rig.run(stale), Err(Rejected::Changed { current }));
    // A drain counts as a change as well.
    let expect = current;
    let current = rig.registry.next_slot();
    rig.drain(2, false).expect("drains");
    let stale = update(2, expect, zone(Some("a")), true);
    assert_eq!(rig.run(stale), Err(Rejected::Changed { current }));
}

#[test]
fn a_node_can_only_be_what_a_node_can_be() {
    let mut rig = Rig::new(1, 1, 4);
    rig.hand_votes(&[1, 2, 3]);
    let long = |len: usize| "x".repeat(len);
    let good = [
        url(&long(2_048)),
        zone(Some(&long(255))),
        weight(0),
        weight(64),
    ];
    let bad = [
        NodeChange::default(),
        url(""),
        url(&long(2_049)),
        zone(Some("")),
        zone(Some(&long(256))),
        weight(65),
        weight(u32::MAX),
        roles(Roles::NONE),
        NodeChange {
            zone: Some(None),
            ..weight(65)
        },
    ];
    for change in bad {
        let outcome = rig.update(2, change.clone(), true);
        assert_eq!(outcome, Err(Rejected::Invalid), "{change:?}");
    }
    for change in good {
        rig.update(2, change, false).expect("changes");
    }
    let unknown = update(9, Slot(0), weight(2), true);
    assert_eq!(rig.run(unknown), Err(Rejected::UnknownNode));
    let mut stranger = update(2, rig.changed(2), weight(2), true);
    if let Command::UpdateNode { by, .. } = &mut stranger {
        *by = ClientKey([0; 32]);
    }
    assert_eq!(rig.run(stranger), Err(Rejected::NotPermitted));

    // What is said of a blocked node counts once it is let in again.
    rig.block(4, true).expect("blocked");
    rig.update(4, weight(9), false).expect("changes");
    rig.elapse(1);
    rig.finish_all();
    rig.run(remove(4, rig.changed(4), false)).expect("removed");
    let state = NodeState::Removed;
    let outcome = rig.update(4, weight(2), true);
    assert_eq!(outcome, Err(Rejected::NodeIs { state }));
}

#[test]
fn a_node_gives_up_the_seats_that_it_may_not_keep() {
    let seats = |rig: &Rig| {
        let view = rig.view();
        let open: Vec<_> = view.shards.iter().filter_map(|s| s.current()).collect();
        assert_eq!(open.len(), 12);
        let holds = open.iter().filter(|e| e.replica(NodeId(2)).is_some());
        let leads = open.iter().filter(|e| e.sequencer.node == NodeId(2));
        (holds.count(), leads.count())
    };
    for (change, stores, sequences) in [
        (weight(0), false, false),
        (roles(Roles::STORAGE), true, false),
        (roles(Roles::SEQUENCER), false, true),
        // These count for epochs that come later.
        (weight(9), true, true),
        (zone(Some("a")), true, true),
        (url("wss://elsewhere"), true, true),
    ] {
        let mut rig = Rig::new(3, 12, 5);
        rig.trickle(0);
        rig.limit(3, 0);
        let before = seats(&rig);
        assert!(before.0 > 0 && before.1 > 0);
        rig.update(2, change.clone(), false).expect("changes");
        assert_eq!(seats(&rig), before, "the next tick moves the first");
        for _ in 0..12 {
            rig.tick(SECOND_MS).expect("tick");
            assert!(rig.unresolved().len() <= 3, "{change:?}");
            rig.finish_all();
        }
        let after = seats(&rig);
        let expected = (
            if stores { before.0 } else { 0 },
            if sequences { before.1 } else { 0 },
        );
        assert_eq!(after, expected, "{change:?}");

        // It takes seats again, and gets none for that alone.
        let changes = [weight(1), roles(Roles::ALL)];
        for change in changes {
            rig.update(2, change, false).expect("changes");
        }
        rig.elapse(300 * SECOND_MS);
        assert_eq!(seats(&rig), after);
        rig.down(1).expect("down");
        assert!(seats(&rig) > after || stores && sequences, "{change:?}");
    }
}

#[test]
fn an_operator_reads_what_speaks_against_a_change_and_can_insist() {
    type Edit = fn(&mut Rig);
    /// How many replicas there are, the zones of the nodes if they have any,
    /// what happens first, the change of node 2, and what speaks against it.
    type Case = (
        &'static str,
        u8,
        &'static [&'static str],
        Edit,
        NodeChange,
        Vec<Concern>,
    );
    let zones = |rig: &mut Rig, zones: &[&str]| {
        for (node, name) in (1..).zip(zones) {
            rig.update(node, zone(Some(name)), true).expect("changes");
        }
    };
    let fewer = |left, need| Concern::FewerZones { left, need };
    let nothing: Edit = |_| {};
    let sequencers: Edit = |s| {
        s.update(1, roles(Roles::STORAGE), false).expect("changes");
        s.update(3, roles(Roles::STORAGE), false).expect("changes");
    };
    let cases: Vec<Case> = vec![
        ("four", 3, &["", "", "", ""], nothing, weight(0), vec![]),
        (
            "two are left",
            3,
            &["", "", ""],
            nothing,
            weight(0),
            vec![too_few(2, 3)],
        ),
        (
            "to store no more",
            3,
            &["", "", ""],
            nothing,
            roles(Roles::SEQUENCER),
            vec![too_few(2, 3)],
        ),
        (
            "it still stores",
            3,
            &["", "", ""],
            nothing,
            roles(Roles::STORAGE),
            vec![],
        ),
        (
            "the last sequencer",
            1,
            &["", "", ""],
            sequencers,
            roles(Roles::STORAGE),
            vec![Concern::NoSequencer],
        ),
        (
            "the last sequencer without weight",
            1,
            &["", "", ""],
            sequencers,
            weight(0),
            vec![Concern::NoSequencer],
        ),
        (
            "it has no weight already",
            3,
            &["", "", ""],
            |s| drop(s.update(2, weight(0), true).expect("changes")),
            roles(Roles::STORAGE),
            vec![],
        ),
        (
            "it drains already",
            3,
            &["", "", ""],
            |s| drop(s.drain(2, true).expect("drains")),
            weight(0),
            vec![],
        ),
        (
            "to the zone of another",
            3,
            &["a", "b", "c"],
            nothing,
            zone(Some("a")),
            vec![fewer(2, 3)],
        ),
        (
            "to no zone",
            3,
            &["a", "b", "c"],
            nothing,
            zone(None),
            vec![],
        ),
        (
            "another is in its zone",
            3,
            &["a", "b", "c", "b"],
            nothing,
            zone(Some("a")),
            vec![],
        ),
        (
            "that one is down",
            3,
            &["a", "b", "c", "b"],
            |s| drop(s.down(4).expect("down")),
            zone(Some("a")),
            vec![fewer(2, 3)],
        ),
        (
            "more zones than copies",
            3,
            &["a", "b", "c", "d"],
            nothing,
            zone(Some("a")),
            vec![],
        ),
        (
            "of two zones one is left",
            3,
            &["a", "b", "a", "a"],
            nothing,
            weight(0),
            vec![fewer(1, 2)],
        ),
        (
            "one copy needs one zone",
            1,
            &["a", "b", "a", "a"],
            nothing,
            weight(0),
            vec![],
        ),
        (
            "everything at once",
            3,
            &["a", "b", "c"],
            sequencers,
            weight(0),
            vec![too_few(2, 3), Concern::NoSequencer, fewer(2, 3)],
        ),
        (
            "it stores nothing",
            3,
            &["a", "b", "c", "a"],
            |s| drop(s.update(2, roles(Roles::SEQUENCER), true).expect("changes")),
            zone(Some("a")),
            vec![],
        ),
    ];
    for (what, replication, names, edit, change, concerns) in cases {
        let mut rig = Rig::new(replication, 2, names.len() as u64);
        if !names[0].is_empty() {
            zones(&mut rig, names);
        }
        edit(&mut rig);
        let before = rig.state_bytes();
        let outcome = rig.update(2, change.clone(), false);
        if !concerns.is_empty() {
            assert_eq!(outcome, refused(&concerns), "{what}");
            assert_eq!(rig.state_bytes(), before);
            rig.update(2, change, true).expect("the operator insists");
        } else {
            assert!(outcome.is_ok(), "{what}: {outcome:?}");
        }
    }
}
