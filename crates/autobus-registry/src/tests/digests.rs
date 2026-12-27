//! What a node makes of the digests of others.

use autobus_core::wire::Digest;

use super::*;
use crate::digests::Digests;

fn digest(slot: u64, state: u8) -> Digest {
    Digest {
        generation: GENERATION,
        through: Slot(slot),
        schema: 1,
        sha256: [state; 32],
    }
}

/// Five nodes that have booted, and what the others said to one of them.
struct Seen {
    rig: Rig,
    digests: Digests,
    /// The slot that whoever speaks next has applied.
    applied: Slot,
}

impl Seen {
    fn new(voters: &[u32]) -> Self {
        let mut seen = Self {
            rig: Rig::new(1, 1, 5),
            digests: Digests::default(),
            applied: Slot(6_000),
        };
        seen.vote(voters);
        seen
    }

    fn vote(&mut self, voters: &[u32]) {
        for registry in [&mut self.rig.registry, &mut self.rig.restored] {
            registry.edit(|state| {
                state.cluster.voters = voters.iter().copied().map(ReplicaId).collect();
            });
        }
    }

    fn report(&mut self, node: u64, digests: &[Digest]) {
        self.report_as(self.rig.incarnation(node), digests);
    }

    fn report_as(&mut self, from: Incarnation, digests: &[Digest]) {
        self.applied = Slot(self.applied.0 + 1);
        self.digests.report(from, self.applied, digests);
    }

    /// What `node` said before all that was heard of it.
    fn report_late(&mut self, node: u64, digests: &[Digest]) {
        let from = self.rig.incarnation(node);
        self.digests.report(from, Slot(5_500), digests);
    }

    /// Who is found to differ at which slot, and whether this node stops.
    fn compare(&mut self, own: &[Digest]) -> (Vec<(u64, u64)>, bool) {
        let view = self.rig.view();
        let Some(comparison) = self.digests.compare(own, &view) else {
            return (Vec::new(), false);
        };
        let news = comparison.news.iter().map(|(node, (ours, theirs))| {
            assert_eq!(ours.through, theirs.through);
            assert!(own.contains(ours) && ours.sha256 != theirs.sha256);
            (node.0, ours.through.0)
        });
        (news.collect(), comparison.is_outvoted)
    }
}

#[test]
fn a_node_stops_only_against_more_than_half_of_the_voters() {
    let own = [digest(1_023, 0)];
    // Node 1 is one of the voters, or none of them.
    for (voters, stops_at) in [
        (&[2][..], 1),
        (&[1, 2], 1),
        (&[2, 3], 1),
        (&[1, 2, 3], 2),
        (&[2, 3, 4], 2),
        (&[1, 2, 3, 4], 3),
        (&[1, 2, 3, 4, 5], 3),
    ] {
        let mut seen = Seen::new(voters);
        assert_eq!(seen.compare(&own), (vec![], false));
        let others = voters.iter().filter(|voter| **voter != 1);
        for (against, voter) in (1..).zip(others) {
            // Each of them holds a state of its own.
            let voter = u64::from(*voter);
            seen.report(voter, &[digest(1_023, against)]);
            let expected = (vec![(voter, 1_023)], against >= stops_at);
            assert_eq!(seen.compare(&own), expected, "{against} of {voters:?}");
        }
        // Whoever comes back to the same state says nothing against it.
        for voter in voters {
            seen.report(u64::from(*voter), &own);
        }
        assert_eq!(seen.compare(&own), (vec![], false));
    }
}

/// It can only be damaged, and it is still one voter.
#[test]
fn a_voter_that_names_several_states_of_one_slot_counts_once() {
    let mut seen = Seen::new(&[1, 2, 3, 4, 5]);
    let several = [1, 2, 3, 4].map(|state| digest(1_023, state));
    seen.report(2, &several);
    let (told, stops) = seen.compare(&[digest(1_023, 0)]);
    assert_eq!((told, stops), (vec![(2, 1_023); 4], false));
}

#[test]
fn a_node_without_a_vote_stops_nobody() {
    let own = [digest(1_023, 0)];
    let mut seen = Seen::new(&[1]);
    for node in 2..=5 {
        seen.report(node, &[digest(1_023, 1)]);
    }
    let all = (2..=5).map(|node| (node, 1_023)).collect();
    assert_eq!(seen.compare(&own), (all, false));
}

#[test]
fn only_digests_of_the_same_slot_generation_and_schema_are_compared() {
    let own = [digest(1_023, 0), digest(2_047, 0)];
    let theirs = digest(2_047, 1);
    let others = [
        digest(3_071, 1),
        Digest {
            schema: 2,
            ..theirs
        },
        Digest {
            generation: GenerationId([0x22; 16]),
            ..theirs
        },
    ];
    let mut seen = Seen::new(&[2]);
    seen.report(2, &others);
    assert_eq!(seen.compare(&own), (vec![], false));
    seen.report(2, &[theirs]);
    assert_eq!(seen.compare(&own), (vec![(2, 2_047)], true));
}

#[test]
fn every_difference_is_told_once() {
    let own = [digest(1_023, 0), digest(2_047, 0)];
    let mut seen = Seen::new(&[1, 2, 3]);
    for (theirs, news) in [
        (&[digest(2_047, 1)][..], &[(2, 2_047)][..]),
        (&[digest(2_047, 1)], &[]),
        // An earlier slot, and then another state at the same one.
        (&[digest(1_023, 1), digest(2_047, 1)], &[(2, 1_023)]),
        (&[digest(1_023, 1), digest(2_047, 2)], &[(2, 2_047)]),
        (&[digest(1_023, 1), digest(2_047, 1)], &[]),
    ] {
        seen.report(2, theirs);
        assert_eq!(seen.compare(&own), (news.to_vec(), false), "{theirs:?}");
    }
    // Another node is another matter.
    seen.report(3, &[digest(1_023, 1)]);
    assert_eq!(seen.compare(&own), (vec![(3, 1_023)], true));
    // The next process of a node with the same state is not.
    seen.rig.boot(2);
    seen.report(2, &[digest(1_023, 1)]);
    assert_eq!(seen.compare(&own), (vec![], true));
}

#[test]
fn what_was_told_is_kept_as_long_as_the_own_digest() {
    let mut seen = Seen::new(&[1, 2, 3]);
    seen.report(2, &[digest(1_023, 1)]);
    for (own, news) in [
        (digest(1_023, 0), vec![(2, 1_023)]),
        (digest(5_119, 0), vec![]),
        (digest(1_023, 0), vec![(2, 1_023)]),
    ] {
        assert_eq!(seen.compare(&[own]), (news, false));
        seen.rig.boot(5);
    }
}

#[test]
fn differences_show_when_this_node_gets_there_last() {
    let mut seen = Seen::new(&[1, 2, 3]);
    for node in 2..=4 {
        seen.report(node, &[digest(1_023, 1)]);
    }
    assert_eq!(seen.compare(&[]), (vec![], false));
    // Nothing is compared twice without a reason.
    let own = [digest(1_023, 0)];
    assert_eq!(seen.compare(&own), (vec![], false));
    seen.rig.boot(5);
    let all = (2..=4).map(|node| (node, 1_023)).collect();
    assert_eq!(seen.compare(&own), (all, true));
}

#[test]
fn a_voter_is_measured_again_when_others_begin_to_vote() {
    let own = [digest(1_023, 0)];
    let mut seen = Seen::new(&[1, 2, 3]);
    for node in [3, 4, 5] {
        seen.report(node, &[digest(1_023, 1)]);
    }
    let all = (3..=5).map(|node| (node, 1_023)).collect();
    assert_eq!(seen.compare(&own), (all, false));
    seen.rig.boot(2);
    seen.vote(&[1, 2, 3, 4, 5]);
    assert_eq!(seen.compare(&own), (vec![], true));
}

#[test]
fn what_an_earlier_boot_said_stops_nobody() {
    let own = [digest(1_023, 0)];
    let mut seen = Seen::new(&[1, 2, 3]);
    let last = seen.rig.incarnation(2);
    seen.report(2, &[digest(1_023, 1)]);
    assert_eq!(seen.compare(&own), (vec![(2, 1_023)], false));
    // Its next process is well. Neither what is kept of the last one nor
    // what still arrives from it says anything about that.
    let next = seen.rig.boot(2);
    seen.report(3, &[digest(1_023, 1)]);
    assert_eq!(seen.compare(&own), (vec![(3, 1_023)], false));
    seen.report_as(last, &[digest(1_023, 2)]);
    assert_eq!(seen.compare(&own), (vec![], false));
    seen.report_as(next, &own);
    seen.report_as(last, &[digest(1_023, 2)]);
    assert_eq!(seen.compare(&own), (vec![], false));
}

#[test]
fn what_a_banned_boot_said_stops_nobody() {
    let own = [digest(1_023, 0)];
    let other = [digest(1_023, 1)];
    let mut seen = Seen::new(&[1, 2, 3, 4, 5]);
    // No epoch is open on a banned boot, so the owner of the shard is none.
    let owner = seen.rig.epoch(seen.rig.current()).sequencer.node.0;
    let (mut free, mut rest): (Vec<_>, Vec<_>) = (2..=5).partition(|node| *node != owner);
    rest.extend(free.split_off(2));
    let differ = |nodes: &[u64]| nodes.iter().map(|n| (*n, 1_023)).collect::<Vec<_>>();
    for node in &free {
        seen.report(*node, &other);
    }
    assert_eq!(seen.compare(&own), (differ(&free), false));
    for node in &free {
        let banned = seen.rig.incarnation(*node);
        for registry in [&mut seen.rig.registry, &mut seen.rig.restored] {
            registry.edit(|state| {
                let node = state.nodes.get_mut(&banned.node).expect("a node");
                node.banned.insert(banned);
                node.up = false;
            });
        }
    }
    // There are still five voters, so two are not enough.
    rest.sort_unstable();
    for node in &rest {
        seen.report(*node, &other);
    }
    assert_eq!(seen.compare(&own), (differ(&rest), false));
    // The next boot of a banned one is heard like any other.
    let next = seen.rig.boot(free[0]);
    seen.report_as(next, &other);
    assert_eq!(seen.compare(&own), (vec![], true));
}

#[test]
fn what_a_blocked_voter_says_stops_nobody() {
    let own = [digest(1_023, 0)];
    let other = [digest(1_023, 1)];
    let mut seen = Seen::new(&[1, 2, 3]);
    let changed = seen.rig.view().nodes[&NodeId(3)].changed;
    let command = super::shut_out::block(3, changed, true);
    seen.rig.run(command).expect("two are left");
    for node in [2, 3] {
        seen.report(node, &other);
    }
    let differ = vec![(2, 1_023), (3, 1_023)];
    assert_eq!(seen.compare(&own), (differ, false), "one of three counts");
    let changed = seen.rig.view().nodes[&NodeId(3)].changed;
    let command = super::shut_out::unblock(3, changed);
    seen.rig.run(command).expect("let in");
    assert_eq!(seen.compare(&own), (vec![], true));
}

#[test]
fn a_boot_that_this_node_has_yet_to_apply_counts_from_then_on() {
    let own = [digest(1_023, 0), digest(2_047, 0)];
    let mut seen = Seen::new(&[1, 2]);
    let early = Incarnation {
        boot_slot: seen.rig.registry.next_slot(),
        ..seen.rig.incarnation(2)
    };
    // It takes the place of the one before it at once.
    seen.report(2, &[digest(2_047, 1)]);
    seen.report_as(early, &[digest(1_023, 1)]);
    assert_eq!(seen.compare(&own), (vec![], false));
    assert_eq!(seen.rig.boot(2), early);
    assert_eq!(seen.compare(&own), (vec![(2, 1_023)], true));
}

#[test]
fn a_digest_that_is_gone_is_still_told_and_counts_no_more() {
    let mut seen = Seen::new(&[1, 2]);
    seen.report(2, &[digest(1_023, 1)]);
    // It took over the state of another node, and with it lost its digests.
    seen.report(2, &[]);
    assert_eq!(seen.compare(&[]), (vec![], false));
    seen.rig.boot(5);
    let own = [digest(1_023, 0)];
    assert_eq!(seen.compare(&own), (vec![(2, 1_023)], false));
}

#[test]
fn no_more_digests_are_looked_at_than_a_node_keeps() {
    let own = [digest(1_023, 0), digest(5_119, 0)];
    let theirs: Vec<_> = (1..=5).map(|n| digest(n * 1_024 - 1, 1)).collect();
    let mut seen = Seen::new(&[1, 2, 3]);
    seen.report(2, &theirs);
    assert_eq!(seen.compare(&own), (vec![(2, 5_119)], false));
    // Nor are more kept.
    seen.report(3, &theirs[..1]);
    seen.report(3, &theirs[1..]);
    assert_eq!(seen.compare(&own), (vec![(3, 5_119)], true));
}

#[test]
fn only_the_latest_message_says_what_a_node_holds() {
    let own = [digest(1_023, 0), digest(2_047, 0)];
    let differs = [digest(1_023, 1)];
    // One that says less does not take back what the node holds.
    let mut seen = Seen::new(&[1, 2, 3]);
    seen.report(2, &differs);
    seen.report_late(2, &[]);
    seen.report(3, &differs);
    let both = vec![(2, 1_023), (3, 1_023)];
    assert_eq!(seen.compare(&own), (both, true));

    // Nor does one that says more bring back what it gave up.
    let mut seen = Seen::new(&[1, 2, 3]);
    seen.report(2, &differs);
    assert_eq!(seen.compare(&own), (vec![(2, 1_023)], false));
    seen.report(2, &[]);
    seen.report_late(2, &differs);
    seen.report(3, &differs);
    assert_eq!(seen.compare(&own), (vec![(3, 1_023)], false));
    // What it says is news all the same.
    seen.report_late(2, &[digest(1_023, 2), digest(2_047, 1)]);
    let news = vec![(2, 1_023), (2, 2_047)];
    assert_eq!(seen.compare(&own), (news, false));

    // Two at once are two states, and both are told.
    let mut seen = Seen::new(&[1, 2, 3]);
    seen.report(2, &differs);
    seen.report(2, &[digest(1_023, 2)]);
    let twice = vec![(2, 1_023), (2, 1_023)];
    assert_eq!(seen.compare(&own), (twice, false));
}

#[test]
fn differences_at_different_slots_make_no_majority() {
    let own = [digest(1_023, 0), digest(2_047, 0)];
    let mut seen = Seen::new(&[1, 2, 3]);
    seen.report(2, &[digest(1_023, 1), own[1]]);
    seen.report(3, &[own[0], digest(2_047, 1)]);
    let both = vec![(2, 1_023), (3, 2_047)];
    assert_eq!(seen.compare(&own), (both, false));
    // Two at the same one do.
    seen.report(3, &[digest(1_023, 2), digest(2_047, 1)]);
    assert_eq!(seen.compare(&own), (vec![(3, 1_023)], true));
}
