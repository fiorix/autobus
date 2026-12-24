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
}

impl Seen {
    fn new(voters: &[u32]) -> Self {
        let mut seen = Self {
            rig: Rig::new(1, 1, 5),
            digests: Digests::default(),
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
        self.digests.report(self.rig.incarnation(node), digests);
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
    seen.digests.report(last, &[digest(1_023, 2)]);
    assert_eq!(seen.compare(&own), (vec![], false));
    seen.digests.report(next, &own);
    seen.digests.report(last, &[digest(1_023, 2)]);
    assert_eq!(seen.compare(&own), (vec![], false));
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
    seen.digests.report(early, &[digest(1_023, 1)]);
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
