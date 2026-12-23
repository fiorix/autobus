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

#[test]
fn a_node_stops_only_against_more_than_half_of_the_voters() {
    let own = [digest(1_023, 0)];
    // Node 1 is one of the voters, or none of them.
    for (voters, votes, stops_at) in [
        (1, false, 1),
        (2, true, 1),
        (2, false, 1),
        (3, true, 2),
        (3, false, 2),
        (4, true, 3),
        (5, true, 3),
        (5, false, 3),
    ] {
        let first = if votes { 1 } else { 2 };
        let ids: Vec<_> = (first..first + voters).map(NodeId).collect();
        let others = ids.iter().filter(|id| **id != NodeId(1));
        let mut digests = Digests::default();
        assert!(!digests.is_outvoted(&own, &ids));
        for (against, voter) in (1..).zip(others) {
            // Each of them holds a state of its own.
            digests.report(*voter, &[digest(1_023, against)]);
            assert_eq!(
                digests.is_outvoted(&own, &ids),
                against >= stops_at,
                "{against} of {voters}"
            );
        }
        // Whoever comes back to the same state says nothing against it.
        for voter in &ids {
            digests.report(*voter, &own);
        }
        assert!(!digests.is_outvoted(&own, &ids));
    }
}

#[test]
fn a_node_without_a_vote_stops_nobody() {
    let own = [digest(1_023, 0)];
    let mut digests = Digests::default();
    for node in 2..=5 {
        digests.report(NodeId(node), &[digest(1_023, 1)]);
    }
    assert!(!digests.is_outvoted(&own, &[NodeId(1)]));
}

#[test]
fn only_digests_of_the_same_slot_generation_and_schema_are_compared() {
    let own = [digest(1_023, 0), digest(2_047, 0)];
    let voter = NodeId(2);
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
    let mut digests = Digests::default();
    digests.report(voter, &others);
    assert!(!digests.is_outvoted(&own, &[voter]));
    assert_eq!(digests.news(&own, voter), []);
    digests.report(voter, &[theirs]);
    assert!(digests.is_outvoted(&own, &[voter]));
}

#[test]
fn every_difference_is_told_once() {
    let voter = NodeId(2);
    let mut digests = Digests::default();
    let own = [digest(1_023, 0), digest(2_047, 0), digest(3_071, 0)];
    let theirs = [digest(1_023, 0), digest(2_047, 1), digest(3_071, 1)];
    digests.report(voter, &theirs[..2]);
    assert_eq!(digests.news(&own[..2], voter), [(own[1], theirs[1])]);
    assert_eq!(digests.news(&own[..2], voter), []);
    digests.report(voter, &theirs);
    assert_eq!(digests.news(&own, voter), [(own[2], theirs[2])]);
    assert_eq!(digests.news(&own, voter), []);
    // Another node is another matter.
    digests.report(NodeId(3), &theirs);
    assert_eq!(digests.news(&own, NodeId(3)).len(), 2);
}

#[test]
fn no_more_digests_are_looked_at_than_a_node_keeps() {
    let voter = NodeId(2);
    let own = [digest(5_119, 0)];
    let mut theirs: Vec<_> = (1..=4).map(|n| digest(n * 1_024 - 1, 0)).collect();
    theirs.push(digest(5_119, 1));
    let mut digests = Digests::default();
    digests.report(voter, &theirs);
    assert_eq!(digests.news(&own, voter), []);
    digests.report(voter, &theirs[1..]);
    assert_eq!(digests.news(&own, voter), [(own[0], theirs[4])]);
}
