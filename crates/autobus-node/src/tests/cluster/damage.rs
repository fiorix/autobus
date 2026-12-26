//! Records that a disk loses, up to the point where the node has them again.

use autobus_core::registry::EpochView;

use super::*;

const NAME: &str = "orders";

impl Cluster {
    // Three records, in an epoch that has ended since and is on record as
    // held by all three nodes. Every node has compared what it holds. Each
    // record is in a block of its own, as damage takes a whole block.
    fn with_an_epoch_that_ended() -> Self {
        let mut cluster = Self::new();
        for _ in 0..3 {
            cluster.publish(3, NAME, None).expect("acknowledged");
            cluster.pass(2_000);
        }
        cluster.end_epoch();
        cluster
    }

    fn end_epoch(&mut self) {
        self.stop(2);
        self.start(2);
        self.pass_until(500, 30_000, "all copies on record", |cluster| {
            let first = cluster.first_epoch();
            let all = [NodeId(1), NodeId(2), NodeId(3)];
            let has = |node: &NodeId| first.locations.iter().any(|copy| copy.node == *node);
            first.phase == Phase::Recovered && all.iter().all(has) && cluster.all_compared()
        });
    }

    fn first_epoch(&self) -> EpochView {
        let view = self.view();
        let shard = view.shard(shard_of(&queue(NAME), SHARDS));
        (*shard.expect("a shard").epochs[0]).clone()
    }

    fn all_compared(&self) -> bool {
        self.view().nodes.values().all(|node| node.compared)
    }

    fn lacks(&self, node: u64) -> Vec<(u64, u64)> {
        let first = self.first_epoch();
        let lacks = first.lacks(NodeId(node)).iter();
        let lacks = lacks.map(|range| (range.first().get(), range.last().get()));
        lacks.collect()
    }

    // The node says that it lacks `ranges`, and some time later that it lacks
    // nothing. Then its own disk has all of the epoch, also for a process
    // that starts on it.
    #[track_caller]
    fn is_mended(&mut self, node: u64, ranges: &[(u64, u64)]) {
        self.pass_until(100, 10_000, "the node says what it lacks", |cluster| {
            !cluster.lacks(node).is_empty()
        });
        assert_eq!(self.lacks(node), ranges);
        self.pass_until(100, 30_000, "it lacks nothing any more", |cluster| {
            cluster.lacks(node).is_empty()
        });
        self.pass_until(100, 10_000, "it has compared", |cluster| {
            cluster.view().nodes[&NodeId(node)].compared
        });
        let said = self.first_epoch().lacks_said(NodeId(node));
        assert!(said > Slot(0));
        self.stop(node);
        self.start(node);
        for _ in 0..10 {
            self.pass(1_000);
        }
        let first = self.first_epoch();
        assert_eq!(first.lacks(NodeId(node)), []);
        assert_eq!(first.lacks_said(NodeId(node)), said, "it had more to say");
        let all: Vec<u64> = self.nodes().filter(|other| *other != node).collect();
        for other in all {
            self.crash(other);
        }
        let store = self.core(node).store_mut();
        let whole = OffsetRange::after(Offset::ZERO, Offset::new(3).expect("offset"));
        assert_eq!(store.lacks(first.key, whole.as_slice()), []);
    }
}

/// It got damaged while the node was down.
#[test]
fn a_record_that_a_start_finds_damaged_is_told_and_copied_again() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    cluster.stop(1);
    assert!(cluster.damage_nth(1, 1));
    cluster.start(1);
    cluster.is_mended(1, &[(2, 2)]);
}

/// It got damaged while the node ran, and nobody knew until it was read.
#[test]
fn a_record_that_a_read_finds_damaged_is_told_and_copied_again() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    let (file, at) = cluster.on_its_disk(1)[1].clone();
    let disk = &cluster.members[0].disk;
    disk.corrupt(&file, at, 1).expect("a bit flips");
    let read = cluster.read(1, NAME);
    assert_eq!(read, ["1:1", "1:2", "1:3"], "another node has it");
    cluster.is_mended(1, &[(2, 2)]);
}

/// It got damaged while the node ran, and nobody wants it. The node looks
/// through its files by itself, a day after something was written to them.
#[test]
fn a_record_that_nobody_reads_is_found_damaged_and_copied_again() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    let (file, at) = cluster.on_its_disk(1)[1].clone();
    let disk = &cluster.members[0].disk;
    disk.corrupt(&file, at, 1).expect("a bit flips");
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    assert_eq!(cluster.lacks(1), [], "nobody has looked yet");
    cluster.pass(24 * 3_600_000);
    cluster.is_mended(1, &[(2, 2)]);
}

/// Its disk is one that was copied before the records came, and nothing on it
/// says that there should be any.
#[test]
fn a_disk_that_was_set_back_is_given_what_it_lacks() {
    let mut cluster = Cluster::new();
    let copy = cluster.copy_of(1);
    for _ in 0..3 {
        cluster.publish(3, NAME, None).expect("acknowledged");
    }
    cluster.end_epoch();
    cluster.crash(1);
    cluster.set_back(1, copy);
    cluster.start(1);
    cluster.is_mended(1, &[(1, 3)]);
}

/// The two that have a record take turns in losing it. As long as one has it
/// the other gets it back.
#[test]
fn a_record_survives_as_long_as_one_node_has_it() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    for round in 0..4 {
        let node = 1 + round % 3;
        cluster.stop(node);
        assert!(cluster.damage_nth(node, 0));
        cluster.start(node);
        cluster.pass_until(100, 10_000, "the node says what it lacks", |cluster| {
            !cluster.lacks(node).is_empty()
        });
        cluster.pass_until(100, 30_000, "it lacks nothing any more", |cluster| {
            cluster.lacks(node).is_empty() && cluster.all_compared()
        });
    }
    for node in 1..=3 {
        assert_eq!(cluster.read(node, NAME), ["1:1", "1:2", "1:3"]);
    }
}

/// Two nodes lack it and the third is down. Nobody makes it up, nobody gives
/// it up, and it is copied once the third is back.
#[test]
fn what_nobody_surely_has_is_waited_for() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    cluster.stop(1);
    assert!(cluster.damage_nth(1, 1));
    cluster.crash(2);
    assert!(cluster.damage_nth(2, 1));
    cluster.crash(3);
    cluster.start(1);
    cluster.start(2);
    for _ in 0..30 {
        cluster.pass(1_000);
    }
    assert_eq!(
        (cluster.lacks(1), cluster.lacks(2)),
        (vec![(2, 2)], vec![(2, 2)])
    );
    assert_eq!(cluster.first_epoch().decision.expect("an end").losses, []);
    cluster.start(3);
    cluster.pass_until(500, 60_000, "both have it again", |cluster| {
        cluster.lacks(1).is_empty() && cluster.lacks(2).is_empty()
    });
    for node in 1..=3 {
        assert_eq!(cluster.read(node, NAME), ["1:1", "1:2", "1:3"]);
    }
}

/// Before records are given up every node reads what it has of them. One that
/// is down says nothing, which is not that it has nothing.
#[test]
fn every_node_says_what_it_has_of_a_stretch() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    let (file, at) = cluster.on_its_disk(1)[1].clone();
    let disk = &cluster.members[0].disk;
    disk.corrupt(&file, at, 1).expect("a bit flips");
    let key = cluster.first_epoch().key;
    let range = |first, last| OffsetRange::new(Offset::new(first)?, Offset::new(last)?);
    let whole = range(1, 9).expect("a range");
    let said = |cluster: &mut Cluster, ms: u64| {
        cluster.core(3).who_has(7, key, whole);
        cluster.settle();
        cluster.pass(ms);
        let mut looks = cluster.core(3).take_looks();
        let (id, said) = looks.pop().expect("an answer");
        assert_eq!((id, looks.len()), (7, 0));
        let said = said.expect("it could look").into_iter();
        said.map(|held| (held.node.0, held.has)).collect::<Vec<_>>()
    };
    let all = Some(Vec::from_iter(range(1, 3)));
    let some = Some(Vec::from_iter(range(1, 1).into_iter().chain(range(3, 3))));
    let wanted = vec![(1, some.clone()), (2, all.clone()), (3, all.clone())];
    assert_eq!(said(&mut cluster, 1), wanted);
    cluster.crash(2);
    let wanted = vec![(1, some), (2, None), (3, all)];
    assert_eq!(said(&mut cluster, 30_000), wanted);
}
