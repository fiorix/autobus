//! Records that a disk loses, up to the point where the node has them again.

use autobus_core::registry::{Concern, EpochView, Rejected};

use super::*;
use crate::{Alert, Lacks};

const NAME: &str = "orders";

impl Cluster {
    // Three records, in an epoch that has ended since and is on record as
    // held by all nodes. Every node has compared what it holds. Each
    // record is in a block of its own, as damage takes a whole block.
    fn with_an_epoch_that_ended() -> Self {
        Self::of_nodes_with_records(3)
    }

    fn of_nodes_with_records(count: usize) -> Self {
        let mut cluster = Self::of(count);
        for _ in 0..3 {
            cluster.publish(3, NAME, None).expect("acknowledged");
            cluster.pass(2_000);
        }
        cluster.end_epoch();
        cluster
    }

    fn end_epoch(&mut self) {
        let count = self.members.len();
        let replicas = self.first_epoch().replicas;
        let member = replicas[1].node.0;
        if count > replicas.len() {
            // Another node makes a copy in the place of a member that cannot
            // answer for its own.
            self.crash(member);
            let all: Vec<NodeId> = self.nodes().map(NodeId).collect();
            let mut log = self.log.borrow_mut();
            assert!(log.registry.suspect(&all, NodeId(member)));
            drop(log);
            self.pass_until(500, 60_000, "a copy in its place", |cluster| {
                cluster.first_epoch().phase == Phase::Recovered
            });
        } else {
            self.leave(member, &mut BTreeMap::new());
        }
        self.start(member);
        self.pass_until(500, 30_000, "all copies on record", |cluster| {
            let first = cluster.first_epoch();
            first.phase == Phase::Recovered
                && cluster.holders().len() == count
                && cluster.all_compared()
        });
    }

    fn first_epoch(&self) -> EpochView {
        let view = self.view();
        let shard = view.shard(shard_of(&queue(NAME), SHARDS));
        (*shard.expect("a shard").epochs[0]).clone()
    }

    fn holders(&self) -> Vec<u64> {
        let first = self.first_epoch();
        let holders: BTreeSet<_> = first.locations.iter().map(|copy| copy.node.0).collect();
        holders.into_iter().collect()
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

    fn copied(&mut self, node: u64) -> u64 {
        let page = self.core(node).metrics().into_text();
        let mut lines = page.lines();
        let copied = lines.find_map(|line| line.strip_prefix("autobus_node_copied_records_total "));
        copied.expect("a number").parse().expect("a number")
    }

    // The node copies as many records as it lost since it started. It does not
    // wait until it has told anybody. Then its own disk has all of the epoch,
    // also for a process that starts on it.
    #[track_caller]
    fn is_mended(&mut self, node: u64, lost: u64) {
        for _ in 0..100 {
            if self.copied(node) == lost {
                break;
            }
            self.pass(100);
        }
        assert_eq!(self.copied(node), lost);
        self.pass_until(100, 10_000, "it has compared", |cluster| {
            cluster.view().nodes[&NodeId(node)].compared
        });
        assert_eq!(self.lacks(node), []);
        let said = self.first_epoch().lacks_said(NodeId(node));
        self.stop(node);
        self.start(node);
        for _ in 0..10 {
            self.pass(1_000);
        }
        let first = self.first_epoch();
        assert_eq!(first.lacks(NodeId(node)), []);
        assert_eq!(first.lacks_said(NodeId(node)), said, "it had more to say");
        assert_eq!(self.copied(node), 0);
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
    cluster.is_mended(1, 1);
}

/// The next line may only come a minute after the last, and a copy takes a
/// moment. What was damaged in between is told all the same, or nobody would
/// hear of a disk that goes on losing records.
#[test]
fn damage_that_is_repaired_before_the_next_line_is_told_as_well() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    let one = cluster.first_epoch().key;
    let told = [Alert::Lacking(Some(Lacks { epochs: 1, one }))];
    let is_told = |cluster: &mut Cluster, awaited: &[Alert]| {
        for _ in 0..61 {
            cluster.pass(1_000);
            let heard = cluster.core(1).take_alerts();
            if !heard.is_empty() {
                assert_eq!(heard, awaited);
                return;
            }
        }
        panic!("not told: {awaited:?}");
    };
    for nth in 0..2 {
        let (file, at) = cluster.on_its_disk(1)[nth].clone();
        let disk = &cluster.members[0].disk;
        disk.corrupt(&file, at, 1).expect("a bit flips");
        assert_eq!(cluster.read(1, NAME), ["1:1", "1:2", "1:3"]);
        cluster.pass(1_000);
        assert_eq!(cluster.lacks(1), [], "it is whole by now");
        is_told(&mut cluster, &told);
        is_told(&mut cluster, &[Alert::Lacking(None)]);
    }
}

/// Whoever runs the node hears of it, whether a start found it or a read, and
/// that it is over.
#[test]
fn a_node_says_that_it_lacks_records_and_when_it_has_them_again() {
    let mut cluster = Cluster::with_an_epoch_that_ended();
    let one = cluster.first_epoch().key;
    let lacks = Lacks { epochs: 1, one };
    cluster.stop(1);
    assert!(cluster.damage_nth(1, 1));
    cluster.start(1);
    cluster.pass(1_000);
    let told = [Alert::Lacking(Some(lacks))];
    assert_eq!(cluster.core(1).take_alerts(), told);
    for _ in 0..30 {
        cluster.pass(1_000);
    }
    assert_eq!(cluster.copied(1), 1);
    assert_eq!(cluster.core(1).take_alerts(), [], "a minute has not passed");
    for _ in 0..120 {
        cluster.pass(1_000);
    }
    assert_eq!(cluster.core(1).take_alerts(), [Alert::Lacking(None)]);

    let (file, at) = cluster.on_its_disk(1)[2].clone();
    let disk = &cluster.members[0].disk;
    disk.corrupt(&file, at, 1).expect("a bit flips");
    assert_eq!(cluster.read(1, NAME), ["1:1", "1:2", "1:3"]);
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    let heard = cluster.core(1).take_alerts();
    assert_eq!(heard, [told[0], Alert::Lacking(None)]);
    for node in 2..=3 {
        assert_eq!(cluster.core(node).take_alerts(), [], "node {node} is well");
    }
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
    cluster.is_mended(1, 1);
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
    cluster.is_mended(1, 1);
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
    cluster.is_mended(1, 3);
}

/// The disk of a member is one from before the records came, and nobody has said
/// yet how far it had written when it looks at what it lacks. Its store never
/// finds out, so it is the registry that brings it up.
#[test]
fn a_node_says_that_it_lacks_records_that_its_store_knows_nothing_of() {
    // Once the registry has something new for it at the moment when it is to
    // speak, and once it has not.
    for late in [0, 300] {
        let mut cluster = Cluster::new();
        let copy = cluster.copy_of(2);
        for _ in 0..3 {
            cluster.publish(3, NAME, None).expect("acknowledged");
        }
        cluster.pass(2_000);
        cluster.pass(late);
        assert_ne!(cluster.sequencer(NAME), Some(2), "nobody else can say it");
        // The sequencer says it after a second, and copies can take longer.
        cluster.unsent.insert("Fetch");
        cluster.crash(2);
        cluster.set_back(2, copy);
        cluster.start(2);
        cluster.pass(100);
        let is_on_record =
            |cluster: &Cluster| !cluster.first_epoch().on_record(NodeId(2)).is_empty();
        assert!(!is_on_record(&cluster));
        assert_eq!(cluster.core(2).take_alerts(), []);
        cluster.pass_until(100, 5_000, "what it wrote on record", is_on_record);
        for _ in 0..30 {
            cluster.pass(100);
        }
        assert_eq!(cluster.lacks(2), [(1, 3)]);
        let one = cluster.first_epoch().key;
        let lacks = Lacks { epochs: 1, one };
        let heard = cluster.core(2).take_alerts();
        assert_eq!(heard, [Alert::Lacking(Some(lacks))], "{late} ms late");

        cluster.unsent.clear();
        for _ in 0..90 {
            cluster.pass(1_000);
        }
        assert_eq!((cluster.copied(2), cluster.lacks(2)), (3, vec![]));
        assert_eq!(cluster.core(2).take_alerts(), [Alert::Lacking(None)]);
    }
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
        cluster.pass_until(100, 30_000, "all have compared", Cluster::all_compared);
        assert_eq!((cluster.copied(node), cluster.lacks(node)), (1, vec![]));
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

/// The registry has all four nodes on record as holders. While all others lack
/// a record one of them has the only copy, and is not taken away unasked.
#[test]
fn a_node_has_the_last_copy_as_long_as_the_others_lack_it() {
    let mut cluster = Cluster::of_nodes_with_records(4);
    let (last, others) = (1, [2, 3, 4]);
    let block = |cluster: &mut Cluster| {
        let command = Command::Block {
            by: ADMIN,
            node: NodeId(last),
            expect: cluster.view().nodes[&NodeId(last)].changed,
            force: false,
        };
        let through = cluster.core(2);
        through.admin(900, ADMIN, command);
        cluster.settle();
        let mut answers = cluster.core(2).take_answers();
        match answers.pop() {
            Some((900, Answer::Outcome(Ok(said)))) => said.map(|_| ()),
            other => panic!("{other:?}"),
        }
    };
    cluster.crash(last);
    for node in &others {
        cluster.crash(*node);
        assert!(cluster.damage_nth(*node, 1));
    }
    for node in &others {
        cluster.start(*node);
    }
    cluster.pass_until(100, 60_000, "all others have compared", |cluster| {
        // The one that was a spare has all three in one block.
        let lacks = |node: &u64| {
            let lacks = cluster.lacks(*node);
            lacks
                .iter()
                .any(|(first, last)| (*first..=*last).contains(&2))
        };
        let view = cluster.view();
        let mut nodes = view.nodes.iter().filter(|(id, _)| id.0 != last);
        let shard = view.shard(shard_of(&queue(NAME), SHARDS));
        others.iter().all(lacks)
            && nodes.all(|(_, node)| node.compared)
            && shard.expect("a shard").unresolved().next().is_none()
    });
    let concerns = vec![Concern::HidesLastCopy { shards: 1 }];
    assert_eq!(block(&mut cluster), Err(Rejected::Unsafe { concerns }));
    cluster.start(last);
    // Those that ask each other in vain do not wait for long with it.
    cluster.pass_until(100, 20_000, "all have it again", |cluster| {
        others.iter().all(|node| cluster.lacks(*node).is_empty()) && cluster.all_compared()
    });
    assert_eq!(block(&mut cluster), Ok(()));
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
    let wanted = vec![(1, some), (2, all.clone()), (3, all.clone())];
    assert_eq!(said(&mut cluster, 1), wanted);
    // The first one has copied it since, because it was asked.
    cluster.crash(2);
    let wanted = vec![(1, all.clone()), (2, None), (3, all)];
    assert_eq!(said(&mut cluster, 30_000), wanted);
}

// The end of the epoch rests on a record that one node had on its disk, and
// that is damaged before anybody has a copy. Whoever recovers the epoch asks
// that node again. The others have their turn only after 15 s.
#[test]
fn a_member_that_finds_damage_once_the_end_is_fixed_is_asked_again() {
    let mut cluster = Cluster::new();
    for _ in 0..2 {
        cluster.publish(1, NAME, None).expect("acknowledged");
        cluster.pass(2_000);
    }
    cluster.publish(1, NAME, None).expect("acknowledged");
    cluster.unsent.insert("Verify");
    for node in [2, 3] {
        cluster.crash(node);
    }
    for node in [2, 3] {
        cluster.start(node);
    }
    cluster.pass_until(100, 30_000, "an end", |cluster| {
        cluster.first_epoch().phase == Phase::Decided
    });
    let said = |cluster: &Cluster| {
        let epoch = cluster.first_epoch();
        let said = epoch.evidence_of(NodeId(1));
        let tail = said.and_then(|said| said.tail.as_ref()).expect("a tail");
        (tail.clean, tail.tail.get())
    };
    assert_eq!(said(&cluster), (true, 3));
    let (file, at) = cluster.on_its_disk(1)[2].clone();
    let disk = &cluster.members[0].disk;
    disk.corrupt(&file, at, 1).expect("a bit flips");
    cluster.unsent.remove("Verify");
    cluster.pass_until(100, 3_000, "a word of the damage", |cluster| {
        said(cluster) == (false, 2)
    });
}
