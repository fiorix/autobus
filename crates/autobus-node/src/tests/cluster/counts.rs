//! What queues there are and what they have, asked at any node.

use autobus_core::id::GenerationId;
use autobus_core::ingress::{QueueEntry, QueueInfo};

use super::*;
use crate::count::{About, Counted};

impl Cluster {
    // What `node` says to a question, and after how many ms.
    fn counted(&mut self, node: u64, about: About) -> (Result<Counted, ReadError>, u64) {
        self.core(node).count(5, about);
        self.count_ends(node)
    }

    // The same for one it was asked before.
    fn count_ends(&mut self, node: u64) -> (Result<Counted, ReadError>, u64) {
        self.settle();
        for waited in (0..40_000).step_by(10) {
            let mut ended = self.core(node).take_counts();
            if let Some((id, result)) = ended.pop() {
                assert_eq!((id, ended.len()), (5, 0));
                return (result, waited);
            }
            self.pass(10);
        }
        panic!("the count at node {node} does not end");
    }

    pub(super) fn info(&mut self, node: u64, name: &str, after: Option<Cursor>) -> QueueInfo {
        match self.counted(node, About::Queue(queue(name), after)).0 {
            Ok(Counted::Queue(info)) => info,
            other => panic!("node {node} says {other:?} of {name}"),
        }
    }

    // All queues as `node` lists them, with at most `max_items` on a page.
    pub(super) fn list(&mut self, node: u64, max_items: u32) -> Vec<QueueEntry> {
        let (mut found, mut after) = (Vec::new(), None);
        loop {
            let about = About::Names(after.clone(), max_items);
            let Ok(Counted::Names(page)) = self.counted(node, about).0 else {
                panic!("node {node} has no list");
            };
            assert!(page.queues.len() <= max_items as usize);
            assert_eq!(page.uncounted, 0, "node {node}");
            found.extend(page.queues);
            if page.next_after.is_none() {
                return found;
            }
            assert!(page.next_after > after, "it goes on");
            after = page.next_after;
        }
    }

    // Holds what `node` says of every queue against what it serves of it.
    pub(super) fn check_counts(&mut self, node: u64, names: &[&str]) {
        let listed = self.list(node, 2);
        for entry in &listed {
            assert!(names.contains(&entry.queue.as_str()), "{entry:?}");
        }
        for name in names {
            let items = self.read_whole(node, name).items;
            let records: Vec<Position> = items
                .iter()
                .filter_map(|item| match item {
                    ReadItem::Record(record) => Some(record.position()),
                    ReadItem::Gap(_) => None,
                })
                .collect();
            let info = self.info(node, name, None);
            let expected = QueueInfo {
                first: records.first().copied(),
                last: records.last().copied(),
                records: records.len() as u64,
                uncounted: 0,
            };
            assert_eq!(info, expected, "{name} at node {node}");
            let entry = listed.iter().find(|entry| entry.queue.as_str() == *name);
            let entry = entry.map(|entry| (entry.first, entry.last, entry.records));
            let of_list = info.first.zip(info.last);
            let of_list = of_list.map(|(first, last)| (first, last, info.records));
            assert_eq!(entry, of_list, "{name} at node {node}");
            // And behind a record in the middle.
            if let Some(middle) = records.get(records.len() / 2) {
                let behind = self.info(node, name, Some(middle.cursor()));
                let expected = QueueInfo {
                    records: (records.len() - records.len() / 2 - 1) as u64,
                    ..info
                };
                assert_eq!(behind, expected, "{name} at node {node} after {middle}");
            }
        }
    }
}

const NAMES: [&str; 5] = ["orders", "queue-1", "queue-2", "queue-3", "queue-4"];

// A cluster of four in which every shard has something, in two epochs.
fn with_queues() -> Cluster {
    let mut cluster = Cluster::strict(4);
    for round in 0..3 {
        for (at, name) in NAMES.iter().enumerate() {
            for _ in 0..=at {
                // A shard that is on its way somewhere takes it a moment
                // later.
                let node = 1 + (at as u64 + round) % 4;
                let mut tries = (0..20).map(|_| {
                    cluster.pass(100);
                    cluster.publish(node, name, None).is_ok()
                });
                assert!(tries.any(|acked| acked), "{name}");
            }
        }
        if round == 1 {
            let drain = cluster.drain_of(2, false);
            assert!(matches!(cluster.ask(1, drain, false), Ok(Ok(_))));
            for _ in 0..50 {
                cluster.pass(20);
            }
        }
    }
    // By then every member has heard of the last commit.
    cluster.pass(1_000);
    cluster
}

#[test]
fn every_node_says_the_same_of_every_queue() {
    let mut cluster = with_queues();
    for node in 1..=4 {
        cluster.check_counts(node, &NAMES);
        for max_items in [1, 3, 5, 100] {
            let names = cluster.list(node, max_items).into_iter();
            let names: Vec<String> = names.map(|entry| entry.queue.to_string()).collect();
            assert_eq!(names, NAMES, "{max_items} a page");
        }
        let none = cluster.info(node, "no-such-queue", None);
        assert_eq!((none.first, none.last, none.records), (None, None, 0));
    }
}

#[test]
fn a_count_has_what_was_acknowledged_a_moment_ago() {
    let (mut cluster, members, outsider) = with_an_outsider();
    let generation = cluster.view().active_generation().expect("a generation");
    for count in 1..=3 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
        let info = cluster.info(outsider, "orders", None);
        let text = |place: Option<Position>| place.map(|place| place.cursor().to_string());
        assert_eq!(text(info.first), Some(format!("{generation}:1:1")));
        assert_eq!(text(info.last), Some(format!("{generation}:1:{count}")));
        assert_eq!((info.records, info.uncounted), (count, 0));
    }
}

#[test]
fn what_nobody_can_tell_is_said() {
    let (mut cluster, members, outsider) = with_an_outsider();
    for _ in 0..3 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
    }
    cluster.pass(100);
    // The sequencer says what is committed, and nobody has a page.
    cluster.lost.insert("Count");
    let info = cluster.info(outsider, "orders", None);
    assert_eq!((info.records, info.uncounted), (0, 3));
    cluster.lost.clear();
    let info = cluster.info(outsider, "orders", None);
    assert_eq!((info.records, info.uncounted), (3, 0));
    // Without the sequencer nobody knows where the queue ends today.
    cluster.cut(outsider, members[0]);
    let about = About::Queue(queue("orders"), None);
    let (result, waited) = cluster.counted(outsider, about);
    assert_eq!(result, Err(ReadError::Unavailable));
    assert_eq!(waited, 30_000);
}

#[test]
fn a_count_that_is_not_possible_ends_at_once() {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    let generation = cluster.view().active_generation().expect("a generation");
    let ahead = format!("{generation}:7:1");
    let unknown = format!("{}:1:1", GenerationId([0x9b; 16]));
    for node in [members[0], outsider] {
        for (cursor, error) in [
            (&ahead, ReadError::InvalidCursor),
            (&unknown, ReadError::HistoryUnavailable),
        ] {
            let cursor = Some(cursor.parse().expect("a cursor"));
            let about = About::Queue(queue("orders"), cursor);
            assert_eq!(cluster.counted(node, about), (Err(error), 0));
        }
        let none = cluster.counted(node, About::Names(None, 0));
        assert_eq!(none, (Err(ReadError::InvalidRequest), 0));
    }
    // A node that stops has no answer either, also for one it began.
    let lost = members[1];
    cluster.core(lost).store_mut().hold = true;
    let about = || About::Queue(queue("orders"), None);
    cluster.core(lost).count(5, about());
    cluster.core(lost).stop();
    cluster.core(lost).count(6, about());
    let unavailable = || Err(ReadError::Unavailable);
    let ended = cluster.core(lost).take_counts();
    assert_eq!(ended, [(5, unavailable()), (6, unavailable())]);
}

#[test]
fn many_counts_at_a_time_all_end() {
    let mut cluster = with_queues();
    let about = |id: u64| match id % 8 {
        0 => About::Names(None, 100),
        at => About::Queue(queue(NAMES[at as usize % 5]), None),
    };
    for id in 0..16 {
        cluster.core(3).count(id, about(id));
    }
    let mut ended = BTreeMap::new();
    for _ in 0..1_000 {
        ended.extend(cluster.core(3).take_counts());
        cluster.pass(10);
    }
    assert_eq!(ended.len(), 16);
    for (id, result) in ended {
        assert!(result.is_ok(), "{id}: {result:?}");
    }
    // More than that are turned away, and so is a third list. Nobody waits
    // for one that was dropped, and it makes room.
    for id in 0..17 {
        cluster.core(3).count(id, about(1));
    }
    let turned = |cluster: &mut Cluster| {
        let ended = cluster.core(3).take_counts().into_iter();
        let ended = ended.filter(|(_, result)| *result == Err(ReadError::Unavailable));
        ended.map(|(id, _)| id).collect::<Vec<u64>>()
    };
    assert_eq!(turned(&mut cluster), [16]);
    for id in 0..16 {
        cluster.core(3).drop_count(id);
    }
    for id in 20..23 {
        cluster.core(3).count(id, about(0));
    }
    assert_eq!(turned(&mut cluster), [22]);
}

#[test]
fn who_is_busy_with_another_count_is_asked_again() {
    let mut cluster = with_queues();
    let whole = cluster.list(1, 100);
    for node in 1..=4 {
        for busy in 1..=4 {
            cluster.core(busy).store_mut().busy_with_counts = true;
        }
        cluster.core(node).count(5, About::Names(None, 100));
        for _ in 0..30 {
            cluster.pass(10);
        }
        // One of them has time again, and later all of them.
        assert!(cluster.core(node).take_counts().is_empty());
        cluster.core(1 + node % 4).store_mut().busy_with_counts = false;
        for _ in 0..30 {
            cluster.pass(10);
        }
        for busy in 1..=4 {
            cluster.core(busy).store_mut().busy_with_counts = false;
        }
        let (result, waited) = cluster.count_ends(node);
        let Ok(Counted::Names(page)) = result else {
            panic!("node {node} says {result:?}");
        };
        let short = |entries: &[QueueEntry]| -> Vec<String> {
            let entries = entries.iter();
            entries
                .map(|e| format!("{} {} {} {}", e.queue, e.first, e.last, e.records))
                .collect()
        };
        assert_eq!(page.uncounted, 0, "node {node}");
        assert_eq!(short(&page.queues), short(&whole), "node {node}");
        assert!(waited <= 100, "node {node} took {waited} ms more");
    }
}

#[test]
fn a_node_waits_for_its_own_store_if_nobody_else_can_say_it() {
    let (mut cluster, members, _) = with_an_outsider();
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    cluster.pass(1_000);
    for other in (1..=4).filter(|node| *node != members[1]) {
        cluster.cut(members[1], other);
    }
    cluster.core(members[1]).store_mut().busy_with_counts = true;
    let about = About::Queue(queue("orders"), None);
    cluster.core(members[1]).count(5, about);
    for _ in 0..30 {
        cluster.pass(10);
    }
    assert!(cluster.core(members[1]).take_counts().is_empty());
    cluster.core(members[1]).store_mut().busy_with_counts = false;
    let (result, waited) = cluster.count_ends(members[1]);
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted), (1, 0));
    assert!(waited <= 50, "{waited} ms more");
}

#[test]
fn a_node_with_the_start_of_an_epoch_asks_another_for_the_rest() {
    let (mut cluster, members, _) = with_an_outsider();
    for _ in 0..3 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
    }
    cluster.pass(1_000);
    let shard = shard_of(&queue("orders"), SHARDS);
    let key = cluster.view().shard(shard).and_then(|shard| shard.current);
    let through = Offset::new(1).expect("an offset");
    cluster
        .core(members[1])
        .vouch_through(key.expect("an epoch"), through);
    let info = cluster.info(members[1], "orders", None);
    assert_eq!((info.records, info.uncounted), (3, 0));
}

#[test]
fn a_report_of_an_epoch_that_is_over_does_not_end_a_count() {
    let (mut cluster, members, _) = with_an_outsider();
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    let current = |cluster: &Cluster| {
        let view = cluster.view();
        let shard = view.shard(shard_of(&queue("orders"), SHARDS));
        let epoch = shard.and_then(|shard| shard.current());
        epoch.expect("an epoch").clone()
    };
    let old = current(&cluster);
    cluster.leave(members[0], &mut BTreeMap::new());
    cluster.start(members[0]);
    cluster.pass(10_000);
    let new = current(&cluster);
    assert!(new.key > old.key);
    let outsider = (1..=4).find(|node| new.replica(NodeId(*node)).is_none());
    let outsider = outsider.expect("a node without a copy");
    cluster
        .publish(new.sequencer.node.0, "orders", None)
        .expect("acknowledged");
    // The other members hear that it is committed.
    cluster.pass(1_000);
    cluster.cut(outsider, new.sequencer.node.0);
    cluster
        .core(outsider)
        .count(5, About::Queue(queue("orders"), None));
    cluster.settle();
    let id = cluster.core(outsider).asked_commit().expect("a question");
    let origin = Origin {
        peer: cluster.peer_id(new.sequencer.node.0),
        class: LinkClass::Data,
        dialed: true,
        link: 9_000,
    };
    let mut says = |key, committed| {
        let report = CommitReport {
            key,
            sequencer: new.sequencer,
            committed: Offset::new(committed).expect("an offset"),
        };
        let report = Some(report);
        let said = PeerMessage::Commits(Commits { id, report });
        cluster.core(outsider).peer(origin, said);
        cluster.settle();
        cluster.core(outsider).take_counts()
    };
    assert_eq!(says(old.key, 1), []);
    let ended = says(new.key, 1);
    let [(5, Ok(Counted::Queue(info)))] = &ended[..] else {
        panic!("{ended:?}");
    };
    assert_eq!((info.records, info.uncounted), (2, 0));
}

#[test]
fn a_slow_disk_does_not_keep_a_count_from_its_end() {
    let (mut cluster, members, outsider) = with_an_outsider();
    for _ in 0..3 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
    }
    for _ in 0..3 {
        cluster.pass(1_000);
    }
    for (slow, node) in [(members[0], outsider), (members[1], members[1])] {
        cluster.core(slow).store_mut().hold = true;
        let about = About::Queue(queue("orders"), None);
        let (result, waited) = cluster.counted(node, about);
        let Ok(Counted::Queue(info)) = result else {
            panic!("node {node} says {result:?}");
        };
        assert_eq!((info.records, info.uncounted), (3, 0));
        assert_eq!(waited, 5_000);
        cluster.core(slow).store_mut().hold = false;
        cluster.pass(1_000);
        assert!(cluster.core(node).take_counts().is_empty());
    }
}
