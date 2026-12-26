//! What queues there are and what they have, asked at any node.

use autobus_core::id::{GenerationId, ShardId};
use autobus_core::ingress::{QueueEntry, QueueInfo};
use autobus_core::store::StoreOp;

use super::*;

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
    // Without the sequencer a node that is no member does not know where the
    // queue ends today. A member that has heard of the commit of everything it
    // stored does: nothing is acknowledged that it has not stored.
    cluster.cut(outsider, members[0]);
    cluster.cut(members[1], members[0]);
    for (node, told, wait) in [(outsider, (0, 1), 2_000), (members[1], (3, 0), 0)] {
        let about = About::Queue(queue("orders"), None);
        let (result, waited) = cluster.counted(node, about);
        let Ok(Counted::Queue(info)) = result else {
            panic!("node {node} says {result:?}");
        };
        assert_eq!((info.records, info.uncounted), told, "node {node}");
        assert_eq!(waited, wait, "node {node}");
    }
}

#[test]
fn a_list_has_what_there_is_without_a_shard_that_nobody_speaks_for() {
    let mut cluster = with_queues();
    let whole = cluster.list(1, 100);
    // Of one shard this node has no copy, and it does not reach the node
    // that leads it. It can lead more of that kind.
    let view = cluster.view();
    let epochs = view.shards.iter().filter_map(|shard| shard.current());
    let led: Vec<(ShardId, u64, u64)> = epochs
        .filter_map(|epoch| {
            let outsider = (1..=4).find(|node| epoch.replica(NodeId(*node)).is_none());
            Some((epoch.key.shard, outsider?, epoch.sequencer.node.0))
        })
        .collect();
    let (_, node, sequencer) = led[0];
    cluster.cut(node, sequencer);
    let (result, waited) = cluster.counted(node, About::Names(None, 100));
    let Ok(Counted::Names(page)) = result else {
        panic!("{result:?}");
    };
    let is_other = |entry: &&QueueEntry| {
        let shard = shard_of(&entry.queue, SHARDS);
        !led.contains(&(shard, node, sequencer))
    };
    let expected: Vec<&QueueEntry> = whole.iter().filter(is_other).collect();
    let others: Vec<&QueueEntry> = page.queues.iter().filter(is_other).collect();
    assert_eq!(others, expected);
    assert!(!expected.is_empty() && page.uncounted > 0, "{page:?}");
    assert!((2_000..2_100).contains(&waited), "{waited} ms");
}

#[test]
fn what_was_counted_is_said_when_the_time_is_up() {
    let mut cluster = with_queues();
    // Nobody has time for it, but for one in the first moment.
    for node in 1..=4 {
        cluster.core(node).store_mut().busy_with_counts = node != 2;
    }
    let settle_one = |cluster: &mut Cluster| {
        cluster.core(1).count(5, About::Names(None, 100));
        cluster.settle();
        cluster.core(2).store_mut().busy_with_counts = true;
    };
    settle_one(&mut cluster);
    let (result, waited) = cluster.count_ends(1);
    let Ok(Counted::Names(page)) = result else {
        panic!("{result:?}");
    };
    assert_eq!(waited, 30_000);
    let records: u64 = page.queues.iter().map(|entry| entry.records).sum();
    // As many as were published, three rounds of one to five.
    assert_eq!(records + page.uncounted, 45);
    assert!(records > 0 && page.uncounted > 0, "{page:?}");
}

#[test]
fn a_hole_that_nobody_can_fill_takes_only_itself() {
    let (mut cluster, members, outsider) = with_orders(7);
    cluster.leave(members[0], &mut BTreeMap::new());
    cluster.start(members[0]);
    for _ in 0..8 {
        cluster.pass(500);
    }
    assert_eq!(phase_of_the_first(&cluster), Phase::Recovered);
    // Offsets 3 and 4 are nowhere, and nobody has all of the rest.
    let shard = shard_of(&queue("orders"), SHARDS);
    let range = |first, last| {
        let at = |offset| Offset::new(offset).expect("an offset");
        OffsetRange::new(at(first), at(last)).expect("a range")
    };
    cluster.core(outsider).edit_view(|view| {
        let shard = Arc::make_mut(&mut view.shards[shard.0 as usize]);
        let copies = &mut Arc::make_mut(&mut shard.epochs[0]).locations;
        let pieces = [range(1, 2), range(5, 5), range(6, 7)];
        for (copy, piece) in copies.iter_mut().zip(pieces) {
            copy.range = piece;
        }
        assert_eq!(copies.len(), 3);
    });
    let info = cluster.info(outsider, "orders", None);
    assert_eq!((info.records, info.uncounted), (5, 2));
    let at = |place: Option<Position>| place.map(|place| place.offset().get());
    assert_eq!((at(info.first), at(info.last)), (Some(1), Some(7)));
}

#[test]
fn one_queue_goes_before_the_rest_of_a_list() {
    let mut cluster = with_queues();
    // It leads the shard, so it has nobody to ask, and the others have no
    // time.
    let node = cluster.sequencer("orders").expect("a sequencer");
    for other in (1..=4).filter(|other| *other != node) {
        cluster.core(other).store_mut().busy_with_counts = true;
    }
    let store = cluster.core(node).store_mut();
    store.keep_back = Some(|op| matches!(op, StoreOp::Count(_)));
    cluster.core(node).count(1, About::Names(None, 100));
    cluster.settle();
    // The store takes no other one meanwhile.
    cluster.core(node).store_mut().busy_with_counts = true;
    let about = About::Queue(queue("orders"), None);
    cluster.core(node).count(2, about);
    cluster.settle();
    assert_eq!(cluster.core(node).take_counts(), []);
    // The one question of the list that is under way ends, and no time
    // passes.
    let store = cluster.core(node).store_mut();
    (store.keep_back, store.busy_with_counts) = (None, false);
    cluster.settle();
    let ended = cluster.core(node).take_counts();
    let ids: Vec<u64> = ended.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids.first(), Some(&2), "{ended:?}");
}

#[test]
fn who_turns_a_count_away_is_asked_again_after_the_others() {
    let (mut cluster, members, outsider) = with_orders(3);
    // One of them always does.
    cluster.refuse_counts.insert(members[0]);
    let about = || About::Queue(queue("orders"), None);
    let (result, waited) = cluster.counted(outsider, about());
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted, waited), (3, 0, 0));
    // All of them do for a while, and then for good.
    cluster.refuse_counts.extend(&members);
    cluster.core(outsider).count(5, about());
    for _ in 0..50 {
        cluster.pass(100);
    }
    assert_eq!(cluster.core(outsider).take_counts(), []);
    cluster.refuse_counts.clear();
    let (result, waited) = cluster.count_ends(outsider);
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted), (3, 0));
    assert!(waited <= 100, "{waited} ms more");
    cluster.refuse_counts.extend(&members);
    let (result, waited) = cluster.counted(outsider, about());
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted), (0, 3));
    assert!((10_000..12_000).contains(&waited), "{waited} ms");
}

#[test]
fn a_sequencer_is_asked_about_a_few_shards_at_a_time() {
    let mut cluster = Cluster::strict(5);
    cluster.pass(1_000);
    for node in [4, 5] {
        let drain = cluster.drain_of(node, false);
        assert!(matches!(cluster.ask(1, drain, false), Ok(Ok(_))));
        for _ in 0..50 {
            cluster.pass(20);
        }
    }
    for _ in 0..20 {
        cluster.pass(500);
    }
    for name in NAMES {
        cluster.publish(1, name, None).expect("acknowledged");
    }
    // Three nodes lead four shards, and the fifth has a copy of none.
    cluster.carried.clear();
    cluster.core(5).count(5, About::Names(None, 100));
    let asked = cluster.core(5).asked_commits();
    assert!(asked < SHARDS as usize, "{asked}");
    let (result, waited) = cluster.count_ends(5);
    let Ok(Counted::Names(page)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((page.queues.len(), page.uncounted, waited), (5, 0, 0));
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
    // The sequencer is out of reach, and has nothing that this node has not
    // stored and heard of.
    assert_eq!((info.records, info.uncounted), (1, 0));
    assert!(waited <= 1_750, "{waited} ms more");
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

// Four nodes held to what a majority can do, with this many records in
// "orders" that every member knows are committed.
fn with_orders(records: u64) -> (Cluster, Vec<u64>, u64) {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster.strict = true;
    cluster.pass(100);
    for _ in 0..records {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
    }
    cluster.pass(1_000);
    (cluster, members, outsider)
}

fn phase_of_the_first(cluster: &Cluster) -> Phase {
    let view = cluster.view();
    let shard = view.shard(shard_of(&queue("orders"), SHARDS));
    shard.expect("known").epochs[0].phase
}

#[test]
fn a_member_counts_what_was_acknowledged_a_moment_ago() {
    let (mut cluster, members, _) = with_orders(1);
    for count in 2..=4 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
        for node in &members {
            let info = cluster.info(*node, "orders", None);
            assert_eq!((info.records, info.uncounted), (count, 0), "node {node}");
        }
    }
}

#[test]
fn a_member_asks_only_if_it_has_stored_more_than_it_knows_committed() {
    let (mut cluster, members, _) = with_orders(3);
    let counts = |cluster: &mut Cluster| {
        [About::Queue(queue("orders"), None), About::Names(None, 100)].map(|about| {
            match cluster.counted(members[1], about) {
                (Ok(Counted::Queue(info)), waited) => (info.records, info.uncounted, waited),
                (Ok(Counted::Names(page)), waited) => {
                    let records = page.queues.iter().map(|entry| entry.records);
                    (records.sum(), page.uncounted, waited)
                }
                (other, _) => panic!("{other:?}"),
            }
        })
    };
    // Its sequencer cannot be reached, and has nothing to add.
    cluster.cut(members[0], members[1]);
    assert_eq!(counts(&mut cluster), [(3, 0, 0); 2]);
    cluster.cut.clear();
    // It has the next one, and does not hear that it is acknowledged.
    cluster.lost.insert("Commit");
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    assert_eq!(counts(&mut cluster), [(4, 0, 0); 2]);
    cluster.cut(members[0], members[1]);
    for (records, uncounted, _) in counts(&mut cluster) {
        assert!(records == 3 && uncounted > 0, "{records}, {uncounted}");
    }
}

#[test]
fn a_count_says_so_while_nobody_knows_what_was_committed() {
    let (mut cluster, members, _) = with_orders(5);
    // The others see the sequencer go, and their disks take a while to say
    // what they have.
    for node in 1..=4 {
        let store = cluster.core(node).store_mut();
        store.keep_back = Some(|op| matches!(op, StoreOp::Seal { .. } | StoreOp::Fence { .. }));
    }
    cluster.crash(members[0]);
    while phase_of_the_first(&cluster) == Phase::Open {
        cluster.pass(100);
    }
    assert_eq!(phase_of_the_first(&cluster), Phase::Closing);
    for node in 1..=4 {
        if cluster.running(node) {
            let info = cluster.info(node, "orders", None);
            assert!(info.records == 5 || info.uncounted > 0, "{node}: {info:?}");
        }
    }
}

#[test]
fn a_count_says_so_while_an_epoch_before_is_not_recovered() {
    let (mut cluster, members, outsider) = with_orders(5);
    cluster.lost.extend(["Verify", "Repair", "Fetch"]);
    cluster.crash(members[0]);
    while phase_of_the_first(&cluster) != Phase::Decided {
        cluster.pass(100);
    }
    let (epoch, ..) = cluster
        .publish(outsider, "orders", None)
        .expect("acknowledged");
    assert_eq!(epoch, 2);
    cluster.pass(1_000);
    assert_eq!(phase_of_the_first(&cluster), Phase::Decided);
    for node in 1..=4 {
        if cluster.running(node) {
            let info = cluster.info(node, "orders", None);
            assert!(info.records == 6 || info.uncounted > 0, "{node}: {info:?}");
        }
    }
}

#[test]
fn a_node_that_is_behind_counts_what_the_next_epoch_has() {
    for about in [About::Queue(queue("orders"), None), About::Names(None, 100)] {
        // The sequencer hears nothing for a moment. The cluster moves its
        // shards away, and more is acknowledged in the next epoch. It is in
        // contact still, and for all it knows the shard is its own.
        let mut cluster = Cluster::of(4);
        let old = cluster.sequencer("orders").expect("an epoch");
        for _ in 0..2 {
            cluster.publish(old, "orders", None).expect("acknowledged");
        }
        let parked = cluster.members[old as usize - 1].core.take();
        let drain = cluster.drain_of(old, true);
        let through = (1..=4).find(|node| *node != old).expect("another node");
        cluster.core(through).admin(901, ADMIN, drain);
        for _ in 0..20 {
            cluster.pass(100);
        }
        let next = cluster.sequencer("orders").expect("the next epoch");
        assert_ne!(next, old);
        for _ in 0..3 {
            cluster.publish(next, "orders", None).expect("acknowledged");
        }
        cluster.members[old as usize - 1].core = parked;
        let (records, uncounted) = match cluster.counted(old, about).0 {
            Ok(Counted::Queue(info)) => (info.records, info.uncounted),
            Ok(Counted::Names(page)) => {
                let records = page.queues.iter().map(|entry| entry.records);
                (records.sum(), page.uncounted)
            }
            other => panic!("{other:?}"),
        };
        // Without its answer the epoch before may not be recovered.
        assert!(records == 5 || uncounted > 0, "{records}, {uncounted}");
    }
}

#[test]
fn a_node_that_nobody_can_tell_of_new_epochs_does_not_count() {
    let (mut cluster, members, _) = with_orders(5);
    let node = members[1];
    for other in (1..=4).filter(|other| *other != node) {
        cluster.cut(node, other);
    }
    let about = || About::Queue(queue("orders"), None);
    let (result, waited) = cluster.counted(node, about());
    assert_eq!(result, Err(ReadError::Unavailable));
    assert!(waited <= 5_000, "{waited} ms");
    // Its callers can go while it asks, and it can stop.
    cluster.cut.clear();
    cluster.pass(5_000);
    let core = cluster.core(node);
    core.count(6, about());
    core.drop_count(6);
    core.count(7, about());
    core.stop();
    assert_eq!(core.take_counts(), [(7, Err(ReadError::Unavailable))]);
}

#[test]
fn a_shard_that_was_not_answered_for_is_missing_when_the_time_is_up() {
    let (mut cluster, _, outsider) = with_orders(5);
    cluster.commits_take = 1_000;
    let about = About::Queue(queue("orders"), None);
    cluster.core(outsider).count(5, about);
    cluster.settle();
    // The machine stands still before the sequencer has answered, and when it
    // goes on the time is up.
    let later = cluster.clock.0.0.get() + 31_000;
    cluster.clock.0.0.set(later);
    cluster.core(outsider).poll();
    let (_, result) = cluster.core(outsider).take_counts().remove(0);
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!(info.records, 0);
    assert!(info.uncounted > 0, "{info:?}");
}

#[test]
fn a_node_that_cannot_be_asked_for_a_moment_is_asked_again() {
    let (mut cluster, members, outsider) = with_orders(5);
    let links = members.iter().map(|to| (outsider, *to, LinkClass::Bulk));
    cluster.full = links.collect();
    let about = About::Queue(queue("orders"), None);
    cluster.core(outsider).count(5, about);
    for _ in 0..30 {
        cluster.pass(10);
    }
    assert_eq!(cluster.core(outsider).take_counts(), []);
    cluster.full.clear();
    let (result, waited) = cluster.count_ends(outsider);
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted), (5, 0));
    assert!(waited <= 100, "{waited} ms more");
}

#[test]
fn what_a_sequencer_says_counts_however_long_it_takes() {
    let (mut cluster, _, outsider) = with_orders(1);
    cluster.commits_take = 150;
    let info = cluster.info(outsider, "orders", None);
    assert_eq!((info.records, info.uncounted), (1, 0));
    cluster
        .core(outsider)
        .read(8, orders_from(ReadStart::Oldest, 0));
    let mut ended = Vec::new();
    for _ in 0..1_000 {
        cluster.pass(10);
        ended.extend(cluster.core(outsider).take_reads());
    }
    let [(8, Ok(batch))] = &ended[..] else {
        panic!("{ended:?}");
    };
    assert_eq!(batch.items.len(), 1);
}

// Seven records in a recovered epoch, of which the first three are trimmed
// soon, and nobody has time for a count.
fn with_a_trim_ahead() -> Cluster {
    let settings = Settings {
        retention_ms: 20_000,
        dedup_window_ms: 4_000,
        ..Settings::default()
    };
    let mut cluster = Cluster::with(4, settings);
    cluster.strict = true;
    cluster.pass(100);
    for (records, then) in [(3, 12_000), (4, 100)] {
        for _ in 0..records {
            cluster.publish(1, "orders", None).expect("acknowledged");
        }
        cluster.pass(then);
    }
    // The epoch ends, and it is on record who has what of it.
    let sequencer = cluster.sequencer("orders").expect("a sequencer");
    cluster.leave(sequencer, &mut BTreeMap::new());
    cluster.start(sequencer);
    for _ in 0..8 {
        cluster.pass(500);
    }
    assert_eq!(phase_of_the_first(&cluster), Phase::Recovered);
    for node in 1..=4 {
        cluster.core(node).store_mut().busy_with_counts = true;
    }
    cluster
}

fn wait_for_the_trim(cluster: &mut Cluster) {
    let trim = |cluster: &Cluster| {
        let view = cluster.view();
        view.shard(shard_of(&queue("orders"), SHARDS))?.trim
    };
    let mut waited = 0;
    while trim(cluster).is_none() {
        cluster.pass(100);
        waited += 100;
        assert!(waited < 29_000, "nothing is trimmed");
    }
}

fn has_time_for_counts(cluster: &mut Cluster) {
    for node in 1..=4 {
        cluster.core(node).store_mut().busy_with_counts = false;
    }
}

#[test]
fn a_holder_that_knows_of_a_trim_first_is_asked_for_the_rest() {
    let mut cluster = with_a_trim_ahead();
    let shard = shard_of(&queue("orders"), SHARDS).0 as usize;
    let before = Arc::clone(&cluster.view().shards[shard]);
    wait_for_the_trim(&mut cluster);
    for node in 1..=4 {
        let about = About::Queue(queue("orders"), None);
        cluster.core(node).count(5, about);
        cluster.settle();
        // This node has not heard of the trim, and everybody it asks has.
        let old = Arc::clone(&before);
        cluster
            .core(node)
            .edit_view(|view| view.shards[shard] = old);
        has_time_for_counts(&mut cluster);
        cluster.core(node).store_mut().busy_with_counts = true;
        let (result, _) = cluster.count_ends(node);
        let Ok(Counted::Queue(info)) = result else {
            panic!("{result:?}");
        };
        assert_eq!((info.records, info.uncounted), (4, 0), "node {node}");
        for node in 1..=4 {
            cluster.core(node).store_mut().busy_with_counts = true;
        }
    }
}

#[test]
fn what_is_trimmed_during_a_count_does_not_take_the_rest_with_it() {
    let mut cluster = with_a_trim_ahead();
    cluster
        .core(1)
        .count(5, About::Queue(queue("orders"), None));
    wait_for_the_trim(&mut cluster);
    has_time_for_counts(&mut cluster);
    let (result, _) = cluster.count_ends(1);
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted), (4, 0));
}

#[test]
fn an_epoch_that_closes_while_it_is_counted_is_asked_for_again() {
    let (mut cluster, members, outsider) = with_orders(5);
    for node in 1..=4 {
        let store = cluster.core(node).store_mut();
        store.busy_with_counts = true;
        store.keep_back = Some(|op| matches!(op, StoreOp::Seal { .. } | StoreOp::Fence { .. }));
    }
    cluster
        .core(outsider)
        .count(5, About::Queue(queue("orders"), None));
    cluster.settle();
    cluster.crash(members[0]);
    while phase_of_the_first(&cluster) == Phase::Open {
        cluster.pass(100);
    }
    for node in &members[1..] {
        cluster.core(*node).store_mut().busy_with_counts = false;
    }
    cluster.pass(200);
    for node in &members[1..] {
        cluster.core(*node).store_mut().keep_back = None;
    }
    let (result, waited) = cluster.count_ends(outsider);
    let Ok(Counted::Queue(info)) = result else {
        panic!("{result:?}");
    };
    assert_eq!((info.records, info.uncounted), (5, 0), "after {waited} ms");
}
