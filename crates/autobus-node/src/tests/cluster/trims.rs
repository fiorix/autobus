//! Records go once they were readable for long enough, across restarts,
//! repairs and handoffs, and whoever looks for one that is gone is told.

use autobus_core::registry::{EpochView, SettingsChange};

use super::recovery::{NEXT, set};
use super::*;

const RETENTION: u64 = 20_000;

// The most that a trim comes after the retention: two marks may lie as far
// apart as they do, each waits for a tick, and a test looks twice a second.
const LATE: u64 = 2 * RETENTION / 16 + 3_000;

// A cluster that keeps records for twenty seconds, held to what a majority
// of its voters can do.
fn trimming(count: usize) -> Cluster {
    let settings = Settings {
        retention_ms: RETENTION,
        dedup_window_ms: 4_000,
        ..Settings::default()
    };
    let mut cluster = Cluster::with(count, settings);
    cluster.strict = true;
    cluster
}

impl Cluster {
    fn now(&self) -> u64 {
        self.clock.0.0.get()
    }

    // Where what is trimmed of the shard of a queue ends.
    fn trim_of(&self, name: &str) -> Option<Cursor> {
        let view = self.view();
        view.shard(shard_of(&queue(name), SHARDS))?.trim
    }

    // The epoch that takes what is published to `name`.
    pub(super) fn current(&self, name: &str) -> Option<u32> {
        let view = self.view();
        let shard = view.shard(shard_of(&queue(name), SHARDS))?;
        shard.current().map(|epoch| epoch.key.epoch.get())
    }

    fn oldest_epoch(&self, name: &str) -> EpochView {
        let view = self.view();
        let shard = view.shard(shard_of(&queue(name), SHARDS)).expect("known");
        (**shard.epochs.first().expect("an epoch")).clone()
    }

    // Lets time pass until `name` is trimmed through `through`, and returns
    // when that was.
    fn trimmed_at(&mut self, name: &str, through: Cursor) -> u64 {
        for _ in 0..1_000 {
            if self.trim_of(name).is_some_and(|trim| trim >= through) {
                return self.now();
            }
            self.pass(500);
        }
        panic!("{name} is never trimmed through {through}");
    }

    // What a read of "orders" at `node` that begins at `start` is given.
    pub(super) fn read_from(&mut self, node: u64, start: ReadStart) -> Vec<String> {
        let request = ReadRequest {
            queue: queue("orders"),
            start,
            max_items: 1_000,
            max_bytes: 1 << 20,
            wait_ms: 0,
        };
        self.core(node).read(77, request);
        self.settle();
        delivered(&self.read_of(node, 77))
    }

    // Takes three records for "orders" and loses the sequencer that did.
    // Nobody can make the third copy of them until `unsent` is empty.
    // Returns that sequencer, and a node that has a copy.
    fn unrepaired(&mut self) -> [u64; 2] {
        let old = self.sequencer("orders").expect("an epoch");
        for _ in 0..3 {
            self.publish(old, "orders", None).expect("acknowledged");
        }
        self.unsent.extend(["Repair", "Fetch"]);
        self.crash(old);
        let members = self.oldest_epoch("orders").replicas;
        let mut members = members.iter().map(|member| member.node.0);
        let other = members.find(|node| *node != old).expect("another member");
        for _ in 0..12 {
            self.pass(500);
        }
        [old, other]
    }

    // Publishes to "orders" every other second until the first five records
    // of the epoch that takes them are trimmed. Returns how many it has.
    fn trimmed_while_open(&mut self) -> u64 {
        for published in 1..=100 {
            let acked = self.publish(1, "orders", None);
            assert_eq!(acked, Ok((1, published, false)));
            for _ in 0..4 {
                self.pass(500);
            }
            let trim = self.trim_of("orders");
            if trim.is_some_and(|trim| trim >= cursor(1, 5)) {
                return published;
            }
        }
        panic!("the open epoch is never trimmed");
    }

    // Lets time pass until "2:1" of "orders" can be read at `node`, and
    // returns when that was.
    fn readable_at(&mut self, node: u64) -> u64 {
        for _ in 0..120 {
            if self.read(node, "orders").contains(&"2:1".to_owned()) {
                return self.now();
            }
            self.pass(500);
        }
        panic!("it can never be read");
    }
}

// A queue of another shard than that of "orders".
fn healthy() -> String {
    let shard = |name: &str| shard_of(&queue(name), SHARDS);
    (0..)
        .map(|number| format!("queue-{number}"))
        .find(|name| shard(name) != shard("orders"))
        .expect("another shard")
}

fn cursor(epoch: u32, offset: u64) -> Cursor {
    let offset = Offset::new(offset).expect("an offset");
    let epoch = autobus_core::id::Epoch::new(epoch).expect("an epoch");
    Cursor::At {
        generation: GENERATION,
        epoch,
        offset,
    }
}

#[test]
fn records_age_through_a_rolling_restart() {
    let mut cluster = trimming(4);
    for _ in 0..3 {
        cluster.publish(1, "orders", None).expect("acknowledged");
    }
    let (published, stamped) = (cluster.now(), cluster.clock.wall_ms());
    // One node after the other is away for a while, the sequencer too.
    let before = cluster.sequencer("orders");
    for node in cluster.nodes() {
        cluster.leave(node, &mut BTreeMap::new());
        cluster.pass(1_000);
        cluster.start(node);
        for _ in 0..4 {
            cluster.pass(500);
        }
    }
    let later = cluster.publish(1, "orders", None).expect("acknowledged");
    assert!(later.0 > 1, "the epoch outlived its sequencer {before:?}");
    assert!(cluster.now() - published < RETENTION);
    // The others hear of the commit with what they are sent next.
    cluster.pass(500);
    let later = format!("{}:{}", later.0, later.1);
    let all = ["1:1", "1:2", "1:3", &later].map(String::from);
    for node in 1..=4 {
        assert_eq!(cluster.read(node, "orders"), all, "at node {node}");
    }

    // The age went on all the while.
    let gone = cluster.trimmed_at("orders", cursor(1, 3)) - published;
    assert!(
        (RETENTION..=RETENTION + LATE).contains(&gone),
        "trimmed after {gone} ms"
    );
    for node in 1..=4 {
        let mut read = |start| cluster.read_from(node, start);
        assert_eq!(read(ReadStart::Oldest), std::slice::from_ref(&later));
        let told = ["gap>1:3".to_owned(), later.clone()];
        assert_eq!(read(ReadStart::After(cursor(1, 1))), told);
        assert_eq!(read(ReadStart::Time(stamped)), told);
        assert_eq!(
            read(ReadStart::After(cursor(1, 3))),
            std::slice::from_ref(&later)
        );
    }
}

// The age of a record is counted by the registry. A wall clock only stamps it.
#[test]
fn records_go_at_their_age_however_far_the_wall_clock_jumps() {
    let far = 20 * RETENTION;
    // How far it is behind before the jump and after it.
    for (before, after) in [(far, 0), (0, far)] {
        let mut cluster = trimming(4);
        cluster.clock.0.2.set(before);
        cluster.publish(1, "orders", None).expect("acknowledged");
        let first = cluster.now();
        for _ in 0..10 {
            cluster.pass(500);
        }
        let stamped = cluster.clock.wall_ms();
        cluster.clock.0.2.set(after);
        assert!(cluster.clock.wall_ms().abs_diff(stamped) == far);
        cluster.publish(1, "orders", None).expect("acknowledged");
        let second = cluster.now();
        // A sequencer that begins after the jump has nothing else to go by.
        let sequencer = cluster.sequencer("orders").expect("a sequencer");
        cluster.leave(sequencer, &mut BTreeMap::new());
        cluster.pass(1_000);
        cluster.start(sequencer);
        for (offset, published) in [(1, first), (2, second)] {
            let gone = cluster.trimmed_at("orders", cursor(1, offset)) - published;
            assert!(
                (RETENTION..=RETENTION + LATE).contains(&gone),
                "{offset} is trimmed after {gone} ms, {before} to {after}"
            );
        }
    }
}

// The new generation goes on with the age of what the old one left, and the
// break between them goes with what is in front of it.
#[test]
fn records_go_at_their_age_across_a_disaster() {
    // More than it takes until the past is whole again.
    const RETENTION: u64 = 300_000;
    const LATE: u64 = 2 * RETENTION / 16 + 3_000;
    let settings = Settings {
        retention_ms: RETENTION,
        dedup_window_ms: 4_000,
        ..Settings::default()
    };
    let mut cluster = Cluster::mortal(6, settings);
    let mut seen = BTreeMap::new();
    for _ in 0..3 {
        cluster.publish(5, "orders", None).expect("acknowledged");
    }
    let old = cluster.now();
    while cluster.now() < old + RETENTION / 4 {
        cluster.pass(500);
    }
    let doomed = set(&[1, 2, 4]);
    cluster.strike(&doomed, &[3, 5, 6], &set(&[]), false, &mut seen);
    cluster.mend(&mut seen);
    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 1, false)));
    let new = cluster.now();
    cluster.pass(500);
    for node in [3, 5, 6] {
        let all = cluster.read_from(node, ReadStart::Oldest);
        // The old epoch lost its end with a member.
        assert_eq!(all, ["1:1", "1:2", "1:3", "gap>1:end", "gap>0:0", "1:1"]);
    }

    let gone = cluster.trimmed_at("orders", cursor(1, 3)) - old;
    assert!((RETENTION..=RETENTION + LATE).contains(&gone), "{gone} ms");
    for node in [3, 5, 6] {
        let told = cluster.read_from(node, ReadStart::After(cursor(1, 1)));
        assert_eq!(told, ["gap>1:3", "gap>1:end", "gap>0:0", "1:1"]);
    }

    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 2, false)));
    let first = Cursor::At {
        generation: NEXT,
        epoch: Epoch::FIRST,
        offset: Offset::new(1).expect("an offset"),
    };
    while cluster.trim_of("orders") != Some(first) {
        assert!(cluster.now() < new + RETENTION + LATE, "still there");
        cluster.pass(500);
    }
    assert!(cluster.now() >= new + RETENTION, "too early");
    for node in [3, 5, 6] {
        assert_eq!(cluster.read_from(node, ReadStart::Oldest), ["1:2"]);
        let told = cluster.read_from(node, ReadStart::After(cursor(1, 1)));
        assert_eq!(told, ["gap>1:end", "gap>0:0", "gap>1:1", "1:2"]);
    }
}

#[test]
fn a_clock_that_is_set_back_hides_nothing_that_is_trimmed() {
    let mut cluster = trimming(4);
    cluster.publish(1, "orders", None).expect("acknowledged");
    cluster.pass(500);
    // This one is not marked before its epoch ends.
    cluster.publish(1, "orders", None).expect("acknowledged");
    let stamped = cluster.clock.wall_ms();
    cluster.clock.0.2.set(60_000);
    // The same process sequences the next epoch.
    let sequencer = cluster.sequencer("orders").expect("a sequencer");
    let members = cluster.oldest_epoch("orders").replicas;
    let mut others = members.iter().map(|member| member.node.0);
    let other = others.find(|node| *node != sequencer);
    cluster.leave(other.expect("another member"), &mut BTreeMap::new());
    cluster.pass_until(500, 10_000, "a second epoch", |cluster| {
        cluster.current("orders").is_some_and(|epoch| epoch > 1)
    });
    // The first mark of that epoch is for what was before it.
    cluster.pass(3_000);
    let later = cluster.publish(sequencer, "orders", None);
    assert_eq!(cluster.sequencer("orders"), Some(sequencer));
    cluster.trimmed_at("orders", cursor(1, 2));
    let read = cluster.read_from(sequencer, ReadStart::Time(stamped));
    assert_eq!(read, ["gap>1:2"], "and {later:?} is older by its timestamp");
}

#[test]
fn records_behind_an_unrepaired_epoch_do_not_age_and_other_shards_go_on() {
    let mut cluster = trimming(4);
    let [old, other] = cluster.unrepaired();
    let healthy = healthy();
    let hidden = cluster.publish(other, "orders", None);
    assert_eq!(hidden, Ok((2, 1, false)));
    let shown = cluster.publish(other, &healthy, None);
    let shown = shown.expect("acknowledged");
    let published = cluster.now();

    // The other shard trims as ever. Of this one nothing goes that is not
    // on every disk, however old it is, and nothing behind it.
    let gone = cluster.trimmed_at(&healthy, cursor(shown.0, shown.1)) - published;
    assert!((RETENTION..=RETENTION + LATE).contains(&gone), "{gone} ms");
    while cluster.now() < published + 2 * RETENTION {
        cluster.pass(500);
    }
    let first = cluster.oldest_epoch("orders");
    assert_eq!((first.key.epoch.get(), first.phase), (1, Phase::Decided));
    assert!(cluster.trim_of("orders") <= Some(cursor(1, 3)));
    let read = cluster.read(other, "orders");
    assert!(!read.contains(&"2:1".to_owned()), "{read:?}");

    // With the repair the later record can be read, and is as young as that.
    cluster.unsent.clear();
    cluster.start(old);
    let readable = cluster.readable_at(other);
    let gone = cluster.trimmed_at("orders", cursor(2, 1)) - readable;
    assert!(
        (RETENTION - 500..=RETENTION + LATE).contains(&gone),
        "{gone} ms"
    );
}

#[test]
fn a_member_that_lost_its_memory_answers_for_what_is_left_of_an_epoch() {
    let mut cluster = trimming(3);
    let published = cluster.trimmed_while_open();
    let old = cluster.sequencer("orders").expect("an epoch");
    let member = (1..=3).find(|node| *node != old).expect("a member");
    // Nobody can finish the epoch but by its three members, and one of them
    // has only what was on its disk.
    cluster.crash(member);
    cluster.pass(1_000);
    cluster.start(member);
    for _ in 0..20 {
        cluster.pass(500);
    }
    let next = cluster.publish(1, "orders", None).expect("acknowledged");
    assert!(next.0 > 1, "{next:?}");
    cluster.pass(500);
    let trim = cluster.trim_of("orders").expect("trimmed");
    let first = cluster.oldest_epoch("orders");
    assert_eq!((first.key.epoch.get(), first.phase), (1, Phase::Recovered));
    let decision = first.decision.expect("an end");
    assert_eq!((decision.end.get(), decision.losses), (published, vec![]));
    let left = (first.floor.get() + 1..=published).map(|offset| format!("1:{offset}"));
    let all: Vec<_> = left.chain([format!("{}:{}", next.0, next.1)]).collect();
    assert_eq!(trim, cursor(1, first.floor.get()));
    for node in 1..=3 {
        assert_eq!(cluster.read(node, "orders"), all, "at node {node}");
    }
}

// Of a member that is gone, all that the registry knows is that nobody needs
// what is trimmed.
#[test]
fn a_node_in_place_of_a_silent_member_gets_all_that_is_not_trimmed() {
    let mut cluster = trimming(4);
    let published = cluster.trimmed_while_open();
    let old = cluster.sequencer("orders").expect("an epoch");
    let open = cluster.oldest_epoch("orders");
    let members: Vec<u64> = open.replicas.iter().map(|member| member.node.0).collect();
    let silent = members.iter().copied().find(|node| *node != old);
    let silent = silent.expect("another member");
    cluster.crash(silent);
    // The floor rises while the epoch is open, and not again before it is
    // recovered.
    let mut floors = BTreeSet::new();
    let mut epoch = open;
    for _ in 0..600 {
        cluster.pass(100);
        epoch = cluster.oldest_epoch("orders");
        if epoch.phase != Phase::Open {
            floors.insert(epoch.floor);
        }
        if epoch.phase == Phase::Recovered {
            break;
        }
    }
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(floors, BTreeSet::from([epoch.floor]));
    let floor = epoch.floor.get();
    assert!(floor >= 5 && published > floor + 1, "{floor}, {published}");
    let at = members.iter().position(|node| *node == silent);
    assert_eq!(epoch.durable[at.expect("a member")], epoch.floor);
    assert_eq!(epoch.repair_from(), epoch.floor);
    let copied: Vec<(u64, u64, u64)> = epoch
        .locations
        .iter()
        .filter(|copy| !members.contains(&copy.node.0))
        .map(|copy| {
            (
                copy.node.0,
                copy.range.first().get(),
                copy.range.last().get(),
            )
        })
        .collect();
    let spare = (1..=4).find(|node| !members.contains(node));
    let spare = spare.expect("a node that had no part in it");
    assert_eq!(copied, [(spare, floor + 1, published)]);
    let log = cluster.log.borrow();
    let of_epoch = log.oracle.records().filter(|(key, ..)| *key == epoch.key);
    let there: Vec<u64> = of_epoch
        .filter(|(_, _, record)| cluster.on_disks(record).contains(&spare))
        .map(|(_, offset, _)| offset.get())
        .collect();
    assert_eq!(there, (floor + 1..=published).collect::<Vec<_>>());
}

// The first tick after an outage counts all of it at once. Nobody could read
// the record for most of that time, or the registry had just heard that
// somebody can.
#[test]
fn an_outage_of_the_registry_makes_no_record_older_that_is_released_late() {
    const OUTAGE: u64 = 2 * RETENTION;
    for is_released in [false, true] {
        let mut cluster = trimming(6);
        let [_, other] = cluster.unrepaired();
        let hidden = cluster.publish(other, "orders", None);
        assert_eq!(hidden, Ok((2, 1, false)));
        let published = cluster.now();
        while cluster.now() < published + RETENTION + LATE {
            cluster.pass(500);
        }
        let mark = |cluster: &Cluster| {
            let view = cluster.view();
            let shard = view.shard(shard_of(&queue("orders"), SHARDS));
            let mark = shard.expect("known").marks.last().copied();
            mark.filter(|mark| mark.through.epoch.get() == 2)
        };
        assert_eq!(mark(&cluster), None);
        if is_released {
            // It ends between the release and the tick that follows it.
            cluster.unsent.clear();
            cluster.pass_until(100, 3_000, "a mark", |cluster| mark(cluster).is_some());
            assert_eq!(mark(&cluster).map(|mark| mark.since_ms), Some(None));
        }

        let before = cluster.view().time_ms;
        let voters = voters_of(&cluster.view());
        for voter in &voters[1..] {
            cluster.isolate(*voter);
        }
        let end = cluster.now() + OUTAGE;
        while cluster.now() < end {
            cluster.pass(500);
        }
        assert_eq!(cluster.view().time_ms, before);
        // No tick of that time arrives. The next one makes up for them.
        let flights = cluster.log.borrow_mut().registry.flights();
        for flight in flights {
            cluster.log.borrow_mut().registry.discard(flight.id);
        }
        cluster.unsent.clear();
        for voter in &voters[1..] {
            cluster.reconnect(*voter);
        }
        cluster.pass(500);
        let readable = cluster.readable_at(other);
        cluster.pass(2_000);
        assert!(cluster.view().time_ms >= before + OUTAGE);
        let gone = cluster.trimmed_at("orders", cursor(2, 1)) - readable;
        assert!(
            (RETENTION - 500..=RETENTION + LATE).contains(&gone),
            "{gone} ms, released before: {is_released}"
        );
    }
}

// The room behind an epoch that is not repaired is for all that comes after
// it, and none of it is given back with the age of what took it.
#[test]
fn a_reseat_leaves_what_is_left_of_the_room_while_other_shards_trim() {
    let full = Err(PublishError::WriteCapReached);
    let mut cluster = trimming(6);
    // All that is published to one queue from here on is of one size.
    cluster.token = 99;
    let [_, other] = cluster.unrepaired();
    let size = {
        let log = cluster.log.borrow();
        let (.., record) = log.oracle.records().next().expect("a record");
        record.encoded_len() as u64
    };
    // Five messages, and one byte too little for a sixth.
    cluster.configure(SettingsChange {
        unrecovered_write_cap_bytes: Some(6 * size - 1),
        ..SettingsChange::default()
    });
    let healthy = healthy();
    let trims = |cluster: &mut Cluster| {
        let shown = cluster.publish(other, &healthy, None);
        let (epoch, offset, _) = shown.expect("acknowledged");
        let published = cluster.now();
        let gone = cluster.trimmed_at(&healthy, cursor(epoch, offset)) - published;
        assert!((RETENTION..=RETENTION + LATE).contains(&gone), "{gone} ms");
    };
    for offset in 1..=2 {
        let acked = cluster.publish(other, "orders", None);
        assert_eq!(acked, Ok((2, offset, false)));
    }
    trims(&mut cluster);

    // Nobody can reach one of the members. The third message gets to the two
    // others, and the shard gets an epoch without that one. It counts as
    // well: nobody knows that the epoch could end before it.
    let open = cluster.epochs("orders").swap_remove(1);
    let sequencer = open.sequencer.node.0;
    let mut members = open.replicas.iter().map(|member| member.node.0);
    let away = members.find(|node| *node != sequencer).expect("a member");
    cluster.isolate(away);
    cluster.submit(sequencer, "orders", None);
    let timeout = cluster.view().cluster.settings.store_timeout_ms;
    cluster.pass(timeout);
    assert_eq!(cluster.current("orders"), Some(3));
    cluster.pass(1_000);
    let between = cluster.epochs("orders").swap_remove(1).decision;
    assert_eq!(between.map(|decision| decision.end.get()), Some(3));
    cluster.reconnect(away);
    trims(&mut cluster);
    let taken = [(); 5].map(|()| cluster.publish(other, "orders", None));
    assert_eq!(taken[..2], [Ok((3, 1, false)), Ok((3, 2, false))]);
    assert_eq!(taken[2..], [full; 3]);
    trims(&mut cluster);
    assert_eq!(cluster.publish(other, "orders", None), full);
    let first = cluster.oldest_epoch("orders");
    assert_eq!((first.key.epoch.get(), first.phase), (1, Phase::Decided));

    // The repair ends the limit, and all of it was kept.
    cluster.unsent.clear();
    cluster.readable_at(other);
    let read = cluster.read(other, "orders");
    let all = ["1:1", "1:2", "1:3", "2:1", "2:2", "2:3", "3:1", "3:2"];
    assert_eq!(read, all);
    for offset in 3..=8 {
        let acked = cluster.publish(other, "orders", None);
        assert_eq!(acked, Ok((3, offset, false)));
    }
}

// Nodes that store nothing new still let everybody in: whoever reads, and
// whoever can make room by keeping less.
#[test]
fn with_all_disks_full_records_are_read_and_an_operator_makes_room() {
    let settings = Settings {
        dedup_window_ms: 4_000,
        ..Settings::default()
    };
    let mut cluster = Cluster::with(4, settings);
    cluster.strict = true;
    for offset in 1..=3 {
        let acked = cluster.publish(1, "orders", None);
        assert_eq!(acked, Ok((1, offset, false)));
    }
    let set_full = |cluster: &mut Cluster, nodes: &[u64], full| {
        for node in nodes {
            cluster.members[*node as usize - 1].disk.set_full(full);
        }
        cluster.pass(2_000);
    };
    let is_ready = |cluster: &mut Cluster, node| {
        assert!(cluster.core(node).is_ready());
        let info = cluster.core(node).publish_info(&queue("orders"));
        let info = info.expect("info");
        assert_eq!(info.ready, info.id_ready);
        info.ready
    };
    set_full(&mut cluster, &[1, 2, 3, 4], true);
    assert!(cluster.view().nodes.values().all(|node| node.full));
    for node in 1..=4 {
        assert!(!is_ready(&mut cluster, node));
        let taken = cluster.publish(node, "orders", None);
        assert_eq!(taken, Err(PublishError::CapacityExhausted));
        assert_eq!(cluster.read(node, "orders"), ["1:1", "1:2", "1:3"]);
    }

    cluster.configure(SettingsChange {
        retention_ms: Some(RETENTION),
        ..SettingsChange::default()
    });
    cluster.trimmed_at("orders", cursor(1, 3));
    assert!(cluster.view().nodes.values().all(|node| node.full));

    // One without room passes on what it is given.
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    let member = cluster.epochs("orders").pop().expect("an epoch").replicas;
    let other = cluster
        .nodes()
        .find(|node| member.iter().all(|member| member.node.0 != *node))
        .expect("a fourth node");
    let mut roomy = cluster.nodes().collect::<Vec<_>>();
    roomy.retain(|node| *node != other);
    set_full(&mut cluster, &roomy, false);
    assert_ne!(other, sequencer);
    assert!(is_ready(&mut cluster, other));
    assert_eq!(cluster.publish(other, "orders", None), Ok((1, 4, false)));
}

// A disk that fills up is no secret to the node itself, although the record
// does not have it yet. It counts itself out for whoever asks it.
#[test]
fn a_full_node_that_could_not_tell_anybody_yet_knows_that_there_is_no_room() {
    for spare in [false, true] {
        for member in 0..3 {
            let mut cluster = Cluster::strict(3 + usize::from(spare));
            cluster.publish(1, "orders", None).expect("acknowledged");
            let epoch = cluster.epochs("orders").pop().expect("an epoch");
            let node = epoch.replicas[member].node.0;
            for other in cluster.nodes().filter(|other| *other != node) {
                cluster.cut(node, other);
            }
            cluster.members[node as usize - 1].disk.set_full(true);
            cluster.pass(1_500);
            assert!(!cluster.view().nodes[&NodeId(node)].full);
            assert!(cluster.core(node).is_ready());
            let info = cluster.core(node).publish_info(&queue("orders"));
            assert_eq!(info.expect("info").ready, spare, "node {node}");
        }
    }
}
