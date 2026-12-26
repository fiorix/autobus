//! Records go once they were readable for long enough, across restarts,
//! repairs and handoffs, and whoever looks for one that is gone is told.

use autobus_core::registry::EpochView;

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
    while cluster.current("orders").is_none_or(|epoch| epoch == 1) {
        cluster.pass(500);
    }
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
    let old = cluster.sequencer("orders").expect("an epoch");
    for _ in 0..3 {
        cluster.publish(old, "orders", None).expect("acknowledged");
    }
    // Its sequencer is gone, and nobody can make the third copy.
    cluster.unsent.insert("Repair");
    cluster.unsent.insert("Fetch");
    cluster.crash(old);
    // One that reads from its own disk.
    let members = cluster.oldest_epoch("orders").replicas;
    let mut members = members.iter().map(|member| member.node.0);
    let other = members.find(|node| *node != old).expect("another member");
    let healthy = (0..)
        .map(|number| format!("queue-{number}"))
        .find(|name| shard_of(&queue(name), SHARDS) != shard_of(&queue("orders"), SHARDS))
        .expect("another shard");
    for _ in 0..12 {
        cluster.pass(500);
    }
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
    let readable = (0..120)
        .find_map(|_| {
            let read = cluster.read(other, "orders").contains(&"2:1".to_owned());
            let at = read.then_some(cluster.now());
            cluster.pass(500);
            at
        })
        .expect("it is repaired");
    let gone = cluster.trimmed_at("orders", cursor(2, 1)) - readable;
    assert!(
        (RETENTION - 500..=RETENTION + LATE).contains(&gone),
        "{gone} ms"
    );
}

#[test]
fn a_member_that_lost_its_memory_answers_for_what_is_left_of_an_epoch() {
    let mut cluster = trimming(3);
    // A record every other second: the open epoch is trimmed from its start.
    let mut published = 0;
    while cluster
        .trim_of("orders")
        .is_none_or(|trim| trim < cursor(1, 5))
    {
        let acked = cluster.publish(1, "orders", None);
        published += 1;
        assert_eq!(acked, Ok((1, published, false)));
        for _ in 0..4 {
            cluster.pass(500);
        }
    }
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
