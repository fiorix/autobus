//! The five contracts of `quepaxa 1.0.0-rc.3` that the registry adapter
//! depends on. Each test states what it establishes and what it does not.
//!
//! Run with `cargo test -- --nocapture` to see the measurements.

use std::time::Duration;

use autobus_quepaxa_spike::{Cluster, MS, SEC, config, observer};
use bytes::Bytes;
use quepaxa::{NodeId, Slot};

const OLD: [u8; 16] = *b"spike-cluster-01";
const NEW: [u8; 16] = *b"spike-cluster-02";
const FOLLOW: Duration = Duration::from_millis(50);
/// Slots between the decision of a membership change and its first slot.
const WINDOW: u64 = 64;

fn three_voters(latency: u64) -> Cluster {
    let mut cluster = Cluster::new(latency);
    for id in 0..3 {
        cluster.bootstrap(config(OLD, id, &[0, 1, 2], 0));
    }
    cluster.run_for(SEC);
    cluster
}

/// Proposes at `at` and requires the proposal to commit there within
/// `limit`.
fn must_commit(cluster: &mut Cluster, at: u32, payload: &str, limit: u64) {
    let proposal = cluster.propose(at, payload);
    let done = cluster.run_until(limit, |c| {
        c.nodes[&at].committed.iter().any(|(id, _)| *id == proposal)
    });
    assert!(
        done,
        "{payload} did not commit at {at} within {} ms",
        limit / MS
    );
}

/// Requires `follower` to apply everything `leader` has applied within
/// `limit`. A proposer learns of its commit one message before the others.
fn must_converge(cluster: &mut Cluster, follower: u32, leader: u32, limit: u64) {
    let same = cluster.run_until(limit, |c| c.applied(follower) == c.applied(leader));
    assert!(
        same,
        "{follower} has {:?}, {leader} has {:?}",
        cluster.applied(follower),
        cluster.applied(leader)
    );
}

/// Changes membership at `at` and runs until every node of `watch` has
/// applied every slot before the new epoch, so the next slot anyone drives
/// belongs to the new members. Returns the slot of the decision, the first
/// slot of the epoch and the virtual time `at` took to apply the window
/// between them.
fn change_members(
    cluster: &mut Cluster,
    at: u32,
    members: &[u32],
    watch: &[u32],
    limit: u64,
) -> (u64, u64, u64) {
    let before = cluster.nodes[&at].reconfigured.len();
    cluster
        .reconfigure(at, members, &[])
        .expect("no change pending");
    let reported = cluster.run_until(limit, |c| c.nodes[&at].reconfigured.len() > before);
    assert!(reported, "change to {members:?} was not decided");
    let (_, from, now_members) = cluster.nodes[&at].reconfigured[before].clone();
    let expected: Vec<NodeId> = members.iter().copied().map(NodeId).collect();
    assert_eq!(now_members, expected);
    let decided = from.0 - WINDOW;
    let active = cluster.run_until(limit, |c| {
        watch.iter().all(|id| c.nodes[id].next_slot >= from.0)
    });
    assert!(
        active,
        "window before slot {} was not filled on {watch:?}",
        from.0
    );
    let node = &cluster.nodes[&at];
    let delay = node.applied_at[&(from.0 - 1)] - node.applied_at[&decided];
    (decided, from.0, delay)
}

/// Contract 1a: a three-voter cluster with one voter dead for good moves to
/// two voters and back to three, and makes progress through each
/// activation. The two survivors stay up throughout the two-member
/// interval; the test does not show progress if one of them fails then.
#[test]
fn three_to_two_to_three_with_a_dead_voter() {
    let mut cluster = three_voters(MS);
    cluster.write(0, "a", 5, 10 * MS);
    cluster.crash(2);
    must_commit(&mut cluster, 0, "with-2-dead", 5 * SEC);

    let (decided, from, delay) = change_members(&mut cluster, 0, &[0, 1], &[0, 1], 120 * SEC);
    println!(
        "3->2: decided at slot {decided}, active from {from}, {} ms idle",
        delay / MS
    );
    must_commit(&mut cluster, 1, "two-voters", 5 * SEC);

    // The replacement joins as an observer under a fresh id and catches up
    // before the change that adds it.
    cluster.bootstrap(observer(OLD, 3, &[0, 1, 2], FOLLOW));
    let caught_up = cluster.run_until(30 * SEC, |c| c.applied(3) == c.applied(0));
    assert!(caught_up, "observer did not catch up");
    assert!(!cluster.replica(3).is_member());

    let (decided, from, delay) = change_members(&mut cluster, 0, &[0, 1, 3], &[0, 1, 3], 120 * SEC);
    println!(
        "2->3: decided at slot {decided}, active from {from}, {} ms idle",
        delay / MS
    );
    assert!(cluster.replica(3).is_member());

    // Replica 3 votes: with 1 down, {0, 3} is the only majority left.
    cluster.crash(1);
    must_commit(&mut cluster, 0, "majority-needs-3", 10 * SEC);
    must_converge(&mut cluster, 3, 0, 10 * SEC);
}

/// Contract 1b: with one voter dead, a caught-up observer is added (four
/// members, three alive) and the dead voter is then removed.
#[test]
fn three_to_four_to_three_with_a_caught_up_observer() {
    let mut cluster = three_voters(MS);
    cluster.bootstrap(observer(OLD, 3, &[0, 1, 2], FOLLOW));
    cluster.write(0, "a", 5, 10 * MS);
    let caught_up = cluster.run_until(30 * SEC, |c| c.applied(3) == c.applied(0));
    assert!(caught_up, "observer did not catch up");
    cluster.crash(2);

    let (decided, from, delay) =
        change_members(&mut cluster, 0, &[0, 1, 2, 3], &[0, 1, 3], 120 * SEC);
    println!(
        "3->4: decided at slot {decided}, active from {from}, {} ms idle",
        delay / MS
    );
    // Four members need three: every write now depends on replica 3.
    must_commit(&mut cluster, 0, "four-members", 10 * SEC);

    let (decided, from, delay) = change_members(&mut cluster, 0, &[0, 1, 3], &[0, 1, 3], 120 * SEC);
    println!(
        "4->3: decided at slot {decided}, active from {from}, {} ms idle",
        delay / MS
    );
    cluster.crash(1);
    must_commit(&mut cluster, 0, "majority-needs-3", 10 * SEC);
    must_converge(&mut cluster, 3, 0, 10 * SEC);
}

/// A second change is refused while one is pending, as the registry's own
/// guard assumes.
#[test]
fn overlapping_changes_are_refused() {
    let mut cluster = three_voters(MS);
    cluster.reconfigure(0, &[0, 1], &[]).expect("first change");
    cluster.run_for(100 * MS);
    let second = cluster.reconfigure(0, &[0, 1, 2], &[]);
    assert!(
        matches!(second, Err(quepaxa::Error::ReconfigurationPending)),
        "{second:?}"
    );
}

/// How long the window of a change takes to fill, in virtual time on the
/// proposer. With `tick`, one entry is proposed per interval meanwhile.
fn activation(latency: u64, tick: Option<u64>, leader_dead: bool) -> (u64, u64) {
    let mut cluster = three_voters(latency);
    cluster.write(0, "a", 3, 100 * MS);
    let (proposer, members): (u32, &[u32]) = if leader_dead {
        cluster.crash(0);
        (1, &[1, 2])
    } else {
        (0, &[0, 1])
    };
    let before = cluster.nodes[&proposer].reconfigured.len();
    cluster
        .reconfigure(proposer, members, &[])
        .expect("no change pending");
    let reported = cluster.run_until(60 * SEC, |c| c.nodes[&proposer].reconfigured.len() > before);
    assert!(reported, "change was not decided");
    let from = cluster.nodes[&proposer].reconfigured[before].1.0;
    let mut ticks = 0;
    while cluster.nodes[&proposer].next_slot < from {
        if let Some(interval) = tick {
            cluster.propose(proposer, &format!("tick{ticks}"));
            ticks += 1;
            cluster.run_for(interval);
        } else {
            cluster.run_for(10 * MS);
        }
        assert!(cluster.now < 600 * SEC, "window was not filled");
    }
    let node = &cluster.nodes[&proposer];
    let delay = node.applied_at[&(from - 1)] - node.applied_at[&(from - WINDOW)];
    // The new epoch decides its first slot.
    must_commit(&mut cluster, proposer, "first-of-epoch", 10 * SEC);
    assert!(cluster.nodes[&proposer].next_slot > from);
    (ticks, delay)
}

/// Contract 2: the activation delay is a distance of 64 slots, and the
/// cluster fills those slots with empty batches by itself as soon as the
/// change is decided. It does not wait for one tick per slot. The first
/// slot of the new epoch is driven by the next write. The times are
/// virtual, under this host's fixed link delay and the crate's default
/// timers; they say nothing of a real network.
#[test]
fn activation_takes_64_slots_and_no_traffic() {
    let cases = [
        ("idle, 1 ms links", MS, None, false),
        ("idle, 50 ms links", 50 * MS, None, false),
        ("1 s ticks, 1 ms links", MS, Some(SEC), false),
        ("1 s ticks, 50 ms links", 50 * MS, Some(SEC), false),
        ("idle, leader dead, 1 ms links", MS, None, true),
        ("idle, leader dead, 50 ms links", 50 * MS, None, true),
    ];
    for (name, latency, tick, leader_dead) in cases {
        let (ticks, delay) = activation(latency, tick, leader_dead);
        println!(
            "activation [{name}]: window filled in {} ms, {ticks} ticks proposed",
            delay / MS
        );
        // One slot per one-second tick would take about 64 s.
        assert!(delay < 30 * SEC, "{name}: {} ms", delay / MS);
    }
}

/// Contract 3: a replica started under a fresh id from a snapshot follows
/// the log, survives a restart and is later promoted to a voter. The
/// voters have compacted, so the snapshot is the only way in.
#[test]
fn a_fresh_observer_from_a_snapshot_follows_and_is_promoted() {
    let mut cluster = three_voters(MS);
    cluster.write(0, "a", 20, 10 * MS);
    for id in 0..3 {
        cluster.snapshot_and_compact(id);
    }
    cluster.write(0, "b", 5, 10 * MS);

    cluster.bootstrap(observer(OLD, 7, &[0, 1, 2], FOLLOW));
    let caught_up = cluster.run_until(30 * SEC, |c| c.applied(7) == c.applied(0));
    assert!(
        caught_up,
        "observer did not catch up: {:?}",
        cluster.applied(7)
    );
    assert!(
        cluster.nodes[&7].snapshot.is_some(),
        "the observer should have needed a snapshot"
    );

    // It keeps following writes it takes no part in.
    cluster.write(1, "c", 5, 10 * MS);
    let follows = cluster.run_until(10 * SEC, |c| c.applied(7) == c.applied(0));
    assert!(follows, "observer stopped following");

    // And again after losing its memory.
    cluster.crash(7);
    cluster.write(0, "d", 5, 10 * MS);
    cluster.restart(7);
    let follows = cluster.run_until(30 * SEC, |c| c.applied(7) == c.applied(0));
    assert!(follows, "observer did not follow after restart");

    // A linearizable read from the observer.
    let barrier = cluster.read_barrier(7);
    let ready = cluster.run_until(10 * SEC, |c| {
        c.nodes[&7].ready.iter().any(|(id, _)| *id == barrier)
    });
    assert!(ready, "observer read barrier did not complete");

    // Promotion: add it, then remove a voter, then show its vote is needed.
    change_members(&mut cluster, 0, &[0, 1, 2, 7], &[0, 1, 2, 7], 120 * SEC);
    change_members(&mut cluster, 0, &[0, 1, 7], &[0, 1, 7], 120 * SEC);
    let retired = cluster.run_until(60 * SEC, |c| c.nodes[&2].retired.is_some());
    assert!(retired, "removed voter did not report it may retire");
    cluster.crash(2);
    cluster.crash(1);
    must_commit(&mut cluster, 0, "majority-needs-7", 10 * SEC);
    must_converge(&mut cluster, 7, 0, 10 * SEC);
}

/// Contract 4: a new cluster recovered from an observer's snapshot under a
/// fresh cluster id commits, an outside observer follows its new commits
/// and keeps following after a restart, and a replica still on the old
/// cluster id is ignored.
#[test]
fn a_new_cluster_from_an_observer_snapshot_is_followed_from_outside() {
    let mut cluster = three_voters(MS);
    cluster.bootstrap(observer(OLD, 3, &[0, 1, 2], FOLLOW));
    cluster.write(0, "old", 30, 10 * MS);
    let caught_up = cluster.run_until(30 * SEC, |c| c.applied(3) == c.applied(0));
    assert!(caught_up, "observer did not catch up");
    let snapshot = cluster.export_snapshot(3);
    let history = cluster.applied(3);
    assert_eq!(history.len(), 30);

    // The voter majority is destroyed and every survivor is stopped.
    for id in 0..4 {
        cluster.crash(id);
    }

    // Survivors 2 and 3 install the same snapshot under a new cluster id.
    for id in [2, 3] {
        cluster.recover(config(NEW, id, &[2, 3], 0), snapshot.clone());
    }
    assert_eq!(cluster.nodes[&2].next_slot, snapshot.through + 1);
    for k in 0..5 {
        must_commit(&mut cluster, 2, &format!("new{k}"), 10 * SEC);
    }
    cluster.run_for(SEC);
    assert_eq!(cluster.applied(2), cluster.applied(3));
    assert_eq!(cluster.applied(2)[..30], history[..]);
    assert_eq!(cluster.applied(2).len(), 35);
    // The log of the new cluster continues after the snapshot.
    let first_new = *cluster.nodes[&2].applied_at.keys().next().expect("applied");
    assert!(
        first_new > snapshot.through,
        "{first_new} <= {}",
        snapshot.through
    );

    // An observer that was never part of either cluster.
    cluster.bootstrap(observer(NEW, 9, &[2, 3], FOLLOW));
    let caught_up = cluster.run_until(30 * SEC, |c| c.applied(9) == c.applied(2));
    assert!(
        caught_up,
        "outside observer did not catch up: {:?}",
        cluster.applied(9)
    );
    must_commit(&mut cluster, 3, "new5", 10 * SEC);
    let follows = cluster.run_until(10 * SEC, |c| c.applied(9) == c.applied(2));
    assert!(follows, "outside observer did not follow a new commit");

    // It restarts from its own records and keeps following.
    cluster.crash(9);
    must_commit(&mut cluster, 2, "new6", 10 * SEC);
    cluster.restart(9);
    let follows = cluster.run_until(30 * SEC, |c| c.applied(9) == c.applied(2));
    assert!(follows, "outside observer did not follow after restart");

    // A recovered voter restarts from its own records too.
    cluster.crash(3);
    cluster.restart(3);
    must_commit(&mut cluster, 2, "new7", 10 * SEC);
    let follows = cluster.run_until(10 * SEC, |c| c.applied(3) == c.applied(2));
    assert!(follows, "recovered voter did not rejoin after restart");

    // A replica of the old cluster that comes back is not heard. Replica 0
    // restarts on its old records and the old cluster id.
    let rejected_before = cluster.replica(2).metrics().messages_rejected;
    let applied_before = cluster.applied(2);
    let mut old = Cluster::new(MS);
    old.bootstrap(config(OLD, 0, &[0, 1, 2], 0));
    old.propose(0, "stale");
    // Carry what the old replica would send into the new cluster by hand.
    let stale = old.take_outbound();
    assert!(!stale.is_empty(), "the old replica sent nothing");
    for bytes in stale {
        cluster.inject(2, bytes);
    }
    cluster.run_for(SEC);
    assert!(cluster.replica(2).metrics().messages_rejected > rejected_before);
    assert_eq!(cluster.applied(2), applied_before);
}

/// Contract 4, the negative: recovery refuses to reuse the cluster id of
/// the snapshot, so a new cluster cannot share a wire identity with the
/// old one.
#[test]
fn recovery_requires_a_fresh_cluster_id() {
    let mut cluster = three_voters(MS);
    cluster.write(0, "a", 3, 10 * MS);
    let snapshot = cluster.export_snapshot(0);
    let same_id = quepaxa::Replica::recover_new_cluster(
        config(OLD, 0, &[0], 0),
        Slot(snapshot.through),
        snapshot.core_state,
        quepaxa::Timestamp(cluster.now),
    );
    assert!(same_id.is_err());
}

/// Contract 5: the pinned release and the release before it do not
/// interoperate. Their wire versions differ, so each rejects the other's
/// frames, and the pinned release cannot start from the older one's
/// durable records. Nothing here shows that two releases with the same
/// wire and record versions interoperate.
#[test]
fn the_previous_release_shares_neither_wire_nor_records() {
    use quepaxa_prev as prev;

    // The older release, driven just far enough to produce records and
    // frames.
    let prev_cfg = |id: u32| {
        let mut seed = [0u8; 32];
        seed[0] = id as u8;
        prev::Config::new(
            OLD,
            prev::NodeId(id),
            vec![prev::NodeId(0), prev::NodeId(1), prev::NodeId(2)],
            seed,
        )
    };
    let mut old = prev::Replica::new(prev_cfg(0), Vec::<Bytes>::new(), prev::Timestamp(0))
        .expect("older release starts from empty storage");
    let mut actions = Vec::new();
    let mut records: Vec<Bytes> = Vec::new();
    let mut frames: Vec<Bytes> = Vec::new();
    old.poll_actions(&mut actions);
    let mut pending: Vec<prev::Action> = std::mem::take(&mut actions);
    old.propose(prev::Timestamp(1), Bytes::from_static(b"x"))
        .expect("accepted");
    old.poll_actions(&mut actions);
    pending.append(&mut actions);
    while !pending.is_empty() {
        for action in std::mem::take(&mut pending) {
            match action {
                prev::Action::Persist {
                    id,
                    records: r,
                    then,
                    ..
                } => {
                    records.extend(r);
                    frames.extend(then.into_iter().map(|o| o.bytes));
                    old.handle(prev::Timestamp(2), prev::Input::Persisted(id))
                        .expect("issued id");
                    old.poll_actions(&mut actions);
                    pending.append(&mut actions);
                }
                prev::Action::Send(out) => frames.push(out.bytes),
                _ => {}
            }
        }
    }
    assert!(!records.is_empty() && !frames.is_empty());
    assert_eq!(frames[0][..3], *b"QP\x03", "older wire header");

    // The pinned release hears none of it.
    let mut cluster = three_voters(MS);
    let rejected_before = cluster.replica(1).metrics().messages_rejected;
    let count = frames.len() as u64;
    for bytes in frames {
        cluster.inject(1, bytes);
    }
    assert_eq!(
        cluster.replica(1).metrics().messages_rejected,
        rejected_before + count
    );

    // And the older release hears nothing from the pinned one.
    cluster.propose(0, "y");
    let new_frames = cluster.take_outbound();
    assert!(!new_frames.is_empty());
    assert_eq!(new_frames[0][..3], *b"QP\x05", "pinned wire header");
    let old_rejected = old.metrics().messages_rejected;
    let count = new_frames.len() as u64;
    for bytes in new_frames {
        old.handle(prev::Timestamp(3), prev::Input::Message(bytes))
            .expect("drained");
        old.poll_actions(&mut actions);
        actions.clear();
    }
    assert_eq!(old.metrics().messages_rejected, old_rejected + count);

    // The pinned release cannot recover the older release's records.
    let restart = quepaxa::Replica::new(
        config(OLD, 0, &[0, 1, 2], 1),
        records,
        quepaxa::Timestamp(0),
    );
    assert!(restart.is_err(), "older records were accepted");
}

/// The crate requires `max_message_bytes >= 2 * max_batch_bytes + 1024`
/// and fixes both at genesis. Under a 1 MiB peer message, one consensus
/// entry can therefore carry at most 523,776 bytes.
#[test]
fn a_one_mebibyte_message_caps_an_entry_at_523776_bytes() {
    let with_batch = |max_batch_bytes: u32| {
        let mut cfg = config(OLD, 0, &[0], 0);
        cfg.max_message_bytes = 1 << 20;
        cfg.max_batch_bytes = max_batch_bytes;
        quepaxa::Replica::bootstrap(cfg, quepaxa::Timestamp(0))
    };
    assert!(with_batch(523_776).is_ok());
    assert!(matches!(
        with_batch(523_777),
        Err(quepaxa::Error::InvalidConfig(_))
    ));
    // The defaults, 1 MiB entries in 16 MiB messages, do not fit a 1 MiB
    // peer message.
    let defaults = config(OLD, 0, &[0], 0);
    assert_eq!(defaults.max_batch_bytes, 1 << 20);
    assert_eq!(defaults.max_message_bytes, 16 << 20);
}
