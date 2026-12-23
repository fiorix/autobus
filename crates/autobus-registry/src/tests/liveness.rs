//! What a voter reports of the nodes around it.

use std::collections::BTreeMap;
use std::time::Duration;

use autobus_core::id::Paths;
use autobus_core::time::MonoTime;
use autobus_core::wire::Health;

use super::*;
use crate::liveness::Liveness;

const BOTH: Paths = Paths::HEARTBEAT.union(Paths::PROBE);
const ME: u64 = 1;

/// The liveness of node 1 and the registry that it drives. Every round takes
/// a second, and silence counts after five.
struct Post {
    rig: Rig,
    liveness: Liveness,
    now: MonoTime,
    round: u64,
    /// Which paths of which nodes let nothing through.
    dead: BTreeMap<u64, Paths>,
    /// Whether a majority answers node 1.
    connected: bool,
}

impl Post {
    /// `nodes` nodes that have booted, of which the first `voters` vote.
    fn new(voters: usize, nodes: u64) -> Self {
        let mut rig = Rig::new(1, 4, nodes);
        for registry in [&mut rig.registry, &mut rig.restored] {
            registry.edit(|state| state.cluster.voters.truncate(voters));
        }
        Self {
            rig,
            liveness: Liveness::default(),
            now: MonoTime::from_millis(70_000),
            round: 0,
            dead: BTreeMap::new(),
            connected: true,
        }
    }

    fn me(&self) -> Incarnation {
        self.rig.incarnation(ME)
    }

    fn observe(&mut self) {
        let me = self.me();
        self.liveness.observe(self.now, Some(me), &self.rig.view());
    }

    fn health(&self, node: u64, round: u64) -> Health {
        Health {
            from: self.rig.incarnation(node),
            round,
            applied: self.rig.applied(),
            digests: Vec::new(),
        }
    }

    /// Lets a second pass, in which everybody is heard over the paths that
    /// work, and returns what is to be proposed.
    fn second(&mut self) -> Vec<Command> {
        self.now = self.now + Duration::from_secs(1);
        self.observe();
        if let Some(round) = self.liveness.next_round(self.now) {
            self.round = round;
            if self.connected {
                self.liveness.proved(self.now, self.now);
            }
            let next = self.rig.registry.next_slot();
            for node in self
                .liveness
                .probed()
                .map(|node| node.0)
                .collect::<Vec<_>>()
            {
                let dead = self.dead.get(&node).copied().unwrap_or(Paths::NONE);
                let health = self.health(node, round);
                if !dead.contains(Paths::HEARTBEAT) {
                    self.liveness.heartbeat(self.now, &health, next);
                }
                if !dead.contains(Paths::PROBE) {
                    self.liveness.answered(self.now, &health, next);
                }
            }
        }
        let (me, view) = (self.me(), self.rig.view());
        self.liveness.poll(self.now, me, &view)
    }

    /// The same, with everything that is proposed applied.
    fn applied_second(&mut self) -> Vec<Command> {
        let commands = self.second();
        for command in &commands {
            self.rig.by(ME, command.clone()).expect("applies");
        }
        commands
    }

    fn quiet_seconds(&mut self, seconds: u64) {
        for second in 0..seconds {
            assert_eq!(self.applied_second(), [], "after {second} s");
        }
    }

    fn suspect(&self, node: u64, seq: u64, failed: Paths) -> Command {
        Command::Suspect {
            target: self.rig.incarnation(node),
            seq,
            failed,
        }
    }

    fn unsuspect(&self, node: u64, seq: u64) -> Command {
        let target = self.rig.incarnation(node);
        Command::Unsuspect { target, seq }
    }
}

#[test]
fn a_path_that_is_silent_for_too_long_is_reported_until_both_work() {
    for failed in [Paths::HEARTBEAT, Paths::PROBE, BOTH] {
        let mut post = Post::new(3, 4);
        post.quiet_seconds(20);
        post.dead.insert(4, failed);
        post.quiet_seconds(4);
        assert_eq!(post.applied_second(), [post.suspect(4, 1, failed)]);
        post.quiet_seconds(20);
        if failed == BOTH {
            // The report follows what is known.
            post.dead.insert(4, Paths::PROBE);
            let command = post.suspect(4, 2, Paths::PROBE);
            assert_eq!(post.applied_second(), [command]);
            post.dead.insert(4, Paths::HEARTBEAT);
            // For a while one was heard over each of them.
            assert_eq!(post.applied_second(), [post.unsuspect(4, 3)]);
            post.quiet_seconds(3);
            let command = post.suspect(4, 4, Paths::HEARTBEAT);
            assert_eq!(post.applied_second(), [command]);
        }
        post.dead.clear();
        let seq = if failed == BOTH { 5 } else { 2 };
        assert_eq!(post.applied_second(), [post.unsuspect(4, seq)]);
        post.quiet_seconds(20);
    }
}

#[test]
fn a_report_that_does_not_get_through_comes_again() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(1);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(4);
    for seq in 1..=3 {
        assert_eq!(post.second(), [post.suspect(4, seq, BOTH)]);
        assert_eq!(post.second(), []);
    }
    // Another finding does not wait for that.
    assert_eq!(post.applied_second(), [post.suspect(4, 4, BOTH)]);
    post.dead.clear();
    assert_eq!(post.second(), [post.unsuspect(4, 5)]);
    assert_eq!(post.second(), []);
    assert_eq!(post.second(), [post.unsuspect(4, 6)]);
}

#[test]
fn nobody_is_silent_while_this_voter_is_cut_off() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(10);
    post.connected = false;
    post.dead = (2..=4).map(|node| (node, BOTH)).collect();
    post.quiet_seconds(60);
    // It is not their silence that ends, so it starts over.
    post.connected = true;
    post.quiet_seconds(5);
    let all: Vec<_> = (2..=4).zip(1..).collect();
    let expected = all
        .iter()
        .map(|(node, seq)| post.suspect(*node, *seq, BOTH));
    let expected: Vec<_> = expected.collect();
    assert_eq!(post.applied_second(), expected);
}

#[test]
fn nothing_is_reported_before_a_majority_ever_answered() {
    let mut post = Post::new(3, 4);
    post.connected = false;
    post.dead.insert(4, BOTH);
    post.quiet_seconds(60);
}

#[test]
fn a_voter_that_stood_still_counts_from_when_it_goes_on() {
    let mut post = Post::new(1, 2);
    post.quiet_seconds(10);
    // Its last proof is still good, and what it missed is on its way.
    post.dead.insert(2, BOTH);
    post.quiet_seconds(1);
    post.now = post.now + Duration::from_millis(2_900);
    post.quiet_seconds(5);
    assert_eq!(post.applied_second(), [post.suspect(2, 1, BOTH)]);
}

#[test]
fn a_voter_that_starts_again_takes_nothing_back_unseen() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(1);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(4);
    assert_eq!(post.applied_second(), [post.suspect(4, 1, BOTH)]);
    post.rig.boot(ME);
    post.liveness = Liveness::default();
    // What the state holds still says it.
    post.quiet_seconds(20);
    post.dead.insert(4, Paths::PROBE);
    post.rig.boot(ME);
    post.liveness = Liveness::default();
    post.quiet_seconds(5);
    let command = post.suspect(4, 1, Paths::PROBE);
    assert_eq!(post.applied_second(), [command]);
    post.dead.clear();
    assert_eq!(post.applied_second(), [post.unsuspect(4, 2)]);
}

#[test]
fn a_new_boot_gets_time_to_be_heard() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(10);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(3);
    post.rig.boot(4);
    post.quiet_seconds(5);
    assert_eq!(post.applied_second(), [post.suspect(4, 1, BOTH)]);
    // Nor does a report about the last boot say anything about this one.
    post.rig.boot(4);
    post.dead.clear();
    post.quiet_seconds(10);
}

#[test]
fn only_a_voter_watches_and_only_others_that_run() {
    let mut post = Post::new(3, 5);
    post.dead = (2..=5).map(|node| (node, BOTH)).collect();
    post.rig.down(5).expect("stops");
    post.observe();
    let probed = |post: &Post| {
        post.liveness
            .probed()
            .map(|node| node.0)
            .collect::<Vec<_>>()
    };
    assert_eq!(probed(&post), [2, 3, 4]);
    post.rig.boot(5);
    post.observe();
    assert_eq!(probed(&post), [2, 3, 4, 5]);
    // A node without a vote still sends to the voters.
    for registry in [&mut post.rig.registry, &mut post.rig.restored] {
        registry.edit(|state| state.cluster.voters = vec![ReplicaId(2)]);
    }
    post.rig.boot(5);
    post.observe();
    assert_eq!(probed(&post), []);
    let round = post.round;
    post.quiet_seconds(30);
    assert_eq!(post.round, round + 30);

    // Before this process has booted nobody hears of it.
    post.rig.boot(5);
    post.liveness.observe(post.now, None, &post.rig.view());
    assert_eq!(post.liveness.deadline(), None);
    post.now = post.now + Duration::from_secs(60);
    assert_eq!(post.liveness.next_round(post.now), None);
}

#[test]
fn an_answer_counts_for_the_time_when_its_probe_left() {
    // Round n leaves after n seconds, and silence counts from the first.
    for (what, round, last_boot, silent_at) in [
        ("round 2", 2, false, 7),
        ("round 4", 4, false, 9),
        ("no round of this process", 5, false, 6),
        ("round 4 of the boot before", 4, true, 6),
    ] {
        let mut post = Post::new(3, 4);
        let last = post.rig.incarnation(4);
        post.rig.boot(4);
        post.dead.insert(4, Paths::PROBE);
        post.quiet_seconds(4);
        let mut health = post.health(4, round);
        if last_boot {
            health.from = last;
        }
        let next = post.rig.registry.next_slot();
        post.liveness.answered(post.now, &health, next);
        post.quiet_seconds(silent_at - 5);
        let command = post.suspect(4, 1, Paths::PROBE);
        assert_eq!(post.applied_second(), [command], "{what}");

        // By now an answer to an early round comes too late.
        post.liveness.answered(post.now, &post.health(4, 1), next);
        post.quiet_seconds(1);
        let round = post.round;
        post.liveness
            .answered(post.now, &post.health(4, round), next);
        assert_eq!(post.applied_second(), [post.unsuspect(4, 2)], "{what}");
    }
}

#[test]
fn a_heartbeat_counts_once_and_none_before_it() {
    for repeated in [7, 6] {
        let mut post = Post::new(3, 4);
        post.dead.insert(4, Paths::HEARTBEAT);
        post.quiet_seconds(3);
        let next = post.rig.registry.next_slot();
        post.liveness.heartbeat(post.now, &post.health(4, 7), next);
        for _ in 0..4 {
            post.quiet_seconds(1);
            let health = post.health(4, repeated);
            post.liveness.heartbeat(post.now, &health, next);
        }
        let command = post.suspect(4, 1, Paths::HEARTBEAT);
        assert_eq!(post.applied_second(), [command]);
    }
}

#[test]
fn a_node_has_caught_up_when_it_says_so_itself() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(1);
    let applied = post.rig.applied();
    let caught_up = |post: &Post, through| {
        let node = NodeId(4);
        post.liveness.has_caught_up(post.now, node, through)
    };
    assert!(caught_up(&post, applied));
    assert!(!caught_up(&post, Slot(applied.0 + 1)), "it knows less");
    assert!(!post.liveness.has_caught_up(post.now, NodeId(9), applied));

    // Voters of a change begin 64 slots after it.
    for (behind, near) in [(0, true), (63, true), (64, false), (1_000, false)] {
        let mut post = Post::new(3, 4);
        post.observe();
        post.liveness.proved(post.now, post.now);
        let next = Slot(applied.0 + 1 + behind);
        let health = post.health(4, 1);
        post.liveness.heartbeat(post.now, &health, next);
        assert_eq!(caught_up(&post, applied), near, "{behind} slots behind");
    }

    // One that is silent may be gone.
    post.dead.insert(4, BOTH);
    for _ in 0..4 {
        post.second();
        assert!(caught_up(&post, applied));
    }
    post.second();
    assert!(!caught_up(&post, applied));
    // One that starts again has to say so again.
    post.dead.clear();
    post.second();
    post.rig.boot(4);
    post.observe();
    assert!(!caught_up(&post, applied));
}
