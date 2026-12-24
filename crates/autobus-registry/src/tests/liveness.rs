//! What a voter reports of the nodes around it.

use std::collections::{BTreeMap, VecDeque};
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
    /// Whether anybody at all reaches node 1.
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
            for node in self
                .liveness
                .probed()
                .map(|node| node.0)
                .collect::<Vec<_>>()
            {
                let dead = self.dead.get(&node).copied().unwrap_or(Paths::NONE);
                let dead = if self.connected { dead } else { BOTH };
                let health = self.health(node, round);
                if !dead.contains(Paths::HEARTBEAT) {
                    self.liveness.heartbeat(self.now, &health);
                }
                if !dead.contains(Paths::PROBE) {
                    self.liveness.answered(self.now, &health);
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
fn a_voter_that_is_cut_off_repeats_nothing() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(1);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(4);
    assert_eq!(post.second(), [post.suspect(4, 1, BOTH)]);
    // It did not get through, and nothing else would.
    post.connected = false;
    for _ in 0..30 {
        assert_eq!(post.second(), []);
    }
    post.connected = true;
    post.quiet_seconds(5);
    assert_eq!(post.applied_second(), [post.suspect(4, 2, BOTH)]);
}

#[test]
fn nobody_is_silent_while_this_voter_is_cut_off() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(10);
    post.connected = false;
    post.quiet_seconds(60);
    // It is not their silence that ends, so it starts over. One other voter
    // is enough for that.
    post.connected = true;
    post.dead = [(3, BOTH), (4, BOTH)].into();
    post.quiet_seconds(5);
    let expected = [post.suspect(3, 1, BOTH), post.suspect(4, 2, BOTH)];
    assert_eq!(post.applied_second(), expected);
}

#[test]
fn only_answers_of_a_majority_of_the_voters_show_a_connection() {
    for (voters, answers, is_enough) in [
        (3, &[][..], false),
        (3, &[2], true),
        (3, &[4, 5, 6], false),
        (4, &[2], false),
        (4, &[2, 3], true),
        (5, &[2], false),
        (5, &[2, 3], true),
        (5, &[2, 6], false),
        (1, &[], true),
    ] {
        let mut post = Post::new(voters, 7);
        post.dead = (2..=7).map(|node| (node, Paths::PROBE)).collect();
        for node in answers {
            post.dead.remove(node);
        }
        let found = (0..20).any(|_| !post.second().is_empty());
        assert_eq!(found, is_enough, "{answers:?} of {voters}");
    }
}

#[test]
fn nothing_is_reported_before_a_majority_ever_answered() {
    let mut post = Post::new(3, 4);
    post.connected = false;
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
        post.liveness.answered(post.now, &health);
        post.quiet_seconds(silent_at - 5);
        let command = post.suspect(4, 1, Paths::PROBE);
        assert_eq!(post.applied_second(), [command], "{what}");

        // By now an answer to an early round comes too late.
        post.liveness.answered(post.now, &post.health(4, 1));
        post.quiet_seconds(1);
        let round = post.round;
        post.liveness.answered(post.now, &post.health(4, round));
        assert_eq!(post.applied_second(), [post.unsuspect(4, 2)], "{what}");
    }
}

#[test]
fn a_heartbeat_counts_once_and_none_before_it() {
    for repeated in [7, 6] {
        let mut post = Post::new(3, 4);
        post.dead.insert(4, Paths::HEARTBEAT);
        post.quiet_seconds(3);
        post.liveness.heartbeat(post.now, &post.health(4, 7));
        for _ in 0..4 {
            post.quiet_seconds(1);
            let health = post.health(4, repeated);
            post.liveness.heartbeat(post.now, &health);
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
    let after = |behind| Slot(applied.0 + 1 + behind);
    let caught_up = |post: &Post, through, next| {
        let node = NodeId(4);
        post.liveness.has_caught_up(post.now, node, through, next)
    };
    assert!(caught_up(&post, applied, after(0)));
    assert!(!caught_up(&post, after(0), after(0)), "it knows less");
    let nobody = NodeId(9);
    let liveness = &post.liveness;
    assert!(!liveness.has_caught_up(post.now, nobody, applied, after(0)));

    // Voters of a change begin 64 slots after it. What counts is where this
    // node is now, and not where it was when the other one spoke.
    for (behind, near) in [(63, true), (64, false), (1_000, false)] {
        assert_eq!(caught_up(&post, applied, after(behind)), near, "{behind}");
    }
    // What it said before can arrive later.
    let mut health = post.health(4, post.round + 1);
    health.applied = after(9);
    post.liveness.heartbeat(post.now, &health);
    health.round += 1;
    health.applied = applied;
    post.liveness.heartbeat(post.now, &health);
    assert!(caught_up(&post, after(9), after(10)));

    // One that is silent may be gone.
    post.dead.insert(4, BOTH);
    for _ in 0..4 {
        post.second();
        assert!(caught_up(&post, applied, after(0)));
    }
    post.second();
    assert!(!caught_up(&post, applied, after(0)));
    // One that starts again has to say so again.
    post.dead.clear();
    post.second();
    post.rig.boot(4);
    post.observe();
    assert!(!caught_up(&post, applied, after(0)));
}

/// How long it takes to report node 4 once it is silent, if every round takes
/// `interval`, silence counts after `timeout`, and every answer is `late`. In
/// milliseconds.
fn found_after(interval: u64, timeout: u64, late: u64) -> Option<u64> {
    const LAST: u64 = 30_000;
    let mut post = Post::new(3, 4);
    for registry in [&mut post.rig.registry, &mut post.rig.restored] {
        registry.edit(|state| {
            state.cluster.settings.liveness_interval_ms = interval;
            state.cluster.settings.node_timeout_ms = timeout;
        });
    }
    let start = post.now;
    let mut asked = VecDeque::new();
    post.observe();
    let (me, view) = (post.me(), post.rig.view());
    for ms in (0..LAST + 4 * timeout).step_by(10) {
        let now = start + Duration::from_millis(ms);
        let others = |then| (2..=4).filter(move |node| *node != 4 || then <= LAST);
        if let Some(round) = post.liveness.next_round(now) {
            asked.push_back((ms, round));
            for node in others(ms) {
                let health = post.health(node, round);
                post.liveness.heartbeat(now, &health);
            }
        }
        if let Some((then, round)) = asked.pop_front_if(|(then, _)| *then + late <= ms) {
            for node in others(then) {
                let health = post.health(node, round);
                post.liveness.answered(now, &health);
            }
        }
        if let Some(command) = post.liveness.poll(now, me, &view).first() {
            assert_eq!(*command, post.suspect(4, 1, BOTH));
            return ms.checked_sub(LAST);
        }
    }
    None
}

#[test]
fn answers_that_take_long_hide_no_silence() {
    for (interval, timeout) in [(1_000, 3_000), (1_000, 5_000), (500, 5_000)] {
        for late in (0..timeout).step_by(100) {
            // It is found with the first round that leaves after the whole
            // silence.
            let found = found_after(interval, timeout, late).expect("found");
            let expected = timeout + late..=timeout + late + interval;
            assert!(expected.contains(&found), "{timeout}, {late}: {found}");
        }
    }
}

#[test]
fn answers_to_rounds_from_while_it_was_cut_off_blame_nobody() {
    // After a short time even the first of those rounds can be answered.
    for seconds in [4, 5, 6, 7, 30] {
        let mut post = Post::new(3, 4);
        post.quiet_seconds(10);
        post.connected = false;
        let first = post.round + 1;
        post.quiet_seconds(seconds);
        // They are answered in the end, before anything else is heard.
        for round in first..=post.round {
            let health = post.health(2, round);
            post.liveness.answered(post.now, &health);
            let (me, view) = (post.me(), post.rig.view());
            let commands = post.liveness.poll(post.now, me, &view);
            assert_eq!(commands, [], "round {round} after {seconds} s");
        }
        post.connected = true;
        post.quiet_seconds(20);
    }
}
