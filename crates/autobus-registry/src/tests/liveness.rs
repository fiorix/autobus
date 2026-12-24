//! What a voter reports of the nodes around it.

use std::collections::{BTreeMap, BTreeSet};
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

    /// Has every round take `interval` and silence count after `timeout`, in
    /// milliseconds.
    fn set(&mut self, interval: u64, timeout: u64) {
        for registry in [&mut self.rig.registry, &mut self.rig.restored] {
            registry.edit(|state| {
                state.cluster.settings.liveness_interval_ms = interval;
                state.cluster.settings.node_timeout_ms = timeout;
                state.cluster.settings.store_timeout_ms = timeout / 2;
            });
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
    // It is not their silence that ends, so it starts over. The answers of
    // one other voter are enough for that.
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
fn time_in_which_a_voter_stood_still_is_nobodys_silence() {
    for voters in [1, 3] {
        for still in [500, 1_500, 2_900, 4_900, 6_000, 60_000] {
            let mut post = Post::new(voters, 4);
            post.quiet_seconds(10);
            post.dead.insert(4, BOTH);
            post.now = post.now + Duration::from_millis(still);
            // However long that was, it counts for one round.
            post.quiet_seconds(4);
            let found = (0..2).find_map(|_| post.applied_second().pop());
            assert_eq!(found, Some(post.suspect(4, 1, BOTH)), "{still}");
        }
    }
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
        // That took two seconds, so the next one gets as long.
        ("round 2", 2, false, 9),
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

    // However long this voter stood still, that says nothing of the others.
    post.now = post.now + Duration::from_secs(60);
    post.second();
    assert!(caught_up(&post, applied, after(0)));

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
/// `interval` and silence counts after `timeout`. `comes` tells when the
/// answers to a round arrive that left at a time, if they do. In
/// milliseconds.
fn found_after(interval: u64, timeout: u64, comes: impl Fn(u64) -> Option<u64>) -> Option<u64> {
    const LAST: u64 = 30_000;
    let mut post = Post::new(3, 4);
    post.set(interval, timeout);
    let start = post.now;
    let mut answers = BTreeSet::new();
    post.observe();
    let (me, view) = (post.me(), post.rig.view());
    for ms in (0..LAST + 12 * timeout).step_by(10) {
        let now = start + Duration::from_millis(ms);
        let mut is_turn = false;
        let others = |then| (2..=4).filter(move |node| *node != 4 || then <= LAST);
        if let Some(round) = post.liveness.next_round(now) {
            is_turn = true;
            answers.extend(comes(ms).map(|at| (at, round, ms)));
            for node in others(ms) {
                let health = post.health(node, round);
                post.liveness.heartbeat(now, &health);
            }
        }
        while answers.first().is_some_and(|(at, _, _)| *at <= ms) {
            let (_, round, then) = answers.pop_first().expect("there is one");
            is_turn = true;
            for node in others(then) {
                let health = post.health(node, round);
                post.liveness.answered(now, &health);
            }
        }
        // Nothing else has the engine look.
        if !is_turn {
            continue;
        }
        if let Some(command) = post.liveness.poll(now, me, &view).first() {
            let Command::Suspect { target, .. } = command else {
                panic!("{command:?}");
            };
            assert_eq!(*target, post.rig.incarnation(4));
            return ms.checked_sub(LAST);
        }
    }
    None
}

const PACES: [(u64, u64); 4] = [(1_000, 3_000), (1_000, 3_500), (1_000, 5_000), (500, 5_000)];

#[test]
fn answers_that_take_long_hide_no_silence() {
    for (interval, timeout) in PACES {
        for late in (0..timeout).step_by(100) {
            // It is found with the first round that leaves after the whole
            // silence.
            let found = found_after(interval, timeout, |ms| Some(ms + late)).expect("found");
            let expected = timeout + late..=timeout + late + interval;
            assert!(expected.contains(&found), "{timeout}, {late}: {found}");
        }
        // Whoever hears of them only after the timeout is as good as cut off.
        for late in (timeout..timeout + interval).step_by(100) {
            let found = found_after(interval, timeout, |ms| Some(ms + late));
            assert_eq!(found, None, "{timeout}, {late}");
        }
    }
}

#[test]
fn answers_that_come_together_or_at_random_hide_no_silence() {
    for (interval, timeout) in PACES {
        // All that left since the last time arrive at once.
        let batches = (interval..timeout + interval).step_by(500);
        for every in batches {
            let found = found_after(interval, timeout, |ms| Some(ms.next_multiple_of(every)));
            let found = found.expect("found");
            let expected = timeout..=2 * timeout + 2 * interval;
            assert!(expected.contains(&found), "{timeout}, {every}: {found}");
        }
        for seed in 1..50 {
            let late = |ms: u64| (ms / 10 + seed).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32;
            let found = found_after(interval, timeout, |ms| Some(ms + late(ms) % timeout));
            let found = found.expect("found");
            let expected = timeout..=2 * (timeout + interval);
            assert!(expected.contains(&found), "{timeout}, seed {seed}: {found}");
        }
    }
}

#[test]
fn a_slow_answer_now_and_then_hides_no_silence() {
    for (interval, timeout) in PACES {
        // The last one comes too late to count.
        for slow in [timeout / 2, timeout - 100, timeout + 100] {
            let rare = 2 * timeout / interval;
            let late = |ms: u64| {
                if (ms / interval).is_multiple_of(rare) {
                    slow
                } else {
                    0
                }
            };
            let found = found_after(interval, timeout, |ms| Some(ms + late(ms)));
            let expected = timeout..=2 * (timeout + interval);
            let is_expected = found.is_some_and(|found| expected.contains(&found));
            assert!(is_expected, "{interval}, {timeout}, {slow}: {found:?}");
        }
    }
}

#[test]
fn rounds_that_nobody_answers_put_silence_off_and_do_not_hide_it() {
    for (interval, timeout) in PACES {
        for every in 2..=timeout / interval {
            let is_answered = |ms: &u64| (ms / interval).is_multiple_of(every);
            let found = found_after(interval, timeout, |ms| Some(ms).filter(is_answered));
            // Only answered rounds count, and as many as ever.
            let expected = timeout..=(timeout + interval) * every;
            let is_expected = found.is_some_and(|found| expected.contains(&found));
            assert!(is_expected, "{interval}, {timeout}, {every}: {found:?}");
        }
    }
}

/// When a voter first reports node 6, which runs, or `None` if it never does.
/// Each round takes `interval` and silence counts after `timeout`. `answers`
/// and `beats` tell when the answer to a round that leaves at a time arrives
/// and when the heartbeat that is sent then does, if they do. The other nodes
/// are quick. `still` is when the process of the voter does not run, and what
/// arrives waits. In milliseconds.
fn blamed_after(
    (interval, timeout): (u64, u64),
    voters: usize,
    answers: impl Fn(u64) -> Option<u64>,
    beats: impl Fn(u64) -> Option<u64>,
    still: std::ops::Range<u64>,
) -> Option<u64> {
    let mut post = Post::new(voters, 6);
    post.set(interval, timeout);
    let start = post.now;
    let mut answered = BTreeSet::new();
    let mut beaten = BTreeSet::new();
    post.observe();
    let (me, view) = (post.me(), post.rig.view());
    // Whatever is to happen happens in the first rounds.
    let end = still.end.max(30 * interval) + 5 * timeout;
    for ms in (0..end).step_by(50) {
        let now = start + Duration::from_millis(ms);
        if ms.is_multiple_of(interval) {
            let quick = (2..=5).map(|node| (ms, ms, node));
            let slow = beats(ms).map(|at| (at, ms, 6));
            beaten.extend(quick.chain(slow));
        }
        if still.contains(&ms) {
            continue;
        }
        // It looks when something arrives or a round is due.
        let mut is_turn = false;
        while beaten.first().is_some_and(|(at, _, _)| *at <= ms) {
            let (_, sent, node) = beaten.pop_first().expect("there is one");
            let health = post.health(node, sent / interval + 1);
            post.liveness.heartbeat(now, &health);
            is_turn = true;
        }
        // Before the round, and after it for whoever answers at once.
        for goes_on in [true, false] {
            while answered.first().is_some_and(|(at, _)| *at <= ms) {
                let (_, round) = answered.pop_first().expect("there is one");
                post.liveness.answered(now, &post.health(6, round));
                is_turn = true;
            }
            if goes_on && let Some(round) = post.liveness.next_round(now) {
                for node in 2..=5 {
                    post.liveness.answered(now, &post.health(node, round));
                }
                answered.extend(answers(ms).map(|at| (at, round)));
                is_turn = true;
            }
        }
        if !is_turn {
            continue;
        }
        if let Some(command) = post.liveness.poll(now, me, &view).first() {
            let Command::Suspect { target, .. } = command else {
                panic!("{command:?}");
            };
            assert_eq!(*target, post.rig.incarnation(6));
            return Some(ms);
        }
    }
    None
}

const NEVER: std::ops::Range<u64> = 0..0;

#[test]
fn one_lost_answer_of_a_slow_node_is_no_silence() {
    for pace in PACES {
        for voters in [1, 2, 3, 5] {
            for late in (0..pace.1).step_by(100) {
                let answers = |ms| (ms != 20 * pace.0).then_some(ms + late);
                let blamed = blamed_after(pace, voters, answers, Some, NEVER);
                assert_eq!(blamed, None, "{voters} voters, {pace:?}, {late}");
            }
        }
    }
}

#[test]
fn an_answer_can_come_later_than_usual_by_so_much_and_no_more() {
    for pace @ (interval, timeout) in PACES {
        let spans = timeout.div_ceil(interval);
        for usual in [0, interval / 2] {
            for lost in 0..spans - 1 {
                let most = (spans - 1 - lost) * interval;
                // All that come from some time on are late by so much more,
                // and those right before it are lost.
                let from = 20 * interval;
                let comes = |more| {
                    move |ms| match ms {
                        ms if ms < from => Some(ms + usual),
                        ms if ms < from + lost * interval => None,
                        ms => Some(ms + usual + more),
                    }
                };
                let answers = |more| blamed_after(pace, 3, comes(more), Some, NEVER);
                let beats = |more| blamed_after(pace, 3, Some, comes(more), NEVER);
                let told = format!("{pace:?}, {usual}, {lost} lost");
                // Later than the timeout is no answer at all.
                if usual + most < timeout {
                    assert_eq!(answers(most), None, "{told}");
                }
                // Whoever is slow anyway is judged only with the next round.
                if usual == 0 {
                    assert!(answers(most + 50).is_some(), "{told}");
                    assert_eq!(beats(most), None, "beats, {told}");
                    assert!(beats(most + 50).is_some(), "beats, {told}");
                }
            }
        }
    }
}

#[test]
fn a_voter_that_stood_still_blames_nobody_for_it() {
    for pace @ (interval, timeout) in PACES {
        for voters in [1, 3] {
            for late in (0..timeout).step_by(250) {
                for start in [0, 100, interval / 2, interval - 100] {
                    for lasts in [300, 1_500, 4_000, 60_000] {
                        let from = 20 * interval + start;
                        let still = from..from + lasts;
                        let answers = |ms| Some(ms + late);
                        let blamed = blamed_after(pace, voters, answers, Some, still.clone());
                        assert_eq!(blamed, None, "{voters}, {pace:?}, {late}, {still:?}");
                    }
                }
            }
        }
    }
}

#[test]
fn what_was_missed_before_a_cut_counts_only_if_that_was_short() {
    for timeout in [3_000_u64, 3_500, 5_000] {
        let spans = timeout.div_ceil(1_000);
        for missed in 0..spans {
            for cut in 1..=2 * spans {
                let mut post = Post::new(3, 4);
                post.set(1_000, timeout);
                post.quiet_seconds(10);
                post.dead = [(4, BOTH)].into();
                post.quiet_seconds(missed);
                post.connected = false;
                post.quiet_seconds(cut);
                // The second voter comes back at once, and node 4 does not.
                post.connected = true;
                let left = if cut >= spans {
                    spans
                } else {
                    spans - missed - 1
                };
                post.quiet_seconds(left);
                let command = post.suspect(4, 1, BOTH);
                let told = format!("{missed} missed, {cut} cut, of {timeout}");
                assert_eq!(post.applied_second(), [command], "{told}");
            }
        }
    }
}

#[test]
fn a_voter_waits_only_as_long_as_answers_took_lately() {
    for slow in [&[2, 3][..], &[4]] {
        for (later, quiet) in [(0, 6), (12, 4)] {
            let mut post = Post::new(3, 4);
            post.quiet_seconds(10);
            // The answers to three rounds come at once.
            post.dead = slow.iter().map(|node| (*node, Paths::PROBE)).collect();
            post.quiet_seconds(3);
            for round in post.round - 2..=post.round {
                for node in slow {
                    let health = post.health(*node, round);
                    post.liveness.answered(post.now, &health);
                }
            }
            post.dead.clear();
            post.quiet_seconds(later);
            post.dead.insert(4, BOTH);
            post.quiet_seconds(quiet);
            assert_eq!(post.applied_second(), [post.suspect(4, 1, BOTH)]);
        }
    }
}

#[test]
fn one_more_answer_to_a_round_bridges_no_gap() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(9);
    // The third voter is late with this one.
    post.dead.insert(3, Paths::PROBE);
    post.quiet_seconds(1);
    let late = post.health(3, post.round);
    post.connected = false;
    post.quiet_seconds(2);
    post.liveness.answered(post.now, &late);
    post.quiet_seconds(2);
    // The second one is the first to be heard again.
    post.connected = true;
    post.dead = [(3, BOTH), (4, BOTH)].into();
    post.quiet_seconds(3);
    post.dead.clear();
    post.quiet_seconds(20);
}

#[test]
fn after_a_cut_the_others_have_time_to_come_back() {
    for (interval, timeout) in [(1, 3), (1, 5)] {
        for seconds in 1..=12 {
            let mut post = Post::new(3, 4);
            post.set(1_000 * interval, 1_000 * timeout);
            post.quiet_seconds(10);
            post.connected = false;
            let first = post.round + 1;
            post.quiet_seconds(seconds);
            // One voter answers all that it can at once, and goes on. The
            // others are never heard again.
            post.connected = true;
            post.dead = [(3, BOTH), (4, BOTH)].into();
            for round in first..=post.round {
                let health = post.health(2, round);
                post.liveness.answered(post.now, &health);
            }
            let (me, view) = (post.me(), post.rig.view());
            assert_eq!(post.liveness.poll(post.now, me, &view), []);
            post.quiet_seconds(timeout - interval - 1);
            let found = (0..4).any(|_| !post.applied_second().is_empty());
            assert!(found, "{seconds} of {timeout}");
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
