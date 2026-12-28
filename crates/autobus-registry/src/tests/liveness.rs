//! What a voter reports of the nodes around it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use autobus_core::id::Paths;
use autobus_core::peer::PeerId;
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
    /// Which nodes let new connections come to nothing without a word. The
    /// host gives up on those after a while.
    mute: BTreeSet<u64>,
    /// How long it takes until it says so.
    gives_up: Duration,
    /// The new connections on which it still waits, and since when.
    tried: Vec<(MonoTime, u64)>,
    /// Whether the host of node 1 has no time to say what came of any.
    is_busy: bool,
    /// Where new connections reach another process of the node.
    strange: BTreeSet<u64>,
    /// Whether anybody at all reaches node 1.
    connected: bool,
    /// How many new connections it asked for.
    dials: u64,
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
            mute: BTreeSet::new(),
            gives_up: Duration::from_secs(5),
            tried: Vec::new(),
            is_busy: false,
            strange: BTreeSet::new(),
            connected: true,
            dials: 0,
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

    /// Opens every new connection that is due, unless that path is dead. In a
    /// cut nobody says that it cannot be done.
    fn dial(&mut self) {
        let is_over = |(since, _): &mut (MonoTime, u64)| *since + self.gives_up <= self.now;
        for (_, question) in self.tried.extract_if(.., is_over) {
            self.liveness.dialed(question, None);
        }
        let mut asked = Vec::new();
        let dials = &mut self.dials;
        self.liveness.dial(self.now, |id| {
            *dials += 1;
            asked.push((id, *dials));
            *dials
        });
        if self.is_busy {
            return;
        }
        for (id, question) in asked {
            if !self.connected || self.mute.contains(&id.0) {
                self.tried.push((self.now, question));
                continue;
            }
            let dead = self.dead.get(&id.0).copied().unwrap_or(Paths::NONE);
            let works = !dead.contains(Paths::FRESH_DIAL);
            let boot = self.rig.incarnation(id.0).boot_slot;
            let is_strange = self.strange.contains(&id.0);
            let boot = Some(Slot(boot.0 + u64::from(is_strange)));
            let answer = works.then_some(PeerId { node: id, boot });
            self.liveness.dialed(question, answer);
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
        self.dial();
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
fn a_report_is_taken_back_only_when_all_three_paths_work() {
    let paths = [Paths::HEARTBEAT, Paths::PROBE, Paths::FRESH_DIAL];
    for failed in 1..8_u8 {
        let is_in = |index: &usize| failed & (1 << index) != 0;
        let dead = (0..3).filter(is_in).map(|index| paths[index]);
        let dead = dead.fold(Paths::NONE, Paths::union);
        let mut post = Post::new(3, 4);
        post.quiet_seconds(70);
        post.dead.insert(4, dead);
        let mut told = Vec::new();
        for _ in 0..70 {
            told.extend(post.applied_second());
        }
        let seq = told.len() as u64;
        assert_eq!(told.last(), Some(&post.suspect(4, seq, dead)), "{told:?}");
        // One after the other works again. That is reported, and the node is
        // cleared with the last of them.
        let mut left = dead;
        for path in (0..3).filter(is_in).map(|index| paths[index]) {
            let rest = paths.iter().filter(|p| left.contains(**p) && **p != path);
            left = rest.fold(Paths::NONE, |all, path| all.union(*path));
            post.dead.insert(4, left);
            let told: Vec<_> = (0..4).flat_map(|_| post.applied_second()).collect();
            let [command] = &told[..] else {
                panic!("{dead:?}, {left:?}: {told:?}");
            };
            let is_cleared = matches!(command, Command::Unsuspect { .. });
            assert_eq!(is_cleared, left == Paths::NONE, "{dead:?}: {command:?}");
            if let Command::Suspect { failed, .. } = command {
                assert_eq!(*failed, left);
            }
        }
        post.quiet_seconds(70);
    }
}

#[test]
fn only_one_that_votes_can_say_that_it_reaches_too_few() {
    let mut post = Post::new(3, 4);
    let are_too_few = |post: &Post| post.liveness.too_few().map(|few| few.is_some());
    assert_eq!(are_too_few(&post), None);
    post.quiet_seconds(70);
    assert_eq!(are_too_few(&post), Some(false));
    for node in 1..=4 {
        post.dead.insert(node, Paths::FRESH_DIAL);
    }
    post.quiet_seconds(70);
    assert_eq!(are_too_few(&post), Some(true));
    // It dials nobody any more, and that is no good news.
    let replica = post.rig.view().nodes[&NodeId(ME)].replica;
    for registry in [&mut post.rig.registry, &mut post.rig.restored] {
        registry.edit(|state| state.cluster.voters.retain(|voter| *voter != replica));
    }
    post.rig.boot(4);
    post.quiet_seconds(70);
    assert_eq!(are_too_few(&post), None);
}

/// Then a dial that fails counts for nothing, and the links go on to count.
#[test]
fn a_silent_link_is_reported_also_while_too_few_are_reached() {
    let mut post = Post::new(3, 5);
    post.quiet_seconds(70);
    let told = |post: &mut Post, seconds: u32| -> Vec<Command> {
        let seconds = 0..seconds;
        seconds.flat_map(|_| post.applied_second()).collect()
    };
    let reported = |post: &Post, node: u64| {
        let view = post.rig.view();
        let report = view.nodes[&NodeId(node)].suspected_by.get(&NodeId(ME));
        report.map(|report| report.failed)
    };
    // Both of them fail, and a link to one of the two as well.
    let fresh = Paths::FRESH_DIAL;
    post.dead.insert(5, fresh);
    told(&mut post, 70);
    assert_eq!(reported(&post, 5), Some(fresh));
    post.dead.insert(4, fresh);
    told(&mut post, 70);
    assert_eq!(reported(&post, 4), Some(fresh), "two of four are reached");
    post.dead.insert(5, fresh.union(Paths::PROBE));
    post.dead.insert(3, fresh);
    told(&mut post, 70);
    let now = [3, 4, 5].map(|node| reported(&post, node));
    assert_eq!(now, [None, None, Some(Paths::PROBE)]);
    // Once that link lives again it is like the others, and nobody waits for a
    // new connection to it.
    post.dead.insert(5, fresh);
    assert!(matches!(
        told(&mut post, 2)[..],
        [Command::Unsuspect { .. }]
    ));
    post.quiet_seconds(200);
    // Nor does a link that falls silent now hide behind the others.
    post.dead.insert(4, fresh.union(Paths::HEARTBEAT));
    told(&mut post, 6);
    assert_eq!(reported(&post, 4), Some(Paths::HEARTBEAT));
}

#[test]
fn a_voter_that_was_in_contact_with_nobody_yet_does_not_look_at_its_dials() {
    let mut post = Post::new(3, 4);
    post.connected = false;
    post.quiet_seconds(150);
    assert!(post.dials >= 6, "each was dialed twice");
    assert!(post.liveness.too_few().is_none());
}

/// The links can work again long before anybody tries a new connection.
#[test]
fn a_report_waits_for_a_new_connection_made_after_it() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(70);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(4);
    assert_eq!(post.applied_second(), [post.suspect(4, 1, BOTH)]);
    // Nothing says that they fail, and nothing that they work.
    post.dead.insert(4, Paths::FRESH_DIAL);
    let mut told = Vec::new();
    for _ in 0..30 {
        told.extend(post.applied_second());
    }
    assert_eq!(told, [post.suspect(4, 2, Paths::FRESH_DIAL)]);
    post.dead.clear();
    let told: Vec<_> = (0..3).flat_map(|_| post.applied_second()).collect();
    assert_eq!(told, [post.unsuspect(4, 3)]);
}

/// The host tries for three seconds. If it is slow itself, that takes as long
/// as it may, and the first of the three dials is older than the rounds that
/// show silence. Somebody else is reached before the last.
#[test]
fn new_connections_that_come_to_nothing_without_a_word_are_reported() {
    let settings = [(1_000, 5_000), (1_000, 3_000), (2_000, 30_000)];
    let cases = settings.into_iter().flat_map(|of| [(of, 3), (of, 23)]);
    for ((interval, timeout), wait) in cases {
        let mut post = Post::new(3, 4);
        post.set(interval, timeout);
        post.gives_up = Duration::from_secs(wait);
        post.quiet_seconds(70);
        post.mute.insert(4);
        let mut told = Vec::new();
        let mut waited = 0;
        while told.is_empty() {
            waited += 1;
            assert!(
                waited < 70 + 3 * wait + timeout / 1_000,
                "nothing after {waited} s"
            );
            told = post.applied_second();
        }
        assert_eq!(told, [post.suspect(4, 1, Paths::FRESH_DIAL)]);
        post.quiet_seconds(120);
        post.mute.clear();
        // The one that is open has to be given up first.
        let enough = 10 + wait + timeout / 1_000;
        let told: Vec<_> = (0..enough).flat_map(|_| post.applied_second()).collect();
        assert_eq!(told, [post.unsuspect(4, 2)]);
    }
}

/// It says nothing of the others that the host of the voter has no time.
#[test]
fn nobody_is_reported_while_the_host_does_not_say_what_came_of_a_connection() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(70);
    post.is_busy = true;
    let dials = post.dials;
    post.quiet_seconds(300);
    assert!(post.dials > dials + 20, "it goes on asking");
    assert_eq!(post.liveness.too_few(), Some(None));
    post.is_busy = false;
    post.quiet_seconds(120);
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
fn a_report_stands_until_something_was_heard_over_each_path() {
    for timeout in [3_000_u64, 3_500, 5_000] {
        let spans = timeout.div_ceil(1_000);
        for failed in [Paths::HEARTBEAT, Paths::PROBE, BOTH] {
            for cut in [1, spans - 1, spans, spans + 1, 60] {
                let reported = || {
                    let mut post = Post::new(3, 4);
                    post.set(1_000, timeout);
                    post.quiet_seconds(10);
                    post.dead.insert(4, failed);
                    post.quiet_seconds(spans - 1);
                    assert_eq!(post.applied_second(), [post.suspect(4, 1, failed)]);
                    post.connected = false;
                    post.quiet_seconds(cut);
                    post.connected = true;
                    post
                };
                // Nothing came of the node, so nothing is known.
                let mut post = reported();
                post.quiet_seconds(30);
                // Once it is heard it takes a round or two.
                post.dead.clear();
                let taken_back = [post.unsuspect(4, 2)];
                assert_eq!(post.applied_second(), taken_back, "{failed:?}, {cut}");

                // The same if it came back during the cut, once the dial from
                // then is given up.
                let mut post = reported();
                post.dead.clear();
                let most = spans + 3;
                let found = (0..most).find_map(|_| post.applied_second().pop());
                assert_eq!(found, taken_back.first().cloned(), "{failed:?}, {cut}");
                post.quiet_seconds(30);
            }
        }
    }
}

#[test]
fn what_was_heard_before_a_cut_takes_no_report_back() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(10);
    post.dead.insert(4, Paths::PROBE);
    post.quiet_seconds(4);
    let command = post.suspect(4, 1, Paths::PROBE);
    assert_eq!(post.applied_second(), [command]);
    post.connected = false;
    post.quiet_seconds(60);
    // The path that failed works again, and of the other one nothing is
    // known until it has been silent for long enough.
    post.connected = true;
    post.dead.insert(4, Paths::HEARTBEAT);
    post.quiet_seconds(5);
    let command = post.suspect(4, 2, Paths::HEARTBEAT);
    assert_eq!(post.applied_second(), [command]);
}

/// What node 1 of three voters reports of node 4, by when, over `rounds` of a
/// second with silence counting after `timeout`, if whatever it proposes
/// applies. The round of a second is told when the answer of the second voter
/// arrives, the heartbeat of node 4 and its answer, if they do. In
/// milliseconds.
fn told_of_node_4(
    timeout: u64,
    rounds: u64,
    comes: impl Fn(u64) -> [Option<u64>; 3],
) -> Vec<(u64, Paths)> {
    let mut post = Post::new(3, 4);
    post.set(1_000, timeout);
    post.dead.insert(3, BOTH);
    let start = post.now;
    let mut told = Vec::new();
    // By arrival: the node that it is from, its round and the path.
    let mut mail = BTreeSet::<(u64, u64, u64, Paths)>::new();
    for second in 1..=rounds {
        let due = second * 1_000;
        let mut turns = mail.iter().map(|(at, ..)| *at).collect::<BTreeSet<u64>>();
        turns.retain(|at| *at <= due);
        turns.insert(due);
        for at in turns {
            post.now = start + Duration::from_millis(at);
            post.observe();
            let is_round = post.liveness.next_round(post.now).is_some();
            if is_round {
                let [voter, beat, answer] = comes(second);
                mail.extend(voter.map(|late| (due + late, 2, second, Paths::PROBE)));
                mail.insert((due, 2, second, Paths::HEARTBEAT));
                mail.extend(beat.map(|late| (due + late, 4, second, Paths::HEARTBEAT)));
                mail.extend(answer.map(|late| (due + late, 4, second, Paths::PROBE)));
            }
            while mail.first().is_some_and(|(then, ..)| *then <= at) {
                let (_, node, round, path) = mail.pop_first().expect("there is one");
                let health = post.health(node, round);
                if path == Paths::HEARTBEAT {
                    post.liveness.heartbeat(post.now, &health);
                } else {
                    post.liveness.answered(post.now, &health);
                }
            }
            post.dial();
            let (me, view) = (post.me(), post.rig.view());
            for command in post.liveness.poll(post.now, me, &view) {
                let (target, failed) = match &command {
                    Command::Suspect { target, failed, .. } => (*target, *failed),
                    Command::Unsuspect { target, .. } => (*target, Paths::NONE),
                    other => panic!("{other:?}"),
                };
                if target.node == NodeId(4) {
                    told.push((at, failed));
                }
                post.rig.by(ME, command).expect("applies");
            }
        }
    }
    told
}

#[test]
fn a_path_that_returns_is_not_paired_with_one_that_was_heard_before_a_cut() {
    // The probes are reported with round 23.
    for back in 24..=30 {
        // One late answer of the majority has the rounds before the cut come
        // due during it. The last heartbeat is one of those.
        let told = told_of_node_4(5_000, 80, |round| {
            let voter = match round {
                10 => Some(4_500),
                11..=14 | 21..=60 => None,
                _ => Some(0),
            };
            let beat = (round < 17).then_some(0);
            let answer = (round < 10 || round >= back).then_some(0);
            [voter, beat, answer]
        });
        let ups = told.iter().filter(|(_, failed)| *failed == Paths::NONE);
        assert_eq!(ups.count(), 0, "back with {back}: {told:?}");
        assert_eq!(told.first().map(|(_, failed)| *failed), Some(Paths::PROBE));
        assert_eq!(
            told.last().map(|(_, failed)| *failed),
            Some(Paths::HEARTBEAT)
        );
    }
}

#[test]
fn a_node_that_returns_is_cleared_however_late_the_majority_answers() {
    for timeout in [3_000_u64, 3_500, 5_000] {
        let spans = timeout.div_ceil(1_000);
        for late in (0..timeout).step_by(250) {
            for beat in [0, 500, 900] {
                let told = told_of_node_4(timeout, 80, |round| {
                    let speaks = !(20..50).contains(&round);
                    [Some(late), speaks.then_some(beat), speaks.then_some(100)]
                });
                let what = format!("{timeout}, {late}, {beat}: {told:?}");
                let (at, failed) = told.last().expect("reported");
                assert_eq!(*failed, Paths::NONE, "{what}");
                // The rounds in which it is heard have to count first.
                assert!(
                    (50_000..=50_000 + (spans + 2) * 1_000).contains(at),
                    "{what}"
                );
                let ups = told.iter().filter(|(_, failed)| *failed == Paths::NONE);
                assert_eq!(ups.count(), 1, "{what}");
            }
        }
    }
}

#[test]
fn heartbeats_that_come_all_at_once_hide_none_before_them() {
    let told = told_of_node_4(5_000, 70, |round| {
        // The ones from 47 to 54 get stuck.
        let stuck = (47..55).contains(&round);
        let beat = if stuck {
            54_500 + round - round * 1_000
        } else {
            0
        };
        let answer = (!(20..50).contains(&round)).then_some(0);
        [Some(4_750), Some(beat), answer]
    });
    // With round 50 the probes work again, and the heartbeat of round 46 is
    // recent enough.
    let ends = told.iter().map(|(_, failed)| *failed).collect::<Vec<_>>();
    assert_eq!(ends, [Paths::PROBE, Paths::NONE], "{told:?}");
    assert_eq!(told[1].0, 54_750);
}

#[test]
fn a_heartbeat_at_the_time_of_a_round_counts_the_same_before_and_after_it() {
    for is_after in [false, true] {
        let mut post = Post::new(3, 4);
        let start = post.now;
        let (mut told, mut beats) = (Vec::new(), 0);
        for round in 1..=60 {
            let is_even = u64::is_multiple_of(round, 2);
            // This voter is late for every round. It has two turns at the
            // time when it sends one, and another one later.
            for turn in 0..3 {
                let later = if turn == 2 { 500 } else { 0 };
                post.now = start + Duration::from_millis(1_500 * round + later);
                post.observe();
                let comes = match turn {
                    0 => !is_even || !is_after,
                    1 => is_even && is_after,
                    _ => !is_even,
                };
                if comes && round >= 20 {
                    beats += 1;
                    let health = post.health(4, beats);
                    post.liveness.heartbeat(post.now, &health);
                }
                if turn == 0 {
                    assert_eq!(post.liveness.next_round(post.now), Some(round));
                }
                if turn == 1 && round >= 20 {
                    post.liveness.answered(post.now, &post.health(4, round));
                }
                if turn == 2 && round >= 5 {
                    for node in [2, 3] {
                        let health = post.health(node, round);
                        post.liveness.heartbeat(post.now, &health);
                        let health = post.health(node, round - 4);
                        post.liveness.answered(post.now, &health);
                    }
                }
                post.dial();
                let (me, view) = (post.me(), post.rig.view());
                for command in post.liveness.poll(post.now, me, &view) {
                    match &command {
                        Command::Suspect { target, failed, .. } if target.node == NodeId(4) => {
                            told.push((round, *failed));
                        }
                        Command::Unsuspect { target, .. } if target.node == NodeId(4) => {
                            told.push((round, Paths::NONE));
                        }
                        _ => {}
                    }
                    post.rig.by(ME, command).expect("applies");
                }
            }
        }
        assert_eq!(told, [(10, BOTH), (24, Paths::NONE)], "after: {is_after}");
    }
}

#[test]
fn an_answer_that_others_overtook_is_not_the_last() {
    let told = told_of_node_4(5_000, 40, |round| {
        let answer = match round {
            19 => Some(4_500),
            _ => (round <= 22).then_some(0),
        };
        [Some(0), Some(0), answer]
    });
    // Silence counts from round 22, and each round after as long as the
    // slowest answer took.
    assert_eq!(told, [(32_000, Paths::PROBE)]);
}

#[test]
fn more_patience_takes_no_report_back() {
    let mut post = Post::new(3, 4);
    post.set(1_000, 3_000);
    post.quiet_seconds(10);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(2);
    let command = post.suspect(4, 1, BOTH);
    assert_eq!(post.applied_second(), [command]);
    post.set(1_000, 60_000);
    post.rig.boot(3);
    post.quiet_seconds(100);
    post.dead.clear();
    assert_eq!(post.applied_second(), [post.unsuspect(4, 2)]);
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
    // One path works. Of the other one it knows only what it reported.
    post.quiet_seconds(1);
    let command = post.suspect(4, 1, Paths::PROBE);
    assert_eq!(post.applied_second(), [command]);
    post.dead.clear();
    assert_eq!(post.applied_second(), [post.unsuspect(4, 2)]);
}

/// The links work again before it is reached, so nothing fails any more. The
/// report still stands, and that is reason enough.
#[test]
fn a_node_is_dialed_every_second_until_its_report_is_taken_back() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(1);
    post.strange.insert(4);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(4);
    assert_eq!(post.applied_second(), [post.suspect(4, 1, BOTH)]);
    post.dead.clear();
    post.quiet_seconds(20);
    post.strange.clear();
    let told: Vec<_> = (0..3).flat_map(|_| post.applied_second()).collect();
    assert_eq!(told, [post.unsuspect(4, 2)]);
}

/// What it reported before still stands, though nothing fails any more.
#[test]
fn a_voter_that_starts_again_soon_dials_whom_it_reported() {
    let mut post = Post::new(3, 4);
    post.quiet_seconds(1);
    post.dead.insert(4, BOTH);
    post.quiet_seconds(4);
    assert_eq!(post.applied_second(), [post.suspect(4, 1, BOTH)]);
    post.rig.boot(ME);
    post.liveness = Liveness::default();
    post.dead.clear();
    let told: Vec<_> = (0..8).flat_map(|_| post.applied_second()).collect();
    assert_eq!(told, [post.unsuspect(4, 1)]);
}

#[test]
fn a_voter_wakes_up_for_every_round_and_every_dial_and_for_nothing_else() {
    for still in [0, 60_000] {
        let mut post = Post::new(3, 4);
        post.quiet_seconds(10);
        post.now = post.now + Duration::from_millis(still);
        post.quiet_seconds(10);
        let end = post.now + Duration::from_secs(60);
        let (mut rounds, mut dials) = (0, 0);
        loop {
            let due = post.liveness.deadline().expect("it has company");
            if due > end {
                break;
            }
            assert!(due > post.now, "it does not sleep");
            post.now = due;
            let before = post.dials;
            let is_round = post.liveness.next_round(due).is_some();
            post.dial();
            match (is_round, post.dials - before) {
                (true, 0) => rounds += 1,
                (false, 1) => dials += 1,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!((rounds, dials), (60, 3), "after {still} ms");
    }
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
    // One that is blocked does not answer, and that is no fault of its own.
    let changed = |post: &Post| post.rig.view().nodes[&NodeId(3)].changed;
    let command = super::shut_out::block(3, changed(&post), true);
    post.rig.run(command).expect("two of three are left");
    post.observe();
    assert_eq!(probed(&post), [2, 4, 5]);
    let command = super::shut_out::unblock(3, changed(&post));
    post.rig.run(command).expect("let in");
    post.observe();
    assert_eq!(probed(&post), [2, 3, 4, 5]);
    // A node without a vote still sends to the voters.
    for registry in [&mut post.rig.registry, &mut post.rig.restored] {
        registry.edit(|state| state.cluster.voters = vec![ReplicaId(2)]);
    }
    post.rig.boot(5);
    post.observe();
    assert_eq!(probed(&post), []);
    let (round, dials) = (post.round, post.dials);
    post.quiet_seconds(90);
    assert_eq!(post.round, round + 90);
    assert_eq!(post.dials, dials, "it opens no new connections");

    // Before this process has booted nobody hears of it.
    post.rig.boot(5);
    post.liveness.observe(post.now, None, &post.rig.view());
    assert_eq!(post.liveness.deadline(), None);
    post.now = post.now + Duration::from_secs(60);
    assert_eq!(post.liveness.next_round(post.now), None);
}

#[test]
fn a_banned_boot_is_not_watched_and_the_next_one_is() {
    let mut post = Post::new(3, 5);
    let view = post.rig.view();
    let mut epochs = view.shards.iter().filter_map(|shard| shard.current());
    let epoch = epochs.find(|epoch| epoch.sequencer.node != NodeId(ME));
    let epoch = epoch.expect("one of four shards").clone();
    let node = epoch.sequencer.node.0;
    assert_eq!(epoch.replicas, [epoch.sequencer]);
    post.rig
        .reseat_shard(epoch.key.shard, &[], 0)
        .expect("reseat");
    let command = Command::AbandonEpoch {
        request_id: [7; 16],
        by: ADMIN,
        key: epoch.key,
        sequencer: epoch.sequencer,
        members: epoch.replicas,
        waive_order: true,
        accept_loss: true,
        reason: "disk destroyed".to_owned(),
    };
    post.quiet_seconds(20);
    post.rig.by(ME, command).expect("abandoned");
    post.dead.insert(node, BOTH);
    post.quiet_seconds(20);
    let is_probed = |post: &Post| post.liveness.probed().any(|id| id == NodeId(node));
    assert!(!is_probed(&post));

    post.rig.boot(node);
    post.quiet_seconds(4);
    assert!(is_probed(&post));
    let reported = (0..10).any(|_| !post.applied_second().is_empty());
    assert!(reported, "the next boot is silent and nobody says so");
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
    found_after_beat(interval, timeout, 0, None, comes)
}

/// The last round that node 4 answers.
const LAST: u64 = 30_000;

/// The same if only the heartbeats of node 4 end, and the last one arrives
/// `beat` after that round has left. With 0 everything ends. After that round
/// the interval and the timeout can be others, those of `then`.
fn found_after_beat(
    interval: u64,
    timeout: u64,
    beat: u64,
    then: Option<(u64, u64)>,
    comes: impl Fn(u64) -> Option<u64>,
) -> Option<u64> {
    let mut post = Post::new(3, 4);
    post.set(interval, timeout);
    let start = post.now;
    let mut answers = BTreeSet::new();
    post.observe();
    let (me, mut view) = (post.me(), post.rig.view());
    let longest = timeout.max(then.map_or(0, |(_, timeout)| timeout));
    for ms in (0..LAST + 12 * longest).step_by(10) {
        let now = start + Duration::from_millis(ms);
        post.now = now;
        let mut is_turn = false;
        if let Some((interval, timeout)) = then.filter(|_| ms == LAST + 10) {
            post.set(interval, timeout);
            post.rig.tick(1).expect("a slot that shows it");
            post.observe();
            view = post.rig.view();
        }
        let speak = |then| (2..=4).filter(move |node| *node != 4 || then <= LAST);
        let answer = |then| (2..=4).filter(move |node| *node != 4 || beat > 0 || then <= LAST);
        if beat > 0 && ms == LAST + beat {
            is_turn = true;
            let health = post.health(4, post.round + 1);
            post.liveness.heartbeat(now, &health);
        }
        if let Some(round) = post.liveness.next_round(now) {
            is_turn = true;
            post.round = round;
            answers.extend(comes(ms).map(|at| (at, round, ms)));
            for node in speak(ms) {
                let health = post.health(node, round);
                post.liveness.heartbeat(now, &health);
            }
        }
        while answers.first().is_some_and(|(at, _, _)| *at <= ms) {
            let (_, round, then) = answers.pop_first().expect("there is one");
            is_turn = true;
            for node in answer(then) {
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
fn a_node_that_falls_silent_as_the_settings_change_is_found_in_time() {
    let paces = [
        (1_000, 3_000),
        (100, 3_000),
        (1_000, 20_000),
        (5_000, 20_000),
    ];
    for (old_interval, old_timeout) in paces {
        for (interval, timeout) in paces {
            for before in [0, old_timeout - 100] {
                for after in [0, timeout - 100] {
                    let comes = |ms| Some(ms + if ms <= LAST { before } else { after });
                    let then = Some((interval, timeout));
                    let found = found_after_beat(old_interval, old_timeout, 0, then, comes);
                    let case = format!(
                        "{old_interval}/{old_timeout} {interval}/{timeout} {before} {after}"
                    );
                    let found = found.unwrap_or_else(|| panic!("{case}: never"));
                    assert!(found >= timeout, "{case}: after {found}");
                    let rounds = 2 * timeout.div_ceil(interval) + 1;
                    assert!(found <= (rounds + 1) * interval, "{case}: after {found}");
                }
            }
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
        let spans = timeout.div_ceil(interval);
        for every in 2..=spans {
            let is_answered = |ms: &u64| (ms / interval).is_multiple_of(every);
            let found = found_after(interval, timeout, |ms| Some(ms).filter(is_answered));
            // Only answered rounds count, and as many as ever.
            let expected = timeout..=(spans + 1) * every * interval;
            let is_expected = found.is_some_and(|found| expected.contains(&found));
            assert!(is_expected, "{interval}, {timeout}, {every}: {found:?}");
        }
    }
}

#[test]
fn a_voter_that_is_cut_off_again_and_again_finds_nobody_until_that_ends() {
    for (interval, timeout) in PACES {
        let spans = timeout.div_ceil(interval);
        let is_rare = |ms: u64| (ms / interval).is_multiple_of(spans + 1);
        let found = found_after(interval, timeout, |ms| Some(ms).filter(|ms| is_rare(*ms)));
        assert_eq!(found, None, "{interval}, {timeout}");

        // As many rounds in a row as always are enough.
        let ends = (LAST / interval).next_multiple_of(spans + 1) * interval + 4 * timeout;
        let ends = ends.next_multiple_of((spans + 1) * interval);
        let found = found_after(interval, timeout, |ms| {
            Some(ms).filter(|ms| is_rare(*ms) || *ms >= ends)
        });
        let expected = ends - LAST + spans * interval;
        assert_eq!(found, Some(expected), "{interval}, {timeout}");
    }
}

#[test]
fn a_silence_is_found_with_a_certain_round_at_the_latest() {
    const HARD: [(u64, u64); 4] = [
        (1_000, 3_000),
        (1_000, 3_100),
        (1_000, 3_500),
        (1_000, 5_000),
    ];
    for (interval, timeout) in HARD {
        let spans = timeout.div_ceil(interval);
        // Each of the rounds that can matter is answered at once or as late
        // as it can be. A heartbeat that arrives after a round has left is
        // counted from the next one.
        let rounds = 2 * spans;
        for (beat, first) in [(0, spans), (10, spans + 1)] {
            let found = (0..1_u64 << rounds).map(|late| {
                let comes = |ms: u64| {
                    let after = (ms.saturating_sub(LAST) / interval).checked_sub(1);
                    let is_late = after.is_some_and(|at| at < rounds && late >> at & 1 == 1);
                    Some(if is_late { ms + timeout - 10 } else { ms })
                };
                found_after_beat(interval, timeout, beat, None, comes).expect("found")
            });
            let all = found.collect::<BTreeSet<_>>();
            let bounds = [all.first(), all.last()].map(|at| *at.expect("one") / interval);
            assert_eq!(bounds, [first, first + spans], "{timeout}, {beat}");
        }
    }
}

/// When a voter first reports node 6, which runs, or `None` if it never does.
/// Each round takes `interval` and silence counts after `timeout`. `answers`
/// and `beats` tell when the answer to a round that leaves at a time arrives
/// and when the heartbeat that is sent then does, if they do. The other nodes
/// are quick. While the process of the voter does not run, as `runs` tells,
/// what arrives waits. It all goes on until `end`. In milliseconds.
fn blamed_after(
    (interval, timeout): (u64, u64),
    voters: usize,
    answers: impl Fn(u64) -> Option<u64>,
    beats: impl Fn(u64) -> Option<u64>,
    runs: impl Fn(u64) -> bool,
    end: u64,
) -> Option<u64> {
    let mut post = Post::new(voters, 6);
    post.set(interval, timeout);
    let start = post.now;
    let mut answered = BTreeSet::new();
    let mut beaten = BTreeSet::new();
    post.observe();
    let (me, view) = (post.me(), post.rig.view());
    for ms in (0..end).step_by(50) {
        let now = start + Duration::from_millis(ms);
        if ms.is_multiple_of(interval) {
            let quick = (2..=5).map(|node| (ms, ms, node));
            let slow = beats(ms).map(|at| (at, ms, 6));
            beaten.extend(quick.chain(slow));
        }
        if !runs(ms) {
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

/// What becomes of whatever happens in the first 30 rounds.
fn blamed_by_a_quick_voter(
    pace: (u64, u64),
    voters: usize,
    answers: impl Fn(u64) -> Option<u64>,
    beats: impl Fn(u64) -> Option<u64>,
) -> Option<u64> {
    let end = 30 * pace.0 + 5 * pace.1;
    blamed_after(pace, voters, answers, beats, |_| true, end)
}

#[test]
fn one_lost_answer_of_a_slow_node_is_no_silence() {
    for pace in PACES {
        for voters in [1, 2, 3, 5] {
            for late in (0..pace.1).step_by(100) {
                let answers = |ms| (ms != 20 * pace.0).then_some(ms + late);
                let blamed = blamed_by_a_quick_voter(pace, voters, answers, Some);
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
                let answers = |more| blamed_by_a_quick_voter(pace, 3, comes(more), Some);
                let beats = |more| blamed_by_a_quick_voter(pace, 3, Some, comes(more));
                let told = format!("{pace:?}, {usual}, {lost} lost");
                // Later than the timeout is no answer at all.
                let is_answer = usual + most < timeout;
                assert_eq!(answers(most).is_none(), is_answer, "{told}");
                assert_eq!(beats(most), None, "beats, {told}");
                // Only of a prompt one is it certain what comes of more.
                if usual == 0 {
                    assert!(answers(most + 50).is_some(), "{told}");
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
                        let runs = |ms| !still.contains(&ms);
                        let end = still.end + 5 * timeout;
                        let blamed = blamed_after(pace, voters, answers, Some, runs, end);
                        assert_eq!(blamed, None, "{voters}, {pace:?}, {late}, {still:?}");
                    }
                }
            }
        }
    }
}

#[test]
fn a_voter_that_is_always_late_counts_the_same_rounds() {
    const STOPS: u64 = 20_000;
    for pace @ (interval, timeout) in PACES {
        let spans = timeout.div_ceil(interval);
        for voters in [1, 3] {
            for turn in [950, 1_000, 1_300, 2_500, 5_000] {
                // The first turn that is not too early for the next round.
                let round = interval.next_multiple_of(turn);
                let found = |late: u64| {
                    let sent = move |ms| Some(ms).filter(|ms| *ms < STOPS);
                    // Its answers were slow, and then prompt for a while.
                    let answers = move |ms| {
                        let late = if ms < STOPS - 5_000 { late } else { 0 };
                        Some(sent(ms)? + late)
                    };
                    let runs = |ms: u64| ms.is_multiple_of(turn);
                    let end = STOPS + (2 * spans + 4) * round;
                    let at = blamed_after(pace, voters, answers, sent, runs, end);
                    at.map(|at| at.saturating_sub(STOPS))
                };
                let told = format!("{pace:?}, {voters} voters, {turn}");
                let prompt = found(0).expect("found");
                assert!(prompt >= (spans - 1) * round, "{told}: {prompt}");
                assert!(prompt <= (spans + 1) * round, "{told}: {prompt}");
                let slow = found(timeout - 500).expect("found");
                assert!(slow <= (2 * spans + 1) * round, "{told}: {slow}");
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
