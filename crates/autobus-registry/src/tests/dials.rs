//! When a voter opens new connections, and what it makes of the answers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use autobus_core::id::{NodeId, Paths, Slot};
use autobus_core::peer::PeerId;
use autobus_core::time::MonoTime;

use crate::dials::{Dials, HOST_WAIT};

const MINUTE: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);
/// How long it takes until a dial that failed is made again.
const PAUSE: Duration = Duration::from_secs(3);

/// What is at the other end of a new connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    /// The boot in this slot.
    Boot(u64),
    /// Nothing, as is known at once.
    Nobody,
    /// The host of this voter does not say, so nothing is known of it.
    Unsaid,
}

/// The dials of one voter to nodes that run as boot 1. An answer takes ten
/// milliseconds.
struct Caller {
    dials: Dials,
    me: u64,
    now: MonoTime,
    interval: Duration,
    boots: BTreeMap<u64, u64>,
    ends: BTreeMap<u64, End>,
    questions: u64,
    /// When the last round left that a majority answered, if not just now.
    heard: Option<MonoTime>,
    /// Who was dialed when.
    calls: Vec<(MonoTime, u64)>,
}

impl Caller {
    fn new(me: u64, others: &[u64]) -> Self {
        let mut caller = Self {
            dials: Dials::default(),
            me,
            now: MonoTime::from_millis(7_000),
            interval: MINUTE,
            boots: others.iter().map(|node| (*node, 1)).collect(),
            ends: BTreeMap::new(),
            questions: 0,
            heard: None,
            calls: Vec::new(),
        };
        caller.observe();
        caller
    }

    fn observe(&mut self) {
        let boots = self.boots.iter();
        let boots = boots.map(|(node, boot)| (NodeId(*node), Slot(*boot)));
        self.dials
            .observe(self.now, NodeId(self.me), boots, self.interval);
    }

    fn ends(&mut self, nodes: &[u64], end: End) {
        self.ends.extend(nodes.iter().map(|node| (*node, end)));
    }

    /// Begins what is due now, and returns the questions.
    fn dial(&mut self) -> Vec<(u64, u64)> {
        let mut asked = Vec::new();
        let questions = &mut self.questions;
        self.dials.dial(self.now, |id| {
            *questions += 1;
            asked.push((id.0, *questions));
            *questions
        });
        let calls = asked.iter().map(|(node, _)| (self.now, *node));
        self.calls.extend(calls);
        asked
    }

    /// Lets `time` pass and answers everything on the way. Returns who was
    /// dialed and when.
    fn pass(&mut self, time: Duration) -> Vec<(MonoTime, u64)> {
        let end = self.now + time;
        let before = self.calls.len();
        let mut waiting: Vec<(MonoTime, u64, Option<PeerId>)> = Vec::new();
        let mut steps = 0;
        loop {
            for (node, question) in self.dial() {
                let answer = match self.ends.get(&node).copied().unwrap_or(End::Boot(1)) {
                    End::Boot(boot) => Some(PeerId {
                        node: NodeId(node),
                        boot: Some(Slot(boot)),
                    }),
                    End::Nobody => None,
                    End::Unsaid => continue,
                };
                let at = self.now + Duration::from_millis(10);
                waiting.push((at, question, answer));
            }
            let next = waiting.iter().map(|(at, ..)| *at).min();
            let next = next.into_iter().chain(self.dials.deadline()).min();
            let Some(next) = next.filter(|next| *next <= end) else {
                break;
            };
            steps += 1;
            assert!(steps < 100_000, "it never waits");
            self.now = self.now.max(next);
            self.weigh();
            let (due, rest) = waiting.into_iter().partition(|(at, ..)| *at <= self.now);
            waiting = rest;
            for (_, question, answer) in due {
                self.dials.answered(question, answer);
            }
        }
        for (_, question, answer) in waiting {
            self.dials.answered(question, answer);
        }
        self.now = end;
        self.weigh();
        self.calls[before..].to_vec()
    }

    /// Waits for the next dial to `node`, which fails for half a second. Then
    /// the node is as it was, and is dialed again.
    fn disturb(&mut self, node: u64) {
        let end = self.ends.insert(node, End::Nobody);
        while times_of(&self.pass(SECOND / 10), node).is_empty() {}
        self.pass(SECOND / 2);
        self.ends(&[node], end.unwrap_or(End::Boot(1)));
        assert!(times_of(&self.pass(PAUSE), node).len() == 1, "it is tried");
    }

    fn weigh(&mut self) {
        self.dials.weigh(self.now, self.heard.unwrap_or(self.now));
    }

    fn works(&self, node: u64) -> Option<bool> {
        self.dials.works(NodeId(node), self.now)
    }

    /// Whether too few are reached for a failure to count.
    fn are_too_few(&self) -> Option<bool> {
        let few = self.dials.too_few(self.heard.unwrap_or(self.now))?;
        Some(few.is_some())
    }

    /// How many are reached, which are too few.
    fn reached(&self) -> u32 {
        let few = self.dials.too_few(self.now).flatten();
        few.expect("too few").nodes
    }

    fn suspect(&mut self, node: u64, is_suspected: bool) {
        let paths = match is_suspected {
            true => Paths::FRESH_DIAL,
            false => Paths::NONE,
        };
        self.dials.suspect(self.now, NodeId(node), paths);
    }
}

fn times_of(calls: &[(MonoTime, u64)], node: u64) -> Vec<MonoTime> {
    let calls = calls.iter().filter(|(_, called)| *called == node);
    calls.map(|(at, _)| *at).collect()
}

#[test]
fn every_node_is_dialed_once_per_interval_and_always_at_its_place() {
    let others = [2, 3, 4, 5];
    let mut caller = Caller::new(1, &others);
    assert_eq!(caller.works(2), None, "nothing is known yet");
    let calls = caller.pass(MINUTE * 10);
    assert_eq!(calls.len(), 40);
    for node in others {
        let times = times_of(&calls, node);
        assert_eq!(times.len(), 10);
        assert!(times[0] <= MonoTime::from_millis(67_000), "the first one");
        for pair in times.windows(2) {
            assert_eq!(pair[1].saturating_since(pair[0]), MINUTE);
        }
        assert_eq!(caller.works(node), Some(true));
    }
    // The next process of this voter has the same places.
    let mut next = Caller::new(1, &others);
    assert_eq!(next.pass(MINUTE * 10), calls);
}

#[test]
fn dials_are_spread_over_the_interval() {
    // Neither those of one voter to many nodes nor those of many voters to
    // one node come together.
    let gaps = |mut places: Vec<u64>| {
        places.sort_unstable();
        let round = places[0] + MINUTE.as_nanos() as u64;
        let next = places[1..].iter().chain([&round]);
        let gaps = places.iter().zip(next).map(|(a, b)| b - a);
        (gaps.clone().min(), gaps.max())
    };
    let place = |me: u64, node: u64| {
        let calls = Caller::new(me, &[node]).pass(MINUTE);
        calls[0].0.as_nanos() % MINUTE.as_nanos() as u64
    };
    for count in 2..=40 {
        let fair = MINUTE.as_nanos() as u64 / count;
        for me in 1..=5 {
            let (least, most) = gaps((1..=count).map(|node| place(me, node)).collect());
            assert!(least > Some(fair / 5), "{count} nodes: {least:?} of {fair}");
            assert!(most < Some(fair * 3), "{count} nodes: {most:?} of {fair}");
        }
    }
    for voters in 2..=9 {
        let fair = MINUTE.as_nanos() as u64 / voters;
        for node in 1..=9 {
            let (least, _) = gaps((1..=voters).map(|me| place(me, node)).collect());
            assert!(least > Some(fair / 5), "{voters} voters: {least:?}");
        }
    }
}

/// The question to node 2 that is asked next. Whoever else is dialed until
/// then answers at once.
fn next_question(caller: &mut Caller) -> u64 {
    loop {
        let mut found = None;
        for (node, question) in caller.dial() {
            if node == 2 {
                found = Some(question);
            } else {
                caller.dials.answered(question, Some(boot_1_of(node)));
            }
        }
        if let Some(question) = found {
            return question;
        }
        let next = caller.dials.deadline().expect("a place");
        caller.now = caller.now.max(next);
    }
}

/// Has the next `count` dials to node 2 fail, and returns when they began.
fn fail(caller: &mut Caller, count: usize) -> Vec<MonoTime> {
    let dials = (0..count).map(|_| {
        let question = next_question(caller);
        caller.dials.answered(question, None);
        caller.now
    });
    dials.collect()
}

fn boot_1_of(node: u64) -> PeerId {
    PeerId {
        node: NodeId(node),
        boot: Some(Slot(1)),
    }
}

#[test]
fn a_path_has_failed_if_somebody_else_is_reached_between_two_that_fail() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.pass(MINUTE);
    let question = next_question(&mut caller);
    let began = caller.now;
    caller.now = caller.now + SECOND;
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), None, "one is not enough");
    // The next one is about another moment, but does not wait for its place.
    assert_eq!(caller.dials.deadline(), Some(began + PAUSE));
    caller.now = began + PAUSE;
    let [(2, question)] = caller.dial()[..] else {
        panic!("it is dialed again");
    };
    assert_eq!(caller.works(2), None, "it is not over");
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), None, "it could be this voter");
    // It finds out at once whether that is so.
    assert!(caller.dials.deadline() <= Some(caller.now));
    let [(3, question)] = caller.dial()[..] else {
        panic!("somebody else is dialed");
    };
    caller.dials.answered(question, Some(boot_1_of(3)));
    // Both could have been before this voter could reach anybody.
    assert_eq!(caller.works(2), None);
    assert_eq!(caller.dials.deadline(), Some(caller.now + SECOND));
    caller.now = caller.now + SECOND;
    let [(2, question)] = caller.dial()[..] else {
        panic!("it is dialed once more");
    };
    assert_eq!(caller.works(2), None, "it is not over");
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), Some(false));
    assert_eq!(caller.works(3), Some(true));
    // After that it does not hurry any more.
    caller.ends(&[2], End::Nobody);
    let calls = caller.pass(MINUTE * 5);
    assert_eq!(calls.len(), 10);
    assert_eq!(caller.works(2), Some(false));

    // Two are enough if somebody is reached while the first is open.
    let mut caller = Caller::new(1, &[2, 3]);
    let question = next_question(&mut caller);
    caller.now = caller.now + SECOND;
    caller.suspect(3, true);
    let [(3, other)] = caller.dial()[..] else {
        panic!("it is dialed at once");
    };
    caller.dials.answered(other, Some(boot_1_of(3)));
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), None);
    fail(&mut caller, 1);
    assert_eq!(caller.works(2), Some(false));
}

/// Slow answers can come after quick ones to later questions.
#[test]
fn an_older_answer_does_not_hide_that_somebody_was_reached_since() {
    let mut caller = Caller::new(1, &[2, 3, 4]);
    let ask = |caller: &mut Caller, node| {
        caller.now = caller.now + SECOND / 10;
        caller.suspect(node, true);
        let asked = caller.dial();
        let question = asked.iter().find(|(asked, _)| *asked == node);
        question.expect("it is dialed at once").1
    };
    let slow = ask(&mut caller, 3);
    let failed = ask(&mut caller, 2);
    let quick = ask(&mut caller, 4);
    caller.dials.answered(quick, Some(boot_1_of(4)));
    caller.dials.answered(slow, Some(boot_1_of(3)));
    caller.dials.answered(failed, None);
    fail(&mut caller, 1);
    assert_eq!(caller.works(2), Some(false));
}

#[test]
fn a_voter_waits_for_an_answer_that_can_be_the_proof() {
    let mut caller = Caller::new(1, &[2, 3]);
    fail(&mut caller, 1);
    caller.now = caller.now + PAUSE;
    caller.suspect(3, true);
    let asked: BTreeMap<_, _> = caller.dial().into_iter().collect();
    caller.dials.answered(asked[&2], None);
    // Whoever is asked twice at once is not heard the first time.
    caller.now = caller.now + SECOND * 2;
    assert_eq!(caller.dial(), []);
    caller.dials.answered(asked[&3], Some(boot_1_of(3)));
    let [(2, question)] = caller.dial()[..] else {
        panic!("it is dialed once more");
    };
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), Some(false));
}

#[test]
fn one_that_works_in_between_starts_the_count_over() {
    let mut caller = Caller::new(1, &[2, 3]);
    for _ in 0..5 {
        fail(&mut caller, 2);
        assert_eq!(caller.works(2), None);
        let question = next_question(&mut caller);
        caller.dials.answered(question, Some(boot_1_of(2)));
        assert_eq!(caller.works(2), Some(true));
    }
}

#[test]
fn a_voter_that_reaches_nobody_blames_nobody() {
    let others: Vec<u64> = (2..=12).collect();
    let mut caller = Caller::new(1, &others);
    caller.pass(MINUTE * 3);
    caller.ends(&others, End::Nobody);
    let calls = caller.pass(MINUTE * 20);
    assert!(others.iter().all(|node| caller.works(*node).is_none()));
    // It does not try all of them all the time.
    assert!(calls.len() < 11 * 23, "{} calls", calls.len());
    // As soon as one can be reached, the others are what failed.
    caller.ends(&[5], End::Boot(1));
    caller.pass(MINUTE * 2);
    for node in others {
        assert_eq!(caller.works(node), Some(node == 5), "{node}");
    }
}

/// What failed while nothing worked is not held against anybody once the
/// first of them is reached again.
#[test]
fn after_a_time_without_new_connections_nobody_is_blamed_for_it() {
    let others: Vec<u64> = (2..=12).collect();
    for time in [1, 5, 30, 60, 600] {
        let mut caller = Caller::new(1, &others);
        caller.pass(MINUTE * 3);
        caller.ends(&others, End::Nobody);
        caller.pass(SECOND * time);
        caller.ends(&others, End::Boot(1));
        for _ in 0..1_200 {
            let calls = caller.pass(SECOND / 10);
            assert!(calls.len() < 4, "not all at once: {calls:?}");
            for node in &others {
                assert_ne!(caller.works(*node), Some(false), "{time} s: {node}");
            }
        }
        for node in &others {
            assert_eq!(caller.works(*node), Some(true), "{time} s: {node}");
        }
    }
}

#[test]
fn whom_a_voter_tries_to_see_whether_it_reaches_anybody() {
    let others: Vec<u64> = (2..=6).collect();
    let mut caller = Caller::new(1, &others);
    caller.pass(MINUTE * 2);
    // All but one fail together.
    caller.ends(&[2, 3, 4, 5], End::Nobody);
    let calls = caller.pass(MINUTE + SECOND * 5);
    let failed = calls.iter().position(|(_, node)| *node != 6);
    let failed = calls[failed.expect("one fails first")].0;
    let reached = calls.iter().find(|(at, node)| *at > failed && *node == 6);
    let took = reached.expect("found").0.saturating_since(failed);
    assert!(took < SECOND * 5, "one per second: {took:?}");
    assert!((2..=5).all(|node| caller.works(node) == Some(false)));
    let looks = calls.iter().filter(|(at, _)| *at >= failed);
    let looks: Vec<_> = looks.filter(|(at, _)| *at < failed + SECOND * 5).collect();
    assert!(looks.len() <= 2 * 4 + 1, "{looks:?}");
}

#[test]
fn with_one_other_node_a_dial_that_fails_shows_nothing() {
    let mut caller = Caller::new(1, &[2]);
    caller.pass(MINUTE * 2);
    caller.ends(&[2], End::Nobody);
    let calls = caller.pass(MINUTE * 10);
    assert_eq!(caller.works(2), None);
    assert_eq!(calls.len(), 11, "ten places, and one again soon");
}

/// The voter could have been cut off when the last one failed. The next round
/// that a majority answers shows that it was not.
#[test]
fn the_last_one_counts_with_a_round_that_left_after_it() {
    let mut caller = Caller::new(1, &[2, 3]);
    let began = fail(&mut caller, 3);
    let node = NodeId(2);
    let before = MonoTime::from_nanos(began[2].as_nanos() - 1);
    assert!(began[1] <= before, "somebody else was reached between them");
    assert_eq!(caller.dials.works(node, began[1]), None);
    assert_eq!(caller.dials.works(node, before), None);
    assert_eq!(caller.dials.works(node, began[2]), Some(false));
    // More that fail do not put that off.
    caller.suspect(2, true);
    caller.ends(&[2], End::Nobody);
    assert!(caller.pass(SECOND * 30).len() > 20);
    assert_eq!(caller.dials.works(node, began[2]), Some(false));
}

#[test]
fn what_failed_before_a_cut_was_over_is_forgotten() {
    let mut caller = Caller::new(1, &[2, 3]);
    let node = NodeId(2);
    let question = next_question(&mut caller);
    caller.dials.answered(question, Some(boot_1_of(2)));
    let first = fail(&mut caller, 1)[0];
    // It fell into the time in which this voter was in contact.
    caller.dials.forget(node, first);
    fail(&mut caller, 2);
    assert_eq!(caller.works(2), Some(false));
    // It did not, so nothing is known, and nothing is urgent.
    caller.now = caller.now + SECOND;
    let start = caller.now;
    caller.dials.forget(node, start);
    assert_eq!(caller.works(2), None);
    // From there on it takes as many again.
    let again = fail(&mut caller, 2);
    assert!(again[0] > start + SECOND * 10);
    assert_eq!(caller.works(2), None);
    fail(&mut caller, 1);
    assert_eq!(caller.works(2), Some(false));

    // Nor does what worked before that take a suspicion back.
    let mut caller = Caller::new(1, &[2]);
    caller.suspect(2, true);
    let question = next_question(&mut caller);
    caller.dials.answered(question, Some(boot_1_of(2)));
    assert_eq!(caller.works(2), Some(true));
    fail(&mut caller, 1);
    caller.now = caller.now + SECOND;
    caller.dials.forget(node, caller.now);
    assert_eq!(caller.works(2), None);
    assert!(caller.dials.deadline() <= Some(caller.now + SECOND), "soon");
}

/// One dial that began before the cut was over can still fail after it.
#[test]
fn a_dial_from_before_the_end_of_a_cut_does_not_count_when_it_fails_later() {
    let mut caller = Caller::new(1, &[2, 3]);
    let question = next_question(&mut caller);
    let start = caller.now + SECOND;
    caller.now = start + SECOND;
    caller.dials.forget(NodeId(2), start);
    caller.dials.answered(question, None);
    caller.dials.forget(NodeId(2), start);
    fail(&mut caller, 2);
    assert_eq!(caller.works(2), None);
    fail(&mut caller, 1);
    assert_eq!(caller.works(2), Some(false));
}

#[test]
fn a_cut_between_those_that_fail_counts_against_nobody() {
    let node = NodeId(2);
    for before in [1, 2] {
        let mut caller = Caller::new(1, &[2, 3]);
        fail(&mut caller, before);
        caller.now = caller.now + SECOND;
        let start = caller.now;
        caller.now = caller.now + SECOND;
        fail(&mut caller, 3 - before);
        assert_eq!(caller.works(2), Some(false));
        caller.dials.forget(node, start);
        assert_eq!(caller.works(2), None);
    }

    // After it the next one does not hurry, because nothing has failed yet.
    let mut caller = Caller::new(1, &[2]);
    let question = next_question(&mut caller);
    caller.dials.answered(question, None);
    assert_eq!(caller.dials.deadline(), Some(caller.now + PAUSE));
    caller.now = caller.now + SECOND;
    caller.dials.forget(node, caller.now);
    assert!(caller.dials.deadline() > Some(caller.now + SECOND * 10));
}

#[test]
fn failures_count_until_more_than_half_of_the_nodes_have_failed_twice() {
    for others in [vec![2], vec![2, 3], vec![2, 3, 4], (2..=12).collect()] {
        let mut caller = Caller::new(1, &others);
        assert_eq!(caller.are_too_few(), None, "nothing is known yet");
        caller.pass(MINUTE);
        assert_eq!(caller.are_too_few(), Some(false));
        caller.ends(&others, End::Nobody);
        let mut calls = Vec::new();
        loop {
            let has_failed = |node: &&u64| times_of(&calls, **node).len() >= 2;
            let missed = others.iter().filter(has_failed).count();
            let are_too_few = missed * 2 > others.len();
            assert_eq!(caller.dials.count(), !are_too_few, "{calls:?}");
            if missed == others.len() {
                break;
            }
            calls.extend(caller.pass(SECOND / 10));
        }
        for _ in 0..600 {
            caller.pass(SECOND);
            assert_eq!(caller.are_too_few(), Some(true));
            assert_eq!(caller.reached(), 0);
        }
    }
    let mut alone = Caller::new(1, &[]);
    alone.pass(MINUTE * 5);
    assert_eq!(alone.are_too_few(), None, "there is nobody to reach");
}

/// Otherwise the nodes that fail would come and go with one that is reached now
/// and then.
#[test]
fn failures_count_again_once_half_of_the_nodes_were_reached_for_an_interval() {
    let half = |caller: &mut Caller| {
        while caller.reached() < 2 {
            assert_eq!(caller.are_too_few(), Some(true));
            caller.pass(SECOND / 10);
        }
        caller.now
    };
    for is_interrupted in [false, true] {
        let mut caller = Caller::new(1, &[2, 3, 4, 5]);
        caller.pass(MINUTE * 3);
        caller.ends(&[2, 3, 4, 5], End::Nobody);
        caller.pass(MINUTE * 5);
        caller.ends(&[2, 3], End::Boot(1));
        let mut since = half(&mut caller);
        if is_interrupted {
            caller.pass(SECOND * 50);
            // One that fails twice in a row is reached no more.
            caller.ends(&[2], End::Nobody);
            caller.suspect(2, true);
            caller.pass(SECOND * 2);
            assert_eq!(caller.reached(), 1);
            caller.ends(&[2], End::Boot(1));
            since = half(&mut caller);
        }
        while caller.are_too_few() == Some(true) {
            caller.pass(SECOND / 10);
        }
        let took = caller.now.saturating_since(since);
        assert!(took >= MINUTE && took <= MINUTE + SECOND / 5, "{took:?}");
        // What failed until then is not held against the other two. They are
        // tried again at once, and that counts.
        assert_eq!([4, 5].map(|node| caller.works(node)), [None; 2]);
        caller.pass(SECOND * 5);
        assert_eq!([4, 5].map(|node| caller.works(node)), [Some(false); 2]);
    }
}

/// A proxy that restarts is no reason to take back what was said of others.
#[test]
fn a_node_that_fails_for_a_moment_is_not_one_too_many() {
    let mut caller = Caller::new(1, &[2, 3, 4]);
    caller.ends(&[4], End::Nobody);
    caller.pass(MINUTE * 3);
    assert_eq!(caller.works(4), Some(false));
    for _ in 0..10 {
        caller.disturb(3);
        for _ in 0..100 {
            assert_eq!(caller.are_too_few(), Some(false));
            assert_eq!(caller.works(4), Some(false));
            caller.pass(SECOND / 10);
        }
        assert_eq!(caller.works(3), Some(true));
    }

    // What failed before another boot answered is no first time.
    let mut caller = Caller::new(1, &[2, 3, 4]);
    caller.ends(&[3], End::Nobody);
    caller.pass(MINUTE * 3);
    caller.ends(&[3], End::Boot(9));
    caller.pass(MINUTE * 2);
    caller.ends(&[4], End::Nobody);
    caller.pass(MINUTE * 3);
    for _ in 0..10 {
        caller.disturb(3);
        for _ in 0..100 {
            assert_eq!(caller.are_too_few(), Some(false));
            caller.pass(SECOND / 10);
        }
    }
}

#[test]
fn a_dial_that_failed_is_made_again_after_a_part_of_the_interval() {
    for (seconds, pause) in [(1, SECOND / 20), (20, SECOND), (60, PAUSE), (600, PAUSE)] {
        let mut caller = Caller::new(1, &[2]);
        caller.interval = SECOND * seconds;
        caller.observe();
        let question = next_question(&mut caller);
        caller.dials.answered(question, None);
        assert_eq!(caller.dials.deadline(), Some(caller.now + pause));
    }
}

#[test]
fn a_node_that_nobody_reached_yet_does_not_count_once_a_dial_has_failed() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.ends(&[2, 3], End::Nobody);
    while caller.pass(SECOND / 10).is_empty() {}
    assert_eq!(caller.are_too_few(), None, "one of two is not reached");
}

/// It is still the last that is known of new connections to that node.
#[test]
fn an_answer_of_another_boot_outlives_a_cut() {
    let mut caller = Caller::new(1, &[2]);
    caller.ends(&[2], End::Nobody);
    caller.pass(MINUTE * 3);
    assert_eq!(caller.reached(), 0);
    caller.ends(&[2], End::Boot(9));
    while caller.reached() == 0 {
        caller.pass(SECOND / 10);
    }
    caller.dials.forget(NodeId(2), caller.now);
    assert_eq!(caller.reached(), 1);
}

/// Otherwise one dial per interval that fails were enough for the others to
/// stay up for good.
#[test]
fn a_node_that_fails_for_a_moment_does_not_begin_the_interval_anew() {
    let mut caller = Caller::new(1, &[2, 3, 4, 5]);
    caller.pass(MINUTE * 3);
    caller.ends(&[2, 3, 4, 5], End::Nobody);
    caller.pass(MINUTE * 3);
    assert_eq!(caller.are_too_few(), Some(true));
    caller.ends(&[2, 3], End::Boot(1));
    while caller.reached() < 2 {
        caller.pass(SECOND / 10);
    }
    let since = caller.now;
    while caller.are_too_few() == Some(true) {
        caller.disturb(2);
        assert!(caller.now <= since + MINUTE * 2, "it is never over");
    }
    for _ in 0..10 {
        caller.disturb(2);
        assert_eq!(caller.are_too_few(), Some(false));
        assert_eq!([4, 5].map(|node| caller.works(node)), [Some(false); 2]);
    }
}

/// Such a node is reported for the link, and its dials fail for the same
/// reason.
#[test]
fn a_node_with_a_silent_link_is_not_among_those_that_have_to_be_reached() {
    let mut caller = Caller::new(1, &[2, 3, 4, 5, 6]);
    caller.pass(MINUTE * 3);
    for node in [4, 5, 6] {
        let link = [Paths::HEARTBEAT, Paths::PROBE, Paths::ALL][node as usize - 4];
        caller.dials.suspect(caller.now, NodeId(node), link);
    }
    caller.ends(&[3, 4, 5, 6], End::Nobody);
    caller.pass(MINUTE * 3);
    assert_eq!(caller.are_too_few(), Some(false), "one of two is reached");
    assert_eq!(caller.works(3), Some(false));
    // It is among them once the link lives.
    caller.suspect(4, true);
    caller.pass(SECOND * 3);
    assert_eq!(caller.are_too_few(), Some(true), "one of three");
}

/// Each certificate has its own last day.
#[test]
fn too_few_are_reached_also_if_one_fails_after_the_other() {
    let mut caller = Caller::new(1, &[2, 3, 4]);
    caller.pass(MINUTE * 2);
    for (node, are_too_few) in [(2, false), (3, true)] {
        assert_eq!(caller.are_too_few(), Some(false), "before {node}");
        caller.ends(&[node], End::Nobody);
        caller.pass(MINUTE * 3);
        assert_eq!(caller.are_too_few(), Some(are_too_few), "after {node}");
    }
    // Another boot is somebody, although not the one that was looked for.
    caller.ends(&[3], End::Boot(9));
    caller.pass(MINUTE * 2 + SECOND);
    let before = caller.calls.len();
    for _ in 0..300 {
        assert_eq!(caller.are_too_few(), Some(false));
        caller.pass(SECOND);
    }
    let works = [2, 3, 4].map(|node| caller.works(node));
    assert_eq!(works, [Some(false), None, Some(true)]);
    assert!(caller.calls.len() - before < 20, "nobody is in doubt");
    // Once that one fails as well it is nobody again.
    caller.ends(&[3], End::Nobody);
    caller.pass(MINUTE * 3);
    assert_eq!(caller.are_too_few(), Some(true));
}

#[test]
fn a_cut_does_not_show_that_too_few_are_reached() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.pass(MINUTE);
    caller.ends(&[2, 3], End::Nobody);
    let cut = caller.now;
    caller.heard = Some(cut);
    caller.pass(MINUTE * 2);
    // No round got through since.
    assert_eq!(caller.are_too_few(), None);
    // The next one does, and what failed until then is forgotten.
    for node in [2, 3] {
        caller.dials.forget(NodeId(node), caller.now);
    }
    caller.dials.weigh(caller.now, caller.now);
    assert!(caller.dials.count());
    // What fails from then on counts, up to the last round.
    let calls = caller.pass(MINUTE * 2);
    let second = [2, 3].map(|node| times_of(&calls, node)[1]);
    let last = second[0].max(second[1]);
    let before = MonoTime::from_nanos(last.as_nanos() - 1);
    for (end, counts) in [(before, true), (last, false)] {
        caller.dials.weigh(caller.now, end);
        assert_eq!(caller.dials.count(), counts);
    }
}

#[test]
fn a_suspicion_counts_from_when_it_began_until_it_ends() {
    let mut caller = Caller::new(1, &[2]);
    let question = next_question(&mut caller);
    caller.dials.answered(question, Some(boot_1_of(2)));
    // The next dial does not wait, although the last one was just now.
    caller.now = caller.now + SECOND / 10;
    caller.suspect(2, true);
    assert_eq!(caller.dials.deadline(), Some(caller.now));
    assert_eq!(caller.works(2), None);
    caller.pass(SECOND);
    assert_eq!(caller.works(2), Some(true));
    // It is said again with every round. That is no new one.
    for _ in 0..180 {
        caller.suspect(2, true);
        caller.pass(SECOND);
        assert_eq!(caller.works(2), Some(true));
    }
    assert!(caller.calls.len() <= 6, "{}", caller.calls.len());

    // One that ends before the node was reached leaves things as they were.
    caller.suspect(2, false);
    caller.ends(&[2], End::Boot(9));
    caller.suspect(2, true);
    caller.pass(SECOND * 5);
    assert_eq!(caller.works(2), None);
    caller.suspect(2, false);
    assert_eq!(caller.works(2), Some(true));
    assert_eq!(caller.pass(MINUTE * 3).len(), 3);
    // The next one begins anew.
    caller.suspect(2, true);
    assert_eq!(caller.works(2), None);
}

#[test]
fn a_node_that_is_suspected_is_tried_every_second_until_it_is_reached() {
    for end in [End::Nobody, End::Boot(9)] {
        let mut caller = Caller::new(1, &[2, 3, 4]);
        caller.pass(MINUTE * 2);
        caller.ends(&[2, 3], end);
        let since = caller.now;
        caller.suspect(2, true);
        caller.suspect(3, true);
        assert_eq!(caller.works(2), None, "it was reached before that");
        let calls = caller.pass(MINUTE);
        let mut gaps = BTreeSet::new();
        for node in [2, 3] {
            let times = times_of(&calls, node);
            assert_eq!(times[0], since, "at once");
            // The one after the first failure does not wait.
            let skip = usize::from(end == End::Nobody);
            for pair in times[skip..].windows(2) {
                let gap = pair[1].saturating_since(pair[0]);
                assert!(gap >= SECOND * 3 / 4 && gap < SECOND * 5 / 4, "{gap:?}");
                gaps.insert(gap);
            }
            assert!((50..=70).contains(&times.len()), "{}", times.len());
        }
        assert!(gaps.len() > 80, "they differ");
        let both = times_of(&calls, 3).into_iter().skip(5);
        let both = both.filter(|at| times_of(&calls, 2).contains(at));
        assert_eq!(both.count(), 0, "they do not go together");

        // Once it is reached it is dialed like any other, also if it is
        // still suspected for something else.
        caller.ends(&[2], End::Boot(1));
        caller.pass(SECOND * 2);
        assert_eq!(caller.works(2), Some(true));
        let calls = caller.pass(MINUTE * 3);
        assert_eq!(times_of(&calls, 2).len(), 3);
        caller.suspect(2, false);
        assert_eq!(caller.works(2), Some(true));
    }
}

#[test]
fn another_boot_says_nothing_of_the_one_that_was_looked_for() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.ends(&[2, 3], End::Boot(7));
    let calls = caller.pass(MINUTE * 5);
    assert_eq!(caller.works(2), None);
    assert_eq!(calls.len(), 10, "it is no reason to try again");
    // Nor does it start the count over, or take back what they showed. But it
    // was reached, so it is not this voter that fails.
    for ends in [
        &[End::Nobody, End::Boot(7), End::Nobody][..],
        &[End::Nobody, End::Nobody, End::Nobody, End::Boot(7)],
    ] {
        let mut caller = Caller::new(1, &[2, 3]);
        for end in ends.iter().copied() {
            let question = next_question(&mut caller);
            let other = PeerId {
                boot: Some(Slot(7)),
                ..boot_1_of(2)
            };
            let is_other = end == End::Boot(7);
            caller.dials.answered(question, is_other.then_some(other));
        }
        assert_eq!(caller.works(2), Some(false), "{ends:?}");
    }
    // And another node is not this one, whatever it says of itself.
    let mut caller = Caller::new(1, &[2]);
    let question = next_question(&mut caller);
    caller.dials.answered(question, Some(boot_1_of(3)));
    assert_eq!(caller.works(2), None);
}

/// Then the own host is busy, and that is no fault of the others.
#[test]
fn a_dial_of_which_the_host_says_nothing_is_made_again_and_does_not_count() {
    for others in [vec![2, 3], (2..=12).collect()] {
        let mut caller = Caller::new(1, &others);
        caller.pass(MINUTE * 2);
        caller.ends(&others, End::Unsaid);
        caller.calls.clear();
        for _ in 0..600 {
            caller.pass(SECOND);
            assert_eq!(caller.are_too_few(), Some(false));
            assert!(others.iter().all(|node| caller.works(*node) == Some(true)));
        }
        let times = times_of(&caller.calls, 2);
        assert!(times.len() > 20, "{times:?}");
        for pair in times.windows(2) {
            assert_eq!(pair[1].saturating_since(pair[0]), HOST_WAIT);
        }
    }

    // It is no second failure, and does not take back the first.
    let mut caller = Caller::new(1, &[2]);
    fail(&mut caller, 1);
    next_question(&mut caller);
    let question = next_question(&mut caller);
    caller.weigh();
    assert_eq!(caller.are_too_few(), None, "one has failed");
    caller.dials.answered(question, None);
    caller.weigh();
    assert_eq!(caller.are_too_few(), Some(true), "and now two");
}

/// A round of the host's loop can take many seconds, and an answer has to wait
/// for two of them.
#[test]
fn a_late_answer_counts_until_the_dial_is_made_again() {
    let longest = 10 * SECOND + 3 * SECOND + 10 * SECOND;
    let late = |answer: Option<PeerId>| {
        let mut caller = Caller::new(1, &[2]);
        let question = next_question(&mut caller);
        caller.now = caller.now + longest;
        assert_eq!(caller.dial(), []);
        caller.dials.answered(question, answer);
        (caller.works(2), caller.are_too_few())
    };
    assert_eq!(late(Some(boot_1_of(2))), (Some(true), Some(false)));
    assert_eq!(late(None), (None, None), "one that fails shows nothing yet");

    let mut caller = Caller::new(1, &[2]);
    let question = next_question(&mut caller);
    caller.now = caller.now + HOST_WAIT;
    let [(2, again)] = caller.dial()[..] else {
        panic!("dialed again");
    };
    caller.dials.answered(question, Some(boot_1_of(2)));
    assert_eq!(caller.works(2), None);
    caller.dials.answered(again, Some(boot_1_of(2)));
    assert_eq!(caller.works(2), Some(true));
}

#[test]
fn the_next_boot_of_a_node_starts_over() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.ends(&[2], End::Nobody);
    caller.pass(MINUTE * 2);
    assert_eq!(caller.works(2), Some(false));
    caller.boots.insert(2, 5);
    caller.observe();
    assert_eq!(caller.works(2), None);
    let calls = caller.pass(MINUTE / 2);
    assert!(calls.len() <= 4, "nothing is urgent: {calls:?}");
    caller.ends(&[2], End::Boot(5));
    caller.pass(MINUTE * 2);
    assert_eq!(caller.works(2), Some(true));
    // One that no longer runs is dialed no more.
    caller.boots.remove(&2);
    caller.observe();
    assert_eq!(caller.works(2), None);
    assert_eq!(times_of(&caller.pass(MINUTE * 3), 2), []);
}

#[test]
fn another_interval_counts_from_then_on() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.interval = MINUTE * 60;
    caller.observe();
    caller.pass(MINUTE);
    caller.interval = SECOND * 10;
    caller.observe();
    caller.calls.clear();
    caller.pass(MINUTE);
    assert_eq!(times_of(&caller.calls, 2).len(), 6);
    assert_eq!(times_of(&caller.calls, 3).len(), 6);
}
