//! When a voter opens new connections, and what it makes of the answers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use autobus_core::id::{NodeId, Slot};
use autobus_core::peer::PeerId;
use autobus_core::time::MonoTime;

use crate::dials::Dials;

const MINUTE: Duration = Duration::from_secs(60);
const TIMEOUT: Duration = Duration::from_secs(5);
const SECOND: Duration = Duration::from_secs(1);

/// What is at the other end of a new connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    /// The boot in this slot.
    Boot(u64),
    /// Nothing, as is known at once.
    Nobody,
    /// Nothing, and nobody says so.
    Silence,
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
            calls: Vec::new(),
        };
        caller.observe();
        caller
    }

    fn observe(&mut self) {
        let boots = self.boots.iter();
        let boots = boots.map(|(node, boot)| (NodeId(*node), Slot(*boot)));
        let times = (self.interval, TIMEOUT);
        self.dials.observe(self.now, NodeId(self.me), boots, times);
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
                    End::Silence => continue,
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
        self.calls[before..].to_vec()
    }

    fn works(&self, node: u64) -> Option<bool> {
        self.dials.works(NodeId(node))
    }

    fn suspect(&mut self, node: u64, is_suspected: bool) {
        self.dials.suspect(self.now, NodeId(node), is_suspected);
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

#[test]
fn two_that_fail_in_a_row_are_a_failed_path_and_one_is_not() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.pass(MINUTE);
    caller.ends(&[2], End::Nobody);
    let next = loop {
        let asked = caller.dial();
        if let Some((_, question)) = asked.iter().find(|(node, _)| *node == 2) {
            break *question;
        }
        for (node, question) in asked {
            let boot = Some(Slot(1));
            let peer = PeerId {
                node: NodeId(node),
                boot,
            };
            caller.dials.answered(question, Some(peer));
        }
        caller.now = caller.dials.deadline().expect("more to do");
    };
    caller.dials.answered(next, None);
    assert_eq!(caller.works(2), None, "one is not enough");
    // The next one follows at once.
    assert_eq!(caller.dials.deadline(), Some(caller.now));
    let [(2, question)] = caller.dial()[..] else {
        panic!("it is dialed again");
    };
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), None, "it could be this voter");
    // It finds out at once whether that is so.
    assert!(caller.dials.deadline() <= Some(caller.now));
    let [(3, question)] = caller.dial()[..] else {
        panic!("somebody else is dialed");
    };
    let peer = PeerId {
        node: NodeId(3),
        boot: Some(Slot(1)),
    };
    caller.dials.answered(question, Some(peer));
    // Both could have been before this voter could reach anybody.
    assert_eq!(caller.works(2), None);
    assert_eq!(caller.dials.deadline(), Some(caller.now + SECOND));
    caller.now = caller.now + SECOND;
    let [(2, question)] = caller.dial()[..] else {
        panic!("it is dialed once more");
    };
    caller.dials.answered(question, None);
    assert_eq!(caller.works(2), Some(false));
    assert_eq!(caller.works(3), Some(true));

    // One that works in between makes it start over.
    let mut caller = Caller::new(1, &[2, 3]);
    caller.ends(&[2], End::Nobody);
    let first = |caller: &mut Caller| {
        let before = caller.questions;
        while caller.calls.iter().all(|(_, node)| *node != 2) {
            caller.pass(SECOND / 100);
        }
        caller.questions - before
    };
    assert!(first(&mut caller) > 0);
    caller.ends(&[2], End::Boot(1));
    caller.pass(SECOND);
    assert_eq!(caller.works(2), Some(true));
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

/// What failed while it was cut off is not held against anybody once it
/// reaches the first of them again.
#[test]
fn a_voter_that_was_cut_off_comes_back_to_one_after_the_other() {
    let others: Vec<u64> = (2..=12).collect();
    for cut in [1, 5, 30, 60, 600] {
        let mut caller = Caller::new(1, &others);
        caller.pass(MINUTE * 3);
        caller.ends(&others, End::Nobody);
        caller.pass(SECOND * cut);
        caller.ends(&others, End::Boot(1));
        for _ in 0..1_200 {
            let calls = caller.pass(SECOND / 10);
            assert!(calls.len() < 4, "not all at once: {calls:?}");
            for node in &others {
                assert_ne!(caller.works(*node), Some(false), "{cut} s: {node}");
            }
        }
        for node in &others {
            assert_eq!(caller.works(*node), Some(true), "{cut} s: {node}");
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
    let calls = caller.pass(MINUTE);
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
    assert_eq!(calls.len(), 11, "ten places, and one again at once");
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
    // But it was reached, so it is not this voter that fails.
    caller.ends(&[2], End::Nobody);
    caller.pass(MINUTE * 2);
    assert_eq!(caller.works(2), Some(false));
    assert_eq!(caller.works(3), None);
    // Nor does it take back what two failures showed.
    caller.ends(&[2], End::Boot(7));
    caller.pass(MINUTE * 2);
    assert_eq!(caller.works(2), Some(false));
}

#[test]
fn an_answer_that_takes_too_long_is_none() {
    let mut caller = Caller::new(1, &[2, 3]);
    caller.pass(MINUTE * 2);
    caller.ends(&[2], End::Silence);
    caller.calls.clear();
    caller.pass(MINUTE * 2);
    let times = times_of(&caller.calls, 2);
    assert_eq!(times[1].saturating_since(times[0]), TIMEOUT, "at once then");
    eprintln!(
        "DBG {:?}",
        caller
            .calls
            .iter()
            .map(|(at, n)| (at.as_millis(), *n))
            .collect::<Vec<_>>()
    );
    assert_eq!(caller.works(2), Some(false));

    // Whoever answers a question that is given up is not heard.
    let mut caller = Caller::new(1, &[2]);
    let question = loop {
        if let [(2, question)] = caller.dial()[..] {
            break question;
        }
        caller.now = caller.dials.deadline().expect("a place");
    };
    caller.now = caller.now + TIMEOUT;
    let [(2, again)] = caller.dial()[..] else {
        panic!("dialed again");
    };
    let peer = PeerId {
        node: NodeId(2),
        boot: Some(Slot(1)),
    };
    caller.dials.answered(question, Some(peer));
    assert_eq!(caller.works(2), None);
    caller.dials.answered(again, Some(peer));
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
