//! Who can still be reached, as far as one voter can tell.
//!
//! Three paths lead to every node: the link that it dialed, over which its
//! heartbeats come, the link that the voter dialed, over which it answers
//! probes, and a new connection now and then. Each can fail alone. A voter
//! reports the links that have been silent for too long and the connections
//! that cannot be made, and the registry counts the reports. When it opens a
//! new connection, and what one that fails shows, is said in
//! [`dials`](crate::dials). What follows is about the two links.
//!
//! A voter that is cut off hears nobody either, so its clock says nothing
//! about the others. What does are the rounds that a majority of the voters
//! answered: a path is silent if nothing came over it for so many of those
//! that they span the timeout. Rounds that nobody answered count for
//! nothing. If so many in a row went unanswered that they span the timeout
//! themselves, this voter was cut off, and what the others missed before
//! that counts no more either.
//!
//! Nor does that take anything back. A path that was reported stays so until
//! something came over it, and the report stands until something came over
//! both, during the same rounds that a majority answered with no cut between
//! them. What came after the last of those rounds has to wait for the next
//! ones to count: they may show that there was a cut, and that what came over
//! the other path was before it. And a new connection has to have worked that
//! was begun after the node was suspected, unless so few nodes are reached by
//! those that they show nothing of any single one.
//!
//! All times in here are of a clock that stops when a round is due and goes
//! on once it leaves. A process that stands still hears nobody and lets no
//! answer come too late.
//!
//! Below, `n` is how many intervals span the timeout, rounded up. The bounds
//! hold while the settings stay the same. When they change, the rounds that
//! left before still count, and as many are needed as span the new timeout by
//! the times at which they left. What answers took until then counts as no
//! more than the new timeout. Without that a node that falls silent right
//! after the change could stay unreported for good.
//!
//! # How long it takes to report a node that stopped
//!
//! It is counted in rounds from the last thing that came over the path. If
//! all answers are prompt, the node is reported with round `n` or `n + 1`.
//! If a majority answers each round within the timeout, however late and in
//! whatever order, it is reported with round `2n + 1` at the latest. Each
//! round without a majority puts that off by one.
//!
//! A round takes an interval, and longer by as much as this voter is late to
//! send it. So there is no bound in time for a voter that is always late.
//!
//! There is no bound either for one that is cut off again and again. It has
//! to have `n + 1` rounds answered with no cut between them. One that gets a
//! majority only for every round `n + 1` reports nobody, ever.
//!
//! # What a node that runs can do without being reported
//!
//! An answer may come later than the node's answers usually do by `n - 1`
//! intervals, and by one less for each answer that was lost right before it,
//! as long as it still comes within the timeout. The same holds for its
//! heartbeats, which have no timeout of their own. Beyond that the node can
//! be reported although it runs, until it is heard again.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use autobus_core::id::{Incarnation, NodeId, Paths, Slot};
use autobus_core::peer::PeerId;
use autobus_core::registry::{Command, NodeView, Reached, RegistryView};
use autobus_core::time::MonoTime;
use autobus_core::wire::Health;

use crate::dials::Dials;
use crate::view::is_banned;
use crate::voters::LEAD_TIME;

/// The paths that have to work before a report is taken back.
const ALL: Paths = LINKS.union(Paths::FRESH_DIAL);
/// The ones among them if failed dials count for nothing.
const LINKS: Paths = Paths::HEARTBEAT.union(Paths::PROBE);

/// Measures the silence of other nodes.
///
/// It does no IO. The engine calls [`observe`](Self::observe) with every
/// new state, says what arrived, sends to everybody whenever
/// [`next_round`](Self::next_round) returns a number, and proposes what
/// [`poll`](Self::poll) returns.
#[derive(Debug, Default)]
pub(crate) struct Liveness {
    interval: Duration,
    timeout: Duration,
    /// Whose boot this is and the slot of the state last observed.
    observed: Option<(Option<Incarnation>, Slot)>,
    /// Whether there is anybody to send to.
    has_company: bool,
    /// Numbers what this process sent. A round goes to all nodes at once.
    round: u64,
    round_from: MonoTime,
    /// For how long the clock of this has stopped so far.
    stopped: Duration,
    /// The rounds that can still be answered.
    sent: VecDeque<Round>,
    /// The effective voters.
    voters: BTreeSet<NodeId>,
    /// The rounds that a majority of them answered, by when they left.
    proofs: VecDeque<Proof>,
    /// The other nodes that run, if this one votes.
    watched: BTreeMap<NodeId, Watched>,
    /// The new connections to them.
    dials: Dials,
    next_seq: u64,
}

#[derive(Debug)]
struct Round {
    number: u64,
    left: MonoTime,
    /// The other voters that answered it.
    voters: BTreeSet<NodeId>,
    is_proved: bool,
}

/// A round that a majority answered.
#[derive(Debug)]
struct Proof {
    left: MonoTime,
    /// How long it took until they had.
    took: Duration,
}

/// Rounds in a row that a majority answered, with no cut between them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Window {
    /// When the first and the last of them left.
    start: MonoTime,
    end: MonoTime,
    /// Whether they are as many as show silence, and not fewer.
    spans: bool,
}

#[derive(Debug)]
struct Watched {
    boot: Slot,
    /// From when on its silence counts. What came before that shows nothing.
    since: MonoTime,
    /// Since when a majority answers this voter with no cut.
    contact: MonoTime,
    /// The number of the latest heartbeat.
    beat: Option<u64>,
    /// When heartbeats arrived.
    heartbeats: Heard,
    /// When the probes left that it answered. An answer proves nothing about
    /// later.
    probes: Heard,
    /// When it answered and how long that took, only those that took longer
    /// than all that came after them.
    took: VecDeque<(MonoTime, Duration)>,
    /// The latest slot that it said to have applied.
    applied: Slot,
    /// The rounds by which it was judged last.
    judged: Option<Window>,
    /// The report that was proposed last, and when.
    proposed: Option<(Paths, MonoTime)>,
}

/// When something came over a path, in order. There is no more than one time
/// for each round, and only as many as the rounds need that can still count.
#[derive(Debug, Default)]
struct Heard(VecDeque<MonoTime>);

impl Heard {
    /// Notes what came `at` a time, in place of what came before it but
    /// after `round`, and keeps no more than `most`.
    fn renew(&mut self, at: MonoTime, round: MonoTime, most: usize) {
        self.0.pop_back_if(|last| *last > round);
        self.note(at, most);
    }

    /// Notes what came `at` a time, and keeps no more than `most`.
    fn note(&mut self, at: MonoTime, most: usize) {
        let place = self.0.partition_point(|other| *other < at);
        if self.0.get(place) != Some(&at) {
            self.0.insert(place, at);
        }
        while self.0.len() > most {
            self.0.pop_front();
        }
    }

    fn last(&self) -> Option<MonoTime> {
        self.0.back().copied()
    }

    /// Whether anything came after `start` and no later than `end`.
    fn is_between(&self, start: MonoTime, end: MonoTime) -> bool {
        let until = self.0.partition_point(|at| *at <= end);
        let last = until.checked_sub(1).map(|at| self.0[at]);
        last > Some(start)
    }
}

impl Watched {
    fn new(boot: Slot, now: MonoTime) -> Self {
        Self {
            boot,
            since: now,
            contact: now,
            beat: None,
            heartbeats: Heard::default(),
            probes: Heard::default(),
            took: VecDeque::new(),
            applied: Slot(0),
            judged: None,
            proposed: None,
        }
    }

    /// Takes the next rounds to judge by, and returns since when there was no
    /// cut.
    fn in_contact(&mut self, window: Window) -> MonoTime {
        let is_cut = self.judged.is_none_or(|last| last.end < window.start);
        if is_cut {
            self.contact = window.start;
        }
        self.contact
    }

    /// The paths that count as failed and the ones that work, by the rounds
    /// of `window` and by whether new connections work. If those show nothing
    /// of a path it is neither, unless it was `reported`: then it is as it
    /// was. Only the paths in `counted` can have failed.
    fn judge(
        &mut self,
        window: Window,
        dials: Option<bool>,
        (reported, counted): (Paths, Paths),
    ) -> (Paths, Paths) {
        self.judged = Some(window);
        // With a longer timeout they can start before the ones that showed
        // that a path has failed.
        self.since = self.since.max(window.start);
        let is_silence = window.spans && self.since == window.start;
        let link = |heard: &Heard| {
            let is_silent = is_silence && heard.last() <= Some(self.since);
            let is_heard = heard.is_between(self.since, window.end);
            (is_heard || is_silent).then_some(is_heard)
        };
        let (mut failed, mut works) = (Paths::NONE, Paths::NONE);
        for (path, shown) in [
            (Paths::HEARTBEAT, link(&self.heartbeats)),
            (Paths::PROBE, link(&self.probes)),
            (Paths::FRESH_DIAL, dials),
        ] {
            if shown == Some(true) {
                works = works.union(path);
            } else if counted.contains(path) && (shown == Some(false) || reported.contains(path)) {
                failed = failed.union(path);
            }
        }
        (failed, works)
    }

    fn last_heard(&self) -> Option<MonoTime> {
        self.heartbeats.last().max(self.probes.last())
    }

    /// Notes an answer that `took` so long, and forgets those that came more
    /// than `window` before it.
    fn answers_after(&mut self, now: MonoTime, took: Duration, window: Duration) {
        while self.took.pop_back_if(|(_, last)| *last <= took).is_some() {}
        self.took.push_back((now, took));
        while self
            .took
            .pop_front_if(|(at, _)| *at + window < now)
            .is_some()
        {}
    }
}

impl Liveness {
    /// Takes in the state that `me`, the boot of this process, has applied
    /// at `now`. The silence of a node counts from the first state that
    /// shows its boot here.
    pub fn observe(&mut self, now: MonoTime, me: Option<Incarnation>, view: &RegistryView) {
        if self.observed == Some((me, view.applied)) {
            return;
        }
        self.observed = Some((me, view.applied));
        let settings = &view.cluster.settings;
        self.interval = Duration::from_millis(settings.liveness_interval_ms);
        self.set_timeout(Duration::from_millis(settings.node_timeout_ms));
        self.has_company = me.is_some() && view.nodes.len() > 1;
        let now = self.clock(now);
        // The next round does not wait for the end of a longer interval.
        self.round_from = self.round_from.min(now + self.interval);
        let mut known = std::mem::take(&mut self.watched);
        let all = view.nodes.keys().copied();
        self.voters = all.filter(|id| votes(view, *id)).collect();
        let Some(me) = me.filter(|me| votes(view, me.node)) else {
            self.dials = Dials::default();
            return;
        };
        let others = view.nodes.iter().filter(|(id, _)| **id != me.node);
        self.watched = others
            .filter_map(|(id, node)| {
                let boot = running(node)?;
                let same = known.remove(id).filter(|watched| watched.boot == boot);
                Some((*id, same.unwrap_or_else(|| Watched::new(boot, now))))
            })
            .collect();
        let boots = self.watched.iter().map(|(id, watched)| (*id, watched.boot));
        let interval = Duration::from_millis(settings.fresh_dial_interval_ms);
        let times = (interval, self.timeout);
        self.dials.observe(now, me.node, boots, times);
    }

    /// No answer that counts from now on takes longer than `timeout`, so
    /// none that came before may make anybody wait longer.
    fn set_timeout(&mut self, timeout: Duration) {
        if timeout < self.timeout {
            let answers = self.watched.values_mut().flat_map(|w| &mut w.took);
            let took = answers.map(|(_, took)| took);
            for took in took.chain(self.proofs.iter_mut().map(|proof| &mut proof.took)) {
                *took = timeout.min(*took);
            }
        }
        self.timeout = timeout;
    }

    /// When it has something to do although nothing arrives. Silence is
    /// found with the next round.
    pub fn deadline(&self) -> Option<MonoTime> {
        let dial = self.dials.deadline().map(|at| at + self.stopped);
        dial.into_iter().chain(self.round_due()).min()
    }

    fn round_due(&self) -> Option<MonoTime> {
        let due = self.round_from + self.stopped;
        self.has_company.then_some(due)
    }

    /// What the clock of this shows at `now`.
    fn clock(&self, now: MonoTime) -> MonoTime {
        let at = MonoTime::ZERO + now.saturating_since(MonoTime::ZERO + self.stopped);
        at.min(self.round_from)
    }

    /// Begins the next round of heartbeats and probes, if one is due.
    pub fn next_round(&mut self, now: MonoTime) -> Option<u64> {
        let late = now.saturating_since(self.round_due().filter(|at| *at <= now)?);
        let now = self.round_from;
        self.stopped += late;
        self.round += 1;
        self.round_from = now + self.interval;
        self.sent.retain(|round| round.left + self.timeout > now);
        self.sent.push_back(Round {
            number: self.round,
            left: now,
            voters: BTreeSet::new(),
            is_proved: false,
        });
        // The only voter needs nobody's answer.
        if self.voters.len() == 1 {
            self.proved(now, now);
        }
        Some(self.round)
    }

    /// Begins every new connection that is due. `ask` has it opened and
    /// names the question.
    pub fn dial(&mut self, now: MonoTime, ask: impl FnMut(NodeId) -> u64) {
        let now = self.clock(now);
        self.dials.dial(now, ask);
    }

    /// Takes the answer to a question that [`dial`](Self::dial) put: who is
    /// at the other end of the new connection, or `None` if there is none.
    pub fn dialed(&mut self, question: u64, answer: Option<PeerId>) {
        self.dials.answered(question, answer);
    }

    /// How many nodes new connections of this voter reach if those are too few
    /// to hold a failure against one, and otherwise `Some(None)`. `None` if
    /// neither has shown, as for one that does not vote.
    pub fn too_few(&self) -> Option<Option<Reached>> {
        self.dials.too_few(self.judged_through())
    }

    /// When the last round left by which [`poll`](Self::poll) has judged every
    /// node. Nothing left before the start of time, so if one was not judged
    /// yet no failure counts.
    fn judged_through(&self) -> MonoTime {
        let judged = self.watched.values().map(|watched| watched.judged);
        let ends = judged.map(|window| window.map(|window| window.end));
        ends.min().flatten().unwrap_or(MonoTime::ZERO)
    }

    /// The nodes that this voter probes.
    pub fn probed(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.watched.keys().copied()
    }

    /// Takes the heartbeat of another node.
    pub fn heartbeat(&mut self, now: MonoTime, health: &Health) {
        let now = self.clock(now);
        // One that arrives at the time of a round belongs to the time before
        // it, whether that round has left by now or not. The rounds that
        // count end like that, too.
        let mut rounds = self.sent.iter().rev().map(|round| round.left);
        let round = rounds.find(|left| *left < now).unwrap_or(MonoTime::ZERO);
        let most = self.kept();
        if let Some(watched) = self.speaker(health.from)
            && watched.beat.is_none_or(|beat| beat < health.round)
        {
            watched.beat = Some(health.round);
            watched.heartbeats.renew(now, round, most);
            watched.applied = watched.applied.max(health.applied);
        }
    }

    /// Takes the answer to a probe. It counts for the time when the probe
    /// left, so one that took too long shows nothing.
    pub fn answered(&mut self, now: MonoTime, health: &Health) {
        let now = self.clock(now);
        let (timeout, voters) = (self.timeout, self.voters.len());
        let mut sent = self.sent.iter();
        let is_open = |round: &Round| round.number == health.round && round.left + timeout > now;
        let Some(at) = sent.position(is_open) else {
            return;
        };
        let left = self.sent[at].left;
        let most = self.kept();
        let Some(watched) = self.speaker(health.from) else {
            return;
        };
        watched.probes.note(left, most);
        watched.applied = watched.applied.max(health.applied);
        watched.answers_after(now, now.saturating_since(left), timeout);
        if self.voters.contains(&health.from.node) {
            let round = &mut self.sent[at];
            round.voters.insert(health.from.node);
            // This one makes one more.
            if !round.is_proved && 2 * (round.voters.len() + 1) > voters {
                round.is_proved = true;
                self.proved(now, left);
            }
        }
    }

    fn speaker(&mut self, from: Incarnation) -> Option<&mut Watched> {
        let watched = self.watched.get_mut(&from.node);
        watched.filter(|watched| watched.boot == from.boot_slot)
    }

    /// When `node` was last known to run, if it was heard at all.
    pub fn last_heard(&self, node: NodeId) -> Option<MonoTime> {
        Some(self.watched.get(&node)?.last_heard()? + self.stopped)
    }

    /// How many times to keep of when something came over a path. A round
    /// counts by the time that so many later ones have left as span the
    /// timeout. Each of them can add one, and of those up to the round itself
    /// only the last matters.
    fn kept(&self) -> usize {
        self.enough().saturating_add(1)
    }

    /// How many rounds in a row span the timeout.
    fn enough(&self) -> usize {
        let interval = self.interval.as_nanos().max(1);
        usize::try_from(self.timeout.as_nanos().div_ceil(interval)).unwrap_or(usize::MAX)
    }

    /// The last of the first `due` proofs, as many as span the timeout, or fewer
    /// if this voter was cut off before.
    fn window(&self, due: usize) -> Option<Window> {
        let enough = self.enough();
        // An answer in time comes before that many later rounds have left,
        // so quick answers that overtake slow ones make no such gap.
        let most = u32::try_from(enough).unwrap_or(u32::MAX);
        let most = self.interval.saturating_mul(most);
        let mut latest = self.proofs.range(..due).rev().map(|proof| proof.left);
        let end = latest.next()?;
        let mut start = end;
        let mut spans = false;
        for (left, count) in latest.zip(1..) {
            if left + most < start {
                break;
            }
            start = left;
            // Rounds from before a change of the interval can be closer
            // together than the ones that come now.
            spans = count >= enough && start + self.timeout <= end;
            if spans {
                break;
            }
        }
        Some(Window { start, end, spans })
    }

    /// Notes that a majority answered the round that `left` at a time.
    fn proved(&mut self, now: MonoTime, left: MonoTime) {
        let took = now.saturating_since(left);
        let at = self.proofs.partition_point(|proof| proof.left < left);
        self.proofs.insert(at, Proof { left, took });
        // No answer takes longer than the timeout, so enough later ones
        // count by now for whomever.
        let spare = self.enough().saturating_add(1);
        let is_past = |proof: &Proof| proof.left + self.timeout <= now;
        while self.proofs.get(spare).is_some_and(is_past) {
            self.proofs.pop_front();
        }
    }

    /// The reports that `me` has to propose, given what `view` says that it
    /// has reported. One that does not get through comes again.
    ///
    /// A round counts against a node only after the time that answers took
    /// lately, those of the majority and its own. Until then its answer may
    /// be on its way, as after a cut, when the first voter to come through
    /// answers everything at once. Each node is judged once by the same
    /// rounds, so a voter that is cut off reports nobody.
    pub fn poll(&mut self, now: MonoTime, me: Incarnation, view: &RegistryView) -> Vec<Command> {
        let now = self.clock(now);
        let all = self.proofs.iter().map(|proof| proof.took);
        let patience = all.max().unwrap_or_default();
        let mut commands = Vec::new();
        self.dials.weigh(now, self.judged_through());
        let counted = if self.dials.count() { ALL } else { LINKS };
        let mut others = std::mem::take(&mut self.watched);
        for (id, watched) in &mut others {
            let own = watched.took.front().map(|(_, took)| *took);
            let patience = patience.max(own.unwrap_or_default());
            let is_due = |proof: &Proof| proof.left + patience <= now;
            let due = self.proofs.partition_point(is_due);
            let window = self.window(due);
            let Some(window) = window.filter(|_| window != watched.judged) else {
                continue;
            };
            let node = view.nodes.get(id);
            let standing = node.and_then(|node| node.suspected_by.get(&me.node));
            let reported = standing.map_or(Paths::NONE, |report| report.failed);
            self.dials.forget(*id, watched.in_contact(window));
            let dials = self.dials.works(*id, window.end);
            let (failed, works) = watched.judge(window, dials, (reported, counted));
            self.dials.suspect(now, *id, failed.union(reported));
            if failed == reported || failed == Paths::NONE && !works.contains(counted) {
                continue;
            }
            let waits =
                |(paths, at): (Paths, MonoTime)| paths == failed && now < at + 2 * self.interval;
            if watched.proposed.is_some_and(waits) {
                continue;
            }
            watched.proposed = Some((failed, now));
            self.next_seq += 1;
            let seq = self.next_seq;
            let target = Incarnation {
                node: *id,
                boot_slot: watched.boot,
                ..me
            };
            commands.push(if failed == Paths::NONE {
                Command::Unsuspect { target, seq }
            } else {
                Command::Suspect {
                    target,
                    seq,
                    failed,
                }
            });
        }
        self.watched = others;
        commands
    }

    /// Whether `node` was heard lately, and said to have applied `through`
    /// and to be no further behind `next`, the slot that this node applies
    /// next, than new voters may be when they are decided.
    pub fn has_caught_up(&self, now: MonoTime, node: NodeId, through: Slot, next: Slot) -> bool {
        let now = self.clock(now);
        self.watched.get(&node).is_some_and(|watched| {
            let last = watched.last_heard();
            let is_near = next.0 <= watched.applied.0.saturating_add(LEAD_TIME);
            let is_there = last.is_some_and(|last| last + self.timeout > now);
            is_there && watched.applied >= through && is_near
        })
    }
}

fn votes(view: &RegistryView, node: NodeId) -> bool {
    let node = view.nodes.get(&node);
    node.is_some_and(|node| view.cluster.voters.contains(&node.replica))
}

/// The boot of `node`, if that has reason to answer.
fn running(node: &NodeView) -> Option<Slot> {
    node.boot
        .filter(|boot| node.state.is_member() && !node.stopped && !is_banned(node, *boot))
}
