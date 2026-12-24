//! Who can still be reached, as far as one voter can tell.
//!
//! Two paths lead to every node: the link that it dialed, over which its
//! heartbeats come, and the link that the voter dialed, over which it
//! answers probes. Either can fail alone. A voter reports the ones that
//! have been silent for too long, and the registry counts the reports.
//!
//! A voter that is cut off hears nobody either, so its clock says nothing
//! about the others. What does are the rounds that a majority of the voters
//! answered: a path is silent if nothing came over it for so many of those
//! that they span the timeout. Rounds that nobody answered count for
//! nothing. If so many in a row went unanswered that they span the timeout
//! themselves, this voter was cut off, and what the others missed before
//! that counts no more either.
//!
//! All times in here are of a clock that stops when a round is due and goes
//! on once it leaves. A process that stands still hears nobody and lets no
//! answer come too late.
//!
//! # What a node that runs can do without being reported
//!
//! Say that the timeout spans `n` intervals, rounded up. Then an answer may
//! come later than the node's answers usually do by `n - 1` intervals, and
//! by one less for each answer that was lost right before it. Beyond that
//! the node is reported although it runs, until it is heard again. The same
//! holds for its heartbeats.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use autobus_core::id::{Incarnation, NodeId, Paths, Slot};
use autobus_core::registry::{Command, NodeState, NodeView, RegistryView};
use autobus_core::time::MonoTime;
use autobus_core::wire::Health;

use crate::voters::LEAD_TIME;

/// The paths that have to work before a report is taken back.
const TESTED: Paths = Paths::HEARTBEAT.union(Paths::PROBE);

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

#[derive(Debug)]
struct Watched {
    boot: Slot,
    /// From when on its silence counts.
    since: MonoTime,
    /// The latest heartbeat and when it arrived.
    heartbeat: Option<(u64, MonoTime)>,
    /// When the last probe left that it answered. The answer proves nothing
    /// about later.
    probe: Option<MonoTime>,
    /// When it answered and how long that took, only those that took longer
    /// than all that came after them.
    took: VecDeque<(MonoTime, Duration)>,
    /// The latest slot that it said to have applied.
    applied: Slot,
    /// When the latest round left by which it was judged.
    judged: Option<MonoTime>,
    /// The report that was proposed last, and when.
    proposed: Option<(Paths, MonoTime)>,
}

impl Watched {
    fn new(boot: Slot, now: MonoTime) -> Self {
        Self {
            boot,
            since: now,
            heartbeat: None,
            probe: None,
            took: VecDeque::new(),
            applied: Slot(0),
            judged: None,
            proposed: None,
        }
    }

    /// The paths over which nothing came after `horizon`, and the ones over
    /// which something did. One that was silent all along, but not for long
    /// enough yet, is neither.
    fn judge(&self, horizon: Option<MonoTime>) -> (Paths, Paths) {
        let (mut failed, mut works) = (Paths::NONE, Paths::NONE);
        for (path, last) in [
            (Paths::HEARTBEAT, self.heartbeat.map(|(_, at)| at)),
            (Paths::PROBE, self.probe),
        ] {
            if last.max(Some(self.since)) <= horizon {
                failed = failed.union(path);
            } else if last.is_some() {
                works = works.union(path);
            }
        }
        (failed, works)
    }

    fn last_heard(&self) -> Option<MonoTime> {
        self.heartbeat.map(|(_, at)| at).max(self.probe)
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
        let had_company = self.has_company;
        let settings = &view.cluster.settings;
        self.interval = Duration::from_millis(settings.liveness_interval_ms);
        self.timeout = Duration::from_millis(settings.node_timeout_ms);
        self.has_company = me.is_some() && view.nodes.len() > 1;
        if !had_company {
            // Nothing was due until now.
            self.round_from = self.round_from.max(self.unbound_clock(now));
        }
        let now = self.clock(now);
        let mut known = std::mem::take(&mut self.watched);
        let all = view.nodes.keys().copied();
        self.voters = all.filter(|id| votes(view, *id)).collect();
        let Some(me) = me.filter(|me| votes(view, me.node)) else {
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
    }

    /// When it has something to do although nothing arrives. Silence is
    /// found with the next round.
    pub fn deadline(&self) -> Option<MonoTime> {
        let due = self.round_from + self.stopped;
        self.has_company.then_some(due)
    }

    /// What the clock of this shows at `now`.
    fn clock(&self, now: MonoTime) -> MonoTime {
        let at = self.unbound_clock(now);
        if self.has_company {
            at.min(self.round_from)
        } else {
            at
        }
    }

    fn unbound_clock(&self, now: MonoTime) -> MonoTime {
        MonoTime::ZERO + now.saturating_since(MonoTime::ZERO + self.stopped)
    }

    /// Begins the next round of heartbeats and probes, if one is due.
    pub fn next_round(&mut self, now: MonoTime) -> Option<u64> {
        let late = now.saturating_since(self.deadline().filter(|at| *at <= now)?);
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

    /// The nodes that this voter probes.
    pub fn probed(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.watched.keys().copied()
    }

    /// Takes the heartbeat of another node.
    pub fn heartbeat(&mut self, now: MonoTime, health: &Health) {
        let now = self.clock(now);
        if let Some(watched) = self.speaker(health.from)
            && watched
                .heartbeat
                .is_none_or(|(round, _)| round < health.round)
        {
            watched.heartbeat = Some((health.round, now));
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
        let Some(watched) = self.speaker(health.from) else {
            return;
        };
        watched.probe = watched.probe.max(Some(left));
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

    /// How many rounds in a row span the timeout.
    fn enough(&self) -> usize {
        let interval = self.interval.as_nanos().max(1);
        usize::try_from(self.timeout.as_nanos().div_ceil(interval)).unwrap_or(usize::MAX)
    }

    /// Since when a path has to have been silent to count as failed, if all
    /// but the first `due` proofs are left out. `None` while there are too
    /// few of them since this voter was last cut off.
    fn horizon(&self, due: usize) -> Option<MonoTime> {
        let enough = self.enough();
        let first = due.checked_sub(enough.saturating_add(1))?;
        let most = u32::try_from(enough).unwrap_or(u32::MAX);
        // An answer in time comes before that many later rounds have left,
        // so quick answers that overtake slow ones make no such gap.
        let most = self.interval.saturating_mul(most);
        let mut last = self.proofs[first].left;
        for proof in self.proofs.range(first..due) {
            if last + most < proof.left {
                return None;
            }
            last = proof.left;
        }
        Some(self.proofs[first].left)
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
    /// answers everything at once. Each node is judged once for each round,
    /// so a voter that is cut off reports nobody.
    pub fn poll(&mut self, now: MonoTime, me: Incarnation, view: &RegistryView) -> Vec<Command> {
        let now = self.clock(now);
        let all = self.proofs.iter().map(|proof| proof.took);
        let patience = all.max().unwrap_or_default();
        let mut commands = Vec::new();
        let mut others = std::mem::take(&mut self.watched);
        for (id, watched) in &mut others {
            let own = watched.took.front().map(|(_, took)| *took);
            let patience = patience.max(own.unwrap_or_default());
            let is_due = |proof: &Proof| proof.left + patience <= now;
            let due = self.proofs.partition_point(is_due);
            let latest = due.checked_sub(1).map(|at| self.proofs[at].left);
            if latest <= watched.judged {
                continue;
            }
            watched.judged = latest;
            let failed = match watched.judge(self.horizon(due)) {
                (Paths::NONE, TESTED) => Paths::NONE,
                (Paths::NONE, _) => continue,
                (failed, _) => failed,
            };
            let node = view.nodes.get(id);
            let standing = node.and_then(|node| node.suspected_by.get(&me.node));
            if standing.map_or(Paths::NONE, |report| report.failed) == failed {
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
    let takes_part = matches!(node.state, NodeState::Active | NodeState::Draining);
    node.boot.filter(|_| takes_part && !node.stopped)
}
