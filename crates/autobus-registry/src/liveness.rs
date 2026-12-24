//! Who can still be reached, as far as one voter can tell.
//!
//! Two paths lead to every node: the link that it dialed, over which its
//! heartbeats come, and the link that the voter dialed, over which it
//! answers probes. Either can fail alone. A voter reports the ones that
//! have been silent for too long, and the registry counts the reports.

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
    /// The rounds that can still be answered.
    sent: VecDeque<Round>,
    /// The effective voters.
    voters: BTreeSet<NodeId>,
    /// When a majority of them last answered this one.
    answered: Option<MonoTime>,
    /// When the latest round left that a majority answered.
    proof: Option<MonoTime>,
    /// The proof by which it judged the others last.
    judged: Option<MonoTime>,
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
    /// The latest slot that it said to have applied.
    applied: Slot,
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
            applied: Slot(0),
            proposed: None,
        }
    }

    /// The paths that had failed `at` a time and the ones that worked. One
    /// that was silent all along, but not for long enough yet, does neither.
    fn judge(&self, at: MonoTime, timeout: Duration) -> (Paths, Paths) {
        let (mut failed, mut works) = (Paths::NONE, Paths::NONE);
        for (path, last) in [
            (Paths::HEARTBEAT, self.heartbeat.map(|(_, at)| at)),
            (Paths::PROBE, self.probe),
        ] {
            let last = last.filter(|last| *last >= self.since);
            if last.unwrap_or(self.since) + timeout <= at {
                failed = failed.union(path);
            } else if last.is_some() {
                works = works.union(path);
            }
        }
        (failed, works)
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
        self.timeout = Duration::from_millis(settings.node_timeout_ms);
        self.has_company = me.is_some() && view.nodes.len() > 1;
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
        self.has_company.then_some(self.round_from)
    }

    /// Begins the next round of heartbeats and probes, if one is due.
    pub fn next_round(&mut self, now: MonoTime) -> Option<u64> {
        if self.deadline().is_none_or(|at| at > now) {
            return None;
        }
        self.round += 1;
        self.round_from = now + self.interval;
        self.sent.retain(|round| round.left + self.timeout > now);
        self.sent.push_back(Round {
            number: self.round,
            left: now,
            voters: BTreeSet::new(),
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
        let mut sent = self.sent.iter();
        let round = sent.position(|round| round.number == health.round);
        let Some((at, left)) = round.map(|at| (at, self.sent[at].left)) else {
            return;
        };
        let Some(watched) = self.speaker(health.from) else {
            return;
        };
        watched.probe = watched.probe.max(Some(left));
        watched.applied = watched.applied.max(health.applied);
        if self.voters.contains(&health.from.node) {
            let voters = &mut self.sent[at].voters;
            voters.insert(health.from.node);
            // This one makes one more.
            if 2 * (voters.len() + 1) > self.voters.len() {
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
        let watched = self.watched.get(&node)?;
        watched.heartbeat.map(|(_, at)| at).max(watched.probe)
    }

    /// Notes that a majority answered the round that `left` at a time,
    /// however long that took.
    fn proved(&mut self, now: MonoTime, left: MonoTime) {
        // One round without answers is nothing. If they stay away for
        // longer, this voter was cut off or stood still, and heard nobody for
        // that alone. When the rounds left does not show it: one that left
        // meanwhile can still be answered in the end.
        let gap = self.timeout.saturating_sub(2 * self.interval);
        let gap = gap.max(2 * self.interval);
        if self.answered.is_none_or(|last| last + gap < now) {
            for watched in self.watched.values_mut() {
                watched.since = now;
            }
        }
        self.answered = Some(now);
        self.proof = self.proof.max(Some(left));
    }

    /// The reports that `me` has to propose, given what `view` says that it
    /// has reported. One that does not get through comes again.
    ///
    /// It looks at the others once for each proof, and as of the time of
    /// that. How long the proof was on its way does not matter then, and a
    /// voter that is cut off reports nobody.
    pub fn poll(&mut self, now: MonoTime, me: Incarnation, view: &RegistryView) -> Vec<Command> {
        let Some(proof) = self.proof.filter(|_| self.proof != self.judged) else {
            return Vec::new();
        };
        self.judged = Some(proof);
        let mut commands = Vec::new();
        for (id, watched) in &mut self.watched {
            let failed = match watched.judge(proof, self.timeout) {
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
        commands
    }

    /// Whether `node` was heard lately, and said to have applied `through`
    /// and to be no further behind `next`, the slot that this node applies
    /// next, than new voters may be when they are decided.
    pub fn has_caught_up(&self, now: MonoTime, node: NodeId, through: Slot, next: Slot) -> bool {
        self.watched.get(&node).is_some_and(|watched| {
            let (_, works) = watched.judge(now, self.timeout);
            let is_near = next.0 <= watched.applied.0.saturating_add(LEAD_TIME);
            works != Paths::NONE && watched.applied >= through && is_near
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
