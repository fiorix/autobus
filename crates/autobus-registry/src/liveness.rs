//! Who can still be reached, as far as one voter can tell.
//!
//! Two paths lead to every node: the link that it dialed, over which its
//! heartbeats come, and the link that the voter dialed, over which it
//! answers probes. Either can fail alone. A voter reports the ones that
//! have been silent for too long, and the registry counts the reports.

use std::collections::{BTreeMap, VecDeque};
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
    /// The rounds that can still be answered and when they left.
    sent: VecDeque<(u64, MonoTime)>,
    /// When this voter last asked something that a majority answered.
    proof: Option<MonoTime>,
    polled: MonoTime,
    /// The other nodes that run, if this one votes.
    watched: BTreeMap<NodeId, Watched>,
    next_seq: u64,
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
    /// What it had applied when it last spoke, and how far behind this node
    /// that was.
    applied: Slot,
    behind: u64,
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
            behind: u64::MAX,
            proposed: None,
        }
    }

    /// The paths that failed and the ones that work. One that was silent
    /// all along, but not for long enough yet, does neither.
    fn judge(&self, now: MonoTime, timeout: Duration) -> (Paths, Paths) {
        let (mut failed, mut works) = (Paths::NONE, Paths::NONE);
        for (path, last) in [
            (Paths::HEARTBEAT, self.heartbeat.map(|(_, at)| at)),
            (Paths::PROBE, self.probe),
        ] {
            let last = last.filter(|at| *at >= self.since);
            if last.unwrap_or(self.since) + timeout <= now {
                failed = failed.union(path);
            } else if last.is_some() {
                works = works.union(path);
            }
        }
        (failed, works)
    }

    fn spoke(&mut self, health: &Health, next: Slot) {
        self.applied = health.applied;
        self.behind = next.0.saturating_sub(health.applied.0.saturating_add(1));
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
        self.sent.retain(|(_, at)| *at + self.timeout > now);
        self.sent.push_back((self.round, now));
        Some(self.round)
    }

    /// The nodes that this voter probes.
    pub fn probed(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.watched.keys().copied()
    }

    /// Takes the heartbeat of another node. `next` is the slot that this one
    /// applies next.
    pub fn heartbeat(&mut self, now: MonoTime, health: &Health, next: Slot) {
        if let Some(watched) = self.speaker(health.from)
            && watched
                .heartbeat
                .is_none_or(|(round, _)| round < health.round)
        {
            watched.heartbeat = Some((health.round, now));
            watched.spoke(health, next);
        }
    }

    /// Takes the answer to a probe. It counts for the time when the probe
    /// left, and not at all if that is too long ago.
    pub fn answered(&mut self, now: MonoTime, health: &Health, next: Slot) {
        let timeout = self.timeout;
        let mut sent = self.sent.iter();
        let left = sent.find(|(round, at)| *round == health.round && *at + timeout > now);
        if let Some((_, left)) = left.copied()
            && let Some(watched) = self.speaker(health.from)
            && watched.probe < Some(left)
        {
            watched.probe = Some(left);
            watched.spoke(health, next);
        }
    }

    fn speaker(&mut self, from: Incarnation) -> Option<&mut Watched> {
        let watched = self.watched.get_mut(&from.node);
        watched.filter(|watched| watched.boot == from.boot_slot)
    }

    /// Notes that a majority answered what this voter asked at `asked`.
    pub fn proved(&mut self, now: MonoTime, asked: MonoTime) {
        // While this voter was cut off itself, everybody was silent.
        if !self.is_connected(now) {
            self.start_over(now);
        }
        self.proof = self.proof.max(Some(asked));
    }

    fn is_connected(&self, now: MonoTime) -> bool {
        self.proof.is_some_and(|at| at + self.timeout > now)
    }

    fn start_over(&mut self, now: MonoTime) {
        for watched in self.watched.values_mut() {
            watched.since = now;
        }
    }

    /// The reports that `me` has to propose, given what `view` says that it
    /// has reported. One that does not get through comes again.
    pub fn poll(&mut self, now: MonoTime, me: Incarnation, view: &RegistryView) -> Vec<Command> {
        // Whatever this process slept through can still be on its way.
        if self.polled + 2 * self.interval < now {
            self.start_over(now);
        }
        self.polled = now;
        if !self.is_connected(now) {
            return Vec::new();
        }
        let mut commands = Vec::new();
        for (id, watched) in &mut self.watched {
            let failed = match watched.judge(now, self.timeout) {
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

    /// Whether `node` was heard lately, had applied `through` by then, and
    /// was no further behind than new voters may be when they are decided.
    pub fn has_caught_up(&self, now: MonoTime, node: NodeId, through: Slot) -> bool {
        self.watched.get(&node).is_some_and(|watched| {
            let (_, works) = watched.judge(now, self.timeout);
            works != Paths::NONE && watched.applied >= through && watched.behind < LEAD_TIME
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
