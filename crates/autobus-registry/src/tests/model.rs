//! Random schedules against model stores that know the truth.
//!
//! The model keeps what each store holds and what the sequencer committed,
//! and only ever submits evidence that is true. The registry must never
//! call such evidence a contradiction, and what it publishes must match
//! what the stores hold.

use std::collections::BTreeMap;

use autobus_core::id::{EpochKey, Incarnation};
use autobus_core::range::LossRange;
use autobus_core::registry::{Command, ExpectedState, Phase, Rejected, StopEvidence, TailReport};

use super::canonical::Random;
use super::*;

const NODES: usize = 5;
const MAX_OFFSET: u64 = 40;
const WINDOW_MS: u64 = 120_000;

/// Offsets as bits, offset 1 in bit 0.
fn through(last: u64) -> u64 {
    if last == 0 {
        0
    } else {
        u64::MAX >> (64 - last)
    }
}

fn holds(mask: u64, offset: u64) -> bool {
    mask >> (offset - 1) & 1 == 1
}

fn runs(mask: u64) -> Vec<OffsetRange> {
    let mut runs = Vec::new();
    let mut first = None;
    for at in 1..=MAX_OFFSET + 1 {
        match (at <= MAX_OFFSET && holds(mask, at), first) {
            (true, None) => first = Some(at),
            (false, Some(start)) => {
                runs.push(range(start, at - 1));
                first = None;
            }
            _ => {}
        }
    }
    runs
}

/// One epoch as it really is, by node index.
#[derive(Clone)]
struct Truth {
    key: EpochKey,
    sequencer: Incarnation,
    members: [Option<Incarnation>; NODES],
    issued: u64,
    /// Highest offset each member ever acknowledged.
    accepted: [u64; NODES],
    stored: [u64; NODES],
    durable: [u64; NODES],
    /// Highest contiguous offset ever synced.
    history: [u64; NODES],
    learned: [u64; NODES],
    fenced: [bool; NODES],
    clean: [bool; NODES],
    committed: u64,
    stopped: bool,
    end: Option<u64>,
    losses: Vec<LossRange>,
    released: bool,
}

struct World {
    rig: Rig,
    random: Random,
    alive: [bool; NODES],
    destroyed: [bool; NODES],
    epochs: Vec<Truth>,
    now_ms: u64,
    /// When the last loss became final, until a full window has passed.
    id_wait_from: Option<u64>,
    loss_pending: bool,
    request: u8,
    applied: BTreeMap<&'static str, u32>,
    last: String,
}

impl World {
    fn new(seed: u64) -> Self {
        let mut world = Self {
            rig: Rig::new(3, 1, NODES as u64),
            random: Random::new(seed),
            alive: [true; NODES],
            destroyed: [false; NODES],
            epochs: Vec::new(),
            now_ms: 0,
            id_wait_from: None,
            loss_pending: false,
            request: 0,
            applied: BTreeMap::new(),
            last: String::new(),
        };
        world.observe();
        world
    }

    fn pick(&mut self, bound: usize) -> usize {
        self.random.below(bound as u64) as usize
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.random.below(100) < percent
    }

    fn incarnation(&self, node: usize) -> Incarnation {
        self.rig.incarnation(node as u64 + 1)
    }

    /// Any node whose process runs, to act as coordinator.
    fn speaker(&mut self) -> Option<Incarnation> {
        let up: Vec<usize> = (0..NODES).filter(|n| self.alive[*n]).collect();
        let node = *up.get(self.random.below(up.len().max(1) as u64) as usize)?;
        Some(self.incarnation(node))
    }

    fn submit(&mut self, name: &'static str, command: Command) -> bool {
        let Some(from) = self.speaker() else {
            return false;
        };
        self.submit_as(name, from, command)
    }

    fn submit_as(&mut self, name: &'static str, from: Incarnation, command: Command) -> bool {
        let outcome = self.rig.apply(Some(from), command.clone());
        assert!(
            !matches!(
                outcome,
                Err(Rejected::Contradiction { .. }
                    | Rejected::NotMember { .. }
                    | Rejected::Invalid
                    | Rejected::NotPermitted
                    | Rejected::StaleIncarnation { .. }
                    | Rejected::UnknownEpoch
                    | Rejected::UnknownNode)
            ),
            "true evidence refused: {outcome:?} for {command:?}"
        );
        if outcome.is_ok() {
            *self.applied.entry(name).or_default() += 1;
        }
        self.observe();
        self.last = format!("{name}: {outcome:?}");
        outcome.is_ok()
    }

    /// The report a member gives after closing the epoch and flushing.
    fn report(&mut self, e: usize, n: usize) -> TailReport {
        let epoch = &mut self.epochs[e];
        epoch.fenced[n] = true;
        if epoch.clean[n] {
            epoch.durable[n] |= through(epoch.stored[n]);
            epoch.history[n] = epoch.history[n].max(epoch.stored[n]);
        }
        let prefix = u64::from(epoch.durable[n].trailing_ones());
        let mut report = tail(epoch.clean[n], prefix, epoch.learned[n]);
        let above = epoch.durable[n] & !through(prefix);
        report.beyond = runs(above);
        report
    }

    /// Answers of a random part of the members that run.
    fn collect(&mut self, e: usize, percent: u64) -> Vec<SealAnswer> {
        let mut answers = Vec::new();
        for n in 0..NODES {
            if self.epochs[e].members[n].is_some() && self.alive[n] && self.chance(percent) {
                let report = self.report(e, n);
                let key = self.epochs[e].key;
                let with_tail = self.chance(90);
                answers.push(
                    self.rig
                        .answer(key, n as u64 + 1, with_tail.then_some(report)),
                );
            }
        }
        answers
    }

    fn step(&mut self) {
        let oldest = self.epochs.iter().position(|epoch| !epoch.released);
        let e = match self.pick(3) {
            0 => self.epochs.len() - 1,
            1 => oldest.unwrap_or(0),
            _ => self.pick(self.epochs.len()),
        };
        let n = self.pick(NODES);
        let key = self.epochs[e].key;
        let phase = self.rig.epoch(key).phase;
        match self.random.below(27) {
            0..=4 => self.store(e, n),
            5 => {
                let epoch = &mut self.epochs[e];
                if self.alive[n] && epoch.members[n].is_some() && epoch.clean[n] {
                    epoch.durable[n] |= through(epoch.stored[n]);
                    epoch.history[n] = epoch.history[n].max(epoch.stored[n]);
                }
            }
            6 => self.learn(e, n),
            7 => self.crash(n),
            8 | 9 => self.restart(n),
            10 => self.damage(e, n),
            11 => self.reseat(),
            12 => self.tick(),
            13 | 14 if phase == Phase::Closing || phase == Phase::Fenced => {
                let answers = self.collect(e, 50);
                if !answers.is_empty() {
                    self.submit("fenced", Command::Fenced { key, answers });
                }
            }
            15 | 16 if phase == Phase::Closing || phase == Phase::Fenced => {
                let percent = if self.chance(50) { 100 } else { 60 };
                let answers = self.collect(e, percent);
                let commits = self.commits(e);
                let command = if self.chance(50) {
                    Command::SealClean {
                        key,
                        answers,
                        commits,
                    }
                } else {
                    Command::Decided {
                        key,
                        answers,
                        commits,
                        durable: self.history(e),
                    }
                };
                let name = match command {
                    Command::SealClean { .. } => "seal clean",
                    _ => "decided",
                };
                self.submit(name, command);
            }
            17 if phase != Phase::Open && phase != Phase::Recovered => {
                let commits = self.commits(e);
                let durable = self.history(e);
                self.submit(
                    "advanced",
                    Command::AdvanceProven {
                        key,
                        commits,
                        durable,
                    },
                );
            }
            18 | 19 if phase == Phase::Decided => self.repair(e, n),
            20 | 21 if phase == Phase::Decided => self.recover(e),
            22 if phase != Phase::Open => self.stop(e),
            23 if phase >= Phase::Fenced => self.force(e, phase),
            24 if self.chance(20) => (0..NODES).for_each(|n| self.kill(n, false)),
            25 if phase == Phase::Closing => self.abandon(e),
            _ => {}
        }
    }

    fn store(&mut self, e: usize, n: usize) {
        let running = self.epochs[e].members[n] == Some(self.incarnation(n)) && self.alive[n];
        let epoch = &mut self.epochs[e];
        let next = epoch.stored[n] + 1;
        if !running || epoch.fenced[n] || next > MAX_OFFSET {
            return;
        }
        epoch.issued = epoch.issued.max(next);
        epoch.stored[n] = next;
        epoch.accepted[n] = epoch.accepted[n].max(next);
    }

    /// A delayed store reply can still advance the commit of a sequencer
    /// that nobody has stopped.
    fn learn(&mut self, e: usize, n: usize) {
        let s = self.epochs[e].sequencer.node.0 as usize - 1;
        let running = self.alive[s] && self.incarnation(s) == self.epochs[e].sequencer;
        let epoch = &mut self.epochs[e];
        if running && !epoch.stopped {
            let members = (0..NODES).filter(|n| epoch.members[*n].is_some());
            let all = members.map(|n| epoch.accepted[n]).min().unwrap_or(0);
            epoch.committed = epoch.committed.max(all);
        }
        if self.alive[n] {
            epoch.learned[n] = epoch.committed;
        }
    }

    fn crash(&mut self, n: usize) {
        if !self.alive[n] || self.alive.iter().filter(|up| **up).count() <= 3 {
            return;
        }
        let graceful = self.chance(30);
        self.kill(n, graceful);
        if !graceful && self.chance(15) && !self.destroyed.contains(&true) {
            self.destroyed[n] = true;
            for epoch in &mut self.epochs {
                epoch.durable[n] = 0;
            }
        }
    }

    fn kill(&mut self, n: usize, graceful: bool) {
        if !self.alive[n] {
            return;
        }
        self.alive[n] = false;
        let incarnation = self.incarnation(n);
        for epoch in &mut self.epochs {
            if epoch.members[n].is_none() || epoch.fenced[n] {
                continue;
            }
            if graceful && epoch.clean[n] {
                epoch.durable[n] |= through(epoch.stored[n]);
                epoch.history[n] = epoch.history[n].max(epoch.stored[n]);
            } else if epoch.stored[n] > 0 {
                epoch.clean[n] = false;
                epoch.stored[n] = u64::from(epoch.durable[n].trailing_ones());
            }
        }
        if graceful {
            self.submit_as("down", incarnation, Command::Down { incarnation });
        }
    }

    /// Brings every surviving node back and drives each superseded epoch to
    /// recovery, which has to be possible from any state.
    fn settle(&mut self) {
        (0..NODES).for_each(|n| self.restart(n));
        for e in 0..self.epochs.len() {
            let key = self.epochs[e].key;
            for _ in 0..4 {
                let phase = self.rig.epoch(key).phase;
                if matches!(phase, Phase::Closing | Phase::Fenced) {
                    let mut answers = Vec::new();
                    for n in 0..NODES {
                        if self.alive[n] && self.epochs[e].members[n].is_some() {
                            let tail = Some(self.report(e, n));
                            answers.push(self.rig.answer(key, n as u64 + 1, tail));
                        }
                    }
                    let command = Command::Decided {
                        key,
                        answers: answers.clone(),
                        commits: Vec::new(),
                        durable: Vec::new(),
                    };
                    if !self.submit("decided", command) {
                        self.submit("fenced", Command::Fenced { key, answers });
                        self.force(e, Phase::Fenced);
                    }
                } else if phase == Phase::Decided {
                    // A member that missed the decision is fenced before it
                    // takes repaired records.
                    for n in 0..NODES {
                        if self.alive[n] && self.epochs[e].members[n].is_some() {
                            self.report(e, n);
                        }
                    }
                    (0..NODES).for_each(|n| self.repair(e, n));
                    self.force(e, phase);
                    self.stop(e);
                    self.recover_from(e, 100);
                }
            }
            let phase = self.rig.epoch(key).phase;
            assert!(
                matches!(phase, Phase::Open | Phase::Recovered),
                "epoch {e} is stuck in {phase:?} after {}",
                self.last
            );
        }
    }

    fn restart(&mut self, n: usize) {
        if !self.alive[n] && !self.destroyed[n] {
            self.rig.boot(n as u64 + 1);
            self.alive[n] = true;
            self.observe();
        }
    }

    /// A synced record no longer verifies.
    fn damage(&mut self, e: usize, n: usize) {
        let bit = 1 << self.random.below(MAX_OFFSET);
        if self.chance(30) && self.alive[n] {
            let epoch = &mut self.epochs[e];
            // Only a store that no longer accepts anything, so that the
            // model does not have to repair its own journal.
            if epoch.fenced[n] && epoch.durable[n] & bit != 0 && epoch.end.is_none() {
                epoch.durable[n] &= !bit;
                epoch.clean[n] = false;
            }
        }
    }

    fn reseat(&mut self) {
        let shard = self.rig.shard();
        let Some(epoch) = shard.current() else { return };
        let s = epoch.sequencer.node.0 as usize - 1;
        if !self.alive[s] {
            return;
        }
        let e = self.epochs.len() - 1;
        let mut timed_out = Vec::new();
        for replica in &epoch.replicas {
            if self.chance(30) {
                timed_out.push(replica.node);
            }
        }
        let command = Command::Reseat {
            key: epoch.key,
            sequencer: epoch.sequencer,
            timed_out,
            committed: offset(self.epochs[e].committed),
            durable: self.history(e),
            unreleased_bytes: self.epochs[e].issued * 100,
        };
        self.submit_as("reseat", epoch.sequencer, command);
    }

    fn tick(&mut self) {
        let elapsed = [1, 700, 5_000, 45_000][self.pick(4)];
        self.now_ms += elapsed;
        // The proposer measured less than what really passed.
        let delta_ms = elapsed - self.random.below(elapsed.min(50));
        let base_seq = self.rig.view().tick_seq;
        self.submit("tick", Command::Tick { base_seq, delta_ms });
    }

    /// What a random part of the members ever proved, by way of the
    /// sequencer or of the members themselves.
    fn history(&mut self, e: usize) -> Vec<DurableReport> {
        let mut reports = Vec::new();
        for n in 0..NODES {
            let member = self.epochs[e].members[n];
            if member.is_some_and(|member| !self.is_banned(member)) && self.chance(60) {
                let epoch = &self.epochs[e];
                reports.push(self.rig.durable(epoch.key, n as u64 + 1, epoch.history[n]));
            }
        }
        reports
    }

    fn repair(&mut self, e: usize, n: usize) {
        if !self.alive[n] || (self.epochs[e].members[n].is_some() && !self.epochs[e].fenced[n]) {
            return;
        }
        let stretches = self.stretches(e);
        let alive = self.alive;
        let epoch = &mut self.epochs[e];
        for at in stretches {
            if (0..NODES).any(|m| alive[m] && holds(epoch.durable[m], at)) {
                epoch.durable[n] |= 1 << (at - 1);
            }
        }
    }

    /// Every offset the registry wants verified copies of.
    fn stretches(&self, e: usize) -> Vec<u64> {
        let epoch = self.rig.epoch(self.epochs[e].key);
        let decision = epoch.decision.as_ref().expect("decided");
        let floor = epoch.repair_from().get();
        (floor + 1..=decision.end.get())
            .filter(|at| !decision.losses.iter().any(|l| l.contains(offset(*at))))
            .collect()
    }

    fn recover(&mut self, e: usize) {
        self.recover_from(e, 90);
    }

    fn recover_from(&mut self, e: usize, percent: u64) {
        let end = self.epochs[e].end.expect("decided");
        let mut receipts = Vec::new();
        for n in 0..NODES {
            if self.alive[n] && self.chance(percent) {
                receipts.push((n as u64 + 1, runs(self.epochs[e].durable[n] & through(end))));
            }
        }
        let receipts: Vec<(u64, &[OffsetRange])> = receipts
            .iter()
            .map(|(node, ranges)| (*node, ranges.as_slice()))
            .collect();
        let command = self.rig.recovered(self.epochs[e].key, &receipts);
        self.submit("recovered", command);
    }

    fn stop(&mut self, e: usize) {
        let (key, sequencer) = (self.epochs[e].key, self.epochs[e].sequencer);
        let s = sequencer.node.0 as usize - 1;
        let current = self.incarnation(s);
        let evidence = if self.alive[s] && current == sequencer {
            self.epochs[e].stopped = true;
            StopEvidence::Stopped {
                key,
                sequencer,
                committed: offset(self.epochs[e].committed),
            }
        } else if self.alive[s] {
            StopEvidence::ProcessExited {
                attested_by: current,
            }
        } else if self.destroyed[s] {
            StopEvidence::Operator {
                key: ADMIN,
                reason: "destroyed".to_owned(),
            }
        } else {
            return;
        };
        self.submit(
            "stopped",
            Command::StopSequencer {
                key,
                sequencer,
                evidence,
            },
        );
    }

    fn force(&mut self, e: usize, phase: Phase) {
        let key = self.epochs[e].key;
        let view = self.rig.epoch(key);
        self.request = self.request.wrapping_add(1);
        let (range, gone, answers) = if phase == Phase::Fenced {
            let gone: Vec<usize> = (0..NODES).filter(|n| self.destroyed[*n]).collect();
            if gone.is_empty() {
                return;
            }
            (None, gone, self.collect(e, 100))
        } else {
            // Something the epoch should hold and no store has any more.
            let end = self.epochs[e].end.expect("decided");
            let held = (0..NODES).fold(0, |held, n| held | self.epochs[e].durable[n]);
            let decision = view.decision.as_ref().expect("decided");
            let missing = (1..=end)
                .filter(|at| !holds(held, *at))
                .filter(|at| !decision.losses.iter().any(|l| l.contains(offset(*at))))
                .fold(0, |mask, at| mask | 1 << (at - 1));
            let Some(range) = runs(missing).first().copied() else {
                return;
            };
            (Some(range), (0..NODES).collect(), Vec::new())
        };
        let command = Command::ForceEnd {
            request_id: [self.request; 16],
            by: ADMIN,
            key,
            expect: ExpectedState {
                phase,
                version: view.decision.map(|d| d.version),
            },
            range,
            reviewed: None,
            gone: gone.into_iter().map(|n| self.incarnation(n)).collect(),
            answers,
            accept_loss: true,
            reason: "destroyed".to_owned(),
        };
        let command = if phase == Phase::Fenced {
            self.rig.review(command)
        } else {
            command
        };
        self.submit("forced", command);
    }

    /// Gives the epoch up if none of its processes runs any more. Later
    /// ones on the same nodes may, and even hold all of it.
    fn abandon(&mut self, e: usize) {
        let epoch = &self.epochs[e];
        let members: Vec<Incarnation> = epoch.members.iter().copied().flatten().collect();
        let (key, sequencer) = (epoch.key, epoch.sequencer);
        let runs = |owner: &Incarnation| {
            let n = owner.node.0 as usize - 1;
            self.alive[n] && self.incarnation(n) == *owner
        };
        if members.iter().chain([&sequencer]).any(runs) {
            return;
        }
        self.request = self.request.wrapping_add(1);
        let command = Command::AbandonEpoch {
            request_id: [self.request; 16],
            by: ADMIN,
            key,
            sequencer,
            members,
            waive_order: true,
            accept_loss: true,
            reason: "destroyed".to_owned(),
        };
        self.submit("abandoned", command);
    }

    fn is_banned(&self, incarnation: Incarnation) -> bool {
        let view = self.rig.view();
        view.nodes[&incarnation.node].banned.contains(&incarnation)
    }

    /// What the sequencer says to have committed, unless nobody may pass it
    /// on any more.
    fn commits(&self, e: usize) -> Vec<CommitReport> {
        let epoch = &self.epochs[e];
        let report = self.rig.commit(epoch.key, epoch.committed);
        let is_heard = !self.is_banned(epoch.sequencer);
        is_heard.then_some(report).into_iter().collect()
    }

    /// Compares what the registry publishes with the truth.
    fn observe(&mut self) {
        let view = self.rig.view();
        let shard = self.rig.shard();
        assert!(view.time_ms <= self.now_ms, "registry time ran ahead");

        for epoch in &shard.epochs[self.epochs.len()..] {
            let mut members = [None; NODES];
            for replica in &epoch.replicas {
                members[replica.node.0 as usize - 1] = Some(*replica);
            }
            self.epochs.push(Truth {
                key: epoch.key,
                sequencer: epoch.sequencer,
                members,
                issued: 0,
                accepted: [0; NODES],
                stored: [0; NODES],
                durable: [0; NODES],
                history: [0; NODES],
                learned: [0; NODES],
                fenced: [false; NODES],
                clean: [true; NODES],
                committed: 0,
                stopped: false,
                end: None,
                losses: Vec::new(),
                released: false,
            });
        }

        let mut gate = shard.current().map(|epoch| epoch.created);
        for (epoch, truth) in shard.epochs.iter().zip(&mut self.epochs) {
            assert_eq!(epoch.key, truth.key);
            assert!(epoch.committed_prefix.get() <= truth.committed);
            for (replica, durable) in epoch.replicas.iter().zip(&epoch.durable) {
                let n = replica.node.0 as usize - 1;
                assert!(durable.get() <= truth.history[n], "progress nobody made");
            }
            let Some(decision) = &epoch.decision else {
                if epoch.phase != Phase::Open {
                    gate = None;
                }
                assert_eq!(truth.end, None, "a decision vanished");
                continue;
            };
            gate = gate.map(|slot| slot.max(decision.decided_at));
            let end = decision.end.get();
            assert_eq!(*truth.end.get_or_insert(end), end, "the end moved");
            for loss in &truth.losses {
                assert!(decision.losses.contains(loss), "a loss changed");
            }
            let new_loss = decision.losses.len() > truth.losses.len();
            truth.losses.clone_from(&decision.losses);
            for loss in &decision.losses {
                match loss.last() {
                    Some(last) => assert!(last <= decision.end),
                    None => assert_eq!(loss.first().get(), end + 1),
                }
            }
            if epoch.phase != Phase::Recovered {
                continue;
            }
            let releasing = !truth.released;
            truth.released = true;
            if (releasing || new_loss) && !decision.losses.is_empty() {
                assert!(epoch.stopped, "loss before the sequencer stopped");
                self.loss_pending = true;
            }
            let lost = |at: u64| decision.losses.iter().any(|l| l.contains(offset(at)));
            for at in 1..=truth.committed {
                assert!(
                    at <= end || lost(at),
                    "offset {at} was committed and dropped without a gap"
                );
            }
            if releasing {
                for at in (1..=end).filter(|at| !lost(*at)) {
                    let proven = at <= truth.committed
                        && (0..NODES)
                            .filter(|n| truth.members[*n].is_some())
                            .all(|n| truth.history[n] >= at);
                    let copies = (0..NODES).filter(|n| holds(truth.durable[*n], at)).count();
                    assert!(proven || copies >= 3, "offset {at} has {copies} copies");
                }
            }
        }

        let unresolved = shard.unresolved().next().is_some();
        assert_eq!(shard.store_gate, gate);
        assert_eq!(shard.write_cap.is_some(), unresolved);
        if self.loss_pending && !unresolved {
            self.loss_pending = false;
            self.id_wait_from = Some(self.now_ms);
        }
        let waiting = self
            .id_wait_from
            .is_some_and(|from| self.now_ms < from + WINDOW_MS);
        if waiting && !unresolved {
            assert!(shard.id_hold.is_some(), "IDs return too early");
        }
    }
}

/// Runs one schedule per seed. Returns how often each command applied and
/// how many epochs with loss were released.
fn run_seeds(seeds: std::ops::RangeInclusive<u64>) -> (BTreeMap<&'static str, u32>, usize) {
    let mut applied = BTreeMap::new();
    let mut lossy = 0;
    for seed in seeds {
        let mut world = World::new(seed);
        for _ in 0..250 {
            world.step();
        }
        world.settle();
        for (name, count) in &world.applied {
            *applied.entry(*name).or_default() += count;
        }
        let released = world.epochs.iter().filter(|epoch| epoch.released);
        lossy += released.filter(|epoch| !epoch.losses.is_empty()).count();
    }
    (applied, lossy)
}

#[test]
fn random_schedules_keep_what_the_stores_hold() {
    let batches: Vec<_> = (0..6)
        .map(|batch| std::thread::spawn(move || run_seeds(batch * 25 + 1..=batch * 25 + 25)))
        .collect();
    let mut applied: BTreeMap<&str, u32> = BTreeMap::new();
    let mut lossy = 0;
    for batch in batches {
        let (counts, released) = batch.join().expect("every schedule passes");
        for (name, count) in counts {
            *applied.entry(name).or_default() += count;
        }
        lossy += released;
    }
    // Without these the schedules would prove nothing.
    println!("{applied:?}, {lossy} lossy epochs released");
    let names = [
        "abandoned",
        "advanced",
        "decided",
        "down",
        "fenced",
        "forced",
        "recovered",
        "reseat",
        "seal clean",
        "stopped",
        "tick",
    ];
    for name in names {
        let count = applied.get(name).copied().unwrap_or(0);
        assert!(count >= 10, "{name} applied {count} times");
    }
    assert!(lossy >= 10, "{lossy} lossy epochs were released");
}
