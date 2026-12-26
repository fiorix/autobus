//! Random schedules against model stores that know the truth.
//!
//! The model keeps what each store holds and what the sequencer committed,
//! and only ever submits evidence that is true. The registry must never
//! call such evidence a contradiction, and what it publishes must match
//! what the stores hold. What a view says that apply would do is tried out
//! on a copy. What is trimmed was readable for long enough, and a store that
//! hears of a floor deletes what lies below it.

use std::collections::{BTreeMap, BTreeSet};

use autobus_core::id::{EpochKey, Incarnation, Paths, Slot};
use autobus_core::position::LogPoint;
use autobus_core::range::{LossRange, joined, retained, without};
use autobus_core::registry::{
    Command, Concern, ExpectedState, MAX_LACKS, Phase, Rejected, StopEvidence, TailReport, Trimmed,
};

use super::canonical::Random;
use super::moves::{drain, limits, replicas, set_config, undrain};
use super::retention::{AGE_MS, short_lived};
use super::shut_out::{block, remove, unblock};
use super::*;

mod disaster;

/// How many nodes there are at first, and at most.
const NODES: usize = 5;
const MOST: usize = 12;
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

/// An end can be fixed at the clean tail of a member itself, so none of those
/// may leave out what it proved to have.
fn hold_clean_tails(epoch: &EpochView) {
    let members = epoch.replicas.iter().zip(&epoch.evidence.members);
    for ((member, known), durable) in members.zip(&epoch.durable) {
        let is_own = known.reported_by == Some(member.boot_slot);
        let clean = known.tail.as_ref().filter(|tail| tail.clean && is_own);
        let below = clean.is_some_and(|tail| tail.tail < *durable);
        assert!(!below, "{known:?} is proven through {durable:?}");
    }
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

/// How much the clocks of two nodes can differ.
const MAX_SKEW_MS: u64 = 3_600_000;

/// One epoch as it really is, by node index.
#[derive(Clone)]
struct Truth {
    key: EpochKey,
    sequencer: Incarnation,
    members: [Option<Incarnation>; MOST],
    issued: u64,
    /// Highest offset each member ever acknowledged.
    accepted: [u64; MOST],
    stored: [u64; MOST],
    durable: [u64; MOST],
    /// What was durable once and no longer verifies. A store knows that.
    damaged: [u64; MOST],
    /// What was copied from others once the end was fixed. A store keeps it
    /// aside, and its report does not tell of it.
    copied: [u64; MOST],
    /// What came on record of each node by a receipt.
    told: [u64; MOST],
    /// What of it did so only after the recovery.
    late: [u64; MOST],
    /// Receipts that were taken, as a delayed command can carry them.
    receipts: Vec<RepairReceipt>,
    /// Highest contiguous offset ever synced.
    history: [u64; MOST],
    learned: [u64; MOST],
    fenced: [bool; MOST],
    /// The slot that the registry of each member was at then.
    fenced_at: [Slot; MOST],
    clean: [bool; MOST],
    /// Every answer to a seal that a member ever gave.
    answers: Vec<SealAnswer>,
    /// The last report that each member gave in the boot it runs as.
    said: [Option<(Slot, TailReport)>; MOST],
    /// The report of the latest boot of each member that got through.
    heard: [Option<(Slot, TailReport)>; MOST],
    committed: u64,
    stopped: bool,
    /// Whether it was open in the state that the next generation began with.
    was_open: bool,
    /// What readers were told of it in slots that are lost.
    told_before: Vec<Told>,
    end: Option<u64>,
    losses: Vec<LossRange>,
    released: bool,
    /// The floor each store was told, below which it holds nothing.
    floors: [u64; MOST],
    /// Since when each offset is readable, that of the start in front.
    readable: [Option<u64>; MAX_OFFSET as usize + 1],
    /// Since when all of it is, with every gap.
    whole: Option<u64>,
    /// The timestamp of each record, by the clock of the sequencer.
    stamps: [u64; MAX_OFFSET as usize + 1],
}

/// A member that says that it lost nothing.
#[derive(Clone, Copy, Debug)]
pub(super) struct Clean {
    /// Whether that is the process that took the records.
    pub is_own: bool,
    pub tail: u64,
    /// Whether it is known that its node once had more.
    pub is_copy: bool,
}

/// The end that clean words give an epoch of so many members by themselves.
/// One of the later processes can run on a copy of its disk that lacks the
/// last records, and that is taken to be the lowest. One that is known to do
/// so says nothing, about the others as little as about the end.
pub(super) fn clean_end(clean: &[Clean], members: usize) -> Option<u64> {
    let own = clean.iter().filter(|word| word.is_own);
    if let Some(lowest) = own.map(|word| word.tail).min() {
        return Some(lowest);
    }
    let whole = clean.iter().filter(|word| !word.is_copy);
    let mut whole: Vec<u64> = whole.map(|word| word.tail).collect();
    whole.sort_unstable();
    whole.get(usize::from(members > 1)).copied()
}

/// What readers of an epoch had learned when a disaster cut the history off.
#[derive(Clone)]
struct Told {
    /// What they can have read.
    read: u64,
    /// Whether they were told of its end.
    is_ended: bool,
    /// What they went on behind, because it was lost or came after the end.
    passed: u64,
    /// Whether an operator had given something up, whom nobody remembers.
    is_forced: bool,
}

impl Truth {
    /// Everything node `n` can give a copy of.
    fn held(&self, n: usize) -> u64 {
        self.durable[n] | self.copied[n]
    }

    /// All that member `n` stored is on its disk, but for what is deleted.
    fn sync(&mut self, n: usize) {
        self.durable[n] |= through(self.stored[n]) & !through(self.floors[n]);
        self.history[n] = self.history[n].max(self.stored[n]);
    }

    /// How far member `n` holds everything that its store still keeps.
    fn prefix(&self, n: usize) -> u64 {
        u64::from((self.durable[n] | through(self.floors[n])).trailing_ones())
    }

    /// What member `n` has on its disk and told of, as far as anybody heard
    /// from it. A report leaves out what the store failed to read.
    fn known(&self, n: usize) -> u64 {
        let heard = self.heard[n].as_ref().map(|(_, report)| report.held());
        let ranges = heard.unwrap_or_default();
        let told = |at: &u64| ranges.iter().any(|range| range.contains(offset(*at)));
        let told = (1..=MAX_OFFSET).filter(told);
        self.durable[n] & told.fold(0, |mask, at| mask | 1 << (at - 1))
    }
}

#[derive(Clone)]
struct World {
    rig: Rig,
    /// How many nodes there are.
    nodes: usize,
    random: Random,
    /// Chooses what is tried out on copies.
    aside: Random,
    /// The epochs whose view was last compared with apply.
    compared: Vec<Arc<EpochView>>,
    alive: [bool; MOST],
    destroyed: [bool; MOST],
    /// Which nodes are blocked. Their processes go on, and nobody hears
    /// them, so they do not count as alive.
    out: [bool; MOST],
    epochs: Vec<Truth>,
    /// How many of the epochs are trimmed whole.
    gone: usize,
    /// Commands that applied, by what they are, which can come again.
    done: Vec<(&'static str, Command)>,
    now_ms: u64,
    /// By how much the clock of each node is ahead of that.
    ahead: [u64; MOST],
    /// The timestamp that was last told of what is trimmed.
    trim_ms: u64,
    /// The latest slot that fixed an end, also of an epoch that is gone.
    decided_at: Slot,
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
            rig: short_lived(3, 1, NODES as u64),
            nodes: NODES,
            random: Random::new(seed),
            aside: Random::new(!seed),
            compared: Vec::new(),
            alive: std::array::from_fn(|n| n < NODES),
            destroyed: [false; MOST],
            out: [false; MOST],
            epochs: Vec::new(),
            gone: 0,
            done: Vec::new(),
            now_ms: 0,
            ahead: [0; MOST],
            trim_ms: 0,
            decided_at: Slot(0),
            id_wait_from: None,
            loss_pending: false,
            request: 0,
            applied: BTreeMap::new(),
            last: String::new(),
        };
        let mut clocks = Random::new(seed ^ 0xc10c);
        world.ahead = world.ahead.map(|_| clocks.below(MAX_SKEW_MS));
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

    /// Whether `boot` is what runs on its node, or ran there last in this
    /// generation.
    fn is_last(&self, boot: Incarnation) -> bool {
        let active = self.rig.view().active_generation();
        let is_over = active != Some(boot.generation);
        !is_over && self.incarnation(boot.node.0 as usize - 1) == boot
    }

    /// The first node that anybody listens to.
    fn first_heard(&self) -> Option<Incarnation> {
        let mut last = (0..self.nodes).map(|n| self.incarnation(n));
        last.find(|boot| self.is_last(*boot) && !self.is_banned(*boot))
    }

    /// Any node whose process runs, to act as coordinator.
    fn speaker(&mut self) -> Option<Incarnation> {
        let up: Vec<usize> = (0..self.nodes).filter(|n| self.alive[*n]).collect();
        let node = *up.get(self.random.below(up.len().max(1) as u64) as usize)?;
        Some(self.incarnation(node))
    }

    /// The same if it votes, or else another one that runs and does.
    fn voter(&mut self) -> Option<Incarnation> {
        let from = self.speaker()?;
        let view = self.rig.view();
        let votes = |node: NodeId| {
            let replica = &view.nodes[&node].replica;
            view.cluster.voters.contains(replica)
        };
        let up = (0..self.nodes).filter(|n| self.alive[*n]);
        let mut up = up.map(|n| self.incarnation(n));
        votes(from.node)
            .then_some(from)
            .or_else(|| up.find(|boot| votes(boot.node)))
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
            self.hear(&command);
            self.done.push((name, command));
        }
        self.observe();
        self.last = format!("{name}: {outcome:?}");
        outcome.is_ok()
    }

    /// Notes who is heard with `command`, which applied. Whatever comes
    /// first, the latest boot of a member knows best what is on its disk.
    fn hear(&mut self, command: &Command) {
        let (Command::Fenced { key, answers }
        | Command::SealClean { key, answers, .. }
        | Command::Decided { key, answers, .. }
        | Command::ForceEnd { key, answers, .. }) = command
        else {
            return;
        };
        let epoch = self.epochs.iter_mut().find(|epoch| epoch.key == *key);
        let epoch = epoch.expect("a known epoch");
        for answer in answers {
            let Some(report) = &answer.tail else {
                continue;
            };
            let boot = answer.fence.answered_by.boot_slot;
            let heard = &mut epoch.heard[answer.fence.member.node.0 as usize - 1];
            let name = match heard {
                Some((latest, known)) if boot < *latest => {
                    let (known, late) = (known.held(), report.held());
                    let through = |held: &[OffsetRange]| held.iter().map(OffsetRange::len).sum();
                    let (known, late): (u64, u64) = (through(&known), through(&late));
                    match late.cmp(&known) {
                        std::cmp::Ordering::Less => "an earlier boot had less",
                        std::cmp::Ordering::Equal => "an earlier boot had the same",
                        std::cmp::Ordering::Greater => "an earlier boot had more",
                    }
                }
                Some((latest, _)) if boot == *latest => "the same boot again",
                Some(_) => "a later boot",
                None => "a first report",
            };
            // Whoever found damage finds no less of it later in the same boot.
            let has_less = |known: &TailReport| {
                let (known, said) = (known.held(), report.held());
                known != said && without(&said, &known).is_empty()
            };
            let is_latest = heard.as_ref().is_none_or(|(latest, known)| match latest {
                latest if boot != *latest => boot > *latest,
                _ => !report.clean && (known.clean || has_less(known)),
            });
            if is_latest {
                *heard = Some((boot, report.clone()));
            }
            *self.applied.entry(name).or_default() += 1;
        }
    }

    /// The report a member gives after closing the epoch and flushing, the
    /// same one until it boots again or finds more damage.
    fn report(&mut self, e: usize, n: usize) -> Option<TailReport> {
        let boot = self.incarnation(n).boot_slot;
        let mut report = self.look(e, n);
        let epoch = &mut self.epochs[e];
        if let Some((by, said)) = &epoch.said[n]
            && *by == boot
        {
            // Less than there is was said because of a read that failed.
            let still = runs(epoch.damaged[n] & !epoch.durable[n]);
            let same = said.clean == report.clean
                && (said.unavailable == still || !said.clean && said.unavailable.is_empty());
            if same {
                return Some(said.clone());
            }
            epoch.said[n] = Some((boot, report.clone()));
            *self.applied.entry("more damage in one boot").or_default() += 1;
            return Some(report);
        }
        // A read that fails without a trace: the store tells of what comes
        // before it, and does not know that there is more.
        if !report.clean && report.tail > report.floor && self.aside.below(4) == 0 {
            let floor = report.floor;
            let short = self.aside.below(report.tail.get() - floor.get());
            report = tail(false, floor.get() + short, report.committed.get());
            report.floor = floor;
            report.retained_bytes = short * 100;
        }
        epoch.said[n] = Some((boot, report.clone()));
        Some(report)
    }

    /// What there is to report at member `n` now.
    fn look(&mut self, e: usize, n: usize) -> TailReport {
        let applied = self.rig.applied();
        let epoch = &mut self.epochs[e];
        if !epoch.fenced[n] {
            (epoch.fenced[n], epoch.fenced_at[n]) = (true, applied);
        }
        if epoch.clean[n] {
            epoch.sync(n);
        }
        let prefix = epoch.prefix(n);
        let mut report = tail(epoch.clean[n], prefix, epoch.learned[n]);
        report.floor = offset(epoch.floors[n]);
        report.retained_bytes = (prefix - epoch.floors[n]) * 100;
        let above = epoch.durable[n] & !through(prefix);
        report.beyond = runs(above);
        report.unavailable = runs(epoch.damaged[n] & !epoch.durable[n]);
        report
    }

    fn answer(&mut self, e: usize, n: usize, tail: Option<TailReport>) -> SealAnswer {
        let answer = self.rig.answer(self.epochs[e].key, n as u64 + 1, tail);
        self.epochs[e].answers.push(answer.clone());
        answer
    }

    /// Answers of a random part of the members that run.
    fn collect(&mut self, e: usize, percent: u64) -> Vec<SealAnswer> {
        let mut answers = Vec::new();
        for n in 0..self.nodes {
            if self.epochs[e].members[n].is_some() && self.alive[n] && self.chance(percent) {
                self.lose_more(e, n);
                let report = self.report(e, n);
                let with_tail = self.chance(90);
                let Some(report) = report else {
                    continue;
                };
                answers.push(self.answer(e, n, with_tail.then_some(report)));
            }
        }
        answers
    }

    /// A process that has said what it has finds now and then that one of
    /// these records is gone.
    fn lose_more(&mut self, e: usize, n: usize) {
        let boot = self.incarnation(n).boot_slot;
        let epoch = &mut self.epochs[e];
        let has_said = epoch.said[n].as_ref().is_some_and(|(by, _)| *by == boot);
        if !has_said || epoch.durable[n] == 0 || self.aside.below(6) > 0 {
            return;
        }
        let good: Vec<u64> = (0..MAX_OFFSET)
            .filter(|at| epoch.durable[n] & 1 << at != 0)
            .collect();
        let bit = 1 << good[self.aside.below(good.len() as u64) as usize];
        epoch.durable[n] &= !bit;
        epoch.damaged[n] |= bit;
        epoch.clean[n] = false;
    }

    /// Puts in what members said before, as somebody has it who collected
    /// answers at another time. It is in place of what they say now, or it
    /// is all that is heard of them.
    fn mix_in_earlier(&mut self, e: usize, answers: &mut Vec<SealAnswer>) {
        for n in 0..self.nodes {
            let node = NodeId(n as u64 + 1);
            let given = self.epochs[e].answers.iter();
            let given = given.filter(|a| a.fence.member.node == node && a.tail.is_some());
            let given: Vec<SealAnswer> = given
                .filter(|a| !self.is_banned(a.fence.answered_by))
                .cloned()
                .collect();
            if given.is_empty() || self.aside.below(3) > 0 {
                continue;
            }
            answers.retain(|answer| answer.fence.member.node != node);
            answers.push(given[self.aside.below(given.len() as u64) as usize].clone());
        }
    }

    /// The members are asked in each of a few boots, and what they say gets
    /// through in any order.
    fn answer_in_any_order(&mut self, e: usize) {
        let key = self.epochs[e].key;
        let running =
            |world: &Self, n: &usize| world.alive[*n] && world.epochs[e].members[*n].is_some();
        let members: Vec<usize> = (0..self.nodes).filter(|n| running(self, n)).collect();
        let mut said = Vec::new();
        for _ in 0..3 {
            for n in &members {
                self.kill(*n, false);
                self.restart(*n);
                if let Some(report) = self.report(e, *n) {
                    said.push(self.answer(e, *n, Some(report)));
                }
            }
        }
        self.aside.shuffle(&mut said);
        for answer in said {
            // A boot is banned once another epoch of it is given up.
            if !self.is_banned(answer.fence.answered_by) {
                let answers = vec![answer];
                self.submit("fenced", Command::Fenced { key, answers });
            }
        }
    }

    fn step(&mut self) {
        let oldest = self.epochs.iter().position(|epoch| !epoch.released);
        let e = match self.pick(3) {
            0 => self.epochs.len() - 1,
            1 => oldest.unwrap_or(self.gone),
            _ => self.gone + self.pick(self.epochs.len() - self.gone),
        };
        let n = self.pick(self.nodes);
        let key = self.epochs[e].key;
        let phase = self.rig.epoch(key).phase;
        match self.random.below(34) {
            0..=4 => self.store(e, n),
            5 => self.sync(e, n),
            6 => self.learn(e, n),
            7 => self.crash(n),
            8 | 9 => self.restart(n),
            10 => self.damage(e, n),
            11 => self.reseat(),
            12 => self.tick(),
            13 | 14 if phase != Phase::Open && phase != Phase::Recovered => {
                if phase != Phase::Decided && self.aside.below(3) == 0 {
                    self.answer_in_any_order(e);
                }
                let mut answers = self.collect(e, 50);
                self.mix_in_earlier(e, &mut answers);
                if !answers.is_empty() {
                    let name = match phase {
                        Phase::Decided => "told late",
                        _ => "fenced",
                    };
                    self.submit(name, Command::Fenced { key, answers });
                }
            }
            15 | 16 if phase == Phase::Closing || phase == Phase::Fenced => {
                let percent = if self.chance(50) { 100 } else { 60 };
                let answers = self.collect(e, percent);
                let commits = self.commits(e);
                self.hand_over_on_old_answers(e);
                let command = if self.chance(50) && !self.is_cut_off(e) {
                    Command::SealClean {
                        key,
                        answers,
                        commits,
                    }
                } else {
                    let mut answers = answers;
                    self.mix_in_earlier(e, &mut answers);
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
            24 if self.chance(20) => (0..self.nodes).for_each(|n| self.kill(n, false)),
            25 if phase == Phase::Closing => self.abandon(e),
            26 if phase >= Phase::Decided => self.tell(e),
            27..=29 => self.release(),
            30 => self.trim_stores(),
            31 => self.pass(),
            32 => self.come_again(),
            33 => self.operate(n),
            _ => {}
        }
    }

    /// An operator changes what is wanted, or node `n` says whether it has
    /// room. Whatever moves for that, the records are where they were.
    fn operate(&mut self, n: usize) {
        let view = self.rig.view();
        let node = NodeId(n as u64 + 1);
        let seen = view.nodes[&node].changed;
        let configured = view.cluster.configured;
        let (name, command) = match self.aside.below(12) {
            0..=2 => ("drained", drain(n as u64 + 1, seen, true)),
            3 | 4 => ("active again", undrain(n as u64 + 1, seen)),
            5 if self.alive[n] => {
                let incarnation = self.incarnation(n);
                let full = self.aside.below(2) == 0;
                let command = Command::Capacity { incarnation, full };
                self.submit_as("capacity", incarnation, command);
                return;
            }
            6 => {
                let planned = self.aside.below(2) as u32;
                let change = limits(planned, self.aside.below(2) as u32);
                ("other limits", set_config(configured, change, false))
            }
            8 | 9 => {
                if self.alive[n] {
                    (self.alive[n], self.out[n]) = (false, true);
                    let is_out = self.submit("blocked", block(n as u64 + 1, seen, true));
                    (self.alive[n], self.out[n]) = (!is_out, is_out);
                }
                return;
            }
            10 | 11 => return self.remove_some(),
            _ => {
                let change = replicas([1, 3, 3][self.aside.below(3) as usize]);
                ("other replication", set_config(configured, change, true))
            }
        };
        self.submit(name, command);
    }

    /// Node `n` holds what is on record for it against its disk, in `rig`,
    /// and says what it lacks of that and what else it found damaged.
    fn compare_disk(&self, rig: &mut Rig, n: usize) {
        let node = NodeId(n as u64 + 1);
        let mut words = Vec::new();
        for epoch in &self.epochs[self.gone..] {
            let on_record = rig.epoch(epoch.key).on_record(node);
            let mut lacks = without(&on_record, &runs(epoch.held(n)));
            lacks.extend(runs(epoch.damaged[n] & !epoch.held(n)));
            let lacks = rig.epoch(epoch.key).kept(lacks);
            if !lacks.is_empty() {
                words.push((epoch.key, joined(lacks, MAX_LACKS)));
            }
        }
        let words: Vec<_> = words
            .iter()
            .map(|(key, ranges)| (*key, &ranges[..]))
            .collect();
        rig.compare(node.0, &words);
    }

    /// Takes nodes out for good on a copy, one after the other. None takes
    /// a record with it that somebody waits for, by what is really on the
    /// disks. Those that have not compared count for nothing.
    fn remove_some(&mut self) {
        let mut rig = self.rig.clone();
        let mut sure = self.alive;
        for (n, sure) in sure.iter_mut().enumerate().filter(|(_, sure)| **sure) {
            *sure = self.aside.below(8) > 0;
            if *sure {
                self.compare_disk(&mut rig, n);
            }
        }
        let mut order: Vec<usize> = (0..self.nodes).collect();
        self.aside.shuffle(&mut order);
        let (mut left, mut removed) = (self.alive, [false; MOST]);
        for n in order {
            let id = n as u64 + 1;
            left[n] = false;
            let Some(by) = left.iter().position(|is_left| *is_left) else {
                return;
            };
            rig.hand_votes(&[by as u32 + 1]);
            let by = by as u64 + 1;
            // By now the voters have noticed who does not run any more.
            for silent in (0..self.nodes).filter(|m| !self.alive[*m]) {
                let silent = silent as u64 + 1;
                if rig.is_up(silent) {
                    let suspect = Command::Suspect {
                        target: rig.incarnation(silent),
                        seq: rig.registry.next_slot().0,
                        failed: Paths::HEARTBEAT,
                    };
                    let outcome = rig.by(by, suspect);
                    assert_eq!(outcome, Ok(Applied::Suspect { up: false }));
                }
            }
            let node = |rig: &Rig| rig.view().nodes[&NodeId(id)].clone();
            if node(&rig).state == NodeState::Active {
                let drain = drain(id, node(&rig).changed, true);
                rig.by(by, drain).expect("the operator insists");
            }
            let shard = rig.shard();
            let mut unfinished = shard.epochs.iter().filter(|e| e.phase != Phase::Recovered);
            let is_assigned = unfinished.any(|epoch| {
                epoch.sequencer.node == NodeId(id) || epoch.replica(NodeId(id)).is_some()
            });
            let state = rig.registry.state().expect("a cluster");
            let fewest = state.holdings(NodeId(id)).fewest as usize;
            let outcome = rig.by(by, remove(id, node(&rig).changed, true));
            // What the node has that is still wanted, and who else has it.
            // One that nobody was told of is missed only if nobody else in
            // the cluster has the record, whether that one runs or not.
            let (mut has, mut is_last, mut is_told) = (false, false, true);
            for epoch in &self.epochs[self.gone..] {
                let view = rig.epoch(epoch.key);
                let Some(decision) = &view.decision else {
                    continue;
                };
                let wanted = retained(view.floor, decision.end, &decision.losses);
                let surely = |m: usize| {
                    let node = NodeId(m as u64 + 1);
                    without(&view.on_record(node), view.lacks(node))
                };
                let surely: Vec<_> = (0..self.nodes).map(surely).collect();
                for at in wanted.iter().flat_map(|r| r.first().get()..=r.last().get()) {
                    let others = || (0..self.nodes).filter(|m| left[*m] && sure[*m]);
                    let has_it = |m: &usize| holds(epoch.held(*m), at);
                    if has_it(&n) {
                        has = true;
                        // One that nobody was told of is with whoever had it,
                        // as far as anybody can know.
                        let had = |m: usize| holds(epoch.held(m) | epoch.damaged[m], at);
                        let is_known = holds(epoch.known(n) | epoch.told[n], at);
                        let mut silent = (0..self.nodes).filter(|m| *m != n && !removed[*m]);
                        let is_there = !is_known && silent.any(had);
                        is_last |= !others().any(|m| has_it(&m)) && !is_there;
                    }
                    let is_sure = |m: usize| surely[m].iter().any(|r| r.contains(offset(at)));
                    is_told &= others().any(is_sure);
                    if holds(epoch.known(n) | epoch.told[n], at) {
                        let copies = others().filter(has_it).count();
                        assert!(fewest <= copies, "{fewest} of {copies} copies at {at}");
                    }
                }
            }
            let name = match &outcome {
                Ok(_) => {
                    assert!(!is_last, "{id} takes the last copy");
                    let name = if has {
                        "removed with copies"
                    } else {
                        "removed"
                    };
                    *self.applied.entry(name).or_default() += 1;
                    removed[n] = true;
                    continue;
                }
                Err(Rejected::StillAssigned { shards: 1 }) => {
                    assert!(is_assigned);
                    "still assigned"
                }
                Err(Rejected::Unsafe { concerns }) => {
                    let last = Concern::TakesLastCopy { shards: 1 };
                    assert_eq!(concerns[0], last);
                    assert!(!is_told, "others are known to have all of it");
                    "the last copy"
                }
                other => panic!("{other:?}"),
            };
            assert!(name == "still assigned" || !is_assigned);
            *self.applied.entry(name).or_default() += 1;
            // It stays, and can be the one that has what the next one has.
            left[n] = self.alive[n];
        }
    }

    /// The sequencer tells what it has committed, or had a while ago.
    fn release(&mut self) {
        let shard = self.rig.shard();
        let Some(open) = shard.current() else { return };
        let s = open.sequencer.node.0 as usize - 1;
        if !self.alive[s] {
            return;
        }
        let e = self.epochs.len() - 1;
        self.learn(e, s);
        let committed = self.epochs[e].committed;
        let late = self.aside.below(4) == 0;
        let told = if late {
            self.aside.below(committed + 1)
        } else {
            committed
        };
        // Of the epochs before its own it knows only that they are over.
        let last = shard.marks.last().map(|mark| mark.through);
        let own = |point: LogPoint| {
            (point.generation, point.epoch) == (open.key.generation, open.key.epoch)
        };
        let newest_ms = if last.or(shard.floor()).is_some_and(own) {
            self.epochs[e].stamps[told as usize]
        } else {
            self.now_ms + self.ahead[s]
        };
        let commits = vec![Release {
            commit: self.rig.commit(open.key, told),
            newest_ms,
        }];
        self.submit_as("released", open.sequencer, Command::Released { commits });
        if self.rig.shard().marks.len() > shard.marks.len() {
            assert!(!self.epochs[..e].iter().any(|epoch| !epoch.released));
            *self.applied.entry("marked").or_default() += 1;
        }
    }

    /// Some of the stores hear how far the shard is trimmed by now, and
    /// delete what goes with that.
    fn trim_stores(&mut self) {
        for n in 0..self.nodes {
            if !self.alive[n] || self.aside.below(2) == 0 {
                continue;
            }
            for epoch in &mut self.epochs[self.gone..] {
                let floor = self.rig.epoch(epoch.key).floor.get();
                let deleted = through(floor);
                epoch.floors[n] = floor;
                epoch.durable[n] &= !deleted;
                epoch.copied[n] &= !deleted;
                epoch.damaged[n] &= !deleted;
                epoch.stored[n] = epoch.stored[n].max(floor);
            }
        }
    }

    /// Enough time goes by for some marks to be old.
    fn pass(&mut self) {
        for _ in 0..1 + self.aside.below(4) {
            self.tick_after(45_000);
        }
    }

    /// Commands that applied once come again, from anybody. None of them
    /// changes anything, and one for an epoch that is gone learns so.
    fn come_again(&mut self) {
        for _ in 0..6.min(self.done.len()) {
            let (name, command) = &self.done[self.aside.below(self.done.len() as u64) as usize];
            // It may have been too soon for a mark then, and not now. And
            // a node that runs says at any time how it is now.
            if ["released", "capacity"].contains(name) {
                continue;
            }
            let (name, command) = (*name, command.clone());
            let Some(from) = self.first_heard() else {
                return;
            };
            let key = match &command {
                Command::Reseat { key, .. }
                | Command::Fenced { key, .. }
                | Command::SealClean { key, .. }
                | Command::Decided { key, .. }
                | Command::AdvanceProven { key, .. }
                | Command::StopSequencer { key, .. }
                | Command::Recovered { key, .. }
                | Command::ForceEnd { key, .. }
                | Command::AbandonEpoch { key, .. } => Some(*key),
                _ => None,
            };
            let mut aside = self.rig.clone();
            let before = aside.state_bytes();
            let outcome = aside.apply(Some(from), command);
            assert_eq!(aside.state_bytes(), before, "{name}: {outcome:?}");
            let view = aside.view();
            let gone = key.is_some_and(|key| view.trimmed(key) == Some(Trimmed::Whole))
                && key.is_some_and(|key| view.epoch(key).is_none());
            // What an operator was answered once is answered again.
            if !gone || outcome.is_ok() {
                continue;
            }
            let floor = view.shards[0].floor().expect("an epoch");
            assert!(
                matches!(&outcome, Err(Rejected::NotPermitted))
                    || outcome == Err(Rejected::Trimmed { floor }),
                "{name}: {outcome:?}"
            );
            *self.applied.entry("for an epoch that is gone").or_default() += 1;
        }
    }

    /// Notes what is readable by now. Nothing is behind an unresolved epoch.
    fn note_readable(&mut self) {
        let now_ms = self.now_ms;
        for epoch in &mut self.epochs {
            let last = if epoch.released {
                epoch.whole.get_or_insert(now_ms);
                MAX_OFFSET
            } else {
                epoch.committed
            };
            for since in &mut epoch.readable[..=last as usize] {
                since.get_or_insert(now_ms);
            }
            if !epoch.released {
                break;
            }
        }
    }

    /// Holds the floor to what was readable, and what it was before.
    fn check_floor(&mut self, shard: &ShardView) {
        let is_old = |since: Option<u64>| since.is_some_and(|at| at + AGE_MS <= self.now_ms);
        let first = &shard.epochs[0];
        let gone = self.epochs.iter().position(|epoch| epoch.key == first.key);
        let gone = gone.expect("a known epoch");
        assert!(gone >= self.gone, "an epoch came back");
        for epoch in &self.epochs[self.gone..gone] {
            assert!(is_old(epoch.whole), "{:?} went too early", epoch.key);
        }
        if gone > self.gone {
            *self.applied.entry("an epoch trimmed whole").or_default() += 1;
        }
        let floor = first.floor.get();
        let epoch = &self.epochs[gone];
        assert!(epoch.floors.iter().all(|known| *known <= floor), "it fell");
        let mut trimmed = epoch.readable[1..=floor as usize].iter();
        assert!(
            trimmed.all(|since| is_old(*since)),
            "{floor} went too early"
        );
        if !matches!(first.phase, Phase::Open | Phase::Recovered) && floor > 0 {
            let name = "trimmed and unresolved";
            *self.applied.entry(name).or_default() += 1;
            // Whoever repairs begins above what everybody has on record.
            let durable = first.durable_prefix().min(first.committed_prefix);
            assert!(first.floor <= durable);
        }

        // What a later sequencer told of earlier epochs is as good as its
        // clock, and that of the epoch itself is exact.
        assert!(shard.trim_ms >= self.trim_ms, "a time went back");
        assert!(shard.trim_ms <= self.now_ms + MAX_SKEW_MS);
        self.trim_ms = shard.trim_ms;
        let clock = |epoch: &Truth| self.ahead[epoch.sequencer.node.0 as usize - 1];
        for old in &self.epochs[self.gone..gone] {
            let end = old.end.expect("recovered") as usize;
            let newest = old.stamps[..=end].iter().max().expect("a start");
            let behind = clock(old).saturating_sub(clock(epoch));
            assert!(*newest <= shard.trim_ms + behind, "{newest} is not covered");
            if *newest > shard.trim_ms {
                let name = "a clock that was behind";
                *self.applied.entry(name).or_default() += 1;
            }
        }
        let newest = epoch.stamps[..=floor as usize].iter().max();
        let newest = newest.expect("a start");
        assert!(*newest <= shard.trim_ms, "{newest} is not covered");
        self.gone = gone;
    }

    /// Tries a clean handoff on what the members ever answered. Taken it is
    /// only if every boot that is quoted still runs, and only while none of
    /// the nodes is blocked.
    fn hand_over_on_old_answers(&mut self, e: usize) {
        let epoch = &self.epochs[e];
        let mut answers = Vec::new();
        for member in epoch.members.iter().flatten() {
            let clean = |answer: &&SealAnswer| answer.tail.as_ref().is_some_and(|tail| tail.clean);
            let of = epoch.answers.iter().filter(|a| a.fence.member == *member);
            let said: Vec<&SealAnswer> = of.filter(clean).collect();
            if said.is_empty() {
                return;
            }
            answers.push(said[self.aside.below(said.len() as u64) as usize].clone());
        }
        let key = epoch.key;
        let speakers: Vec<Incarnation> = answers.iter().map(|a| a.fence.answered_by).collect();
        let over = !speakers.iter().all(|by| self.is_last(*by));
        let tails = answers.iter().filter_map(|a| a.tail.as_ref());
        let tails: BTreeSet<Offset> = tails.map(|tail| tail.tail).collect();
        let banned = speakers.iter().any(|by| self.is_banned(*by));
        let command = Command::SealClean {
            key,
            answers,
            commits: Vec::new(),
        };
        let Some((outcome, _)) = self.try_out(key, command.clone()) else {
            return;
        };
        let name = match outcome {
            Ok(_) => {
                assert!(!over && !banned, "{command:?}");
                // Any of them, if it is not the one that proposes this.
                let from = self.first_heard();
                let others = speakers.iter().filter(|by| Some(**by) != from);
                for blocked in others {
                    let mut aside = self.rig.clone();
                    aside.set_state(blocked.node.0, NodeState::Blocked);
                    let refused = aside.apply(from, command.clone());
                    assert_eq!(refused, Err(Rejected::NotPermitted));
                }
                "old answers that count"
            }
            Err(Rejected::StaleIncarnation { .. }) => {
                assert!(over, "{command:?}");
                "answers of a boot that is over"
            }
            // Dirt that is on record by now, or a ban.
            Err(Rejected::Contradiction { .. }) => return,
            Err(Rejected::NotPermitted) if banned => return,
            Err(Rejected::Invalid) if self.is_cut_off(e) => "a clean end that is refused",
            // Somebody would have to make up for what others have.
            Err(Rejected::IncompleteEvidence { .. }) if tails.len() > 1 => {
                "a clean end that needs a copy"
            }
            other => panic!("{other:?} for {command:?}"),
        };
        *self.applied.entry(name).or_default() += 1;
    }

    fn store(&mut self, e: usize, n: usize) {
        let running = self.epochs[e].members[n] == Some(self.incarnation(n)) && self.alive[n];
        let epoch = &mut self.epochs[e];
        let next = epoch.stored[n] + 1;
        if !running || epoch.fenced[n] || next > MAX_OFFSET {
            return;
        }
        if next > epoch.issued {
            epoch.issued = next;
            let s = epoch.sequencer.node.0 as usize - 1;
            epoch.stamps[next as usize] = self.now_ms + self.ahead[s];
        }
        epoch.stored[n] = next;
        epoch.accepted[n] = epoch.accepted[n].max(next);
    }

    fn sync(&mut self, e: usize, n: usize) {
        let epoch = &mut self.epochs[e];
        if self.alive[n] && epoch.members[n].is_some() && epoch.clean[n] {
            epoch.sync(n);
        }
    }

    /// A delayed store reply can still advance the commit of a sequencer
    /// that nobody has stopped.
    fn learn(&mut self, e: usize, n: usize) {
        let s = self.epochs[e].sequencer.node.0 as usize - 1;
        let running = self.alive[s] && self.incarnation(s) == self.epochs[e].sequencer;
        let epoch = &mut self.epochs[e];
        if running && !epoch.stopped {
            let members = (0..self.nodes).filter(|n| epoch.members[*n].is_some());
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
                epoch.copied[n] = 0;
            }
        }
    }

    fn kill(&mut self, n: usize, graceful: bool) {
        if !self.alive[n] {
            return;
        }
        self.alive[n] = false;
        let incarnation = self.incarnation(n);
        self.close(n, graceful);
        if graceful {
            self.submit_as("down", incarnation, Command::Down { incarnation });
        }
    }

    /// What the end of its process leaves on the disk of node `n`.
    fn close(&mut self, n: usize, graceful: bool) {
        for epoch in &mut self.epochs {
            if epoch.members[n].is_none() || epoch.fenced[n] {
                continue;
            }
            if graceful && epoch.clean[n] {
                epoch.sync(n);
            } else if epoch.stored[n] > 0 {
                epoch.clean[n] = false;
                epoch.stored[n] = epoch.prefix(n);
            }
        }
    }

    /// Brings every surviving node back and drives each superseded epoch to
    /// recovery, which has to be possible from any state.
    fn settle(&mut self) {
        // Whoever is blocked comes back once somebody else runs.
        for _ in 0..2 {
            (0..self.nodes).for_each(|n| self.restart(n));
        }
        for e in self.gone..self.epochs.len() {
            let key = self.epochs[e].key;
            for round in 0..6 {
                let phase = self.rig.epoch(key).phase;
                if matches!(phase, Phase::Closing | Phase::Fenced) {
                    let mut answers = Vec::new();
                    for n in 0..self.nodes {
                        if self.alive[n] && self.epochs[e].members[n].is_some() {
                            let tail = self.report(e, n).or_else(|| {
                                self.kill(n, false);
                                self.restart(n);
                                self.report(e, n)
                            });
                            assert!(tail.is_some(), "a store that just opened");
                            answers.push(self.answer(e, n, tail));
                        }
                    }
                    let command = Command::Decided {
                        key,
                        answers: answers.clone(),
                        commits: Vec::new(),
                        durable: Vec::new(),
                    };
                    // Nobody answers for members whose disks are all gone,
                    // so the epoch is given up once its sequencer is over.
                    if answers.is_empty() && !self.waits_for_somebody(e) {
                        assert!(
                            self.submit("ended without a word", command),
                            "{}",
                            self.last
                        );
                    } else if answers.is_empty() && phase == Phase::Fenced {
                        self.force(e, phase);
                    } else if answers.is_empty() {
                        let sequencer = self.epochs[e].sequencer;
                        let n = sequencer.node.0 as usize - 1;
                        if self.alive[n] && self.incarnation(n) == sequencer {
                            self.kill(n, false);
                            self.restart(n);
                        }
                        self.abandon(e);
                    } else if !self.submit("decided", command) {
                        assert!(self.waits_for_somebody(e), "{}", self.last);
                        self.submit("fenced", Command::Fenced { key, answers });
                        self.force(e, Phase::Fenced);
                    }
                } else if phase == Phase::Decided {
                    // A member that missed the decision is fenced before it
                    // takes repaired records.
                    for n in 0..self.nodes {
                        if self.alive[n] && self.epochs[e].members[n].is_some() {
                            self.report(e, n);
                        }
                    }
                    (0..self.nodes).for_each(|n| self.repair(e, n));
                    self.force(e, phase);
                    self.stop(e);
                    // Not everybody has to vouch for what it has.
                    let percent = if round < 4 { 70 } else { 100 };
                    self.recover_from(e, percent);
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

    /// With every epoch resolved records are published and marked, and time
    /// goes by until some of them are trimmed. What closes the epoch comes
    /// before that, after it or in between.
    fn live_on(&mut self) {
        for _ in 0..3 {
            for _ in 0..2 + self.aside.below(3) {
                let e = self.epochs.len() - 1;
                for _ in 0..1 + self.aside.below(8) {
                    (0..self.nodes).for_each(|n| self.store(e, n));
                }
                (0..self.nodes).for_each(|n| self.sync(e, n));
                self.release();
                self.tick_after(10_000);
            }
            if self.aside.below(2) == 0 {
                self.reseat();
            }
            self.pass();
            self.trim_stores();
            self.remove_some();
            for _ in 0..12 {
                self.step();
            }
            self.come_again();
        }
    }

    /// What can happen to epochs that are recovered: nodes come and go,
    /// disks go bad, copies are told of and records are declared lost.
    fn grow_old(&mut self) {
        for _ in 0..60 {
            let recorded = self.epochs.iter().enumerate().skip(self.gone);
            let recorded = recorded.filter(|(_, epoch)| epoch.released && epoch.end > Some(0));
            let some: Vec<usize> = recorded.map(|(e, _)| e).take(2).collect();
            if some.is_empty() {
                return;
            }
            let e = some[self.aside.below(some.len() as u64) as usize];
            let n = self.aside.below(self.nodes as u64) as usize;
            match self.aside.below(12) {
                0 => self.step(),
                1 => self.kill(n, false),
                2 | 3 => self.restart(n),
                4 => self.wear(e),
                5 => self.force(e, Phase::Recovered),
                6..=8 => self.remove_some(),
                _ => self.tell(e),
            }
        }
    }

    /// One record goes bad on most of the disks that have it.
    fn wear(&mut self, e: usize) {
        let end = self.epochs[e].end.expect("decided");
        let bit = 1 << self.aside.below(end);
        for n in 0..self.nodes {
            let epoch = &mut self.epochs[e];
            if epoch.held(n) & bit != 0 && self.aside.below(5) != 0 {
                epoch.durable[n] &= !bit;
                epoch.copied[n] &= !bit;
                epoch.damaged[n] |= bit;
                epoch.clean[n] = false;
            }
        }
    }

    fn restart(&mut self, n: usize) {
        if self.out[n] {
            self.let_in(n);
        } else if !self.alive[n] && !self.destroyed[n] {
            self.rig.boot(n as u64 + 1);
            self.alive[n] = true;
            self.observe();
        }
    }

    /// Has an operator let node `n` in again, if anybody is there to ask.
    /// It goes on as it was, unless its process ended meanwhile or was
    /// banned.
    fn let_in(&mut self, n: usize) {
        let node = NodeId(n as u64 + 1);
        let changed = self.rig.view().nodes[&node].changed;
        let Some(from) = self.speaker() else { return };
        (self.alive[n], self.out[n]) = (true, false);
        let is_in = self.submit_as("let in", from, unblock(node.0, changed));
        assert!(is_in, "nothing speaks against it");
        let last = self.incarnation(n);
        if self.is_banned(last) || !self.is_last(last) || self.aside.below(3) == 0 {
            self.kill(n, false);
            self.restart(n);
        }
    }

    /// A synced record no longer verifies.
    fn damage(&mut self, e: usize, n: usize) {
        let bit = 1 << self.random.below(MAX_OFFSET);
        if self.chance(30) && self.alive[n] {
            let epoch = &mut self.epochs[e];
            // Only a store that no longer accepts anything, so that the
            // model does not have to repair its own journal.
            if epoch.fenced[n] && epoch.durable[n] & bit != 0 {
                epoch.durable[n] &= !bit;
                epoch.damaged[n] |= bit;
                epoch.clean[n] = false;
            }
        }
        if self.aside.below(3) == 0 {
            self.lose_power(e);
        }
    }

    /// All members of an epoch crash at once and come back with damaged
    /// disks, some of them at the same record.
    fn lose_power(&mut self, e: usize) {
        let members = (0..self.nodes).filter(|n| self.epochs[e].members[*n].is_some());
        let members: Vec<usize> = members.collect();
        for n in &members {
            for _ in 0..self.aside.below(8) {
                self.store(e, *n);
            }
            self.sync(e, *n);
            self.kill(*n, false);
        }
        for n in &members {
            self.restart(*n);
        }
        if self.epochs[e].end.is_some() {
            return;
        }
        let same = 1 << self.aside.below(6);
        for n in members {
            let own = 1 << self.aside.below(6);
            let bit = if self.aside.below(2) == 0 { own } else { same };
            // In a later boot than the assigned one the store accepts
            // nothing more for this epoch.
            let epoch = &mut self.epochs[e];
            if epoch.durable[n] & bit != 0 {
                epoch.durable[n] &= !bit;
                epoch.damaged[n] |= bit;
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
        self.tick_after(elapsed);
    }

    fn tick_after(&mut self, elapsed: u64) {
        self.note_readable();
        self.now_ms += elapsed;
        // The proposer measured less than what really passed.
        let delta_ms = elapsed - self.random.below(elapsed.min(50));
        let base_seq = self.rig.view().tick_seq;
        let tick = Command::Tick { base_seq, delta_ms };
        // The same without a mark, so with nothing to trim.
        let mut unmarked = self.rig.registry.clone();
        unmarked.edit(|state| state.shards[0].marks.clear());
        let mut unmarked = Rig::of(unmarked);
        let open = self.rig.shard().current;
        let Some(voter) = self.voter() else { return };
        if self.submit_as("tick", voter, tick.clone()) {
            if open.is_some() && self.rig.shard().current != open {
                *self.applied.entry("moved").or_default() += 1;
            }
            let _ = unmarked.apply(Some(voter), tick);
            let (shard, other) = (self.rig.shard(), unmarked.shard());
            if self.rig.view().tick_seq == unmarked.view().tick_seq {
                assert_eq!(shard.store_gate, other.store_gate);
                assert_eq!(shard.write_cap, other.write_cap);
                assert_eq!(shard.id_hold, other.id_hold);
            }
        }
    }

    /// What a random part of the members ever proved, by way of the
    /// sequencer or of the members themselves.
    fn history(&mut self, e: usize) -> Vec<DurableReport> {
        let mut reports = Vec::new();
        for n in 0..self.nodes {
            if self.is_cut_off(e) {
                break;
            }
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
            if (0..self.nodes).any(|m| alive[m] && holds(epoch.held(m), at)) {
                epoch.copied[n] |= 1 << (at - 1);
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
        for n in 0..self.nodes {
            if self.alive[n] && self.chance(percent) {
                receipts.push((n as u64 + 1, runs(self.epochs[e].held(n) & through(end))));
            }
        }
        let receipts: Vec<(u64, &[OffsetRange])> = receipts
            .iter()
            .map(|(node, ranges)| (*node, ranges.as_slice()))
            .collect();
        let command = self.rig.recovered(self.epochs[e].key, &receipts);
        if self.submit("recovered", command) {
            for (node, ranges) in receipts {
                self.is_told(e, node as usize - 1, ranges);
            }
            self.epochs[e].late = [0; MOST];
            self.compare_disks(e, &self.rig.epoch(self.epochs[e].key));
        }
    }

    /// Tells of copies, before the epoch is recovered or after it. A receipt
    /// can be told of long after it was taken, and more than once. By then
    /// its holder may be down, may have booted again or may have lost the
    /// copy, and the record may be declared lost.
    fn tell(&mut self, e: usize) {
        let key = self.epochs[e].key;
        let epoch = self.rig.epoch(key);
        let decision = epoch.decision.as_ref().expect("decided");
        for n in 0..self.nodes {
            let part = self.aside.below(1 << decision.end.get().min(MAX_OFFSET));
            let whole = self.aside.below(2) == 0;
            if self.alive[n] && self.aside.below(2) == 0 {
                let held = self.epochs[e].held(n) & through(decision.end.get());
                let ranges = runs(if whole { held } else { held & part });
                let receipt = RepairReceipt {
                    key,
                    decided_at: decision.decided_at,
                    holder: self.incarnation(n),
                    ranges,
                };
                self.epochs[e].receipts.push(receipt);
            }
        }
        let taken = &self.epochs[e].receipts;
        if taken.is_empty() {
            return;
        }
        let some = 1 + self.aside.below(3);
        let receipts: Vec<RepairReceipt> = (0..some)
            .map(|_| taken[self.aside.below(taken.len() as u64) as usize].clone())
            .collect();

        let over = receipts.iter().any(|receipt| {
            let holder = receipt.holder;
            self.is_banned(holder) || self.incarnation(holder.node.0 as usize - 1) != holder
        });
        let Some(from) = self.speaker() else { return };
        let command = Command::Repaired {
            key,
            receipts: receipts.clone(),
        };
        self.tell_while_blocked(from, &receipts, &command);
        let outcome = self.rig.apply(Some(from), command.clone());
        let name = if over {
            assert!(
                matches!(
                    outcome,
                    Err(Rejected::StaleIncarnation { .. } | Rejected::NotPermitted)
                ),
                "{outcome:?}"
            );
            "copy of an earlier boot"
        } else {
            assert_eq!(outcome, Ok(Applied::Repaired));
            for receipt in &receipts {
                let n = receipt.holder.node.0 as usize - 1;
                self.is_told(e, n, &receipt.ranges);
            }
            let published = |world: &Self| {
                let shard = world.rig.shard();
                shard.epochs.iter().find(|known| known.key == key).cloned()
            };
            let before = published(self).expect("retained");
            let again = self.rig.apply(Some(from), command);
            assert_eq!(again, Ok(Applied::Repaired));
            let after = published(self).expect("retained");
            assert!(Arc::ptr_eq(&before, &after), "told twice");
            match epoch.phase {
                Phase::Recovered => "copy after the recovery",
                _ => "copy on record",
            }
        };
        *self.applied.entry(name).or_default() += 1;
        self.observe();
        self.compare_disks(e, &self.rig.epoch(key));
    }

    /// Whoever holds one of `receipts` tells of nothing while its node is
    /// blocked, and of the same once it is let in again.
    fn tell_while_blocked(&self, from: Incarnation, receipts: &[RepairReceipt], command: &Command) {
        let mut nodes = receipts.iter().map(|receipt| receipt.holder.node.0);
        // One that is blocked already is not let in for this, and one that
        // was destroyed never is.
        let destroyed = &self.rig.view().cluster.destroyed;
        let is_in = |node: &u64| {
            let is_out = self.out[*node as usize - 1] || destroyed.contains(&NodeId(*node));
            *node != from.node.0 && !is_out
        };
        let Some(node) = nodes.find(is_in) else {
            return;
        };
        let mut aside = self.rig.clone();
        aside.set_state(node, NodeState::Blocked);
        let refused = aside.apply(Some(from), command.clone());
        assert!(
            matches!(
                refused,
                Err(Rejected::NotPermitted | Rejected::StaleIncarnation { .. })
            ),
            "{refused:?}"
        );
        aside.set_state(node, NodeState::Active);
        let taken = aside.apply(Some(from), command.clone());
        assert_eq!(taken, self.rig.clone().apply(Some(from), command.clone()));
    }

    /// Notes that `ranges` of node `n` came on record.
    fn is_told(&mut self, e: usize, n: usize, ranges: &[OffsetRange]) {
        let held = |at: &u64| ranges.iter().any(|range| range.contains(offset(*at)));
        let told = (1..=MAX_OFFSET).filter(held);
        let told = told.fold(0, |mask, at| mask | 1 << (at - 1));
        let epoch = &mut self.epochs[e];
        // An epoch counts as released once its recovery was seen.
        if epoch.released {
            epoch.late[n] |= told & !epoch.told[n];
        }
        epoch.told[n] |= told;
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
            let gone: Vec<usize> = (0..self.nodes).filter(|n| self.destroyed[*n]).collect();
            if gone.is_empty() {
                return;
            }
            (None, gone, self.collect(e, 100))
        } else {
            // Something the epoch should hold and no store has any more.
            let end = self.epochs[e].end.expect("decided");
            let floor = view.floor.get();
            let held = (0..self.nodes).fold(0, |held, n| held | self.epochs[e].held(n));
            let decision = view.decision.as_ref().expect("decided");
            let missing = (floor + 1..=end)
                .filter(|at| !holds(held, *at))
                .filter(|at| !decision.losses.iter().any(|l| l.contains(offset(*at))))
                .fold(0, |mask, at| mask | 1 << (at - 1));
            let Some(range) = runs(missing).first().copied() else {
                return;
            };
            (Some(range), (0..self.nodes).collect(), Vec::new())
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
        let name = match phase {
            Phase::Recovered => "forced after the recovery",
            _ => "forced",
        };
        self.submit(name, command);
    }

    /// Gives the epoch up if none of its processes runs any more. Later
    /// ones on the same nodes may, and even hold all of it.
    fn abandon(&mut self, e: usize) {
        let epoch = &self.epochs[e];
        let members: Vec<Incarnation> = epoch.members.iter().copied().flatten().collect();
        let (key, sequencer) = (epoch.key, epoch.sequencer);
        let runs = |owner: &Incarnation| {
            let n = owner.node.0 as usize - 1;
            (self.alive[n] || self.out[n]) && self.incarnation(n) == *owner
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

    /// Whether nobody listens to `incarnation` any more.
    fn is_banned(&self, incarnation: Incarnation) -> bool {
        let view = self.rig.view();
        let node = &view.nodes[&incarnation.node];
        !node.state.is_member() || node.banned.contains(&incarnation)
    }

    /// Whether all processes of epoch `e` are of a generation that is over,
    /// and with them whatever they knew and nobody had written down.
    fn is_cut_off(&self, e: usize) -> bool {
        self.rig.view().active_generation() != Some(self.epochs[e].key.generation)
    }

    /// Whether epoch `e` needs the word of a node that does not run, or of
    /// an operator in its place.
    fn waits_for_somebody(&self, e: usize) -> bool {
        let destroyed = &self.rig.view().cluster.destroyed;
        let mut members = (0..self.nodes).filter(|n| self.epochs[e].members[*n].is_some());
        let is_over = |n: usize| destroyed.contains(&NodeId(n as u64 + 1));
        !self.is_cut_off(e) || members.any(|n| !self.alive[n] && !is_over(n))
    }

    /// What the sequencer says to have committed, unless nobody may pass it
    /// on any more.
    fn commits(&self, e: usize) -> Vec<CommitReport> {
        let epoch = &self.epochs[e];
        let report = self.rig.commit(epoch.key, epoch.committed);
        let is_heard = !self.is_banned(epoch.sequencer) && !self.is_cut_off(e);
        is_heard.then_some(report).into_iter().collect()
    }

    /// Compares what the registry publishes with the truth.
    fn observe(&mut self) {
        let view = self.rig.view();
        let shard = self.rig.shard();
        assert!(view.time_ms <= self.now_ms, "registry time ran ahead");

        let known = self.epochs.len() - self.gone;
        for epoch in shard
            .epochs
            .iter()
            .skip(known.max(1))
            .chain(&shard.epochs[..1])
        {
            if self.epochs.iter().any(|known| known.key == epoch.key) {
                continue;
            }
            let mut members = [None; MOST];
            for replica in &epoch.replicas {
                members[replica.node.0 as usize - 1] = Some(*replica);
            }
            self.epochs.push(Truth {
                key: epoch.key,
                sequencer: epoch.sequencer,
                members,
                issued: 0,
                accepted: [0; MOST],
                stored: [0; MOST],
                durable: [0; MOST],
                damaged: [0; MOST],
                copied: [0; MOST],
                told: [0; MOST],
                late: [0; MOST],
                receipts: Vec::new(),
                history: [0; MOST],
                learned: [0; MOST],
                fenced: [false; MOST],
                fenced_at: [Slot(0); MOST],
                clean: [true; MOST],
                answers: Vec::new(),
                said: [const { None }; MOST],
                heard: [const { None }; MOST],
                committed: 0,
                stopped: false,
                was_open: false,
                told_before: Vec::new(),
                end: None,
                losses: Vec::new(),
                released: false,
                floors: [0; MOST],
                readable: [None; MAX_OFFSET as usize + 1],
                whole: None,
                stamps: [0; MAX_OFFSET as usize + 1],
            });
        }
        self.check_floor(&shard);

        let mut gate = shard.current().map(|epoch| epoch.created);
        for (epoch, truth) in shard.epochs.iter().zip(&mut self.epochs[self.gone..]) {
            assert_eq!(epoch.key, truth.key);
            hold_clean_tails(epoch);
            assert!(epoch.committed_prefix.get() <= truth.committed);
            let floor = epoch.floor.get();
            for (replica, durable) in epoch.replicas.iter().zip(&epoch.durable) {
                let n = replica.node.0 as usize - 1;
                let made = truth.history[n].max(floor);
                assert!(durable.get() <= made, "progress nobody made");
            }
            // The latest boot that was heard of each member speaks for it.
            for (replica, known) in epoch.replicas.iter().zip(&epoch.evidence.members) {
                let heard = truth.heard[replica.node.0 as usize - 1].as_ref();
                let on_record = known.reported_by.zip(known.tail.as_ref());
                assert_eq!(on_record, heard.map(|(boot, report)| (*boot, report)));
            }
            let Some(decision) = &epoch.decision else {
                if epoch.phase != Phase::Open {
                    gate = None;
                }
                assert_eq!(truth.end, None, "a decision vanished");
                continue;
            };
            self.decided_at = self.decided_at.max(decision.decided_at);
            let end = decision.end.get();
            let unasked = epoch.evidence.forced.is_empty() && epoch.evidence.abandoned.is_none();
            let decided_in = view.cluster.generation_at(decision.decided_at);
            let is_cut_off = decided_in != Some(epoch.key.generation);
            // Whether somebody can have ended it that is lost with the
            // generation. If all are left, nobody of an open one has.
            let mut is_doubtful = is_cut_off;
            if is_cut_off && truth.end.is_none() {
                let forced = epoch.evidence.forced.iter();
                let named = forced.flat_map(|forced| forced.gone.iter().map(|boot| boot.node));
                let mut gone: BTreeSet<NodeId> = named.collect();
                gone.extend(&view.cluster.destroyed);
                let members = epoch.replicas.iter().zip(&epoch.evidence.members);
                let left = members.filter(|(member, _)| !gone.contains(&member.node));
                let words = left.filter_map(|(member, known)| {
                    let is_own = known.reported_by == Some(member.boot_slot);
                    Some((is_own, known.tail.as_ref()?))
                });
                let clean = words.clone().filter(|(_, tail)| tail.clean);
                let clean = clean.map(|(is_own, tail)| Clean {
                    is_own,
                    tail: tail.tail.get().max(floor),
                    is_copy: false,
                });
                let clean: Vec<_> = clean.collect();
                let lowest = clean.iter().map(|word| word.tail).min();
                let is_whole = words.count() == epoch.replicas.len();
                let are_clean = clean.len() == epoch.replicas.len();
                is_doubtful = !(truth.was_open && is_whole);
                let name = if !is_doubtful {
                    let clean = clean_end(&clean, epoch.replicas.len());
                    let is_kept = clean.is_none_or(|clean| end == clean);
                    assert!(is_kept, "{end} is not what the clean tails give, {clean:?}");
                    assert!(clean.is_none() || decision.losses.is_empty());
                    match clean {
                        Some(_) if are_clean => "all of it is kept",
                        Some(_) => "kept as after a crash",
                        None => "kept by all of them together",
                    }
                } else if are_clean {
                    // They have all there ever was, but the end can have been
                    // further on.
                    assert_eq!(Some(end), lowest);
                    assert!(!decision.losses.is_empty());
                    "all of it is there"
                } else {
                    // The rest can have been denied before, and consumers can
                    // have gone on behind it.
                    assert!(end <= truth.committed, "nobody proved {end}");
                    "what is proved is kept"
                };
                *self.applied.entry(name).or_default() += 1;
            }
            if truth.end.is_none() && unasked && !decision.losses.is_empty() {
                // Nobody gave anything up, so a record is lost only if it
                // is on no disk, as far as the disks could be read.
                let mut kept = (0..self.nodes).fold(0, |all, n| all | truth.known(n));
                if is_doubtful {
                    kept &= through(epoch.committed_prefix.get());
                }
                let mut lost = decision.losses.iter();
                let wrong = lost
                    .find(|l| (1..=MAX_OFFSET).any(|at| l.contains(offset(at)) && holds(kept, at)));
                assert_eq!(wrong, None, "some disk still has it");
                let name = match decision.losses.len() {
                    1 => "lost tail",
                    _ => "lost between",
                };
                *self.applied.entry(name).or_default() += 1;
            }
            assert_eq!(*truth.end.get_or_insert(end), end, "the end moved");
            for loss in &truth.losses {
                assert!(decision.losses.contains(loss), "a loss changed");
            }
            let mut losses = decision.losses.iter();
            let touching = losses.find(|l| !truth.losses.contains(l) && l.first().get() <= floor);
            assert_eq!(touching, None, "what is trimmed is not lost");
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
                for told in &truth.told_before {
                    for at in (1..=MAX_OFFSET).filter(|at| holds(told.read, *at)) {
                        assert!(at <= end || lost(at), "{at} was read and is gone");
                    }
                    let is_back = |at: &u64| {
                        let is_kept = (floor + 1..=end).contains(at) && !lost(*at);
                        is_kept && holds(told.passed, *at)
                    };
                    let mut back = (1..=MAX_OFFSET).filter(is_back);
                    // What is known as committed stays, whatever became of it.
                    let back = back.find(|at| *at > truth.committed);
                    assert!(
                        told.is_forced || back.is_none(),
                        "{back:?} was not there before"
                    );
                    let name = match told.is_ended {
                        true => "ended before a disaster",
                        false => "read before a disaster",
                    };
                    *self.applied.entry(name).or_default() += 1;
                }
                for at in (floor + 1..=end).filter(|at| !lost(*at)) {
                    let proven = at <= truth.committed
                        && (0..self.nodes)
                            .filter(|n| truth.members[*n].is_some())
                            .all(|n| truth.history[n] >= at);
                    let copies = (0..self.nodes)
                        .filter(|n| holds(truth.held(*n), at))
                        .count();
                    let need = truth.members.iter().flatten().count();
                    assert!(
                        proven || copies >= need,
                        "offset {at} has {copies} of {need} copies"
                    );
                }
            }
        }

        let unresolved = shard.unresolved().next().is_some();
        assert_eq!(shard.store_gate, gate.map(|slot| slot.max(self.decided_at)));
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
        self.note_readable();
        self.compare(&shard);
    }

    /// Holds every epoch that changed since the last call to what apply
    /// would do with it.
    fn compare(&mut self, shard: &ShardView) {
        for (e, epoch) in (self.gone..).zip(&shard.epochs) {
            if self.compared.iter().any(|known| Arc::ptr_eq(known, epoch)) {
                continue;
            }
            if matches!(epoch.phase, Phase::Closing | Phase::Fenced) {
                self.compare_review(epoch);
            }
            if !matches!(epoch.phase, Phase::Open | Phase::Recovered) {
                self.compare_answers(e, epoch);
            }
            self.compare_holders(epoch);
            self.compare_disks(e, epoch);
        }
        self.compared.clone_from(&shard.epochs);
    }

    /// Applies `command` to `registry`, a copy. Returns what came of it, and
    /// the epoch as it is then.
    fn try_on(
        &self,
        registry: &mut Registry,
        key: EpochKey,
        command: Command,
    ) -> Option<(Outcome, EpochView)> {
        let from = self.first_heard()?;
        let slot = registry.next_slot();
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq: slot.0, ..ID },
            from: Some(from),
            commands: vec![command],
        };
        let mut entry = registry.apply(slot, &proposal).expect("next slot");
        let view = registry.view().expect("bootstrapped");
        let epoch = view.epoch(key).expect("retained").clone();
        hold_clean_tails(&epoch);
        Some((entry.outcomes.remove(0), epoch))
    }

    fn try_out(&self, key: EpochKey, command: Command) -> Option<(Outcome, EpochView)> {
        self.try_on(&mut self.rig.registry.clone(), key, command)
    }

    /// Any command to force the end of `epoch` as it is.
    fn force_of(&self, epoch: &EpochView, gone: &BTreeSet<NodeId>) -> Command {
        Command::ForceEnd {
            request_id: *b"tried out, once.",
            by: ADMIN,
            key: epoch.key,
            expect: ExpectedState {
                phase: epoch.phase,
                version: epoch.decision.as_ref().map(|decision| decision.version),
            },
            range: None,
            reviewed: None,
            gone: gone.iter().map(|n| self.rig.incarnation(n.0)).collect(),
            answers: Vec::new(),
            accept_loss: true,
            reason: String::new(),
        }
    }

    /// Whoever has told of a record that is still on its disk may hold it,
    /// and has to be given up before the record can be declared lost. That
    /// goes for the report of a member and for a copy that was made since,
    /// whichever node has it and whether the epoch was recovered by then.
    fn compare_disks(&mut self, e: usize, epoch: &EpochView) {
        let Some(decision) = &epoch.decision else {
            return;
        };
        for at in epoch.floor.get() + 1..=decision.end.get() {
            let range = range(at, at);
            let lost = |loss: &LossRange| loss.contains(range.first());
            if decision.losses.iter().any(lost) {
                continue;
            }
            let may_hold = epoch.may_hold(range);
            for n in 0..self.nodes {
                let node = NodeId(n as u64 + 1);
                let truth = &self.epochs[e];
                let copied = holds(truth.told[n] & truth.held(n), at);
                if copied || holds(truth.known(n), at) {
                    assert!(may_hold.contains(&node), "{node:?} has {at}: {epoch:?}");
                    let name = if copied { "copy named" } else { "on a disk" };
                    *self.applied.entry(name).or_default() += 1;
                    if copied && holds(truth.late[n], at) {
                        *self.applied.entry("late copy named").or_default() += 1;
                    }
                }
            }
        }
    }

    /// `review` says what a forced end without further answers would fix,
    /// or why it would be refused, whoever is given up.
    fn compare_review(&mut self, epoch: &EpochView) {
        for given_up in 0..1_u32 << epoch.replicas.len() {
            let members = epoch.replicas.iter().enumerate();
            let gone = members.filter(|(at, _)| given_up >> at & 1 == 1);
            let gone: BTreeSet<NodeId> = gone.map(|(_, member)| member.node).collect();
            let found = self.rig.view().review(epoch, &gone);
            let mut command = self.force_of(epoch, &gone);
            if let Command::ForceEnd { reviewed, .. } = &mut command {
                *reviewed = Some(found.clone().unwrap_or(ReviewedEnd {
                    end: Offset::ZERO,
                    losses: Vec::new(),
                }));
            }
            let Some((outcome, after)) = self.try_out(epoch.key, command) else {
                return;
            };
            let expected = found.map(|found| {
                let fixed = after.decision.expect("decided");
                assert_eq!((fixed.end, &fixed.losses), (found.end, &found.losses));
                Applied::ForceEnd {
                    version: 0,
                    losses: found.losses,
                }
            });
            let name = match expected {
                Ok(_) => "reviewed end",
                Err(_) => "refused review",
            };
            assert_eq!(outcome, expected, "{gone:?} given up in {epoch:?}");
            *self.applied.entry(name).or_default() += 1;
        }
    }

    /// `may_hold` names whoever has to be named before a range that is still
    /// retained can be declared lost.
    fn compare_holders(&mut self, epoch: &EpochView) {
        let Some(decision) = &epoch.decision else {
            return;
        };
        if epoch.floor > Offset::ZERO && (epoch.phase, epoch.stopped) != (Phase::Recovered, false) {
            let last = 1 + self.aside.below(MAX_OFFSET);
            let first = 1 + self.aside.below(epoch.floor.get().min(last));
            let mut command = self.force_of(epoch, &BTreeSet::new());
            if let Command::ForceEnd { range: lost, .. } = &mut command {
                *lost = Some(range(first, last));
            }
            let floor = self.rig.shard().floor().expect("an epoch");
            if let Some((outcome, _)) = self.try_out(epoch.key, command) {
                assert_eq!(outcome, Err(Rejected::Trimmed { floor }));
                *self.applied.entry("a loss of what is trimmed").or_default() += 1;
            }
        }
        let stretches = retained(epoch.floor, decision.end, &decision.losses);
        if stretches.is_empty() {
            return;
        }
        let stretch = stretches[self.aside.below(stretches.len() as u64) as usize];
        let first = stretch.first().get() + self.aside.below(stretch.len());
        let last = first + self.aside.below(stretch.last().get() - first + 1);
        let lost = range(first, last);
        let holders = epoch.may_hold(lost);
        let mut all_but_one = holders.clone();
        let left_out = self.aside.below(holders.len().max(1) as u64) as usize;
        if let Some(node) = holders.iter().nth(left_out) {
            all_but_one.remove(node);
        }
        let nodes = (1..=self.nodes as u64).map(NodeId);
        let some = nodes.filter(|_| self.aside.below(2) == 0).collect();
        for named in [holders.clone(), all_but_one, some] {
            let mut command = self.force_of(epoch, &named);
            if let Command::ForceEnd { range, .. } = &mut command {
                *range = Some(lost);
            }
            let Some((outcome, after)) = self.try_out(epoch.key, command) else {
                return;
            };
            let gone = &named | &self.rig.view().cluster.destroyed;
            let missing: Vec<NodeId> = holders.difference(&gone).copied().collect();
            let (name, expected) = if epoch.phase == Phase::Recovered && !epoch.stopped {
                ("early loss", Err(Rejected::StopRequired))
            } else if missing.is_empty() {
                let fixed = after.decision.expect("decided");
                assert!(fixed.losses.contains(&LossRange::bounded(lost)));
                let applied = Applied::ForceEnd {
                    version: decision.version + 1,
                    losses: fixed.losses,
                };
                ("declared loss", Ok(applied))
            } else {
                (
                    "missing holder",
                    Err(Rejected::IncompleteEvidence { missing }),
                )
            };
            assert_eq!(outcome, expected, "{lost} without {named:?} in {epoch:?}");
            *self.applied.entry(name).or_default() += 1;
        }
    }

    /// `would_learn` says whether applying an answer alone would change the
    /// record, or why it would be refused. The answers are what members said
    /// at any time and what none of them ever did, one on top of the other.
    fn compare_answers(&mut self, e: usize, epoch: &EpochView) {
        let mut copy = self.rig.registry.clone();
        let mut epoch = epoch.clone();
        let given = self.epochs[e].answers.clone();
        for _ in 0..12 {
            let mut answer = if given.is_empty() || self.aside.below(4) == 0 {
                let member = epoch.replicas[self.aside.below(epoch.replicas.len() as u64) as usize];
                let any = tail(true, self.aside.below(MAX_OFFSET), 0);
                self.rig.answer(epoch.key, member.node.0, Some(any))
            } else {
                given[self.aside.below(given.len() as u64) as usize].clone()
            };
            if self.is_banned(answer.fence.answered_by) {
                continue;
            }
            if self.aside.below(3) > 0 {
                self.distort(&mut answer);
            }
            let command = Command::Fenced {
                key: epoch.key,
                answers: vec![answer.clone()],
            };
            let Some((outcome, after)) = self.try_on(&mut copy, epoch.key, command) else {
                return;
            };
            // Two reports of one boot that differ. A store gives only one.
            let known = epoch.evidence_of(answer.fence.member.node);
            let said = |tail: &TailReport| (tail.clean, tail.tail);
            let differs = known.is_some_and(|known| {
                known.reported_by == Some(answer.fence.answered_by.boot_slot)
                    && answer.tail.is_some()
                    && known.tail.as_ref().map(said) != answer.tail.as_ref().map(said)
            });
            if differs {
                let name = match outcome {
                    Ok(_) => "another report of one boot",
                    Err(_) => "an impossible report of one boot",
                };
                *self.applied.entry(name).or_default() += 1;
            }
            let record = |epoch: &EpochView| {
                let members = epoch.evidence.members.clone();
                (members, epoch.committed_prefix, epoch.durable.clone())
            };
            let changes = record(&epoch) != record(&after);
            let (name, expected) = match epoch.would_learn(&answer) {
                Ok(true) => ("news", Ok(true)),
                Ok(false) => ("no news", Ok(false)),
                Err(refused) => ("refused answer", Err(refused)),
            };
            let outcome = outcome.map(|_| changes);
            assert_eq!(outcome, expected, "{answer:?} against {epoch:?}");
            *self.applied.entry(name).or_default() += 1;
            epoch = after;
        }
    }

    /// Makes something of `answer` that its member may never have said.
    fn distort(&mut self, answer: &mut SealAnswer) {
        let random = &mut self.aside;
        let Some(tail) = &mut answer.tail else {
            return;
        };
        match random.below(6) {
            0 => tail.clean = !tail.clean,
            1 | 2 => {
                tail.clean &= random.below(2) == 0;
                tail.tail = offset(random.below(MAX_OFFSET));
                tail.retained_bytes = tail.tail.get() * 100;
                tail.beyond.retain(|held| held.first() > tail.tail);
            }
            3 => tail.committed = offset(random.below(MAX_OFFSET)),
            4 => tail.beyond.clear(),
            _ => {
                tail.clean = false;
                let first = tail.tail.get() + 1 + random.below(3);
                tail.beyond.clear();
                tail.unavailable = vec![range(first, first + random.below(9))];
            }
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
        for _ in 0..200 {
            world.step();
        }
        world.settle();
        world.live_on();
        world.settle();
        world.grow_old();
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
        "declared loss",
        "down",
        "early loss",
        "fenced",
        "forced",
        "forced after the recovery",
        "lost between",
        "lost tail",
        "missing holder",
        "news",
        "no news",
        "recovered",
        "refused answer",
        "refused review",
        "reseat",
        "reviewed end",
        "seal clean",
        "a later boot",
        "the same boot again",
        "more damage in one boot",
        "another report of one boot",
        "an impossible report of one boot",
        "an earlier boot had less",
        "an earlier boot had more",
        "old answers that count",
        "answers of a boot that is over",
        "stopped",
        "tick",
        "told late",
        "copy on record",
        "copy after the recovery",
        "copy of an earlier boot",
        "copy named",
        "late copy named",
        "marked",
        "an epoch trimmed whole",
        "trimmed and unresolved",
        "a loss of what is trimmed",
        "for an epoch that is gone",
        "a clock that was behind",
        "drained",
        "active again",
        "blocked",
        "let in",
        "removed",
        "removed with copies",
        "still assigned",
        "the last copy",
        "capacity",
        "other limits",
        "other replication",
        "moved",
    ];
    for name in names {
        let count = applied.get(name).copied().unwrap_or(0);
        assert!(count >= 10, "{name} applied {count} times");
    }
    assert!(lossy >= 10, "{lossy} lossy epochs were released");
}
