use std::collections::BTreeMap;

use crate::registry::{Clock, NODES, Node, Proposal};
use crate::storage::Store;

pub(crate) const WINDOW: u64 = 120_000;
const CAP_AGE: u64 = 600_000;
const CAP_BYTES: usize = 64 * 1024 * 1024;
const RECORD_BYTES: usize = 1024 * 1024;
pub(crate) type EpochId = usize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct Position {
    // The simulator uses the index in generation history, not the numeric UUID.
    pub generation: usize,
    pub epoch: usize,
    pub offset: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Record {
    pub op: u64,
    pub id: Option<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Entry {
    Data(Position, Record),
    Loss(Position),
    Boundary(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rule {
    Decided,
    FenceOnly,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Event {
    Wait(u64),
    SampleRelease,
    StartBarrier,
    FinishBarrier,
    ProposeTick(bool),
    ApplyTick(usize),
    Publish(EpochId, Option<u8>),
    Store(EpochId, Node),
    Reply(EpochId, Node, usize),
    Commit(EpochId, Node),
    Flush(EpochId, Node, bool),
    ReportSync(EpochId, Node),
    Quiesce(EpochId, Node),
    Crash(Node),
    Restart(Node),
    Rotate([Node; 3], usize),
    Fence(EpochId, Node),
    Seal(EpochId, Node, bool),
    SealClean(EpochId),
    Decide(EpochId),
    Repair(EpochId, Node),
    Recover(EpochId),
    ForceEnd(EpochId),
    Abandon {
        epoch: EpochId,
        externally_fenced: bool,
    },
    Rebuild,
    Disaster {
        forgotten_from: EpochId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Applied,
    Refused,
    Assigned(Position),
    Joined(Position),
    Duplicate(Position),
    AckThrough(Position),
    Stored(Position),
}

impl From<bool> for Outcome {
    fn from(ok: bool) -> Outcome {
        if ok { Self::Applied } else { Self::Refused }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Phase {
    Writing,
    Closing,
    Fenced,
    Decided,
    Recovered,
}

#[derive(Debug)]
pub(crate) struct Epoch {
    pub generation: usize,
    pub number: usize,
    pub members: Vec<Node>,
    pub phase: Phase,
    pub log: Vec<Record>,
    pub stores: [Store; 4],
    replies: [usize; 4],
    pub committed: usize,
    pub proven: usize,
    pub sync_reports: [usize; 4],
    pub end: Option<usize>,
    pub loss_from: Option<usize>,
    pub forgotten: bool,
    pub recovered_at: Option<u64>,
    pub receipts: [usize; 4],
}

impl Epoch {
    fn new(generation: usize, number: usize, members: Vec<Node>, up: [bool; 4]) -> Self {
        let mut stores = std::array::from_fn(|_| Store::default());
        for n in NODES {
            stores[n as usize].retired = !up[n as usize];
        }
        Self {
            generation,
            number,
            members,
            stores,
            phase: Phase::Writing,
            log: Vec::new(),
            replies: [0; 4],
            committed: 0,
            proven: 0,
            sync_reports: [0; 4],
            end: None,
            loss_from: None,
            forgotten: false,
            recovered_at: None,
            receipts: [0; 4],
        }
    }

    pub fn pos(&self, offset: usize) -> Position {
        Position {
            generation: self.generation,
            epoch: self.number,
            offset,
        }
    }

    pub fn retained(&self) -> usize {
        self.loss_from
            .map_or_else(|| self.end.unwrap_or(self.log.len()), |offset| offset - 1)
    }

    pub fn repair_from(&self) -> usize {
        self.members
            .iter()
            .fold(self.proven.min(self.retained()), |min, n| {
                min.min(self.sync_reports[*n as usize])
            })
    }

    fn reply(&mut self, node: Node, offset: usize) -> Outcome {
        let i = node as usize;
        if !self.members.contains(&node) || offset > self.stores[i].highest_stored || offset == 0 {
            return Outcome::Refused;
        }
        self.replies[i] = self.replies[i].max(offset);
        let prefix = self
            .members
            .iter()
            .map(|n| self.replies[*n as usize])
            .min()
            .unwrap_or(0);
        if prefix <= self.committed {
            return Outcome::Applied;
        }
        self.committed = prefix;
        Outcome::AckThrough(self.pos(prefix))
    }

    fn decide(&mut self, fast: bool, force: bool) -> bool {
        if self.phase != Phase::Fenced {
            return false;
        }
        let reports: Vec<_> = self
            .members
            .iter()
            .filter_map(|n| self.stores[*n as usize].report)
            .collect();
        let all = reports.len() == self.members.len();
        let clean = reports.iter().find(|r| r.clean);
        let end = if fast {
            if !all || reports.iter().any(|r| !r.clean) {
                return false;
            }
            reports.iter().fold(usize::MAX, |min, r| min.min(r.tail))
        } else if let Some(source) = clean {
            source.tail
        } else {
            if !all && !force {
                return false;
            }
            let tail = reports.iter().map(|r| r.tail).max().unwrap_or(0);
            self.loss_from = Some(tail + 1);
            tail
        };
        self.phase = Phase::Decided;
        self.end = Some(end);
        self.proven = self.proven.min(end);
        for i in 0..4 {
            self.sync_reports[i] = self.sync_reports[i].min(end);
        }
        true
    }

    fn repair(&mut self, target: Node, up: [bool; 4]) -> bool {
        let i = target as usize;
        if self.phase != Phase::Decided
            || !up[i]
            || (self.members.contains(&target) && !self.stores[i].fence)
        {
            return false;
        }
        for offset in self.repair_from() + 1..=self.retained() {
            let record = self
                .stores
                .iter()
                .enumerate()
                .filter(|(j, s)| up[*j] && (s.report.is_some() || self.receipts[*j] >= offset))
                .find_map(|(_, s)| s.durable(offset));
            let Some(record) = record else {
                return false;
            };
            self.stores[i].repair(offset, record);
        }
        self.receipts[i] = self.retained();
        true
    }

    fn covered(&self) -> bool {
        // Every completed copy spans the whole suffix still required.
        self.repair_from() == self.retained()
            || self
                .receipts
                .iter()
                .filter(|&&tail| tail >= self.retained())
                .count()
                >= self.members.len()
    }
}

#[derive(Clone, Copy)]
struct IdEntry {
    pos: Position,
    accepted_at: Option<u64>,
}

pub(crate) struct Model {
    pub clock: Clock,
    barrier: Option<(u64, Option<Position>)>,
    sampled: Option<Position>,
    after_barrier: Option<Position>,
    pub checkpoint: Option<(Position, u64)>,
    banned: [bool; 4],
    ticks: Vec<Proposal>,
    pub epochs: Vec<Epoch>,
    pub up: [bool; 4],
    pub rule: Rule,
    cap_origin: Option<(EpochId, u64)>,
    ids: BTreeMap<u8, IdEntry>,
    pub ids_ready: bool,
    pub hold_until: u64,
    pending_loss_hold: bool,
}

impl Model {
    pub fn new(rule: Rule, members: Vec<Node>) -> Self {
        let mut clock = Clock::default();
        clock.complete_barrier(0);
        Self {
            clock,
            barrier: None,
            sampled: None,
            after_barrier: None,
            checkpoint: None,
            banned: [false; 4],
            ticks: Vec::new(),
            epochs: vec![Epoch::new(1, 1, members, [true; 4])],
            up: [true; 4],
            rule,
            cap_origin: None,
            ids: BTreeMap::new(),
            ids_ready: true,
            hold_until: 0,
            pending_loss_hold: false,
        }
    }

    pub fn active(&self) -> EpochId {
        self.epochs.len() - 1
    }

    fn allowed(&self, e: EpochId) -> bool {
        self.epochs[..e].iter().all(|p| {
            p.forgotten
                || p.end.is_some()
                || (self.rule == Rule::FenceOnly && p.phase == Phase::Fenced)
        })
    }

    fn within_cap(&self, e: EpochId) -> bool {
        let Some((start, since)) = self.cap_origin else {
            return true;
        };
        if e < start {
            return true;
        }
        let used: usize = self.epochs[start..=e].iter().map(Epoch::retained).sum();
        self.clock.registry - since < CAP_AGE && (used + 1) * RECORD_BYTES <= CAP_BYTES
    }

    fn publish(&mut self, e: EpochId, id: Option<u8>, op: u64) -> Outcome {
        if !self.clock.ready()
            || !self.allowed(e)
            || !matches!(
                self.epochs[e].phase,
                Phase::Writing | Phase::Closing | Phase::Fenced
            )
            || self.epochs[e].forgotten
        {
            return Outcome::Refused;
        }
        // A closing writer can still have a stale route and a fresh ingress proof.
        if let Some(key) = id {
            if !self.ids_ready || e != self.active() || self.clock.now < self.hold_until {
                return Outcome::Refused;
            }
            if let Some(entry) = self.ids.get(&key) {
                match entry.accepted_at {
                    None => return Outcome::Joined(entry.pos),
                    Some(t) if self.clock.now - t < WINDOW => return Outcome::Duplicate(entry.pos),
                    _ => {}
                }
            }
        }
        if !self.within_cap(e) {
            return Outcome::Refused;
        }
        let epoch = &mut self.epochs[e];
        epoch.log.push(Record { op, id });
        let pos = epoch.pos(epoch.log.len());
        if let Some(key) = id {
            self.ids.insert(
                key,
                IdEntry {
                    pos,
                    accepted_at: None,
                },
            );
        }
        Outcome::Assigned(pos)
    }

    fn rotate(&mut self, members: Vec<Node>) -> bool {
        if !matches!(members.len(), 1 | 3)
            || members
                .iter()
                .enumerate()
                .any(|(i, n)| !self.up[*n as usize] || members[..i].contains(n))
        {
            return false;
        }
        let e = self.active();
        let old = &mut self.epochs[e];
        old.phase = Phase::Closing;
        let next = Epoch::new(old.generation, old.number + 1, members, self.up);
        self.cap_origin.get_or_insert((e + 1, self.clock.registry));
        self.epochs.push(next);
        self.ids_ready = false;
        true
    }

    fn finish(&mut self, e: EpochId) -> bool {
        let epoch = &mut self.epochs[e];
        if epoch.phase != Phase::Decided || !epoch.covered() {
            return false;
        }
        epoch.phase = Phase::Recovered;
        epoch.recovered_at = Some(self.clock.now);
        if epoch.loss_from.is_some() {
            self.pending_loss_hold = true;
            self.hold_until = self.hold_until.max(self.clock.now + WINDOW);
        }
        if self.epochs[..self.active()]
            .iter()
            .all(|p| p.forgotten || p.phase == Phase::Recovered)
        {
            self.cap_origin = None;
            if self.pending_loss_hold {
                self.hold_until = self.hold_until.max(self.clock.now + WINDOW);
                self.pending_loss_hold = false;
            }
        }
        true
    }

    // Model a stale snapshot with a fully resolved retained prefix. Old
    // owners have been externally stopped. Keep hidden epochs for the oracle.
    fn disaster(&mut self, from: EpochId) -> bool {
        let g = self.epochs[self.active()].generation;
        if from > self.active()
            || self.epochs[from].generation != g
            || self.epochs[..from]
                .iter()
                .any(|p| !p.forgotten && p.phase != Phase::Recovered)
        {
            return false;
        }
        for epoch in &mut self.epochs[from..] {
            epoch.forgotten = true;
        }
        let members = self.epochs[self.active()].members.clone();
        self.up = [true; 4];
        self.epochs.push(Epoch::new(g + 1, 1, members, self.up));
        self.ids.clear();
        self.ids_ready = false;
        self.hold_until = self.hold_until.max(self.clock.now + WINDOW);
        self.pending_loss_hold = false;
        self.cap_origin = None;
        self.barrier = None;
        self.sampled = None;
        self.after_barrier = None;
        self.checkpoint = None;
        self.banned = [false; 4];
        self.ticks.clear();
        self.clock.reset_proof();
        true
    }

    // A stalled read returns only its contiguous available prefix.
    pub fn read(&self) -> (Vec<Entry>, bool) {
        let mut out = Vec::new();
        let mut generation = 1;
        for epoch in &self.epochs {
            if epoch.generation != generation {
                generation = epoch.generation;
                out.push(Entry::Boundary(generation));
            }
            if epoch.forgotten {
                continue;
            }
            let limit = match epoch.phase {
                Phase::Writing => epoch.committed,
                Phase::Recovered => epoch.retained(),
                _ => epoch.proven.min(epoch.retained()),
            };
            for offset in 1..=limit {
                let record = epoch
                    .stores
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| self.up[*i])
                    .find_map(|(i, store)| {
                        if epoch.phase == Phase::Recovered {
                            if offset > epoch.repair_from() && epoch.receipts[i] < offset {
                                return None;
                            }
                            store.durable(offset)
                        } else if store.dirty || store.retired {
                            (store.commit >= offset)
                                .then(|| store.durable(offset))
                                .flatten()
                        } else {
                            store.read(offset)
                        }
                    });
                let Some(record) = record else {
                    return (out, false);
                };
                out.push(Entry::Data(epoch.pos(offset), record));
            }
            if epoch.phase == Phase::Recovered {
                if let Some(first) = epoch.loss_from {
                    out.push(Entry::Loss(epoch.pos(first)));
                }
            } else if epoch.phase != Phase::Writing {
                return (out, false);
            }
        }
        (out, true)
    }

    fn rebuild(&mut self) -> bool {
        if self.ids_ready || self.cap_origin.is_some() {
            return false;
        }
        let (entries, complete) = self.read();
        if !complete {
            return false;
        }
        self.ids.clear();
        for entry in entries {
            match entry {
                Entry::Data(pos, Record { id: Some(id), .. }) => {
                    self.ids.insert(
                        id,
                        IdEntry {
                            pos,
                            accepted_at: Some(self.clock.now),
                        },
                    );
                }
                Entry::Boundary(_) => self.ids.clear(),
                _ => {}
            }
        }
        self.ids_ready = true;
        true
    }

    pub fn apply(&mut self, event: Event, step: u64) -> Outcome {
        use Event::*;
        match event {
            Wait(ms) => {
                self.clock.now += ms;
                true
            }
            SampleRelease => {
                self.sampled = self
                    .read()
                    .0
                    .into_iter()
                    .rev()
                    .find_map(|entry| match entry {
                        Entry::Data(p, _) | Entry::Loss(p) => Some(p),
                        Entry::Boundary(_) => None,
                    });
                self.sampled.is_some()
            }
            StartBarrier => {
                self.barrier = Some((self.clock.now, self.sampled.take()));
                true
            }
            FinishBarrier => {
                let Some((start, sample)) = self.barrier.take() else {
                    return Outcome::Refused;
                };
                if !self.clock.complete_barrier(start) {
                    return Outcome::Refused;
                }
                self.after_barrier = self.after_barrier.max(sample);
                true
            }
            ProposeTick(fallback) => {
                let Some(p) = self.clock.propose(fallback) else {
                    return Outcome::Refused;
                };
                self.ticks.push(p);
                true
            }
            ApplyTick(i) => {
                if !self.ticks.get(i).is_some_and(|p| self.clock.apply(*p)) {
                    return Outcome::Refused;
                }
                // The first tick beyond the barrier may include time before
                // release. Age starts at its resulting registry time.
                if let Some(p) = self.after_barrier.take()
                    && self.checkpoint.is_none_or(|(last, _)| p > last)
                {
                    self.checkpoint = Some((p, self.clock.registry));
                }
                true
            }
            Publish(e, id) => return self.publish(e, id, step),
            Crash(n) => {
                self.up[n as usize] = false;
                for epoch in &mut self.epochs {
                    epoch.stores[n as usize].crash();
                }
                true
            }
            Restart(n) => {
                if self.banned[n as usize] {
                    return Outcome::Refused;
                }
                self.up[n as usize] = true;
                true
            }
            Rotate(nodes, r) => r <= nodes.len() && self.rotate(nodes[..r].to_vec()),
            Disaster { forgotten_from } => self.disaster(forgotten_from),
            Rebuild => self.rebuild(),
            Store(e, n) => {
                if !self.allowed(e) {
                    return Outcome::Refused;
                }
                let epoch = &mut self.epochs[e];
                let store = &mut epoch.stores[n as usize];
                if epoch.forgotten || !self.up[n as usize] || !epoch.members.contains(&n) {
                    return Outcome::Refused;
                }
                let Some(&record) = epoch.log.get(store.highest_stored) else {
                    return Outcome::Refused;
                };
                if !store.append(record, self.clock.now, epoch.committed) {
                    return Outcome::Refused;
                }
                let tail = store.highest_stored;
                return Outcome::Stored(epoch.pos(tail));
            }
            Reply(e, n, offset) => {
                if self.epochs[e].forgotten || self.banned[n as usize] {
                    return Outcome::Refused;
                }
                let result = self.epochs[e].reply(n, offset);
                if let Outcome::AckThrough(pos) = result {
                    for entry in self.ids.values_mut() {
                        if entry.pos.generation == pos.generation
                            && entry.pos.epoch == pos.epoch
                            && entry.pos.offset <= pos.offset
                        {
                            entry.accepted_at.get_or_insert(self.clock.now);
                        }
                    }
                }
                return result;
            }
            Commit(e, n)
            | Flush(e, n, _)
            | ReportSync(e, n)
            | Quiesce(e, n)
            | Fence(e, n)
            | Seal(e, n, _) => {
                let epoch = &mut self.epochs[e];
                let i = n as usize;
                if epoch.forgotten || !self.up[i] || !epoch.members.contains(&n) {
                    return Outcome::Refused;
                }
                let store = &mut epoch.stores[i];
                match event {
                    Commit(..) if !store.retired && !store.fence => {
                        store.commit = store.commit.max(epoch.committed);
                        true
                    }
                    Flush(_, _, error) if !store.dirty && !store.fence => store.flush(error),
                    Quiesce(..) => store.quiesce(self.clock.now),
                    ReportSync(..) if epoch.phase != Phase::Recovered => {
                        epoch.sync_reports[i] = store.synced().min(epoch.end.unwrap_or(usize::MAX));
                        true
                    }
                    Fence(..) if epoch.phase != Phase::Writing => {
                        store.fence = true;
                        if epoch.phase == Phase::Closing {
                            epoch.phase = Phase::Fenced;
                        }
                        true
                    }
                    Seal(_, _, error) if epoch.phase != Phase::Recovered => {
                        let Some(report) = store.seal(error) else {
                            return Outcome::Refused;
                        };
                        let limit = epoch.end.unwrap_or(usize::MAX);
                        epoch.receipts[i] = epoch.receipts[i].max(report.tail.min(limit));
                        epoch.sync_reports[i] = report.tail.min(limit);
                        epoch.proven = epoch.proven.max(store.commit.min(limit));
                        true
                    }
                    _ => false,
                }
            }
            SealClean(e) => {
                !self.epochs[e].forgotten && self.epochs[e].decide(true, false) && self.finish(e)
            }
            Decide(e) => !self.epochs[e].forgotten && self.epochs[e].decide(false, false),
            Repair(e, n) => !self.epochs[e].forgotten && self.epochs[e].repair(n, self.up),
            Recover(e) => !self.epochs[e].forgotten && self.finish(e),
            Abandon {
                epoch: e,
                externally_fenced,
            } => {
                let epoch = &mut self.epochs[e];
                if !externally_fenced
                    || epoch.forgotten
                    || epoch.phase != Phase::Closing
                    || epoch.members.iter().any(|n| self.up[*n as usize])
                {
                    return Outcome::Refused;
                }
                for n in &epoch.members {
                    self.banned[*n as usize] = true;
                }
                epoch.end = Some(0);
                epoch.loss_from = Some(1);
                epoch.phase = Phase::Decided;
                self.finish(e)
            }
            ForceEnd(e) => {
                let epoch = &mut self.epochs[e];
                if epoch.forgotten {
                    return Outcome::Refused;
                }
                if matches!(epoch.phase, Phase::Decided | Phase::Recovered) {
                    let repair_from = epoch.repair_from();
                    let is_recovered = epoch.phase == Phase::Recovered;
                    let missing = (1..=epoch.retained()).find(|&offset| {
                        !epoch.stores.iter().enumerate().any(|(i, s)| {
                            self.up[i]
                                && (!is_recovered
                                    || offset <= repair_from
                                    || epoch.receipts[i] >= offset)
                                && s.durable(offset).is_some()
                        })
                    });
                    let Some(offset) = missing else {
                        return Outcome::Refused;
                    };
                    epoch.loss_from = Some(offset);
                    if is_recovered {
                        let generation = epoch.generation;
                        let num = epoch.number;
                        self.ids.retain(|_, entry| {
                            !(entry.pos.generation == generation
                                && entry.pos.epoch == num
                                && entry.pos.offset >= offset)
                        });
                        self.hold_until = self.hold_until.max(self.clock.now + WINDOW);
                    }
                    true
                } else {
                    epoch.decide(false, true)
                }
            }
        }
        .into()
    }
}
