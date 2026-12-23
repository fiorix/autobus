use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use crate::model::{Entry, Epoch, Event, Model, Outcome, Phase, Position, Record, WINDOW};
use crate::registry::Node;

#[derive(Default)]
struct History {
    // Client and transport observations survive simulated machine failures.
    issued: BTreeMap<Position, Record>,
    stores: BTreeMap<Position, BTreeSet<Node>>,
    acks: BTreeMap<Position, u64>,
    accepted: BTreeMap<Position, u64>,
    ends: BTreeMap<(usize, usize), usize>,
    recovered: BTreeSet<(usize, usize)>,
    losses: BTreeMap<Position, Option<usize>>,
    pending_loss: bool,
    id_blocked_until: u64,
    order_floor: BTreeMap<Position, Position>,
    succeeded_floor: Option<Position>,
    first_released: BTreeMap<Position, u64>,
    last_estimate: u64,
}

macro_rules! ensure {
    ($test:expr, $($arg:tt)*) => {
        if !($test) { return Err(format!($($arg)*)); }
    };
}

impl History {
    fn accept(&mut self, p: Position, now: u64) -> Result<(), String> {
        if self.accepted.contains_key(&p) {
            return Ok(());
        }
        if let Some(before) = self.order_floor.get(&p) {
            ensure!(
                *before < p,
                "order inversion: {before:?} succeeded before {p:?} was invoked"
            );
        }
        if let Some(id) = self.issued[&p].id {
            for (other, start) in &self.accepted {
                ensure!(
                    now - start >= WINDOW || self.issued[other].id != Some(id),
                    "ID {id} accepted twice at {other:?} and {p:?}"
                );
            }
        }
        self.accepted.insert(p, now);
        Ok(())
    }

    fn check_losses(&mut self, m: &Model, epoch: &Epoch, releasing: bool) -> Result<(), String> {
        for (&start, &last) in &epoch.losses {
            let first = epoch.pos(start);
            if let Some(prior) = self.losses.get(&first) {
                ensure!(*prior == last, "changed loss at {first:?}");
                continue;
            }
            ensure!(
                epoch.stopped,
                "loss released before sequencer stop at {first:?}"
            );
            if let Some(end) = last {
                ensure!(
                    start <= end && end <= epoch.limit(),
                    "invalid gap at {first:?}"
                );
                if !releasing {
                    for i in start..=end {
                        ensure!(
                            !epoch.stores.iter().enumerate().any(|(n, s)| {
                                m.up[n]
                                    && (i <= epoch.repair_from() || epoch.receipts[n] >= i)
                                    && s.durable(i).is_some()
                            }),
                            "loss hides surviving data at {:?}",
                            epoch.pos(i)
                        );
                    }
                }
            } else {
                ensure!(
                    start == epoch.limit() + 1,
                    "invalid unknown tail at {first:?}"
                );
            }
            self.losses.insert(first, last);
            self.pending_loss = true;
            self.id_blocked_until = m.clock.now + WINDOW;
        }
        Ok(())
    }

    fn observe(
        &mut self,
        m: &Model,
        step: u64,
        event: Event,
        outcome: Outcome,
    ) -> Result<(), String> {
        let now = m.clock.now;
        ensure!(
            self.last_estimate <= m.clock.estimate(),
            "block clock regressed"
        );
        self.last_estimate = m.clock.estimate();
        ensure!(
            m.clock.registry <= now,
            "registry ran ahead of monotonic time"
        );
        match (event, outcome) {
            (Event::Publish(_, id), Outcome::Assigned(p)) => {
                ensure!(
                    self.issued.insert(p, Record { op: step, id }).is_none(),
                    "position reused: {p:?}"
                );
                if let Some(last) = self.succeeded_floor {
                    self.order_floor.insert(p, last);
                }
                if let Some(key) = id {
                    ensure!(
                        now >= self.id_blocked_until
                            && m.epochs[..m.active()]
                                .iter()
                                .all(|e| e.phase == Phase::Recovered || e.forgotten),
                        "ID {key} admitted during recovery"
                    );
                }
            }
            (Event::Store(e, n), Outcome::Stored(p)) => {
                ensure!(
                    m.epochs[e].members.contains(&n) && !m.epochs[e].stores[n as usize].fence,
                    "store after fence or on nonmember: {n:?} {p:?}"
                );
                self.stores.entry(p).or_default().insert(n);
            }
            (Event::Reply(e, ..), Outcome::AckThrough(p)) => {
                let epoch = &m.epochs[e];
                ensure!(
                    !epoch.stopped && epoch.generation == m.epochs[m.active()].generation,
                    "ack from retired sequencer at {p:?}"
                );
                for i in 1..=p.offset {
                    let pos = epoch.pos(i);
                    ensure!(
                        self.stores
                            .get(&pos)
                            .is_some_and(|s| epoch.members.iter().all(|n| s.contains(n))),
                        "ack without write-all: {pos:?}"
                    );
                    self.acks.entry(pos).or_insert(step);
                    self.succeeded_floor =
                        Some(self.succeeded_floor.map_or(pos, |last| last.max(pos)));
                    self.accept(pos, now)?;
                }
            }
            (Event::Publish(_, Some(id)), Outcome::Duplicate(p)) => {
                // A duplicate attests to acceptance. A simultaneous read can
                // still stall while all stores are offline.
                ensure!(
                    self.accepted.contains_key(&p)
                        && self.issued[&p].id == Some(id)
                        && now >= self.id_blocked_until
                        && m.epochs[..m.active()]
                            .iter()
                            .all(|e| e.phase == Phase::Recovered || e.forgotten),
                    "unverified duplicate for {id} at {p:?}"
                );
                self.succeeded_floor = Some(self.succeeded_floor.map_or(p, |last| last.max(p)));
            }
            (Event::Publish(_, Some(id)), Outcome::Joined(p)) => {
                ensure!(
                    self.issued[&p].id == Some(id)
                        && !self.accepted.contains_key(&p)
                        && now >= self.id_blocked_until,
                    "joined wrong pending request: {p:?}"
                );
            }
            (Event::Disaster { .. }, Outcome::Applied) => {
                self.pending_loss = false;
                self.id_blocked_until = now + WINDOW;
            }
            _ => {}
        }

        for epoch in &m.epochs {
            if epoch.forgotten {
                continue;
            }
            let key = (epoch.generation, epoch.number);
            if let Some(end) = epoch.end {
                ensure!(
                    *self.ends.entry(key).or_insert(end) == end,
                    "end changed: {key:?}"
                );
            }
            let releasing = epoch.phase == Phase::Recovered && self.recovered.insert(key);
            if epoch.phase == Phase::Recovered {
                self.check_losses(m, epoch, releasing)?;
            }
            for (offset, record) in epoch.log.iter().enumerate() {
                let pos = epoch.pos(offset + 1);
                ensure!(
                    self.issued.get(&pos) == Some(record),
                    "unexpected sequencer data: {pos:?}"
                );
                for s in &epoch.stores {
                    for copy in [s.read(pos.offset), s.durable(pos.offset)]
                        .into_iter()
                        .flatten()
                    {
                        ensure!(copy == *record, "replica conflict at {pos:?}");
                    }
                }
                if epoch.phase != Phase::Recovered {
                    continue;
                }
                if pos.offset > epoch.limit() || epoch.lost(pos.offset) {
                    ensure!(
                        !self.acks.contains_key(&pos) || epoch.lost(pos.offset),
                        "silently discarded ack: {pos:?}"
                    );
                    continue;
                }
                let evidence = epoch
                    .members
                    .iter()
                    .all(|n| epoch.sync_reports[*n as usize] >= pos.offset);
                if !evidence || pos.offset > epoch.proven {
                    let copies = epoch
                        .stores
                        .iter()
                        .enumerate()
                        .filter(|(i, s)| {
                            (!releasing || m.up[*i])
                                && epoch.receipts[*i] >= pos.offset
                                && s.durable(pos.offset) == Some(*record)
                        })
                        .count();
                    ensure!(
                        copies >= epoch.members.len(),
                        "insufficient repair at {pos:?}: {copies} copies"
                    );
                }
                self.accept(pos, now)?;
            }
        }
        if self.pending_loss
            && m.epochs[..m.active()]
                .iter()
                .all(|p| p.forgotten || self.recovered.contains(&(p.generation, p.number)))
        {
            self.id_blocked_until = now + WINDOW;
            self.pending_loss = false;
        }
        ensure!(
            m.hold_until >= self.id_blocked_until,
            "loss hold ends before {}",
            self.id_blocked_until
        );
        self.check_reads(m)
    }

    fn check_reads(&mut self, m: &Model) -> Result<(), String> {
        let (entries, complete) = m.read();
        let mut expected = Vec::new();
        let mut generation = 1;
        'epochs: for e in &m.epochs {
            if generation != e.generation {
                generation = e.generation;
                expected.push(Entry::Boundary(generation));
            }
            if e.forgotten {
                continue;
            }
            let limit = match e.phase {
                Phase::Writing => e.committed,
                Phase::Recovered => e.limit(),
                _ => e.proven.min(e.limit()),
            };
            let repair_from = e.repair_from();
            for i in 1..=limit {
                let p = e.pos(i);
                if let Some(&last) = self.losses.get(&p) {
                    expected.push(Entry::Loss(p, last));
                }
                if e.lost(i) {
                    if e.phase != Phase::Recovered {
                        break 'epochs;
                    }
                    continue;
                }
                let rec = self.issued[&p];
                expected.push(Entry::Data(p, rec));
                for (node_idx, store) in e.stores.iter().enumerate() {
                    if !m.up[node_idx] {
                        continue;
                    }
                    if e.phase == Phase::Recovered {
                        if i > repair_from && e.receipts[node_idx] >= i {
                            ensure!(
                                store.durable(i) == Some(rec),
                                "authoritative store {node_idx} missing repaired {p:?}"
                            );
                        } else if let Some(got) = store.durable(i) {
                            ensure!(got == rec, "durable mismatch on store {node_idx} at {p:?}");
                        }
                    } else if store.dirty || store.retired {
                        if store.retired {
                            ensure!(
                                store.commit <= store.synced(),
                                "retired store {node_idx} commit exceeds durable tail"
                            );
                        }
                        if store.commit >= i
                            && let Some(got) = store.durable(i)
                        {
                            ensure!(
                                got == rec,
                                "dirty read mismatch on store {node_idx} at {p:?}"
                            );
                        }
                    } else if let Some(got) = store.read(i) {
                        ensure!(
                            got == rec,
                            "live read mismatch on store {node_idx} at {p:?}"
                        );
                    }
                }
            }
            if e.phase != Phase::Recovered {
                break;
            }
            if let Some(&last) = self.losses.get(&e.pos(limit + 1)) {
                expected.push(Entry::Loss(e.pos(limit + 1), last));
            }
        }
        ensure!(
            expected.starts_with(&entries),
            "read passed an unresolved end or skipped data: {entries:?}"
        );
        for p in entries.iter().filter_map(Entry::watermark) {
            self.first_released.entry(p).or_insert(m.clock.now);
        }
        if let Some((cp_pos, cp_reg)) = m.checkpoint {
            let released_at = self
                .first_released
                .get(&cp_pos)
                .copied()
                .ok_or_else(|| format!("release checkpoint before release: {cp_pos:?}"))?;
            ensure!(
                m.clock.registry >= cp_reg,
                "registry clock regressed past checkpoint"
            );
            ensure!(
                m.clock.registry - cp_reg <= m.clock.now - released_at,
                "release checkpoint aged faster than monotonic time for {cp_pos:?}"
            );
        }
        if complete {
            ensure!(entries == expected, "read claimed completion before tip");
            for p in self.acks.keys() {
                ensure!(
                    entries.iter().any(|entry| match entry {
                        Entry::Data(q, _) => q == p,
                        Entry::Loss(q, last) =>
                            q.generation == p.generation
                                && q.epoch == p.epoch
                                && q.offset <= p.offset
                                && last.is_none_or(|end| p.offset <= end),
                        Entry::Boundary(g) => *g > p.generation,
                    }),
                    "complete read skipped ack: {p:?}"
                );
            }
        }
        Ok(())
    }
}

pub(crate) struct Run {
    pub model: Model,
    history: History,
    trace: Vec<(u64, Event, Outcome)>,
}

impl Run {
    pub fn new(model: Model) -> Self {
        Self {
            model,
            history: History::default(),
            trace: Vec::new(),
        }
    }

    pub fn step(&mut self, event: Event) -> Result<Outcome, String> {
        let step = self.trace.len() as u64 + 1;
        let outcome = self.model.apply(event, step);
        self.trace.push((self.model.clock.now, event, outcome));
        self.history
            .observe(&self.model, step, event, outcome)
            .map_err(|reason| format!("{reason}\n{}", self.trace()))?;
        Ok(outcome)
    }

    pub fn trace(&self) -> String {
        let mut out = String::new();
        for (i, (ms, event, outcome)) in self.trace.iter().enumerate() {
            let _ = writeln!(out, "{:3} {ms:6}ms {event:?} -> {outcome:?}", i + 1);
        }
        out
    }

    pub fn stats(&self) -> (usize, usize, usize) {
        (
            self.trace.len(),
            self.history.acks.len(),
            self.history.accepted.len(),
        )
    }
}
