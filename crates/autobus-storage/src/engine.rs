use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{self, ErrorKind};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::disk::StoreWork;
use autobus_core::hash::shard_of;
use autobus_core::id::{EpochKey, GenerationId, Incarnation, Member, NodeId, Offset, Slot};
use autobus_core::ingress::MAX_MSG_ID_BYTES;
use autobus_core::metrics::Page;
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, intersect, union, without};
use autobus_core::registry::{FenceReceipt, RepairReceipt, TailReport, Trimmed};
use autobus_core::store::*;
use autobus_core::time::MonoTime;

use crate::batch::Batch;
use crate::blocks::{Blocks, Part, Placed};
use crate::check::{self, Checked, Checks};
use crate::count::{self, Count};
use crate::inspect::check_node;
use crate::io::{AlignedBuf, Device, finish, invalid};
use crate::journal::{self, Entry, Journal, Status};
use crate::kept::Kept;
use crate::numbers::{Failed, Moment, Numbers, Shed, Timed};
use crate::partition::{self, Flush};
use crate::pins::{PinUsage, Pins};
use crate::read::{self, Broken, Collector, Purpose, Scan};
use crate::recent::Recent;
use crate::trim::{Floors, Held, above, part_above, shared};
use crate::worker::{Driver, Installation, Job, Look, Manual, Output, Writer};
use crate::{Config, Memory, Worker, block};

type Result<T> = std::result::Result<T, StoreError>;

// What a page may need of a long epoch is not known before it is read: the
// records of a queue can be anywhere in there. So it gets this many blocks,
// and more if it comes to their end. Few, in the tests, so that they do.
const PAGE_BLOCKS: usize = if cfg!(test) { 2 } else { 512 };

// The same for one answer to a count. It ends there, and the caller goes on.
const COUNT_BLOCKS: usize = if cfg!(test) { 3 } else { 4096 };

// How many records that are not written yet are counted for one answer. That
// is done between two appends.
const COUNT_RECORDS: usize = if cfg!(test) { 3 } else { 4096 };

struct Epoch {
    member: Member,
    tail: Offset,
    durable: Offset,
    committed: Offset,
    // Everything through here is trimmed.
    floor: Offset,
    // The size of the records from the floor to `durable`. What is trimmed
    // can still be in it, as nobody reads it to find out.
    durable_bytes: u64,
    // With the size of the records.
    beyond: Vec<(OffsetRange, u64)>,
    unavailable: Vec<OffsetRange>,
    // Whether it is never reported as clean again in this boot. Whoever puts
    // the reports together counts on that.
    dirty: bool,
    // Whether it can have lost records that it accepted, so that it takes no
    // more of them. It is dirty then too, and damage alone is no reason.
    failed: bool,
    // What of `durable` and `beyond` does not read any more. It was synced,
    // and those who heard of that are not told otherwise before the end. What
    // comes behind it is as good as ever.
    damage: Vec<OffsetRange>,
    open: bool,
    opening: bool,
    // All who wait for the fence that is being synced. Without them there is
    // none on its way.
    fencing: Vec<Ticket>,
    fence: Option<FenceReceipt>,
    sealed: Option<TailReport>,
    last: MonoTime,
    // Of the last record. None before it has a later one.
    timestamp: u64,
}

impl Epoch {
    fn new(member: Member) -> Self {
        Self {
            member,
            tail: Offset::ZERO,
            durable: Offset::ZERO,
            committed: Offset::ZERO,
            floor: Offset::ZERO,
            durable_bytes: 0,
            beyond: vec![],
            unavailable: vec![],
            dirty: false,
            failed: false,
            damage: vec![],
            open: false,
            opening: false,
            fencing: vec![],
            fence: None,
            sealed: None,
            last: MonoTime::ZERO,
            timestamp: 0,
        }
    }
    // What there is, as a start would find it. Only the size can be more, as
    // nobody reads the records around the damage to add them up.
    fn report(&self) -> TailReport {
        let good = self.synced().flat_map(|(range, bytes)| {
            let good = without(&[range], &self.damage).into_iter();
            good.map(move |range| (range, bytes))
        });
        let held = Held::above(self.floor, good);
        let lost = self.unavailable.iter().chain(&self.damage);
        TailReport {
            clean: !self.dirty && self.tail == self.durable,
            floor: self.floor,
            tail: held.through,
            unavailable: union(lost.copied().collect()),
            committed: self.committed,
            retained_bytes: held.bytes,
            newest_ms: match held.through == self.floor && held.beyond.is_empty() {
                true => 0,
                false => self.timestamp,
            },
            beyond: held.beyond.into_iter().map(|(range, _)| range).collect(),
        }
    }

    // Whether what `report` says is here still is, as far as anybody knows.
    fn stands(&self, report: &TailReport) -> bool {
        let is_told = |bad: &OffsetRange| {
            bad.first() <= report.tail
                || report
                    .beyond
                    .iter()
                    .any(|of| intersect(*of, *bad).is_some())
        };
        !self.damage.iter().any(is_told)
    }

    // What was on the disk of the blocks of the member, damaged or not.
    fn synced(&self) -> impl Iterator<Item = (OffsetRange, u64)> {
        let own = OffsetRange::after(self.floor, self.durable);
        let own = own.map(|own| (own, self.durable_bytes));
        own.into_iter().chain(self.beyond.iter().copied())
    }

    // Takes back what is said of `bad`. That is only of the blocks of the
    // member, and never of copies.
    fn lose(&mut self, bad: OffsetRange) {
        let synced: Vec<_> = self.synced().map(|(range, _)| range).collect();
        let lost = shared(&[bad], &synced);
        if !lost.is_empty() {
            self.dirty = true;
            self.damage.extend(lost);
            self.damage = union(std::mem::take(&mut self.damage));
            self.sealed = None;
        }
    }

    fn fail(&mut self) {
        self.dirty = true;
        self.failed = true;
    }

    fn hold(&mut self, held: Held) {
        self.durable = held.through;
        self.durable_bytes = held.bytes;
        self.beyond = held.beyond;
    }

    // Everything through `floor` is trimmed. It counts neither as held nor
    // as damaged from now on, and what lies behind a hole in it follows on.
    fn raise(&mut self, floor: Offset) {
        if floor <= self.floor {
            return;
        }
        // All that is trimmed was on the disk of every member. One that
        // knows of less has lost something.
        if self.tail < floor {
            self.fail();
        }
        let synced: Vec<_> = self.synced().collect();
        self.floor = floor;
        self.committed = self.committed.max(floor);
        self.damage = above(floor, &self.damage);
        self.unavailable = above(floor, &self.unavailable);
        self.hold(Held::above(floor, synced));
        self.sealed = None;
    }
}

// The first of what two stretches name, with both where they touch.
fn first_of(one: OffsetRange, other: OffsetRange) -> OffsetRange {
    union(vec![one, other])[0]
}

enum AfterRead {
    Page(EpochKey, OffsetRange, MonoTime),
    Compare(Append, Offset),
    Verify(RepairReceipt),
}

#[derive(Clone, Copy)]
enum Missing {
    Epoch(EpochKey),
    Copy(EpochKey),
}

enum Barrier {
    Flush(Ticket),
    Seal(Ticket, Member),
    Shutdown(Ticket),
}

impl Barrier {
    // Who waits for the report of which member, if that is what this is.
    fn seal(&self) -> Option<(Ticket, Member)> {
        #[cfg(test)]
        LOOKS.with(|looks| looks.set(looks.get() + 1));
        match self {
            Self::Seal(ticket, member) => Some((*ticket, *member)),
            Self::Flush(_) | Self::Shutdown(_) => None,
        }
    }
}

#[cfg(test)]
thread_local! {
    static LOOKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How often this thread has looked for those who wait for a report, since the
/// last call.
#[cfg(test)]
pub(crate) fn looks() -> usize {
    LOOKS.take()
}

type Change = (Entry, Option<Ticket>);

enum Active {
    Journal(Vec<Change>),
    Flush(Writing, Vec<Barrier>),
    // With what was found damaged of the epoch since it began.
    Install(Ticket, RepairReceipt, Vec<OffsetRange>),
    Capacity,
}

// The records that are on their way to the disk.
struct Writing {
    batch: Arc<Batch>,
    // When the first of them came, and when they were sent.
    buffered_at: MonoTime,
    since: MonoTime,
}

/// Single-owner local store. Poll after submitting operations and after
/// each wakeup. Apply the startup report before accepting traffic.
pub struct Store {
    cfg: Config,
    d: Device,
    driver: Box<dyn Driver>,
    startup: Startup,
    expected_node: Option<NodeId>,
    // The generations in which the store ran before the one of its last boot.
    left: BTreeSet<GenerationId>,
    boot: Option<Incarnation>,
    starting: bool,
    draining: bool,
    shutdown: bool,
    halted: bool,
    full: bool,
    ticket: u64,
    events: VecDeque<StoreEvent>,
    epochs: BTreeMap<EpochKey, Epoch>,
    // What was missing the last time that anybody looked.
    missing: Option<Missing>,
    // Of the state from which the floors are.
    trimmed_at: Slot,
    // Files on their way out, one at a time, those that would not go, and
    // those that are gone.
    leaving: VecDeque<u64>,
    stuck: Vec<u64>,
    gone: Vec<u64>,
    changes: Vec<Change>,
    // Checks whose stretch was found damaged after they had read it. They
    // read on elsewhere, or their receipt waits for its sync.
    refuted: BTreeMap<Ticket, OffsetRange>,
    checks: Checks,
    installing: Option<(Ticket, Box<Installation>)>,
    copies: BTreeMap<EpochKey, Slot>,
    // What is on record of them and was not found, or went bad since.
    lost: BTreeMap<EpochKey, Vec<OffsetRange>>,
    kept: Kept,
    active: Option<Active>,
    barriers: Vec<Barrier>,
    reads: BTreeMap<Ticket, AfterRead>,
    // The count that is under way, and until when it is wanted.
    counting: Option<(Ticket, MonoTime)>,
    buffer: Batch,
    recent: Recent,
    blocks: Blocks,
    pins: Pins,
    swap: bool,
    now: MonoTime,
    estimate: u64,
    estimate_at: MonoTime,
    buffered_at: MonoTime,
    probe_at: MonoTime,
    look_at: MonoTime,
    numbers: Numbers,
}

impl Memory {
    /// Initializes an empty image or verifies and reopens a previous one.
    pub fn open(&self, config: Config) -> io::Result<Store> {
        self.open_on(config, Device(Arc::new(self.clone())))
    }

    pub(crate) fn open_on(&self, config: Config, d: Device) -> io::Result<Store> {
        let guard = self.lock_dir()?;
        let config = config.fit(&d)?;
        if self.bytes("meta.journal").is_none() {
            if !d.partitions()?.is_empty()
                || self.bytes("meta.checkpoint").is_some()
                || self.bytes("meta.head").is_some()
            {
                return Err(invalid("missing meta.journal"));
            }
            Journal::init(&d)?;
        }
        Store::open(d, config, None, |writer| {
            Ok(Box::new(Manual::new(writer, guard)))
        })
    }
}

impl Store {
    pub(crate) fn open(
        d: Device,
        cfg: Config,
        expected_node: Option<NodeId>,
        start: impl FnOnce(Writer) -> io::Result<Box<dyn Driver>>,
    ) -> io::Result<Self> {
        let cfg = cfg.fit(&d)?;
        // Whatever another version wrote has to stay as it is. So all that
        // tells of one comes before the first write.
        let found = journal::scan(d.reads())?;
        check_node(&found.state, expected_node)?;
        let heads = partition::heads(d.reads(), &found.state)?;
        let mut journal = Journal::recover(&d, found, cfg.checkpoint_bytes)?;
        let recovery = partition::recover(&d, cfg.clone(), &mut journal, heads)?;
        let mut epochs = BTreeMap::new();
        for s in &recovery.startup.epochs {
            let saved = &journal.state.epochs[&s.key];
            let coverage = &recovery.coverage[&s.key];
            let mut e = Epoch::new(saved.member);
            e.floor = s.floor;
            e.tail = s.durable;
            e.hold(coverage.held(s.floor));
            e.timestamp = coverage.newest_ms;
            e.committed = saved.committed.max(coverage.commit).max(s.floor);
            e.unavailable = s.unavailable.clone();
            if !s.clean {
                e.fail();
            }
            e.fence = saved.fence;
            if let Status::Sealed(report) = &saved.status
                && *report == e.report()
            {
                e.sealed = Some(report.clone());
            }
            epochs.insert(s.key, e);
        }
        let floors = journal.state.floors.clone();
        let left = journal.state.left.clone();
        let full = recovery.startup.full;
        // Nobody needs those that could not be removed.
        let mut found: Vec<_> = recovery.allocations.keys().copied().collect();
        found.retain(|part| !recovery.left.contains(part));
        let checks = Checks::new(found);
        let driver = start(Writer {
            device: d.clone(),
            journal,
            files: recovery.files,
            full,
        })?;
        let mut store = Self {
            cfg,
            d,
            driver,
            copies: recovery
                .startup
                .copies
                .iter()
                .map(|c| (c.key, c.decided_at))
                .collect(),
            lost: recovery.lost,
            kept: recovery.kept,
            installing: None,
            startup: recovery.startup,
            expected_node,
            left,
            boot: None,
            starting: false,
            draining: false,
            shutdown: false,
            halted: false,
            full,
            ticket: 0,
            events: VecDeque::new(),
            epochs,
            missing: None,
            trimmed_at: Slot::default(),
            leaving: VecDeque::new(),
            stuck: Vec::new(),
            gone: Vec::new(),
            refuted: BTreeMap::new(),
            checks,
            changes: Vec::new(),
            active: None,
            barriers: Vec::new(),
            reads: BTreeMap::new(),
            counting: None,
            buffer: Batch::default(),
            recent: Recent::default(),
            blocks: recovery.blocks,
            pins: Pins::new(recovery.allocations, recovery.headroom, floors),
            swap: false,
            now: MonoTime::ZERO,
            estimate: recovery.estimate,
            estimate_at: MonoTime::ZERO,
            buffered_at: MonoTime::ZERO,
            probe_at: MonoTime::ZERO,
            look_at: MonoTime::ZERO,
            numbers: Numbers::default(),
        };
        store.pins.look(&store.cfg);
        for (part, offset) in recovery.damaged {
            store.numbers.damage(part, offset);
        }
        store.leave(recovery.left);
        Ok(store)
    }

    /// Whether a fatal writer or journal error stopped all submissions.
    /// The event stream reports this once as its final event.
    pub fn is_halted(&self) -> bool {
        self.halted
    }

    /// Allocation and growth held by recovery and outstanding readers.
    pub fn pin_usage(&self) -> PinUsage {
        self.pins.usage(&self.cfg)
    }

    /// Replace all recovery pins and capped successors from one applied
    /// registry view. Refresh before serving after boot, even if the set
    /// is empty, and whenever either set changes.
    pub fn set_pins(
        &mut self,
        applied: Slot,
        unresolved: Vec<EpochKey>,
        capped: Vec<EpochKey>,
    ) -> Result<()> {
        let boot = self.boot.ok_or(StoreError::Stale)?;
        if self.halted || self.shutdown || applied < boot.boot_slot {
            return Err(StoreError::Stale);
        }
        if unresolved
            .iter()
            .chain(&capped)
            .any(|key| key.shard.0 >= self.cfg.shards)
        {
            return Err(StoreError::Invalid);
        }
        self.pins.replace(applied, unresolved, capped)?;
        let writing = match &self.active {
            Some(Active::Flush(writing, _)) => Some(&*writing.batch),
            _ => None,
        };
        self.pins.rebuild(&self.buffer, writing, &self.cfg);
        Ok(())
    }

    fn set_floors(&mut self, applied: Slot, floors: Vec<Floor>) -> Result<()> {
        if self.boot.is_none_or(|boot| applied < boot.boot_slot) {
            return Err(StoreError::Stale);
        }
        if floors.iter().any(|f| f.key.shard.0 >= self.cfg.shards) {
            return Err(StoreError::Invalid);
        }
        self.trimmed_at = self.trimmed_at.max(applied);
        for Floor { key, trimmed } in floors {
            let floor = match trimmed {
                Trimmed::Nothing => Offset::ZERO,
                Trimmed::Through(offset) => offset,
                Trimmed::Whole => Offset::MAX,
            };
            // Nobody asks any more what is here of one that is trimmed whole.
            if self.pins.rise(key, floor) {
                self.blocks.trim(key, floor);
                self.kept.trim(key, floor);
                if floor != Offset::MAX
                    && let Some(e) = self.epochs.get_mut(&key)
                {
                    e.raise(floor);
                }
            }
        }
        Ok(())
    }

    fn floor(&self, key: EpochKey) -> Offset {
        self.pins.floors.of(key)
    }

    fn untrimmed(&self, key: EpochKey, range: OffsetRange) -> Result<()> {
        let floor = self.floor(key);
        if range.first() <= floor {
            return Err(StoreError::Trimmed { floor });
        }
        Ok(())
    }

    // Nothing brings an epoch back that is trimmed whole.
    fn retained(&self, key: EpochKey) -> Result<()> {
        match self.floor(key) {
            Offset::MAX => Err(StoreError::Trimmed { floor: Offset::MAX }),
            _ => Ok(()),
        }
    }

    // What `error` says of what is trimmed by now is left out.
    fn cut(&self, key: EpochKey, error: StoreError) -> StoreError {
        let floor = self.floor(key);
        let above = |range| part_above(floor, range).ok_or(StoreError::Trimmed { floor });
        match error {
            StoreError::Corrupt(range) => above(range).map_or_else(|e| e, StoreError::Corrupt),
            StoreError::Unavailable(range) => {
                above(range).map_or_else(|e| e, StoreError::Unavailable)
            }
            other => other,
        }
    }

    /// Gives one simulated worker a turn through at most one IO operation.
    /// Poll to consume the result and schedule dependent work. Returns
    /// false for an idle slot or a threaded store.
    pub fn step(&mut self, worker: Worker) -> bool {
        self.dispatch();
        self.driver.step(worker)
    }

    fn tell(&mut self, now: MonoTime) {
        self.now = self.now.max(now);
        self.numbers.date(self.now);
    }

    fn moment(&self) -> Moment {
        // Those that are on their way came before all that are still here.
        let oldest = match &self.active {
            Some(Active::Flush(writing, _)) => Some(writing.buffered_at),
            _ => (!self.buffer.is_empty()).then_some(self.buffered_at),
        };
        let (journal, flush, copy) = match &self.active {
            Some(Active::Journal(changes)) => (changes.len(), 0, false),
            Some(Active::Flush(_, waiters)) => (0, 1 + waiters.len(), false),
            Some(Active::Install(..)) => (0, 0, true),
            Some(Active::Capacity) | None => (0, 0, false),
        };
        let is_due = self.is_due() && !self.buffer.is_empty();
        let writing = self.writing().map_or(0, |batch| batch.bytes);
        // Blocks can be larger than those that are written now.
        let allocated = |len| AlignedBuf::allocated(len, self.d.alignment());
        let slots = self.cfg.cold_slots * allocated(crate::MAX_BLOCK);
        let piece = match self.cfg.check_pct {
            0 => 0,
            _ => allocated(check::PIECE),
        };
        let recent = self.recent.bytes() + self.driver.unfreed();
        let waiting = [
            ("journal", self.changes.len() + journal),
            ("flush", self.barriers.len() + usize::from(is_due) + flush),
            ("read", self.reads.len()),
            ("count", usize::from(self.counting.is_some())),
            ("copy", usize::from(copy || self.installing.is_some())),
            ("removal", self.leaving.len()),
        ];
        let memory = [
            (
                "append",
                self.buffer.bytes + writing,
                2 * self.cfg.buffer_bytes,
            ),
            ("recent", recent, self.cfg.tail_bytes),
            ("read", self.driver.read_memory(), slots + piece),
        ];
        Moment {
            syncs: self.d.syncs(),
            unsynced: oldest.map_or(Duration::ZERO, |at| self.now.saturating_since(at)),
            waiting: waiting.map(|(kind, count)| (kind, count as u64)),
            memory: memory.map(|(pool, used, limit)| (pool, used as u64, limit as u64)),
            disk: self.pins.space(),
            is_full: self.full,
            stuck: self.stuck.len() as u64,
        }
    }

    // Whether what is in the buffer is to be written now.
    fn is_due(&self) -> bool {
        self.swap || !self.barriers.is_empty()
    }

    fn ticket(&mut self) -> Ticket {
        self.ticket = self.ticket.wrapping_add(1);
        Ticket(self.ticket)
    }
    fn complete(&mut self, ticket: Ticket, result: Result<StoreReply>) {
        self.numbers.answered(ticket, result.as_ref().err());
        self.events
            .push_back(StoreEvent::Complete { ticket, result });
    }

    fn member(&self, m: Member) -> Result<Option<&Epoch>> {
        let b = self.boot.ok_or(StoreError::Stale)?;
        if m.replica.node != b.node
            || m.replica.generation != m.key.generation
            || m.sequencer.generation != m.key.generation
            || m.key.shard.0 >= self.cfg.shards
            // The slots go on from one generation to the next. Historical
            // assignments are checked against the stored member below.
            // Append and Commit require this exact boot.
            || m.replica.boot_slot > b.boot_slot
        {
            return Err(StoreError::Stale);
        }
        // One that is trimmed whole can be forgotten while a copy of it is
        // still on its way to the disk.
        self.retained(m.key)?;
        let e = self.epochs.get(&m.key);
        if e.is_none()
            && (self.copies.contains_key(&m.key)
                || self
                    .installing
                    .as_ref()
                    .is_some_and(|(_, job)| job.request.key == m.key)
                || matches!(&self.active, Some(Active::Install(_, r, _)) if r.key == m.key))
        {
            return Err(StoreError::Stale);
        }
        if e.is_some_and(|e| e.member != m) {
            return Err(StoreError::Stale);
        }
        Ok(e)
    }

    fn writable(&self, m: Member) -> Result<(Offset, u64)> {
        let epoch = self.member(m)?;
        if epoch.is_some_and(|e| e.fence.is_some() || !e.fencing.is_empty()) {
            return Err(StoreError::Fenced);
        }
        if self.draining || Some(m.replica) != self.boot {
            return Err(StoreError::Stale);
        }
        if self.full {
            return Err(StoreError::Full);
        }
        if let Some(e) = epoch {
            if e.failed {
                return Err(StoreError::Dirty);
            }
            if e.opening {
                return Err(StoreError::Busy);
            }
            return Ok((e.tail, e.timestamp));
        }
        // Something was written in this boot, and nothing here knows of it.
        if self.floor(m.key) != Offset::ZERO {
            return Err(StoreError::Dirty);
        }
        Ok((Offset::ZERO, 0))
    }

    fn append(&mut self, mut a: Append, ticket: Ticket) -> Result<Started> {
        let (tail, _) = self.writable(a.member)?;
        let first = a
            .records
            .first()
            .ok_or(StoreError::Invalid)?
            .position()
            .offset();
        if first.get() > tail.get() + 1 {
            return Err(StoreError::Hole {
                expected: tail.next().expect("a larger offset exists"),
            });
        }
        let mut new_bytes = 0usize;
        for (i, r) in a.records.iter().enumerate() {
            let key = a.member.key;
            if r.position().epoch_key(key.shard) != key
                || shard_of(r.queue(), self.cfg.shards) != key.shard
                || first.get() + i as u64 != r.position().offset().get()
                || r.headers().len() + r.payload().len() > self.cfg.max_payload as usize
                || r.msg_id().is_some_and(|id| id.len() > MAX_MSG_ID_BYTES)
                || (i != 0 && r.timestamp_ms() < a.records[i - 1].timestamp_ms())
            {
                return Err(StoreError::Invalid);
            }
            if r.position().offset() > tail {
                new_bytes = new_bytes.saturating_add(block::charge(r));
            }
        }
        if new_bytes > self.cfg.buffer_bytes {
            return Err(StoreError::Invalid);
        }
        let floor = self.floor(a.member.key);
        let n = a
            .records
            .partition_point(|r| r.position().offset() <= floor);
        if n == a.records.len() {
            return Err(StoreError::Trimmed { floor });
        }
        // There may be nothing left to compare these with.
        a.records.drain(..n);
        let n = a.records.partition_point(|r| r.position().offset() <= tail);
        let overlap: Vec<_> = a.records.drain(..n).collect();
        if let Some(last) = overlap.last() {
            let (first, last) = (overlap[0].position(), last.position());
            let range = OffsetRange::new(first.offset(), last.offset()).expect("ordered retry");
            let scan = self.scan(a.member.key, range, Purpose::Compare(overlap), None);
            if !scan.blocks.is_empty() {
                return self.cold(ticket, scan, AfterRead::Compare(a, tail));
            }
            finish(scan.run_on(&self.d, &mut crate::io::ReadSlot::default())).result?;
        }
        self.accept(a, ticket)
    }

    fn accept(&mut self, a: Append, ticket: Ticket) -> Result<Started> {
        let m = a.member;
        let (tail, ts) = self.writable(m)?;
        if a.records.first().is_some_and(|r| r.timestamp_ms() < ts) {
            return Err(StoreError::Invalid);
        }
        let cost = a.records.iter().map(block::charge).sum::<usize>();
        if cost > self.cfg.buffer_bytes - self.buffer.bytes {
            self.swap = true;
            self.dispatch();
            if cost > self.cfg.buffer_bytes - self.buffer.bytes {
                return Err(StoreError::Busy);
            }
        }
        self.pins.reserve(
            &self.cfg,
            m.key,
            &a.records,
            self.now,
            self.active.is_none() && self.installing.is_none(),
            self.d.alignment(),
        )?;
        let e = self.epochs.entry(m.key).or_insert_with(|| Epoch::new(m));
        e.committed = e.committed.max(a.committed);
        if a.records.is_empty() {
            return Ok(Started::Ready(StoreReply::Stored { tail }));
        }
        if self.buffer.is_empty() {
            self.buffered_at = self.now;
        }
        e.last = self.now;
        let last = a.records.last().expect("there are some");
        e.timestamp = last.timestamp_ms();
        e.tail = last.position().offset();
        let bytes = a.records.iter().map(|r| r.encoded_len() as u64).sum();
        self.numbers.store(a.records.len() as u64, bytes);
        self.buffer.extend(m.key, a.records);
        self.swap |= self.buffer.bytes == self.cfg.buffer_bytes || self.pins.shared_at().is_some();
        if !e.open {
            e.opening = true;
            self.changes
                .push((Entry::Open(m, a.required_slot), Some(ticket)));
            return Ok(Started::Pending(ticket));
        }
        Ok(Started::Ready(StoreReply::Stored { tail: e.tail }))
    }

    fn cold(&mut self, ticket: Ticket, scan: Scan, after: AfterRead) -> Result<Started> {
        let started = self.look(ticket, Look::Read(Box::new(scan)))?;
        self.reads.insert(ticket, after);
        Ok(started)
    }

    fn look(&mut self, ticket: Ticket, look: Look) -> Result<Started> {
        let taken = self.reads.len() + usize::from(self.counting.is_some());
        if taken >= self.cfg.cold_slots {
            return Err(self.shed(Shed::Room));
        }
        let parts = look.blocks().iter().map(|(b, _)| b.addr.part);
        self.pins.hold(ticket, look.key(), parts);
        if let Err(error) = self.driver.read(ticket, look) {
            self.pins.release(ticket);
            return Err(error);
        }
        Ok(Started::Pending(ticket))
    }

    fn shed(&mut self, why: Shed) -> StoreError {
        self.numbers.shed(why);
        StoreError::Busy
    }

    // With `begun`, it goes on with a page where the last scan stopped.
    fn scan(
        &self,
        key: EpochKey,
        range: OffsetRange,
        purpose: Purpose,
        begun: Option<Collector>,
    ) -> Scan {
        let first = begun.as_ref().and_then(|page| Offset::new(page.next));
        let first = first.unwrap_or(range.first());
        let limit = match purpose {
            Purpose::Page(_) => PAGE_BLOCKS,
            _ => usize::MAX,
        };
        let disk_only = matches!(
            purpose,
            Purpose::Verify
                | Purpose::Page(ReadOp {
                    select: Select::Copy,
                    ..
                })
        ) || self.copies.contains_key(&key);
        let written = self.recent.of(key, first);
        let writing = self.writing().map(|batch| batch.of(key, first));
        let records = written.chain(writing.into_iter().flatten());
        let records = records.chain(self.buffer.of(key, first));
        let mut records = records
            .take_while(|r| !disk_only && range.contains(r.position().offset()))
            .peekable();
        let first_hot = records
            .peek()
            .map_or(u64::MAX, |r| r.position().offset().get());
        let rest = OffsetRange::new(first, range.last()).expect("a page stops at its end");
        let parts = self.blocks.parts(key, rest);
        let mut parts = parts.take_while(|(_, part)| part.last().get() < first_hot);
        let blocks = parts.by_ref().take(limit).collect();
        let more = parts.next().is_some();
        let hot = match more {
            true => read::Hot::default(),
            false => read::Hot::capture(&purpose, range, records),
        };
        Scan {
            key,
            range,
            blocks,
            more,
            hot,
            purpose,
            begun,
        }
    }

    fn read(&mut self, op: ReadOp, ticket: Ticket) -> Result<Started> {
        if op.max_items == 0
            || op.through < op.after
            || (op.select == Select::Copy && op.start_ms.is_some())
        {
            return Err(StoreError::Invalid);
        }
        if op.deadline < self.now {
            return Err(self.shed(Shed::Late));
        }
        let Some(range) = OffsetRange::after(op.after, op.through) else {
            return Ok(Started::Ready(StoreReply::Page(read::empty(&op))));
        };
        self.untrimmed(op.key, range)?;
        let deadline = op.deadline;
        let key = op.key;
        // What was found damaged before is read again, as a check does. An
        // error can pass, and what a check vouches for is handed out.
        let scan = self.scan(op.key, range, Purpose::Page(op), None);
        if scan.blocks.is_empty() {
            let page = finish(scan.run_on(&self.d, &mut crate::io::ReadSlot::default()))
                .result?
                .expect("page requested");
            return Ok(Started::Ready(StoreReply::Page(page)));
        }
        self.cold(ticket, scan, AfterRead::Page(key, range, deadline))
    }

    fn after_read(&mut self, ticket: Ticket, outcome: read::Outcome) {
        self.pins.release(ticket);
        let after = self
            .reads
            .remove(&ticket)
            .expect("one completion per reader");
        let read::Outcome {
            result,
            broken,
            rest,
        } = outcome;
        let key = match &after {
            AfterRead::Page(key, ..) => *key,
            AfterRead::Verify(r) => r.key,
            AfterRead::Compare(a, _) => a.member.key,
        };
        let lost = self.withdraw(&broken);
        if let (Some(rest), AfterRead::Page(_, range, deadline)) = (rest, &after) {
            let (op, begun) = *rest;
            let started = if self.now > *deadline {
                Err(self.shed(Shed::Late))
            } else {
                let scan = self.scan(key, *range, Purpose::Page(op), Some(begun));
                self.cold(ticket, scan, after)
            };
            if let Err(error) = started {
                self.complete(ticket, Err(error));
            }
            return;
        }
        // The scan names what is gone of the stretch it was given. Whoever
        // asked can rely on the rest of the block as well.
        let result = result.map_err(|error| match error {
            StoreError::Corrupt(bad) => {
                let lost = lost.into_iter().filter(|(of, _)| *of == key);
                let all = union(lost.map(|(_, part)| part).chain([bad]).collect());
                let whole = all.into_iter().find(|run| run.covers(&bad));
                StoreError::Corrupt(whole.expect("it is one of them"))
            }
            other => other,
        });
        let result = match self.refuted.remove(&ticket) {
            Some(bad) if result.is_ok() => Err(StoreError::Corrupt(bad)),
            _ => result,
        };
        let result = result.map_err(|error| self.cut(key, error));
        // The floor can have risen since. A page that was read may be served
        // all the same, a check vouches for all of its stretch, and an append
        // is compared again without what is trimmed.
        let result = match &after {
            AfterRead::Verify(receipt) => self.untrimmed(key, receipt.ranges[0]).and(result),
            AfterRead::Page(_, range, _) if result.is_err() => {
                self.untrimmed(key, *range).and(result)
            }
            AfterRead::Compare(..) => result.map_err(|error| match error {
                StoreError::Trimmed { .. } => StoreError::Busy,
                other => other,
            }),
            AfterRead::Page(..) => result,
        };
        let reply = match (result, after) {
            (Err(error), _) => Err(error),
            (Ok(Some(page)), AfterRead::Page(_, _, deadline)) => {
                if self.now > deadline {
                    Err(self.shed(Shed::Late))
                } else {
                    Ok(StoreReply::Page(page))
                }
            }
            (Ok(None), AfterRead::Verify(receipt)) => {
                let entry = if self.copies.contains_key(&receipt.key) {
                    Entry::Installed {
                        required_slot: receipt.decided_at,
                        receipt,
                        ends: vec![],
                    }
                } else {
                    Entry::Verified(receipt)
                };
                self.changes.push((entry, Some(ticket)));
                return;
            }
            (Ok(None), AfterRead::Compare(a, tail)) => match self.writable(a.member) {
                Ok((now, _)) if now != tail => Err(StoreError::Busy),
                Ok(_) => match self.accept(a, ticket) {
                    Ok(Started::Ready(r)) => Ok(r),
                    Ok(Started::Pending(_)) => return,
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            },
            _ => Err(StoreError::Io),
        };
        self.complete(ticket, reply);
    }

    fn count(&mut self, op: CountOp, ticket: Ticket) -> Result<Started> {
        if op.through < op.after {
            return Err(StoreError::Invalid);
        }
        if let CountOf::Names {
            max_items,
            max_bytes,
            ..
        } = op.of
        {
            let required = QueueCount::MAX_BYTES as u64;
            if max_items == 0 {
                return Err(StoreError::Invalid);
            }
            if max_bytes < required {
                return Err(StoreError::TooLarge { required });
            }
        }
        // A long list must not take all the slots from those who read.
        if op.deadline < self.now {
            return Err(self.shed(Shed::Late));
        }
        if self.counting.is_some() {
            return Err(self.shed(Shed::Room));
        }
        let key = op.key;
        let floor = self.floor(key);
        let all = OffsetRange::after(op.after, op.through);
        let trimmed = all.and_then(|all| OffsetRange::new(all.first(), all.last().min(floor)));
        let Some(range) = all.and_then(|all| part_above(floor, all)) else {
            return Ok(Started::Ready(StoreReply::Counted(CountPage {
                queues: Vec::new(),
                more: false,
                trimmed,
                missing: Vec::new(),
                scanned_through: op.through,
            })));
        };
        let (blocks, unwritten, end) = self.in_reach(key, range);
        let count = Count {
            key,
            of: op.of,
            range: OffsetRange::new(range.first(), end).expect("it ends behind its first part"),
            trimmed,
            blocks,
            unwritten,
            budget: self.cfg.segment_bytes as u64,
        };
        if count.blocks.is_empty() {
            let slot = &mut crate::io::ReadSlot::default();
            let page = finish(count.run_on(&self.d, slot)).result?;
            return Ok(Started::Ready(StoreReply::Counted(page)));
        }
        let started = self.look(ticket, Look::Count(count))?;
        self.counting = Some((ticket, op.deadline));
        Ok(started)
    }

    // What of `range` one answer to a count speaks of: the blocks, the
    // records behind them that are not written yet, and through where.
    fn in_reach(
        &self,
        key: EpochKey,
        range: OffsetRange,
    ) -> (Vec<Part>, Vec<(Offset, QueueName)>, Offset) {
        let mut parts = self.blocks.parts(key, range);
        let mut blocks: Vec<_> = parts.by_ref().take(COUNT_BLOCKS).collect();
        let more = parts.next();
        // A file that is there as a whole takes a few reads, however many
        // blocks it has. So the next answer begins with one.
        if let (Some((next, _)), Some((first, _))) = (&more, blocks.first())
            && first.addr.part != next.addr.part
        {
            let of = |(block, _): &Part| block.addr.part;
            while blocks.last().is_some_and(|last| of(last) == next.addr.part) {
                blocks.pop();
            }
        }
        let written = blocks.last().map(|(_, part)| part.last());
        if let (Some(end), Some(_)) = (written, more) {
            return (blocks, Vec::new(), end);
        }
        let behind = written.and_then(Offset::next).unwrap_or(range.first());
        let writing = self.writing().map(|batch| batch.of(key, behind));
        let records = writing.into_iter().flatten();
        let records = records.chain(self.buffer.of(key, behind));
        // As for a read, a copy is only what is on the disk.
        let is_copy = self.copies.contains_key(&key);
        let mut records = records
            .map(|record| (record.position().offset(), record.queue()))
            .take_while(|(offset, _)| !is_copy && *offset <= range.last());
        let some = records.by_ref().take(COUNT_RECORDS);
        let unwritten: Vec<_> = some.map(|(at, queue)| (at, queue.clone())).collect();
        let last = unwritten.last().filter(|_| records.next().is_some());
        let end = last.map_or(range.last(), |(at, _)| *at);
        (blocks, unwritten, end)
    }

    fn after_count(&mut self, ticket: Ticket, outcome: count::Outcome) {
        self.pins.release(ticket);
        let (_, deadline) = self.counting.take().expect("one completion per count");
        self.withdraw(&outcome.broken);
        let result = match self.now > deadline {
            true => Err(self.shed(Shed::Late)),
            false => outcome.result.map(StoreReply::Counted),
        };
        self.complete(ticket, result);
    }

    // What is gone with blocks that turn out to be broken, of every epoch that
    // has something in them. What a copy has taken over is not.
    fn gone_of(&self, broken: &[Broken]) -> Vec<(EpochKey, OffsetRange)> {
        let mut lost = Vec::new();
        for of in broken {
            for (key, held) in self.blocks.held_by(&of.block) {
                let bad = above(self.floor(key), &of.lost(key, &held));
                lost.extend(bad.into_iter().map(|bad| (key, bad)));
            }
        }
        lost
    }

    fn lose(&mut self, lost: &[(EpochKey, OffsetRange)]) {
        for (key, bad) in lost {
            if let Some(e) = self.epochs.get_mut(key) {
                e.lose(*bad);
            }
        }
    }

    // Counts the broken ones that something is missed of.
    fn note(&mut self, broken: &[Broken]) {
        for of in broken {
            if !self.gone_of(std::slice::from_ref(of)).is_empty() {
                let addr = of.block.addr;
                self.numbers.damage(addr.part, addr.offset);
            }
        }
    }

    // Takes back what was said on the strength of blocks that turn out to be
    // broken. Returns what is gone.
    fn withdraw(&mut self, broken: &[Broken]) -> Vec<(EpochKey, OffsetRange)> {
        self.note(broken);
        let lost = self.gone_of(broken);
        self.lose(&lost);
        for &(key, bad) in &lost {
            if self.copies.contains_key(&key) {
                let lost = self.lost.entry(key).or_default();
                lost.push(bad);
                *lost = union(std::mem::take(lost));
            }
            self.refute(key, bad);
        }
        let mut news: BTreeMap<EpochKey, Vec<_>> = BTreeMap::new();
        for &(key, bad) in &lost {
            news.entry(key).or_default().push(bad);
        }
        news.retain(|key, bad| self.kept.lose(*key, bad));
        let news = news.into_keys().map(|key| StoreEvent::Damage { key });
        self.events.extend(news);
        lost
    }

    fn is_here(&mut self, receipt: &RepairReceipt) {
        for range in above(self.floor(receipt.key), &receipt.ranges) {
            self.kept.add(receipt.key, range);
        }
        if let Some(mut lost) = self.lost.remove(&receipt.key) {
            lost = without(&lost, &receipt.ranges);
            if !lost.is_empty() {
                self.lost.insert(receipt.key, lost);
            }
            self.pins.look_again();
        }
    }

    // Nobody else learns that a stretch is damaged that a check is about to
    // vouch for: what found it may be the read of a client. One that is
    // refused in vain, because a new copy was checked, costs a check.
    //
    // A copy that is being made relies on what it found here already. One
    // that waits for its turn has not looked yet.
    fn refute(&mut self, key: EpochKey, bad: OffsetRange) {
        if let Some(Active::Install(_, receipt, found)) = &mut self.active
            && receipt.key == key
        {
            found.push(bad);
        }
        let syncing = match &self.active {
            Some(Active::Journal(changes)) => changes.as_slice(),
            _ => &[],
        };
        let waiting = self.changes.iter().chain(syncing);
        let waiting = waiting.filter_map(|(entry, ticket)| match entry {
            Entry::Verified(receipt) | Entry::Installed { receipt, .. } => {
                Some((receipt, (*ticket)?))
            }
            _ => None,
        });
        let reading = self.reads.iter().filter_map(|(ticket, after)| match after {
            AfterRead::Verify(receipt) => Some((receipt, *ticket)),
            _ => None,
        });
        for (receipt, ticket) in waiting.chain(reading) {
            if receipt.key == key && receipt.ranges.iter().any(|r| intersect(*r, bad).is_some()) {
                let known = self.refuted.entry(ticket).or_insert(bad);
                *known = first_of(*known, bad);
            }
        }
    }

    fn barrier_done(&mut self, waiters: Vec<Barrier>, error: Option<StoreError>) {
        for waiter in waiters {
            match waiter {
                Barrier::Flush(t) => self.complete(t, error.map_or(Ok(StoreReply::Done), Err)),
                Barrier::Seal(t, m) => {
                    if let Err(error) = self.retained(m.key) {
                        self.complete(t, Err(error));
                        continue;
                    }
                    let report = self.epochs[&m.key].report();
                    self.changes.push((Entry::Sealed(m, report), Some(t)));
                }
                Barrier::Shutdown(t) => {
                    if let Some(error) = error {
                        self.complete(t, Err(error));
                        continue;
                    }
                    let boot = self.boot.expect("boot completed");
                    let commits = self
                        .epochs
                        .values()
                        .filter(|e| e.member.replica == boot && !e.dirty)
                        .map(|e| (e.member, e.committed))
                        .collect();
                    self.changes.push((Entry::Clean(boot, commits), Some(t)));
                }
            }
        }
    }

    // Gives up the files of which all is trimmed. The journal has to say so
    // before the first one goes: a start would miss what was in them.
    fn give_up(&mut self) {
        if !self.pins.is_due() || self.boot.is_none() || self.shutdown {
            return;
        }
        let (mut parts, unknown) = self.pins.trimmed();
        if !unknown.is_empty() && !self.is_any_missing() {
            parts.extend(unknown);
        }
        if parts.is_empty() {
            return;
        }
        let mut floors = self.pins.floors_of(&parts);
        let known = &self.pins.floors;
        // What is still to be written of an epoch needs its member.
        let retired = self.epochs.keys().copied();
        let retired: Vec<_> = retired
            .filter(|key| known.whole(*key) && !self.owes(*key))
            .collect();
        // Copies that were not found can have been in there.
        let unseen = retired.iter().chain(self.lost.keys());
        floors.extend(unseen.filter_map(|key| known.beside(*key)));
        if !self.gone.is_empty() {
            let gone = std::mem::take(&mut self.gone);
            self.changes.push((Entry::Removed(gone), None));
        }
        let entry = Entry::Dropped {
            applied: self.trimmed_at,
            floors: floors.into_iter().collect(),
            parts,
            retired,
        };
        self.changes.push((entry, None));
    }

    // Whether there is anything that a block can have that nobody can make
    // out. Floors rise all the time, and there can be very many epochs, so
    // this goes on from where it found something the last time.
    fn is_any_missing(&mut self) -> bool {
        let floors = &self.pins.floors;
        // Of an epoch that is not clean there can be more than is on record.
        let epochs = |from, to| {
            let mut epochs = self.epochs.range((from, to));
            let dirty = epochs.find(|(key, e)| e.dirty && !floors.whole(**key));
            dirty.map(|(key, _)| Missing::Epoch(*key))
        };
        let copies = |from, to| {
            let mut copies = self.lost.range((from, to));
            let lost = copies.find(|(key, lost)| !above(floors.of(**key), lost).is_empty());
            lost.map(|(key, _)| Missing::Copy(*key))
        };
        // Once round, and nothing twice.
        let found = match self.missing {
            None => epochs(Unbounded, Unbounded).or_else(|| copies(Unbounded, Unbounded)),
            Some(Missing::Epoch(key)) => epochs(Included(key), Unbounded)
                .or_else(|| copies(Unbounded, Unbounded))
                .or_else(|| epochs(Unbounded, Excluded(key))),
            Some(Missing::Copy(key)) => copies(Included(key), Unbounded)
                .or_else(|| epochs(Unbounded, Unbounded))
                .or_else(|| copies(Unbounded, Excluded(key))),
        };
        self.missing = found;
        found.is_some()
    }

    fn given_up(
        &mut self,
        floors: Vec<(EpochKey, Offset)>,
        parts: Vec<u64>,
        retired: Vec<EpochKey>,
    ) {
        self.pins.drop_files(&parts);
        self.checks.forget(&parts);
        for key in retired {
            self.epochs.remove(&key);
        }
        self.copies.retain(|key, _| !self.pins.floors.whole(*key));
        // By what is on record: a floor that came since has still to get there
        // before a file goes that these can be in.
        let mut written = Floors::default();
        for (key, floor) in floors {
            written.rise(key, floor);
        }
        self.lost
            .retain(|key, lost| !above(written.of(*key), lost).is_empty());
        self.leave(parts);
    }

    fn leave(&mut self, parts: Vec<u64>) {
        let idle = self.leaving.is_empty();
        self.leaving.extend(parts);
        // Whatever kept these can have passed.
        self.leaving
            .append(&mut std::mem::take(&mut self.stuck).into());
        if idle && let Some(&part) = self.leaving.front() {
            self.driver.remove(part);
        }
    }

    /// The epochs of which blocks are known, and their parts in all.
    #[cfg(test)]
    pub(crate) fn listed(&self) -> (usize, usize) {
        self.blocks.size()
    }

    fn writing(&self) -> Option<&Batch> {
        match &self.active {
            Some(Active::Flush(writing, _)) => Some(&writing.batch),
            _ => None,
        }
    }

    // Whether records of an epoch are still to be written, or just are. How
    // far it is durable does not tell, since a floor raises that as well.
    fn owes(&self, key: EpochKey) -> bool {
        self.buffer.has(key) || self.writing().is_some_and(|batch| batch.has(key))
    }

    fn look_through(&mut self) {
        self.checks.date(self.now);
        self.numbers.unchecked = self.checks.waits(self.now);
        self.check_next();
    }

    fn may_check(&self) -> bool {
        let is_over = self.halted || self.draining || self.shutdown;
        self.cfg.check_pct > 0 && self.boot.is_some() && !is_over
    }

    // Goes on reading a file through, or begins with the next one if it is
    // time for that.
    fn check_next(&mut self) {
        if self.checks.busy || !self.may_check() {
            return;
        }
        while let Some((part, from)) = self.checks.next(self.now) {
            let Some((number, block)) = self.blocks.next_in(part, from) else {
                self.checks.is_whole();
                continue;
            };
            self.checks.go_to(number);
            self.driver.check(self.checks.check(block, check::PIECE));
            return;
        }
    }

    fn checked(&mut self, result: Checked) {
        self.checks.busy = false;
        let Some((_, number)) = self.checks.at().filter(|_| self.may_check()) else {
            return;
        };
        // What is trimmed by now, or has a copy in its place, is not missed.
        let counts = self.blocks.counts(number);
        match result {
            Checked::More(check) if counts => {
                self.checks.busy = true;
                self.driver.check(check);
                return;
            }
            Checked::Over(Some(broken)) if counts => {
                let before = self.numbers.damaged_blocks;
                self.withdraw(&[broken]);
                self.numbers.found += self.numbers.damaged_blocks - before;
            }
            Checked::Failed(e) if counts => {
                eprintln!("look for damage: {e}");
                self.checks.fail(self.now);
                return;
            }
            _ => {}
        }
        self.checks.go_to(number + 1);
        self.check_next();
    }

    fn removed(&mut self, part: u64, result: io::Result<()>) {
        self.leaving.pop_front();
        match result {
            Ok(()) => {
                self.pins.removed(part);
                self.numbers.remove(part);
                self.gone.push(part);
            }
            Err(e) => {
                eprintln!("remove {}: {e}", partition::data_path(part));
                self.stuck.push(part);
            }
        }
        if let Some(&part) = self.leaving.front() {
            self.driver.remove(part);
        }
    }

    fn dispatch(&mut self) {
        if self.active.is_some() || self.halted {
            return;
        }
        if self.changes.is_empty() && self.buffer.is_empty() && !self.barriers.is_empty() {
            let barriers = std::mem::take(&mut self.barriers);
            self.barrier_done(barriers, None);
        }
        self.give_up();
        if !self.changes.is_empty() {
            let changes = std::mem::take(&mut self.changes);
            self.driver.write(Job::Journal(
                changes.iter().map(|(entry, _)| entry.clone()).collect(),
            ));
            self.active = Some(Active::Journal(changes));
        } else if self.pins.shared_at().is_none()
            && let Some((ticket, job)) = self.installing.take()
        {
            if let Err(error) = self.untrimmed(job.request.key, job.request.range) {
                self.pins.release(ticket);
                self.complete(ticket, Err(error));
                return self.dispatch();
            }
            self.active = Some(Active::Install(ticket, job.receipt.clone(), Vec::new()));
            self.driver.write(Job::Install(job));
        } else if self.is_due() && !self.buffer.is_empty() {
            self.swap = false;
            let batch = Arc::new(std::mem::take(&mut self.buffer));
            let now = self.pins.shared_at().unwrap_or(self.now);
            self.pins.start_flush();
            let commits = batch.keys();
            let commits = commits.map(|key| (key, self.epochs[&key].committed));
            let commits = commits.collect();
            self.driver.write(Job::Flush(Flush {
                batch: batch.clone(),
                copy: None,
                commits,
                now,
                estimate: self.estimate,
            }));
            let writing = Writing {
                batch,
                buffered_at: self.buffered_at,
                since: self.now,
            };
            let barriers = std::mem::take(&mut self.barriers);
            self.active = Some(Active::Flush(writing, barriers));
        } else if !self.shutdown
            && self.boot.is_some()
            && self.now.saturating_since(self.probe_at) >= Duration::from_secs(1)
        {
            self.probe_at = self.now;
            if self.full {
                self.leave(Vec::new());
            }
            // It could be the one that makes room.
            let needed = !self.full || !self.pins.is_open_trimmed();
            let now = self.now;
            self.driver.write(Job::Capacity { now, needed });
            self.active = Some(Active::Capacity);
        }
    }

    fn journal_done(&mut self, changes: Vec<Change>) {
        let mut is_news = false;
        for (entry, ticket) in changes {
            let reply = match entry {
                Entry::Boot(b, _) => {
                    self.boot = Some(b);
                    self.starting = false;
                    StoreReply::Done
                }
                Entry::Open(m, _) => {
                    let e = self.epochs.get_mut(&m.key).expect("opening epoch");
                    e.open = true;
                    e.opening = false;
                    StoreReply::Stored { tail: e.tail }
                }
                Entry::Fence(m, r) => {
                    let e = self.epochs.get_mut(&m.key).expect("fencing epoch");
                    e.fence = Some(r);
                    for t in std::mem::take(&mut e.fencing) {
                        self.complete(t, Ok(StoreReply::Fenced(r)));
                    }
                    continue;
                }
                Entry::Sealed(m, report) => {
                    if let Err(error) = self.retained(m.key) {
                        if let Some(t) = ticket {
                            self.complete(t, Err(error));
                        }
                        continue;
                    }
                    let e = self.epochs.get_mut(&m.key).expect("fenced epoch");
                    // Damage was found while it was written.
                    if !e.stands(&report) {
                        self.changes.push((Entry::Sealed(m, e.report()), ticket));
                        continue;
                    }
                    // With a floor from before it is still true, and the
                    // next one tells of the new one.
                    if report.floor == e.floor {
                        e.sealed = Some(report.clone());
                        is_news = true;
                    }
                    if let Some(t) = ticket {
                        self.complete(t, Ok(StoreReply::Sealed(report)));
                    }
                    continue;
                }
                Entry::Verified(receipt) | Entry::Installed { receipt, .. } => {
                    let refuted = ticket.and_then(|t| self.refuted.remove(&t));
                    let vouched = self.untrimmed(receipt.key, receipt.ranges[0]);
                    let vouched = vouched.and(match refuted {
                        Some(bad) => Err(self.cut(receipt.key, StoreError::Corrupt(bad))),
                        None => Ok(()),
                    });
                    if let Err(error) = vouched {
                        if let Some(t) = ticket {
                            self.complete(t, Err(error));
                        }
                        continue;
                    }
                    self.is_here(&receipt);
                    StoreReply::Verified(receipt)
                }
                Entry::Dropped {
                    floors,
                    parts,
                    retired,
                    ..
                } => {
                    self.given_up(floors, parts, retired);
                    StoreReply::Done
                }
                Entry::CopyScan(_)
                | Entry::Removed(_)
                | Entry::Clean(..)
                | Entry::Quiesced(..)
                | Entry::Progress { .. }
                | Entry::Rescanned { .. } => StoreReply::Done,
            };
            if let Some(t) = ticket {
                self.complete(t, Ok(reply));
            }
        }
        if is_news {
            self.answer_seals();
        }
    }

    // Those who asked since for a report that is on record by now need not
    // wait for another flush. When a cluster stops, there are as many reports
    // at once as epochs, and as many who wait. So this goes through them once
    // for all reports, and not for each.
    fn answer_seals(&mut self) {
        let mut answers = Vec::new();
        self.barriers.retain(|barrier| {
            let Some((ticket, member)) = barrier.seal() else {
                return true;
            };
            let e = self.epochs.get(&member.key);
            let report = e.and_then(|e| e.sealed.clone());
            let waits = report.is_none();
            answers.extend(report.map(|report| (ticket, report)));
            waits
        });
        for (ticket, report) in answers {
            self.complete(ticket, Ok(StoreReply::Sealed(report)));
        }
    }

    fn capacity(&mut self, full: bool) {
        if self.full != full {
            self.full = full;
            self.events.push_back(StoreEvent::Capacity { full });
        }
    }

    fn fault(&mut self, key: EpochKey, error: StoreError) {
        let e = self.epochs.get_mut(&key).expect("active epoch");
        e.fail();
        self.events.push_back(StoreEvent::Fault {
            key,
            last_durable: e.durable,
            error,
        });
    }

    // No acknowledgement may rely on a journal whose last sync
    // was ambiguous. Fail every ticket before the terminal event,
    // including reads that may still be running on other threads.
    fn halt(&mut self, error: StoreError) {
        self.halted = true;
        // How far an epoch is durable does not tell what is lost of it,
        // since a floor raises that as well.
        let owed = self
            .buffer
            .keys()
            .chain(self.writing().into_iter().flat_map(Batch::keys));
        let owed = owed.filter(|key| !self.epochs[key].failed);
        let mut affected: BTreeSet<_> = owed.collect();
        match self.active.take() {
            Some(Active::Journal(changes)) => {
                self.numbers.fail(Failed::Journal);
                self.changes.extend(changes);
            }
            Some(Active::Flush(_, waiters)) => {
                self.numbers.fail(Failed::Records);
                self.barriers.extend(waiters);
            }
            Some(Active::Install(ticket, ..)) => {
                self.numbers.fail(Failed::Copies);
                self.complete(ticket, Err(error));
            }
            Some(Active::Capacity) | None => {}
        }
        if let Some((ticket, _)) = self.installing.take() {
            self.complete(ticket, Err(error));
        }
        for (entry, ticket) in std::mem::take(&mut self.changes) {
            if let Entry::Open(m, _) = entry {
                affected.insert(m.key);
                ticket.into_iter().for_each(|t| self.numbers.forget(t));
            }
            if let Some(t) = ticket {
                self.complete(t, Err(error));
            }
        }
        let fencing = self.epochs.values_mut();
        let fencing = fencing.flat_map(|e| std::mem::take(&mut e.fencing));
        for t in fencing.collect::<Vec<_>>() {
            self.complete(t, Err(error));
        }
        for barrier in std::mem::take(&mut self.barriers) {
            let (Barrier::Flush(t) | Barrier::Seal(t, _) | Barrier::Shutdown(t)) = barrier;
            self.complete(t, Err(error));
        }
        let reads = std::mem::take(&mut self.reads).into_keys();
        let counting = self.counting.take().map(|(ticket, _)| ticket);
        for t in reads.chain(counting) {
            self.complete(t, Err(error));
        }
        for key in affected {
            self.fault(key, error);
        }
        self.events.push_back(StoreEvent::Halted);
    }

    fn place(&mut self, blocks: Vec<Placed>) {
        for (block, held) in blocks {
            for (key, range) in held {
                // The floor can have risen since they were on their way.
                if self.floor(key) < range.last() {
                    self.blocks.add(key, range, &block);
                    self.kept.add(key, range);
                    self.checks.grow(block.addr.part, self.now);
                }
            }
        }
    }

    fn on_write(&mut self, result: io::Result<Vec<Placed>>) {
        let op = self.active.take().expect("writer was active");
        let err = result.as_ref().err().map(|e| {
            eprintln!("storage write failed: {e}");
            if e.kind() == ErrorKind::StorageFull {
                self.capacity(true);
                StoreError::Full
            } else {
                StoreError::Io
            }
        });
        match op {
            Active::Journal(changes) => {
                if let Some(error) = err {
                    self.active = Some(Active::Journal(changes));
                    self.halt(error);
                } else {
                    self.journal_done(changes);
                }
            }
            Active::Flush(writing, waiters) => {
                let Writing { batch, since, .. } = writing;
                match err {
                    None => self.numbers.flushed(since),
                    Some(_) => self.numbers.fail(Failed::Records),
                }
                self.pins.end_flush();
                for (key, through, size) in batch.ends() {
                    if let Some(error) = err {
                        self.fault(key, error);
                        continue;
                    }
                    let e = self.epochs.get_mut(&key).expect("flushed member");
                    // The floor can have risen beyond some of them, or all.
                    if through > e.durable {
                        e.durable = through;
                        e.durable_bytes += size;
                    }
                    self.events.push_back(StoreEvent::Durable {
                        member: e.member,
                        through: e.durable,
                    });
                }
                let batch = Arc::unwrap_or_clone(batch);
                let gone = if let Ok(blocks) = result {
                    let ends = blocks.iter().map(|(block, held)| {
                        let keys = held.iter().map(|(key, _)| *key);
                        (block.count, keys.collect())
                    });
                    self.recent.add(batch, ends);
                    let gone = self.recent.shrink(self.cfg.tail_bytes);
                    self.place(blocks);
                    gone
                } else {
                    self.buffer.retain(|key| !self.epochs[&key].failed);
                    self.pins.rebuild(&self.buffer, None, &self.cfg);
                    batch.chunks
                };
                self.driver.free(gone);
                if let Some(error) = err {
                    // A later flush or shutdown was also waiting for
                    // this batch. A pending seal still needs its report.
                    for barrier in std::mem::take(&mut self.barriers) {
                        match barrier {
                            Barrier::Flush(t) | Barrier::Shutdown(t) => {
                                self.complete(t, Err(error))
                            }
                            Barrier::Seal(..) => self.barriers.push(barrier),
                        }
                    }
                }
                self.barrier_done(waiters, err);
            }
            Active::Install(ticket, receipt, found) => {
                self.pins.release(ticket);
                if let Some(error) = err {
                    self.numbers.fail(Failed::Copies);
                    self.complete(ticket, Err(error));
                } else {
                    let blocks = result.expect("successful install");
                    let made = blocks.iter().flat_map(|(_, held)| held);
                    let made: Vec<_> = made.map(|(_, range)| *range).collect();
                    if !blocks.is_empty() {
                        self.copies.insert(receipt.key, receipt.decided_at);
                        self.place(blocks);
                    }
                    // What it wrote itself is good, whatever was there.
                    let lost = without(&union(found), &union(made));
                    let relied = |bad: &OffsetRange| {
                        let mut ranges = receipt.ranges.iter();
                        ranges.any(|range| intersect(*range, *bad).is_some())
                    };
                    let bad = lost.into_iter().find(relied);
                    let vouched = self.untrimmed(receipt.key, receipt.ranges[0]);
                    let reply = vouched.and(match bad {
                        Some(bad) => Err(self.cut(receipt.key, StoreError::Corrupt(bad))),
                        None => {
                            self.is_here(&receipt);
                            Ok(StoreReply::Verified(receipt))
                        }
                    });
                    self.complete(ticket, reply);
                }
            }
            Active::Capacity => unreachable!("capacity returns a separate output"),
        }
    }

    fn install(&mut self, request: Install, boot: Incarnation, ticket: Ticket) -> Result<Started> {
        let key = request.key;
        if request.required_slot < request.decided_at
            || key.shard.0 >= self.cfg.shards
            || request.records.len() as u64 != request.range.len()
            || request.records.iter().any(|r| {
                r.position().epoch_key(key.shard) != key
                    || shard_of(r.queue(), self.cfg.shards) != key.shard
                    || r.headers().len() + r.payload().len() > self.cfg.max_payload as usize
                    || r.msg_id().is_some_and(|id| id.len() > MAX_MSG_ID_BYTES)
            })
            || request.records.iter().enumerate().any(|(i, r)| {
                r.position().offset().get() != request.range.first().get() + i as u64
                    || (i > 0 && r.timestamp_ms() < request.records[i - 1].timestamp_ms())
            })
            || request
                .records
                .iter()
                .map(|r| r.encoded_len())
                .sum::<usize>()
                > autobus_core::peer::MAX_CHUNKED
        {
            return Err(StoreError::Invalid);
        }
        self.untrimmed(key, request.range)?;
        if self
            .copies
            .get(&key)
            .is_some_and(|slot| *slot != request.decided_at)
        {
            return Err(StoreError::Stale);
        }
        match (request.original, self.epochs.get(&key)) {
            (Some(m), Some(e)) if m == e.member && e.fence.is_some() => {
                if self.owes(key) {
                    return Err(StoreError::Busy);
                }
            }
            (None, None) => {}
            _ => return Err(StoreError::Invalid),
        }
        if self.draining {
            return Err(StoreError::Stale);
        }
        if self.installing.is_some() || matches!(self.active, Some(Active::Install(..))) {
            return Err(StoreError::Busy);
        }
        let existing: Vec<_> = self.blocks.parts(key, request.range).collect();
        self.pins
            .hold(ticket, key, existing.iter().map(|(b, _)| b.addr.part));
        let receipt = RepairReceipt {
            key,
            decided_at: request.decided_at,
            holder: boot,
            ranges: vec![request.range],
        };
        let job = Installation {
            request,
            receipt,
            existing,
            now: self.now,
            estimate: self.estimate,
        };
        self.installing = Some((ticket, Box::new(job)));
        Ok(Started::Pending(ticket))
    }

    fn start(&mut self, op: StoreOp, t: Ticket) -> Result<Started> {
        if self.halted {
            return Err(StoreError::Io);
        }
        if self.shutdown {
            return Err(StoreError::Stale);
        }
        if let StoreOp::BeginBoot(b) = op {
            let last = self.startup.last_boot;
            if self.boot.is_some()
                || self.starting
                || self.expected_node.is_some_and(|node| node != b.node)
                || last.is_some_and(|last| last.node != b.node)
            {
                return Err(StoreError::Stale);
            }
            // To a registry of the old generation, what is on record here
            // since then would mean something else.
            if self.left.contains(&b.generation) {
                return Err(StoreError::GenerationOver);
            }
            // The slots go on from where the generation before ended for the
            // whole cluster. A store that has seen later ones knows of a
            // history that is lost, and they are given out anew.
            let seen = last.map(|last| match last.generation == b.generation {
                true => last.boot_slot,
                false => last.boot_slot.max(self.startup.highest_slot),
            });
            if seen.is_some_and(|seen| seen >= b.boot_slot) {
                return Err(StoreError::Stale);
            }
            self.starting = true;
            let steps = self.d.alignment() as u64;
            self.changes.push((Entry::Boot(b, steps), Some(t)));
            return Ok(Started::Pending(t));
        }
        let boot = self.boot.ok_or(StoreError::Stale)?;
        match op {
            StoreOp::BeginBoot(_) => unreachable!("handled above"),
            StoreOp::Append(a) => return self.append(a, t),
            StoreOp::Commit { member, committed } => {
                self.member(member)?;
                let e = self.epochs.get_mut(&member.key);
                let e = e.ok_or(StoreError::Invalid)?;
                if member.replica != boot {
                    return Err(StoreError::Stale);
                }
                if !e.fencing.is_empty() || e.fence.is_some() {
                    return Err(StoreError::Fenced);
                }
                e.committed = e.committed.max(committed);
                return Ok(Started::Ready(StoreReply::Done));
            }
            StoreOp::Fence { member, applied } => {
                let known = self.member(member)?;
                if let Some(synced) = known.and_then(|e| e.fence) {
                    // The refusal belongs to the store and outlives the
                    // boot that synced it, whose word may count for
                    // nothing by now.
                    let receipt = FenceReceipt {
                        answered_by: boot,
                        ..synced
                    };
                    return Ok(Started::Ready(StoreReply::Fenced(receipt)));
                }
                let floor = self.floor(member.key);
                let e = self.epochs.entry(member.key);
                let e = e.or_insert_with(|| Epoch::new(member));
                // One is enough, and all who ask meanwhile get the same.
                if e.fencing.is_empty() {
                    let r = FenceReceipt {
                        key: member.key,
                        member: member.replica,
                        answered_by: boot,
                        applied,
                    };
                    e.raise(floor);
                    self.changes.push((Entry::Fence(member, r), None));
                }
                e.fencing.push(t);
            }
            StoreOp::Seal { member } => {
                let known = self.member(member)?;
                let e = known.ok_or(StoreError::Invalid)?;
                if e.fence.is_none() {
                    return Err(StoreError::Invalid);
                }
                self.retained(member.key)?;
                if let Some(report) = &e.sealed {
                    return Ok(Started::Ready(StoreReply::Sealed(report.clone())));
                }
                self.barriers.push(Barrier::Seal(t, member));
            }
            StoreOp::Flush if self.buffer.is_empty() && self.active.is_none() => {
                return Ok(Started::Ready(StoreReply::Done));
            }
            StoreOp::Flush => self.barriers.push(Barrier::Flush(t)),
            StoreOp::Verify {
                key,
                decided_at,
                range,
            } => {
                self.untrimmed(key, range)?;
                if let Some(e) = self.epochs.get(&key) {
                    if e.fence.is_none() {
                        return Err(StoreError::Invalid);
                    }
                } else if !self.copies.contains_key(&key) {
                    return Err(StoreError::Unavailable(range));
                }
                if self
                    .copies
                    .get(&key)
                    .is_some_and(|slot| *slot != decided_at)
                {
                    return Err(StoreError::Stale);
                }
                let scan = self.scan(key, range, Purpose::Verify, None);
                return self.cold(
                    t,
                    scan,
                    AfterRead::Verify(RepairReceipt {
                        key,
                        decided_at,
                        holder: boot,
                        ranges: vec![range],
                    }),
                );
            }
            StoreOp::Read(op) => return self.read(op, t),
            StoreOp::Count(op) => return self.count(op, t),
            StoreOp::Install(request) => return self.install(request, boot, t),
            StoreOp::SetPins {
                applied,
                unresolved,
                capped,
            } => {
                self.set_pins(applied, unresolved, capped)?;
                return Ok(Started::Ready(StoreReply::Done));
            }
            StoreOp::SetFloors { applied, floors } => {
                self.set_floors(applied, floors)?;
                return Ok(Started::Ready(StoreReply::Done));
            }
            StoreOp::Drain => {
                self.draining = true;
                return Ok(Started::Ready(StoreReply::Done));
            }
            StoreOp::Shutdown => {
                if !self.reads.is_empty()
                    || self.counting.is_some()
                    || self.installing.is_some()
                    || matches!(self.active, Some(Active::Install(..)))
                {
                    return Err(StoreError::Busy);
                }
                self.shutdown = true;
                self.draining = true;
                self.barriers.push(Barrier::Shutdown(t));
            }
        }
        Ok(Started::Pending(t))
    }
}

impl LocalStore for Store {
    fn startup(&self) -> &Startup {
        &self.startup
    }
    fn lacks(&self, key: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        let floor = self.floor(key);
        let asked = above(floor, &union(ranges.to_vec()));
        let mut lacks = self.kept.lacks(key, &asked);
        // What it has only in memory so far is not lacking, unless it can
        // never be written.
        if let Some(e) = self.epochs.get(&key).filter(|e| !e.failed)
            && let Some(unwritten) = OffsetRange::after(e.durable, e.tail)
        {
            lacks = without(&lacks, &[unwritten]);
        }
        lacks
    }
    fn disks(&self) -> StoreWork {
        self.d.disks()
    }
    fn metrics(&self, page: &mut Page) {
        self.numbers.show(&self.moment(), page);
    }
    fn submit(&mut self, op: StoreOp, now: MonoTime) -> Result<Started> {
        self.tell(now);
        let t = self.ticket();
        let timed = match &op {
            StoreOp::Append(_) => Some(Timed::Append),
            StoreOp::Read(_) => Some(Timed::Read),
            _ => None,
        };
        let started = self.start(op, t);
        match (timed, &started) {
            (Some(what), Ok(Started::Ready(_))) => self.numbers.at_once(what),
            (Some(what), Ok(Started::Pending(_))) => self.numbers.waits(t, what, self.now),
            (Some(Timed::Append), Err(error)) => self.numbers.refuse(error),
            _ => {}
        }
        let started = started?;
        self.dispatch();
        Ok(started)
    }
    fn poll(&mut self) -> Option<StoreEvent> {
        while self.events.is_empty() && !self.halted {
            let output = self.driver.next()?;
            match output {
                Output::Fatal(e) => {
                    eprintln!("storage writer stopped: {e}");
                    if e.kind() == ErrorKind::StorageFull {
                        self.capacity(true);
                        self.halt(StoreError::Full);
                    } else {
                        self.halt(StoreError::Io);
                    }
                }
                Output::Written(result, full, delta, broken) => {
                    self.pins.update(delta);
                    self.capacity(full);
                    // A copy hides what it takes the place of, and does not
                    // make good what the member had itself.
                    self.note(&broken);
                    let lost = self.gone_of(&broken);
                    self.lose(&lost);
                    self.on_write(result);
                    // What was just copied counts by now, and stands.
                    self.withdraw(&broken);
                }
                Output::Rejected(error, broken) => {
                    let Some(Active::Install(ticket, receipt, _)) = self.active.take() else {
                        unreachable!("only comparison of an install can reject a write");
                    };
                    self.pins.release(ticket);
                    let wanted = self.untrimmed(receipt.key, receipt.ranges[0]);
                    self.complete(ticket, wanted.and(Err(error)));
                    self.withdraw(&broken);
                }
                Output::Read(t, result) => self.after_read(t, result),
                Output::Counted(t, result) => self.after_count(t, result),
                Output::Removed(part, result) => self.removed(part, result),
                Output::Checked(result, bytes) => {
                    self.numbers.check(bytes);
                    self.checked(result);
                }
                Output::Capacity(full, delta) => {
                    self.pins.update(delta);
                    self.active = None;
                    match full {
                        Ok(value) => self.capacity(value),
                        Err(e) => {
                            eprintln!("check capacity: {e}");
                            self.capacity(true);
                        }
                    }
                }
            }
            self.dispatch();
        }
        self.events.pop_front()
    }
    fn advance(&mut self, now: MonoTime, registry_ms: u64) {
        self.tell(now);
        let elapsed = self.now.saturating_since(self.estimate_at).as_millis() as u64;
        self.estimate = self.estimate.saturating_add(elapsed).max(registry_ms);
        self.estimate_at = self.estimate_at + Duration::from_millis(elapsed);
        if self.now.saturating_since(self.look_at) >= Duration::from_secs(1) {
            self.look_at = self.now;
            self.pins.look(&self.cfg);
            self.look_through();
        }
        if self.shutdown || self.halted || self.boot.is_none() {
            return;
        }
        if !self.buffer.is_empty()
            && self.now.saturating_since(self.buffered_at) >= self.cfg.flush_interval
        {
            self.swap = true;
        }
        let rests = |e: &Epoch| {
            e.open
                && !e.dirty
                && e.fencing.is_empty()
                && e.fence.is_none()
                && e.tail == e.durable
                && self.now.saturating_since(e.last) >= self.cfg.quiesce_after
        };
        let floors = &self.pins.floors;
        let resting: Vec<_> = self
            .epochs
            .iter()
            .filter(|(key, e)| rests(e) && !floors.whole(**key) && !self.owes(**key))
            .map(|(key, _)| *key)
            .collect();
        for key in resting {
            let e = self.epochs.get_mut(&key).expect("it rests");
            e.open = false;
            self.changes
                .push((Entry::Quiesced(e.member, e.committed), None));
        }
        self.dispatch();
    }
}
