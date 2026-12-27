//! One store, and one point: records at one rate, with something beside them.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use autobus_core::id::{EpochKey, GenerationId, Incarnation, NodeId, Slot};
use autobus_core::peer::MAX_RECORD_BYTES;
use autobus_core::record::Record;
use autobus_core::registry::Trimmed;
use autobus_core::store::{
    Append, Floor, LocalStore, ReadItems, ReadOp, Select, Started, StoreError, StoreEvent, StoreOp,
    StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_storage::{Config, Store, StoreLock};

use crate::load::{Load, Makers, TICKS, offset};
use crate::watch::{Asked, Files, Numbers, System, forget_peak, peak};

/// By then a store looks at every file again.
const CHECK_IS_DUE: Duration = Duration::from_secs(8 * 24 * 3600);

/// A store that was just started learns with the first look at its files how
/// old they are. It does not look before this.
const LOOK: Duration = Duration::from_secs(1);

/// What `autobus read` asks for at a time.
const PAGE_ITEMS: u32 = 100;
const PAGE_BYTES: u64 = 1 << 20;

/// What one node asks another for that it copies records from. The copy is
/// given up after so long, and a page that is not there by then is lost.
const COPY_ITEMS: u64 = 16_384;
pub const COPY_TIME: Duration = Duration::from_secs(60);

/// After so many blocks the store ends a page of a copy.
pub const COPY_BLOCKS: u64 = 4096;

/// How many records the shards have in each block that are copied, and how many
/// blocks there are: some pages of each shard.
const THIN: [u64; 2] = [1, 8];
const THIN_BLOCKS: u64 = 2 * COPY_BLOCKS;

/// What else the store has to do while it takes records.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Beside {
    Nothing,
    /// So many read old records without a pause.
    Readers(usize),
    /// Another node copies shards from it that have few records in each block.
    Copy,
    /// It looks for damage.
    Check,
}

/// Records that are on the disk before a point begins.
pub struct Old {
    stretches: Vec<Stretch>,
}

// One queue, or a shard that is copied.
struct Stretch {
    key: EpochKey,
    select: Select,
    through: u64,
    // How many of its records are in each block, if it is copied.
    each: u64,
}

impl Stretch {
    fn page(&self, after: u64, now: MonoTime) -> StoreOp {
        let (max_items, max_bytes) = match self.select {
            Select::Copy => (COPY_ITEMS as u32, MAX_RECORD_BYTES as u64),
            _ => (PAGE_ITEMS, PAGE_BYTES),
        };
        StoreOp::Read(ReadOp {
            key: self.key,
            after: offset(after),
            through: offset(self.through),
            select: self.select.clone(),
            start_ms: None,
            max_items,
            max_bytes,
            deadline: now + COPY_TIME,
        })
    }
}

/// One page of a copy.
#[derive(Clone, Copy)]
pub struct Copied {
    /// How many blocks have its records, and how many each of them has.
    pub blocks: u64,
    pub each: u64,
    pub seconds: f64,
    /// Whether it was there before the copy was given up.
    pub in_time: bool,
    pub asked: Asked,
}

pub struct Bench {
    dir: PathBuf,
    config: Config,
    store: Store,
    pub boot: Incarnation,
    begin: Instant,
    // The store takes the time from its caller, so a week can pass at once.
    skew: Duration,
    slot: u64,
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

impl Bench {
    /// An empty store in `dir`, which does not exist yet.
    pub fn create(dir: &Path, config: Config) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        drop(StoreLock::create(dir, None, NodeId(1), false)?);
        Self::open(dir.to_owned(), config, 1)
    }

    fn open(dir: PathBuf, config: Config, slot: u64) -> io::Result<Self> {
        let lock = StoreLock::open(&dir, None, false)?;
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let store = lock.start(lock.node_id(), lock.store_id(), config.clone(), waker)?;
        let boot = Incarnation {
            generation: GenerationId([7; 16]),
            node: NodeId(1),
            boot_slot: Slot(slot),
        };
        let mut bench = Self {
            dir,
            config,
            store,
            boot,
            begin: Instant::now(),
            skew: LOOK,
            slot,
        };
        bench.call(StoreOp::BeginBoot(boot)).expect("a boot");
        Ok(bench)
    }

    /// As if the process had ended and another had begun: what was written is
    /// on the disk and no longer in memory.
    pub fn restart(mut self) -> io::Result<Self> {
        self.call(StoreOp::Shutdown).expect("a clean end");
        let Self {
            dir,
            config,
            store,
            slot,
            ..
        } = self;
        drop(store);
        Self::open(dir, config, slot + 1)
    }

    fn now(&self) -> MonoTime {
        MonoTime::ZERO + self.begin.elapsed() + self.skew
    }

    fn call(&mut self, op: StoreOp) -> Result<StoreReply, StoreError> {
        let ticket = match self.store.submit(op, self.now())? {
            Started::Ready(reply) => return Ok(reply),
            Started::Pending(ticket) => ticket,
        };
        loop {
            while let Some(event) = self.store.poll() {
                match event {
                    StoreEvent::Complete { ticket: of, result } if of == ticket => return result,
                    StoreEvent::Halted => panic!("the store has stopped"),
                    _ => {}
                }
            }
            thread::park_timeout(Duration::from_millis(10));
            self.store.advance(self.now(), 0);
        }
    }

    /// Writes at least `records` as fast as the disk takes them. They lie
    /// there as they would if they had come at the rate of `load`: with a flush
    /// for each second.
    pub fn fill(&mut self, load: Load, records: u64) -> Old {
        let load = Arc::new(load);
        let ticks = records.div_ceil(load.rate) * TICKS;
        let mut makers = Makers::start(&load, ticks);
        let mut tick = 0;
        while let Some(due) = makers.next() {
            tick += 1;
            if tick % TICKS == 0 {
                self.call(StoreOp::Flush).expect("old records on the disk");
            }
            for (_, append) in due {
                while let Err(error) = self.call(StoreOp::Append(append.clone())) {
                    assert_eq!(error, StoreError::Busy, "cannot write old records");
                    thread::park_timeout(Duration::from_millis(10));
                    while self.store.poll().is_some() {}
                }
            }
        }
        self.call(StoreOp::Flush).expect("old records on the disk");
        drop(makers);
        let records = load.before(ticks);
        // The threads that made them can take a moment to end.
        let mut load = load;
        let load = loop {
            match Arc::try_unwrap(load) {
                Ok(load) => break load,
                Err(still) => load = still,
            }
            thread::yield_now();
        };
        let stretch = |at| {
            let (name, key, through) = load.queue(at, records);
            Stretch {
                key,
                select: Select::Queue(name.clone()),
                through,
                each: 0,
            }
        };
        Old {
            stretches: (0..load.queues()).map(stretch).collect(),
        }
    }

    /// Writes the records of the shards that will be copied. In each block there is one record more, of another shard, so that all
    /// of them take `bytes` on the disk. To the store they come a second apart,
    /// as it goes by the time when it ends a part of the index, or a file.
    pub fn fill_thin(&mut self, load: &Load, bytes: u64) -> Old {
        let other = (bytes / THIN_BLOCKS).clamp(1, 512 << 10) as usize;
        for at in 0..THIN_BLOCKS {
            let filler = load.second(THIN.len(), at, 1, other);
            let own = THIN.iter().enumerate();
            let own = own.map(|(lane, each)| load.second(lane, at, *each, 100));
            for append in own.chain([filler]) {
                self.call(StoreOp::Append(append)).expect("an old record");
            }
            self.call(StoreOp::Flush).expect("old records on the disk");
            self.skew += Duration::from_secs(1);
        }
        let stretch = |(lane, each): (usize, &u64)| Stretch {
            key: load.lanes[lane].member.key,
            select: Select::Copy,
            through: THIN_BLOCKS * each,
            each: *each,
        };
        Old {
            stretches: THIN.iter().enumerate().map(stretch).collect(),
        }
    }

    /// Copies each of the shards once, with nothing beside it.
    pub fn copy(&mut self, old: &Old) -> Vec<Copied> {
        let mut pages = Vec::new();
        for of in &old.stretches {
            let mut after = 0;
            while after < of.through {
                let (before, since) = (Asked::now(), Instant::now());
                let op = of.page(after, self.now());
                let result = self.call(op);
                pages.push(of.copied(after, since, before, &result));
                after = of.end(after);
            }
        }
        pages
    }
}

impl Stretch {
    // Where a page of a copy ends.
    fn end(&self, after: u64) -> u64 {
        let page = COPY_ITEMS.min(COPY_BLOCKS * self.each);
        self.through.min(after + page)
    }

    fn copied(
        &self,
        after: u64,
        since: Instant,
        before: Asked,
        result: &Result<StoreReply, StoreError>,
    ) -> Copied {
        let seconds = since.elapsed().as_secs_f64();
        let in_time = match result {
            Ok(StoreReply::Page(page)) => {
                assert_eq!(page.scanned_through.get(), self.end(after), "a whole page");
                true
            }
            Err(StoreError::Busy) => false,
            other => panic!("a page of a copy: {other:?}"),
        };
        Copied {
            each: self.each,
            blocks: (self.end(after) - after) / self.each,
            seconds,
            in_time,
            asked: Asked::now().since(before),
        }
    }
}

/// How long something took, by how often. It knows a value to two in a
/// hundred, and the highest one exactly.
#[derive(Default)]
pub struct Times {
    counts: BTreeMap<u32, u64>,
    all: u64,
    pub most: f64,
}

impl Times {
    const STEP: f64 = 1.02;

    pub fn add(&mut self, took: Duration, times: u64) {
        let us = (took.as_secs_f64() * 1e6).max(1.0);
        *self.counts.entry(us.log(Self::STEP) as u32).or_default() += times;
        self.all += times;
        self.most = self.most.max(us / 1e3);
    }

    /// In milliseconds. So many of a hundred took no longer.
    pub fn of_hundred(&self, share: f64) -> f64 {
        let mut left = (self.all as f64 * share / 100.0).ceil() as u64;
        for (step, times) in &self.counts {
            if left <= *times {
                return (Self::STEP.powi(*step as i32 + 1) / 1e3).min(self.most);
            }
            left -= times;
        }
        self.most
    }
}

/// What came of one point. Times are in milliseconds, sizes in bytes.
#[derive(Default)]
pub struct Outcome {
    /// Why the store does not follow, if it does not.
    pub gave_way: Option<String>,
    /// It has no room left, which says nothing of how fast it is.
    pub is_full: bool,
    /// Milliseconds in which the store waited for its records. That is time
    /// that others gave way, and it counts in the times.
    pub late: f64,
    pub seconds: f64,
    pub records: u64,
    /// From when a record was due until the store had it in memory.
    pub taken: Times,
    /// Each flush, from its begin until the journal knows of it.
    pub flush: Times,
    /// The same, from when the oldest record in it was due.
    pub on_disk: Times,
    pub memory: f64,
    pub process: f64,
    /// Bytes on the disk for one of payload.
    pub index: f64,
    pub framing: f64,
    pub journal: f64,
    /// Processor time in percent of a core, by the name of the thread, and
    /// how much of the time the disk had something to do.
    pub threads: BTreeMap<String, f64>,
    pub disk: f64,
    /// How much of the time the store waited for a sync, in percent, and how
    /// much of it the thread that writes and the one that drives the store
    /// could have run and had no core.
    pub syncs: f64,
    pub no_core: f64,
    pub reads: Times,
    pub read_records: u64,
    pub read_bytes: u64,
    /// The pages of copies, with nothing beside them and beside the writes.
    pub at_rest: Vec<Copied>,
    pub copied: Vec<Copied>,
    pub checked: f64,
    /// When there was nothing left to look at, in seconds from the begin.
    pub all_checked: Option<f64>,
    /// Where the page of the store says something else.
    pub differs: Vec<String>,
}

struct Reader {
    // Which of the old stretches it reads.
    of: usize,
    after: u64,
    asked: Option<(Ticket, Instant)>,
    // What the disk was asked for before that. Only a copy is long enough to
    // look.
    before: Asked,
}

// What was there when the part of a point that counts began.
struct Mark {
    at: Instant,
    system: System,
    page: Numbers,
    records: u64,
    bytes: u64,
    reads: u64,
}

struct Written {
    files: Files,
    bytes: f64,
    records: u64,
}

// An append, by the last offset in it.
#[derive(Clone, Copy)]
struct Sent {
    last: u64,
    // The tick it was due at, and the seconds from the begin until it was sent.
    tick: u64,
    at: f64,
    records: u64,
    bytes: u64,
}

struct Point<'a> {
    bench: &'a mut Bench,
    load: &'a Load,
    old: Option<&'a Old>,
    begin: Instant,
    tick: u64,
    lane_of: HashMap<EpochKey, usize>,
    // Of each lane the last offset, and what is not on the disk.
    taken: Vec<u64>,
    unsynced: Vec<VecDeque<Sent>>,
    // The first append of an epoch waits for the journal, and those after it
    // wait for that one.
    opening: HashMap<Ticket, (usize, u64, u64)>,
    held: Vec<Option<Vec<(u64, Append)>>>,
    readers: Vec<Reader>,
    reads: u64,
    files: Files,
    records: u64,
    synced: u64,
    flushes: (f64, f64),
    // How much was looked at for damage, and when that was seen to grow last.
    checked: (f64, Duration),
    // The end of each flush, and the age of its oldest record then.
    ages: Vec<(f64, f64)>,
    // What the last flush took by the clock of this side, and when it ended.
    // The first is only known if it began for the time and not for the size.
    last_flush: (Option<f64>, f64),
    // Of all records, as the store counts them.
    bytes: u64,
    counts: bool,
    out: Outcome,
}

/// Writes at the rate of `load` for `warm` seconds that do not count, and then
/// for `seconds`. Files are removed once `keep` bytes were written after them.
pub fn point(
    bench: &mut Bench,
    load: &Arc<Load>,
    old: Option<&Old>,
    beside: Beside,
    [warm, seconds]: [f64; 2],
    (payload, keep): (usize, u64),
) -> Outcome {
    let warm_ticks = (warm * TICKS as f64) as u64;
    let ticks = warm_ticks + (seconds * TICKS as f64) as u64;
    let mut makers = Makers::start(load, ticks);
    thread::sleep(Duration::from_millis(100));
    let readers = match (beside, old) {
        (Beside::Readers(count), Some(old)) => (0..count).map(|n| old.reader(n, count)).collect(),
        (Beside::Copy, Some(old)) => vec![old.reader(0, 1)],
        _ => Vec::new(),
    };
    let lanes = load.lanes.iter().enumerate();
    let page = Numbers::of(&bench.store);
    let flushes = ["flush_seconds_sum", "flush_seconds_count"].map(|name| page.get(name));
    let mut run = Point {
        load,
        old,
        begin: Instant::now(),
        tick: 0,
        lane_of: lanes.map(|(at, lane)| (lane.member.key, at)).collect(),
        taken: vec![0; load.lanes.len()],
        unsynced: vec![VecDeque::new(); load.lanes.len()],
        opening: HashMap::new(),
        held: vec![None; load.lanes.len()],
        readers,
        reads: 0,
        files: Files::default(),
        records: 0,
        synced: 0,
        // Those of old records can be among them.
        flushes: flushes.into(),
        checked: (0.0, Duration::ZERO),
        ages: Vec::new(),
        last_flush: (None, 0.0),
        bytes: 0,
        counts: false,
        out: Outcome::default(),
        bench,
    };
    run.bench.store.advance(run.bench.now(), 0);
    // Before anything is written, so that no time but this one is wrong.
    if beside == Beside::Check {
        run.bench.skew += CHECK_IS_DUE;
    }
    let (mut mark, mut written) = (None, None);
    let mut past = VecDeque::new();
    let mut next_look = Duration::from_secs(1);
    while run.out.gave_way.is_none() && !run.out.is_full {
        if run.tick == warm_ticks && mark.is_none() {
            forget_peak();
            makers.late = Duration::ZERO;
            run.counts = true;
            mark = Some(run.mark());
        }
        let elapsed = run.begin.elapsed();
        if run.at(run.tick) <= elapsed {
            let Some(due) = makers.next() else { break };
            run.append(due);
            let behind = elapsed.saturating_sub(run.at(run.tick)).as_secs_f64();
            if behind > 1.0 {
                let of_load = makers.late.as_secs_f64() > behind / 2.0;
                run.out.gave_way = Some(match of_load {
                    true => "nothing, the records were not made in time".into(),
                    false => format!("the driving thread, {behind:.1} s behind"),
                });
            }
        }
        let flushed = run.events();
        if flushed && run.counts && written.is_none() {
            written = Some(run.written());
        }
        run.read();
        run.bench.store.advance(run.bench.now(), 0);
        if flushed {
            run.flushed();
        }
        if elapsed >= next_look {
            next_look += Duration::from_secs(1);
            let page = run.look();
            run.trim(&mut past, payload, keep);
            let checked = page.get("checked_bytes_total");
            if checked > run.checked.0 {
                run.checked = (checked, elapsed);
            }
        }
        let rest = run.at(run.tick).saturating_sub(run.begin.elapsed());
        if !rest.is_zero() {
            thread::park_timeout(rest);
        }
    }
    let Some(mark) = mark else {
        return run.out;
    };
    run.out.late = makers.late.as_secs_f64() * 1e3;
    run.finish(&mark, written, payload);
    run.out
}

impl Old {
    // Each one of several begins somewhere else.
    fn reader(&self, n: usize, count: usize) -> Reader {
        let of = n * self.stretches.len() / count;
        Reader {
            of,
            after: if self.stretches.len() < count {
                self.stretches[of].through * n as u64 / count as u64
            } else {
                0
            },
            asked: None,
            before: Asked::default(),
        }
    }
}

impl Point<'_> {
    fn at(&self, tick: u64) -> Duration {
        Duration::from_micros(tick * 1_000_000 / TICKS)
    }

    fn mark(&self) -> Mark {
        Mark {
            at: Instant::now(),
            system: System::now(&self.bench.dir),
            page: Numbers::of(&self.bench.store),
            records: self.records,
            bytes: self.bytes,
            reads: self.reads,
        }
    }

    fn written(&mut self) -> Written {
        self.files.look(&self.bench.dir);
        Written {
            files: self.files.clone(),
            bytes: System::now(&self.bench.dir).written,
            records: self.synced,
        }
    }

    fn append(&mut self, due: Vec<(usize, Append)>) {
        let tick = self.tick;
        self.tick += 1;
        for (lane, append) in due {
            match &mut self.held[lane] {
                Some(held) => held.push((tick, append)),
                None => self.submit(lane, tick, append),
            }
        }
    }

    fn submit(&mut self, lane: usize, tick: u64, append: Append) {
        let count = append.records.len() as u64;
        let bytes = append.records.iter().map(Record::encoded_len);
        let bytes = bytes.sum::<usize>() as u64;
        let last = append.records[append.records.len() - 1].position().offset();
        let op = StoreOp::Append(append);
        match self.bench.store.submit(op, self.bench.now()) {
            Ok(Started::Ready(_)) => self.took(tick, count),
            Ok(Started::Pending(ticket)) => {
                self.opening.insert(ticket, (lane, tick, count));
                self.held[lane] = Some(Vec::new());
            }
            Err(error) => {
                self.out.gave_way = Some(match error {
                    StoreError::Busy => "both buffers are full".into(),
                    other => format!("the store: {other:?}"),
                });
                return;
            }
        }
        self.records += count;
        self.taken[lane] = last.get();
        self.bytes += bytes;
        self.unsynced[lane].push_back(Sent {
            last: last.get(),
            tick,
            at: self.begin.elapsed().as_secs_f64(),
            records: count,
            bytes,
        });
    }

    fn took(&mut self, tick: u64, records: u64) {
        if self.counts {
            let took = self.begin.elapsed().saturating_sub(self.at(tick));
            self.out.taken.add(took, records);
        }
    }

    // Returns whether a flush has ended.
    fn events(&mut self) -> bool {
        let mut oldest: Option<Sent> = None;
        let mut bytes = 0;
        while let Some(event) = self.bench.store.poll() {
            match event {
                StoreEvent::Durable { member, through } => {
                    let Some(lane) = self.lane_of.get(&member.key) else {
                        continue;
                    };
                    let unsynced = &mut self.unsynced[*lane];
                    while let Some(sent) = unsynced.pop_front_if(|sent| sent.last <= through.get())
                    {
                        if oldest.is_none_or(|oldest| sent.tick < oldest.tick) {
                            oldest = Some(sent);
                        }
                        self.synced += sent.records;
                        bytes += sent.bytes;
                    }
                }
                StoreEvent::Complete { ticket, result } => {
                    if let Some((lane, tick, count)) = self.opening.remove(&ticket) {
                        result.expect("an append");
                        self.took(tick, count);
                        for (tick, append) in self.held[lane].take().into_iter().flatten() {
                            self.submit(lane, tick, append);
                        }
                    } else {
                        self.answered(ticket, result);
                    }
                }
                StoreEvent::Capacity { full } => {
                    self.out.is_full |= full;
                }
                other => self.out.gave_way = Some(format!("the store: {other:?}")),
            }
        }
        let Some(oldest) = oldest else { return false };
        let now = self.begin.elapsed();
        let age = now.saturating_sub(self.at(oldest.tick));
        // It is due when its oldest record has waited for the interval, and
        // begins then, or once the one before it is over.
        let end = now.as_secs_f64();
        let due = oldest.at + self.bench.config.flush_interval.as_secs_f64();
        let is_small = bytes < self.bench.config.buffer_bytes as u64 / 4;
        self.last_flush = (is_small.then(|| end - due.max(self.last_flush.1)), end);
        if self.counts {
            self.out.on_disk.add(age, 1);
            self.ages.push((now.as_secs_f64(), age.as_secs_f64()));
        }
        true
    }

    // The store dates the end of a flush with the time it is told next.
    fn flushed(&mut self) {
        let page = Numbers::of(&self.bench.store);
        let sum = page.get("flush_seconds_sum");
        let count = page.get("flush_seconds_count");
        let new = count - self.flushes.1;
        if self.counts && new > 0.0 {
            let took = Duration::from_secs_f64((sum - self.flushes.0).max(0.0) / new);
            self.out.flush.add(took, new as u64);
            let theirs = took.as_secs_f64();
            if let (Some(mine), true) = (self.last_flush.0, new == 1.0)
                && (mine - theirs).abs() > 0.05 + 0.1 * mine
            {
                self.differ("a flush, in seconds", mine, theirs);
            }
        }
        self.flushes = (sum, count);
    }

    fn read(&mut self) {
        let Some(old) = self.old else { return };
        for at in 0..self.readers.len() {
            let reader = &self.readers[at];
            if reader.asked.is_some() {
                continue;
            }
            let stretch = &old.stretches[reader.of];
            let op = stretch.page(reader.after, self.bench.now());
            if stretch.select == Select::Copy {
                self.readers[at].before = Asked::now();
            }
            let since = Instant::now();
            match self.bench.store.submit(op, self.bench.now()) {
                Ok(Started::Pending(ticket)) => self.readers[at].asked = Some((ticket, since)),
                Ok(Started::Ready(reply)) => self.got(at, since, Ok(reply)),
                Err(StoreError::Busy) => {}
                Err(error) => panic!("a read: {error:?}"),
            }
        }
    }

    fn answered(&mut self, ticket: Ticket, result: Result<StoreReply, StoreError>) {
        let of = |reader: &Reader| reader.asked.is_some_and(|(asked, _)| asked == ticket);
        let Some(at) = self.readers.iter().position(of) else {
            return;
        };
        let (_, since) = self.readers[at].asked.take().expect("it was asked");
        self.got(at, since, result);
    }

    fn got(&mut self, at: usize, since: Instant, result: Result<StoreReply, StoreError>) {
        let old = self.old.expect("there are old records");
        let reader = &mut self.readers[at];
        let stretch = &old.stretches[reader.of];
        if stretch.select == Select::Copy {
            self.reads += 1;
            if self.counts {
                let copied = stretch.copied(reader.after, since, reader.before, &result);
                self.out.copied.push(copied);
            }
            reader.after = stretch.end(reader.after);
            if reader.after >= stretch.through {
                reader.of = (reader.of + 1) % old.stretches.len();
                reader.after = 0;
            }
            return;
        }
        let Ok(StoreReply::Page(page)) = result else {
            panic!("{result:?} is no page")
        };
        let ReadItems::Records(records) = &page.items else {
            panic!("a page of records")
        };
        self.reads += 1;
        if self.counts {
            self.out.reads.add(since.elapsed(), 1);
            self.out.read_records += records.len() as u64;
            let bytes = records.iter().map(|record| record.encoded_len() as u64);
            self.out.read_bytes += bytes.sum::<u64>();
        }
        reader.after = page.scanned_through.get();
        if reader.after >= stretch.through {
            reader.of = (reader.of + 1) % old.stretches.len();
            reader.after = 0;
        }
    }

    // Once a second.
    fn look(&mut self) -> Numbers {
        let page = Numbers::of(&self.bench.store);
        self.files.look(&self.bench.dir);
        if self.counts {
            self.out.memory = self.out.memory.max(page.sum("memory_bytes"));
            let mine = self.oldest();
            let theirs = page.get("unsynced_seconds");
            if (mine - theirs).abs() > 0.1 {
                self.differ("the oldest record in memory, in seconds", mine, theirs);
            }
        }
        page
    }

    // Seconds since the store got the oldest record that is not on the disk.
    fn oldest(&self) -> f64 {
        let sent = self.unsynced.iter().filter_map(|lane| lane.front());
        let oldest = sent.map(|sent| sent.at).min_by(f64::total_cmp);
        oldest.map_or(0.0, |at| self.begin.elapsed().as_secs_f64() - at)
    }

    fn differ(&mut self, what: &str, mine: f64, theirs: f64) {
        // Once is enough of each.
        if !self.out.differs.iter().any(|known| known.starts_with(what)) {
            let text = format!("{what}: {mine:.3} here, {theirs:.3} on the page");
            self.out.differs.push(text);
        }
    }

    // As a retention does, but by what was written since.
    fn trim(&mut self, past: &mut VecDeque<(u64, Vec<u64>)>, payload: usize, keep: u64) {
        let bytes = self.records * payload as u64;
        past.push_back((bytes, self.taken.clone()));
        let mut over = None;
        while past.front().is_some_and(|(then, _)| bytes - then > keep) {
            over = past.pop_front();
        }
        let Some((_, through)) = over else { return };
        let lanes = self.load.lanes.iter().zip(through);
        let floors = lanes.filter(|(_, through)| *through > 0);
        let floors = floors.map(|(lane, through)| Floor {
            key: lane.member.key,
            trimmed: Trimmed::Through(offset(through)),
        });
        self.bench.slot += 1;
        let op = StoreOp::SetFloors {
            applied: Slot(self.bench.slot),
            floors: floors.collect(),
        };
        self.bench.call_beside(op);
    }

    fn finish(&mut self, mark: &Mark, written: Option<Written>, payload: usize) {
        let system = System::now(&self.bench.dir);
        let page = Numbers::of(&self.bench.store);
        self.out.process = peak();
        self.out.seconds = mark.at.elapsed().as_secs_f64();
        self.out.records = self.records - mark.records;
        self.out.checked = page.get("checked_bytes_total") - mark.page.get("checked_bytes_total");
        let (_, last) = self.checked;
        if self.out.checked > 0.0 && self.begin.elapsed() > last + Duration::from_secs(3) {
            self.out.all_checked = Some(last.as_secs_f64());
        }
        for (name, time) in &system.threads {
            let before = mark.system.threads.get(name).unwrap_or(&0.0);
            let share = (time - before) / self.out.seconds * 100.0;
            // The readers count together.
            let name = name.trim_end_matches(|c: char| c == '-' || c.is_ascii_digit());
            *self.out.threads.entry(name.to_owned()).or_default() += share;
        }
        self.out.disk = (system.disk - mark.system.disk) / self.out.seconds * 100.0;

        let waited = system.no_core - mark.system.no_core;
        self.out.no_core = waited / self.out.seconds * 100.0;
        let syncs = |page: &Numbers| {
            page.get("data_sync_seconds_sum") + page.get("journal_sync_seconds_sum")
        };
        self.out.syncs = (syncs(&page) - syncs(&mark.page)) / self.out.seconds * 100.0;

        let mine = self.out.records as f64;
        let theirs = page.get("appended_records_total") - mark.page.get("appended_records_total");
        if mine != theirs {
            self.differ("records taken", mine, theirs);
        }
        let mine = (self.bytes - mark.bytes) as f64;
        let theirs = page.get("appended_bytes_total") - mark.page.get("appended_bytes_total");
        if mine != theirs {
            self.differ("bytes taken", mine, theirs);
        }
        let mine = (self.reads - mark.reads) as f64;
        let theirs = page.sum("reads_total") - mark.page.sum("reads_total");
        // Those that are being read count there already.
        if (theirs - mine).abs() > self.readers.len() as f64 {
            self.differ("reads", mine, theirs);
        }
        if self.out.gave_way.is_none() {
            self.out.gave_way = self.grows(mark.at.duration_since(self.begin).as_secs_f64());
        }

        // The buffer that was being filled is on the disk after this, and all
        // that is there belongs to records that were counted.
        let flushed = self.bench.store.submit(StoreOp::Flush, self.bench.now());
        self.counts = false;
        while flushed.is_ok() && self.synced < self.records && !self.bench.store.is_halted() {
            self.events();
            thread::park_timeout(Duration::from_millis(1));
        }
        let end = self.written();
        let theirs = Numbers::of(&self.bench.store).get("held_bytes");
        let mine = end.files.held as f64;
        if (mine - theirs).abs() > 0.02 * mine {
            self.differ("disk space of the files, in MiB", mine / MIB, theirs / MIB);
        }
        let Some(before) = written.filter(|before| before.records < end.records) else {
            return;
        };
        let bytes = ((end.records - before.records) * payload as u64) as f64;
        let grown = |ending| (end.files.len(ending) - before.files.len(ending)) as f64;
        let (index, data) = (grown(".index"), grown(".data"));
        self.out.index = index / bytes;
        self.out.framing = data / bytes - 1.0;
        self.out.journal = (end.bytes - before.bytes - index - data) / bytes;
    }

    // Whether what waits for the disk gets older and older. `from` is where
    // the part of the point that counts began.
    fn grows(&self, from: f64) -> Option<String> {
        let third = self.out.seconds / 3.0;
        let interval = self.bench.config.flush_interval.as_secs_f64();
        let most = |from: f64, to: f64| {
            let ages = self.ages.iter().filter(|(at, _)| (from..to).contains(at));
            ages.map(|(_, age)| *age).fold(interval, f64::max)
        };
        let first = most(from, from + third);
        let last = most(from + 2.0 * third, f64::MAX).max(self.oldest());
        (last > 1.5 * first + interval)
            .then(|| format!("the oldest record waits {last:.1} s after {first:.1} s at first"))
    }
}

const MIB: f64 = 1_048_576.0;

impl Bench {
    // For what is answered at once.
    fn call_beside(&mut self, op: StoreOp) {
        let done = self.store.submit(op, self.now());
        assert_eq!(done, Ok(Started::Ready(StoreReply::Done)));
    }
}
