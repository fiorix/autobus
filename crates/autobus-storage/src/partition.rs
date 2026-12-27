//! Payload allocation, sequential writes and restart verification.

use crate::index::{self, Index, Pointer, extend};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, OnceLock};

use crate::Config;
use crate::block::{self, Address, Bad, Decoded, Header, Keyed, Listed};
use crate::blocks::{Blocks, Placed};
use crate::inspect::Trouble;
use crate::io::{Device, Reads, finish, invalid, step};
use crate::journal::{Entry, Journal, State, Status};
use crate::kept::Kept;
use crate::pins::{self, File, Files, Update, Window};
use crate::read::damage;
use crate::trim::{Held, above, shared};
use autobus_core::id::{EpochKey, Member, Offset, Slot};
use autobus_core::range::{OffsetRange, union, without};
use autobus_core::record::Record;
use autobus_core::registry::RepairReceipt;
use autobus_core::store::{CopyRange, Startup, Survivor};
use autobus_core::time::MonoTime;

pub(crate) fn data_path(part: u64) -> String {
    format!("log/p-{part:08}.data")
}

/// Removes a file for good.
pub(crate) async fn remove(d: &Device, part: u64) -> io::Result<()> {
    unlink(d, part).await?;
    step().await;
    d.sync_dir(true)
}

// Without its records nobody finds the index, so that goes first.
async fn unlink(d: &Device, part: u64) -> io::Result<()> {
    step().await;
    d.remove(&index::path(part))?;
    step().await;
    d.remove(&data_path(part))
}

#[derive(Debug)]
pub(crate) struct Block {
    pub addr: Address,
    pub index: OnceLock<Pointer>,
    pub footer: OnceLock<Arc<OnceLock<Pointer>>>,
    pub intact: bool,
    pub count: usize,
    pub stamp: Option<block::Stamp>,
}
impl Block {
    pub fn new(h: &Header, stamp: Option<block::Stamp>) -> Self {
        Self {
            addr: h.address,
            index: OnceLock::new(),
            footer: OnceLock::new(),
            intact: true,
            stamp,
            count: h.epochs.values().map(|of| of.span.len() as usize).sum(),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Batch {
    pub records: Vec<Keyed>,
    pub bytes: usize,
    // Where the records of each epoch are, in their order. Every read looks
    // here, and there can be a great many records.
    places: BTreeMap<EpochKey, Vec<u32>>,
}

impl Batch {
    pub fn new(budget: usize) -> io::Result<Self> {
        let mut records = Vec::new();
        // Every accepted record is charged at least this much. Reserve
        // descriptors up front while the record owns its byte strings.
        records
            .try_reserve_exact(budget / block::OVERHEAD)
            .map_err(io::Error::other)?;
        Ok(Self {
            records,
            ..Self::default()
        })
    }

    /// Records that are only written, and that nobody looks for in here.
    pub fn of_copy(records: Vec<Keyed>) -> Self {
        Self {
            records,
            ..Self::default()
        }
    }

    /// Takes further records of an epoch, in their order.
    pub fn extend(&mut self, key: EpochKey, records: impl IntoIterator<Item = Record>) {
        let places = self.places.entry(key).or_default();
        for record in records {
            places.push(self.records.len() as u32);
            self.bytes += block::charge(&record);
            self.records.push((key, record));
        }
    }

    /// The epochs of which something is in here.
    pub fn keys(&self) -> impl Iterator<Item = EpochKey> {
        self.places.keys().copied()
    }

    pub fn has(&self, key: EpochKey) -> bool {
        self.places.contains_key(&key)
    }

    /// What is here of an epoch, from `first` on.
    pub fn of(&self, key: EpochKey, first: Offset) -> impl Iterator<Item = &Record> {
        let record = |at: &u32| &self.records[*at as usize].1;
        let places = self.places.get(&key).map_or(&[][..], Vec::as_slice);
        let from = places.partition_point(|at| record(at).position().offset() < first);
        places[from..].iter().map(record)
    }

    pub fn retain(&mut self, keeps: impl Fn(EpochKey) -> bool) {
        // In place: the room for them is set aside once and for all.
        self.records.retain(|(key, _)| keeps(*key));
        self.places.clear();
        self.bytes = 0;
        for (at, (key, record)) in self.records.iter().enumerate() {
            self.places.entry(*key).or_default().push(at as u32);
            self.bytes += block::charge(record);
        }
    }

    pub fn clear(&mut self) {
        self.records.clear();
        self.places.clear();
        self.bytes = 0;
    }
}

pub(crate) struct Flush {
    pub batch: Arc<Batch>,
    pub copy: Option<(RepairReceipt, Slot)>,
    pub commits: BTreeMap<EpochKey, Offset>,
    pub now: MonoTime,
    pub estimate: u64,
}

pub(crate) struct Partitions {
    pub config: Config,
    part: u64,
    seq: u64,
    offset: u64,
    allocated: u64,
    opened: MonoTime,
    index: Option<Index>,
    changed: Files,
}

impl Partitions {
    fn room(&self, alignment: usize) -> u64 {
        let remaining = self.config.partition_bytes - self.offset;
        self.index.as_ref().map_or(remaining, |index| {
            remaining.min(index.room(self.config.index_bytes, alignment))
        })
    }

    pub async fn changes(&mut self, d: &Device, closing: bool) -> Update {
        let mut files = std::mem::take(&mut self.changed);
        for (&part, file) in &mut files {
            file.measure(d.reads(), part).await;
        }
        let headroom = if files.is_empty() {
            None
        } else {
            Some(pins::headroom(d).await)
        };
        let open = (!closing && self.offset > 0).then(|| Window {
            part: self.part,
            opened: self.opened,
            room: self.room(d.alignment()),
        });
        Update {
            files,
            open,
            headroom,
        }
    }

    fn rotate(&mut self, now: MonoTime) -> io::Result<()> {
        self.part = self
            .part
            .checked_add(1)
            .ok_or_else(|| invalid("partition ids exhausted"))?;
        self.index = Some(Index::default());
        self.seq = 0;
        self.offset = 0;
        self.allocated = 0;
        self.opened = now;
        Ok(())
    }

    // Keep the failed suffix for restart verification. Drop only unused
    // allocation past EOF and never reuse this stream for another sync.
    pub async fn abandon(&mut self, d: &Device, now: MonoTime) -> io::Result<()> {
        d.discard_handles();
        if self.allocated != 0 {
            let path = data_path(self.part);
            step().await;
            if let Ok(len) = d.len(&path) {
                step().await;
                if let Err(e) = d.truncate(&path, len) {
                    eprintln!("release unused allocation in {path}: {e}");
                } else {
                    step().await;
                    if let Err(e) = d.sync_data(&path) {
                        eprintln!("sync abandoned {path}: {e}");
                    }
                }
            }
        }
        self.rotate(now)
    }

    // Only the index descriptor can be discarded. The data descriptor
    // still carries any deferred error from the current payload write.
    fn disable_index(&mut self, d: &Device, error: io::Error) {
        let path = index::path(self.part);
        eprintln!("stop indexing {path}: {error}");
        d.discard_index(&path);
        self.index = None;
    }

    pub async fn close(&mut self, d: &Device) -> io::Result<()> {
        if self.offset == 0 {
            return Ok(());
        }
        self.changed.entry(self.part).or_default();
        let path = data_path(self.part);
        step().await;
        d.sync_data(&path)?;
        if let Some(index) = &mut self.index
            && let Err(e) = index.close(d, self.part, self.config.index_bytes).await
        {
            self.disable_index(d, e);
        }
        if self.allocated > self.offset {
            step().await;
            d.truncate(&path, self.offset)?;
            step().await;
            d.sync_data(&path)?;
            self.allocated = self.offset;
        }
        Ok(())
    }

    /// Closes the file that is written to if it is old, or needed no more.
    pub async fn tick(&mut self, d: &Device, now: MonoTime, needed: bool) -> io::Result<()> {
        let is_old = now.saturating_since(self.opened) >= self.config.partition_age;
        if self.offset > 0 && (is_old || !needed) {
            self.close(d).await?;
            self.rotate(now)?;
        } else if let Some(index) = &mut self.index
            && self.offset > 0
        {
            self.changed.entry(self.part).or_default();
            if let Err(e) = index.tick(d, now).await {
                self.disable_index(d, e);
            }
        }
        Ok(())
    }

    // If a capacity probe fails, refuse new work until a successful
    // probe. The writer still owes the accepted batch to its callers.
    fn stop_admission(d: &Device, growth: u64) -> bool {
        d.full(growth, false).unwrap_or_else(|e| {
            eprintln!("check capacity: {e}");
            true
        })
    }

    pub async fn flush(
        &mut self,
        d: &Device,
        journal: &mut Journal,
        flush: &Flush,
        full: &mut bool,
    ) -> io::Result<Vec<Placed>> {
        if flush.batch.records.is_empty() {
            let (receipt, required_slot) =
                flush.copy.as_ref().expect("empty batch is a copy retry");
            // All records were compared on disk. A retry needs no new payload,
            // and a completion only if the journal does not know all of it: an
            // earlier one can have ended before it said so.
            let known = journal.state.copies.get(&receipt.key);
            let known = known.map_or(&[][..], Vec::as_slice);
            if *required_slot > journal.state.high || !without(&receipt.ranges, known).is_empty() {
                journal
                    .append(
                        d,
                        vec![Entry::Installed {
                            receipt: receipt.clone(),
                            required_slot: *required_slot,
                            ends: Vec::new(),
                        }],
                    )
                    .await?;
            }
            return Ok(Vec::new());
        }
        let mut blocks = Vec::new();
        let mut tails = BTreeMap::new();
        let mut ends = BTreeMap::new();
        let stamp = flush
            .copy
            .as_ref()
            .map(|(receipt, required_slot)| block::Stamp {
                decided_at: receipt.decided_at,
                required_slot: *required_slot,
            });
        let mut rest = &flush.batch.records[..];
        let is_crowded = flush.commits.len() > block::MAX_EPOCHS;
        while !rest.is_empty() {
            let mut size = block::ENVELOPE;
            let mut count = 0;
            let mut epochs = BTreeSet::new();
            for (key, r) in rest {
                if is_crowded && epochs.insert(*key) && epochs.len() > block::MAX_EPOCHS {
                    break;
                }
                // Already-held records were removed from a copy. A
                // logical gap starts a new physical block.
                if stamp.is_some()
                    && count > 0
                    && rest[count - 1].1.position().offset().next() != Some(r.position().offset())
                {
                    break;
                }
                let growth = block::charge(r);
                if size + growth > self.config.segment_bytes {
                    break;
                }
                count += 1;
                size += growth;
            }
            if count == 0 {
                return Err(invalid("record exceeds block budget"));
            }
            let (records, next) = rest.split_at(count);
            rest = next;
            let bound = size.next_multiple_of(d.alignment()) as u64;
            if self.offset != 0
                && (self.room(d.alignment()) < bound
                    || flush.now.saturating_since(self.opened) >= self.config.partition_age)
            {
                self.close(d).await?;
                self.rotate(flush.now)?;
            }
            let addr = Address {
                part: self.part,
                seq: self.seq,
                offset: self.offset,
                len: 0,
            };
            let block = block::encode(
                d.home(),
                addr,
                flush.estimate,
                records,
                &flush.commits,
                stamp,
                d.alignment(),
            );
            let path = data_path(self.part);
            let ranges = block.header.epochs.iter();
            let ranges = ranges.map(|(key, of)| (*key, of.span.last()));
            self.changed.entry(self.part).or_default().holds(ranges);
            let end = self.offset + block.bytes.len() as u64;
            if end > self.allocated {
                let target = end
                    .checked_next_multiple_of(self.config.allocation_step)
                    .unwrap_or(u64::MAX)
                    .min(self.config.partition_bytes);
                let growth = target - self.allocated;
                step().await;
                // Admission stops at the reserve. The writer spends it
                // on records that have already been acknowledged.
                *full |= Self::stop_admission(d, growth);
                step().await;
                d.preallocate(&path, self.allocated, growth)?;
                self.allocated = target;
                step().await;
                *full |= Self::stop_admission(d, 0);
            }
            if self.offset == 0 {
                self.opened = flush.now;
                step().await;
                d.sync_dir(true)?;
            }
            step().await;
            d.write(&path, self.offset, &block.bytes)?;
            self.offset = end;
            self.seq += 1;
            ends.insert(self.part, end);
            let mut held = Vec::with_capacity(block.header.epochs.len());
            for (&key, of) in &block.header.epochs {
                held.push((key, of.span));
                if stamp.is_none() {
                    let m = journal.state.epochs[&key].member;
                    tails.insert(key, (m, of.span.last(), of.commit));
                }
            }
            let entry = Arc::new(Block::new(&block.header, stamp));
            if let Some(index) = &mut self.index
                && let Err(e) = index
                    .add(d, &self.config, flush.now, entry.clone(), block.listed)
                    .await
            {
                self.disable_index(d, e);
            }
            blocks.push((entry, held));
        }
        step().await;
        d.sync_data(&data_path(self.part))?;
        let ends = ends.into_iter().collect();
        let completion = if let Some((receipt, required_slot)) = &flush.copy {
            let mut expected = flush.batch.records.iter();
            for (entry, _) in &blocks {
                let addr = entry.addr;
                let path = data_path(addr.part);
                step().await;
                let bytes = d.read(&path, addr.offset, addr.len as usize)?;
                let decoded = block::decode(d.home(), &bytes, addr)
                    .map_err(|e| crate::io::context("verify copy", &path, e))?;
                if decoded.stamp != stamp
                    || !decoded.bad.is_empty()
                    || decoded.records.len() != entry.count
                    || decoded
                        .records
                        .iter()
                        .ne(expected.by_ref().take(entry.count))
                {
                    return Err(invalid(format!(
                        "verify copy {path} at {}: different records",
                        addr.offset
                    )));
                }
            }
            Entry::Installed {
                receipt: receipt.clone(),
                required_slot: *required_slot,
                ends,
            }
        } else {
            Entry::Progress {
                tails: tails.into_values().collect(),
                ends,
                estimate: flush.estimate,
            }
        };
        journal.append(d, vec![completion]).await?;
        step().await;
        *full |= Self::stop_admission(d, 0);
        Ok(blocks)
    }
}

#[derive(Default)]
pub(crate) struct Verified {
    pub spans: Vec<OffsetRange>,
    /// The size of the records in each span.
    pub sizes: Vec<u64>,
    pub commit: Offset,
    /// The latest time that any record is stamped with.
    pub newest_ms: u64,
}

impl Verified {
    // Mostly it comes behind all others. If not, it can fill a hole, or be
    // there already.
    fn add(&mut self, record: &Record) -> io::Result<()> {
        let offset = record.position().offset();
        let mut span = OffsetRange::new(offset, offset).expect("record offset");
        let mut size = record.encoded_len() as u64;
        self.newest_ms = self.newest_ms.max(record.timestamp_ms());
        let mut at = self.spans.len();
        if self.spans.last().is_some_and(|last| offset <= last.last()) {
            at = self.spans.partition_point(|of| of.last() < offset);
            if self.spans[at].contains(offset) {
                return Ok(());
            }
        }
        let mut join = |at: usize| {
            span = extend(span, self.spans[at]);
            size = size
                .checked_add(self.sizes[at])
                .ok_or_else(|| invalid("retained size overflow"))?;
            io::Result::Ok(())
        };
        let mut around = at..at;
        if at > 0 && self.spans[at - 1].last().next() == Some(offset) {
            join(at - 1)?;
            around.start -= 1;
        }
        if self.spans.get(at).map(|of| of.first()) == offset.next() {
            join(at)?;
            around.end += 1;
        }
        self.spans.splice(around.clone(), [span]);
        self.sizes.splice(around, [size]);
        Ok(())
    }

    /// What of it lies above `floor`.
    pub fn held(&self, floor: Offset) -> Held {
        let spans = self.spans.iter().copied();
        Held::above(floor, spans.zip(self.sizes.iter().copied()))
    }

    fn survivor(&self, key: EpochKey, state: &State) -> io::Result<Survivor> {
        let saved = state
            .epochs
            .get(&key)
            .ok_or_else(|| invalid(format!("missing journal history for {key}")))?;
        let floor = state.floors.of(key);
        let held = self.held(floor);
        let durable = held.through;
        let beyond: Vec<_> = held.beyond.into_iter().map(|(span, _)| span).collect();
        // A receipt can cover records that survived the data sync but
        // lost the progress frame. It says nothing about gaps below it.
        let mut known: Vec<_> = OffsetRange::after(Offset::ZERO, saved.tail)
            .into_iter()
            .collect();
        for receipt in &saved.receipts {
            known.extend_from_slice(&receipt.ranges);
        }
        if let Status::Sealed(report) = &saved.status {
            known.extend_from_slice(&report.beyond);
            known.extend_from_slice(&report.unavailable);
        }
        let unavailable = above(floor, &missing(known, &self.spans));
        let clean = !saved.dirty
            && saved.tail == durable
            && beyond.is_empty()
            && unavailable.is_empty()
            && !matches!(saved.status, Status::Open);
        Ok(Survivor {
            key,
            member: Some(saved.member),
            marker: saved.marker(),
            clean,
            fenced: saved.fence.is_some(),
            floor,
            durable,
            beyond,
            unavailable,
            // Only what every member was known to hold was ever trimmed.
            saved_commit: saved.committed.max(self.commit).max(floor).min(durable),
        })
    }
}

fn missing(mut known: Vec<OffsetRange>, verified: &[OffsetRange]) -> Vec<OffsetRange> {
    known.sort_unstable();
    let mut verified = verified.iter().peekable();
    let mut holes: Vec<OffsetRange> = Vec::new();
    let mut previous = 0;
    for span in known {
        let mut first = span.first().get().max(previous + 1);
        let last = span.last().get();
        previous = previous.max(last);
        while first <= last {
            while verified.peek().is_some_and(|r| r.last().get() < first) {
                verified.next();
            }
            let mut end = last;
            if let Some(good) = verified.peek() {
                if good.first().get() <= first {
                    first = good.last().get() + 1;
                    continue;
                }
                end = end.min(good.first().get() - 1);
            }
            if holes.last().is_some_and(|r| r.last().get() + 1 == first) {
                first = holes.pop().expect("adjacent hole").first().get();
            }
            holes.push(
                OffsetRange::new(
                    Offset::new(first).expect("within span"),
                    Offset::new(end).expect("within span"),
                )
                .expect("nonempty gap"),
            );
            first = end + 1;
        }
    }
    holes
}

fn merge_copies(mut copies: Vec<CopyRange>) -> Vec<CopyRange> {
    copies.sort_unstable_by_key(|copy| (copy.key, copy.decided_at, copy.range));
    let mut merged = Vec::<CopyRange>::new();
    for copy in copies {
        if let Some(last) = merged.last_mut()
            && last.key == copy.key
            && last.decided_at == copy.decided_at
            && last.range.last().get() + 1 >= copy.range.first().get()
        {
            last.range =
                OffsetRange::new(last.range.first(), last.range.last().max(copy.range.last()))
                    .expect("union of adjacent ranges");
        } else {
            merged.push(copy);
        }
    }
    merged
}

pub(crate) struct Recovery {
    pub files: Partitions,
    pub allocations: Files,
    pub headroom: u64,
    pub startup: Startup,
    pub blocks: Blocks,
    pub coverage: BTreeMap<EpochKey, Verified>,
    /// The copies on record that are not there, or are broken.
    pub lost: BTreeMap<EpochKey, Vec<OffsetRange>>,
    pub kept: Kept,
    pub estimate: u64,
    /// Files that are given up and could not be removed.
    pub left: Vec<u64>,
    /// The damaged blocks, by file and place.
    pub damaged: Vec<(u64, u64)>,
}

/// What the data files have, as a start finds it, and what is not on record.
pub(crate) struct Scan {
    pub startup: Startup,
    pub files: Vec<Found>,
    pub allocations: Files,
    pub blocks: Blocks,
    pub coverage: BTreeMap<EpochKey, Verified>,
    /// The copies on record that are not there, or are broken.
    pub lost: BTreeMap<EpochKey, Vec<OffsetRange>>,
    pub kept: Kept,
    /// Those that are there and not on record.
    pub news: BTreeMap<EpochKey, Vec<OffsetRange>>,
    /// Epochs of which the journal has it differently.
    pub tails: Vec<(Member, Offset, Offset)>,
    /// Those that are trimmed whole.
    pub retired: Vec<EpochKey>,
    /// The damaged blocks, by file and place. One that nobody was told of can
    /// be half written, and is not among them, nor is one of which another
    /// copy was made since.
    pub damaged: Vec<(u64, u64)>,
    // Through where files are in use that the journal does not know of.
    ends: Vec<(u64, u64)>,
    // What is left out in front of those.
    torn: Vec<(u64, Vec<(u64, u64)>)>,
    estimate: u64,
    // The highest number of a file that there ever was.
    last: u64,
}

/// A data file, as far as it can be made out.
pub(crate) struct Found {
    pub part: u64,
    pub len: u64,
    /// Nothing behind this is a block.
    pub end: u64,
    pub cut: bool,
    confirmed: u64,
}

/// What a start does while it has a block in memory anyway.
pub(crate) trait OnTheWay {
    fn block(&mut self, path: &str, block: &Arc<Block>, listed: Listed);
    fn end(&mut self, path: &str, file: &Found) -> io::Result<()>;
}

/// Somebody who only looks.
impl OnTheWay for () {
    fn block(&mut self, _: &str, _: &Arc<Block>, _: Listed) {}
    fn end(&mut self, _: &str, _: &Found) -> io::Result<()> {
        Ok(())
    }
}

// Every index is made again, and what is not in use of a file is cut off.
struct Repair<'a> {
    d: &'a Device,
    config: &'a Config,
    index: Option<Index>,
}

impl Repair<'_> {
    fn give_up(&mut self, what: &str, path: &str, e: io::Error) {
        eprintln!("{what} index for {path}: {e}");
        self.d.discard_handles();
        self.index = None;
    }
}

impl OnTheWay for Repair<'_> {
    fn block(&mut self, path: &str, block: &Arc<Block>, listed: Listed) {
        if let Some(index) = &mut self.index
            && let Err(e) =
                finish(index.add(self.d, self.config, MonoTime::ZERO, block.clone(), listed))
        {
            self.give_up("rebuild", path, e);
        }
    }

    fn end(&mut self, path: &str, file: &Found) -> io::Result<()> {
        // The limit is for files that still grow. This one may date from a
        // time when it was higher.
        if let Some(index) = &mut self.index
            && let Err(e) = finish(index.close(self.d, file.part, u64::MAX))
        {
            self.give_up("close", path, e);
        }
        self.index = Some(Index::default());
        if file.cut {
            self.d.truncate(path, file.end)?;
        }
        if file.cut || file.len > file.confirmed {
            self.d.sync_data(path)?;
        }
        Ok(())
    }
}

// Whether a header is that of a block which can be at this place.
fn placed(a: &Address, part: u64, offset: u64, alignment: usize) -> bool {
    a.part == part
        && a.offset == offset
        && a.len > 0
        && (a.len as usize).is_multiple_of(alignment)
        && a.len as usize <= crate::MAX_BLOCK
}

// Refuses a store that this disk cannot read block by block. Nothing of it is
// damaged, and it must not look as if. The blocks themselves would not always
// tell: a search passes over what begins between two steps.
fn check_steps(d: &dyn Reads, state: &State) -> io::Result<()> {
    let steps = d.alignment() as u64;
    match state.steps {
        Some(written) if written < steps => Err(invalid(format!(
            "this disk can only be read in steps of {steps} bytes, and the store was written in \
             steps of {written}. It is not damaged, but it needs a disk that takes such steps"
        ))),
        _ => Ok(()),
    }
}

/// Where the blocks of a file are, before anybody looks at their records.
#[derive(Default)]
pub(crate) struct Heads {
    pub len: u64,
    pub confirmed: u64,
    /// Through where they are whole and follow each other, up to where the
    /// file is confirmed, and what is there if that is not all.
    pub whole: u64,
    pub trouble: Option<Trouble>,
    // With what those say is in them that nobody had confirmed yet.
    blocks: Vec<(Address, Vec<(EpochKey, Offset)>)>,
    // What the others say is in them.
    file: File,
    // Where the stretches begin that nobody can make out.
    unknown: Vec<u64>,
    // The last place that the disk does not give back.
    unreadable: Option<u64>,
}

// The head of the block that begins here, with so much of the file `left`. The
// file `is_cut` if it is shorter than what was confirmed of it.
fn head(
    d: &dyn Reads,
    part: u64,
    offset: u64,
    left: u64,
    is_cut: bool,
) -> io::Result<Result<Header, Trouble>> {
    let path = data_path(part);
    let alignment = d.alignment();
    let Some(mut page) = d.probe(&path, offset, alignment)? else {
        return Ok(Err(Trouble::Unreadable));
    };
    let Some(len) = block::header_len(&page) else {
        return Ok(Err(match block::is_named(&page) {
            true => Trouble::BrokenHeader,
            false => Trouble::NoHeader,
        }));
    };
    // Between two blocks can be anything, also what looks like a head.
    if !block::says(&page, part, offset) {
        return Ok(Err(Trouble::BrokenHeader));
    }
    let pages = len.next_multiple_of(alignment);
    if pages as u64 > left {
        return Ok(Err(match is_cut {
            true => Trouble::CutShort,
            false => Trouble::BrokenHeader,
        }));
    }
    if pages > alignment {
        page = match d.probe(&path, offset, pages)? {
            Some(page) => page,
            None => return Ok(Err(Trouble::Unreadable)),
        };
    }
    block::check_format(d.home(), &page, part, offset)?;
    let head = block::header(d.home(), &page);
    let head = head.filter(|of| placed(&of.address, part, offset, alignment));
    Ok(head.ok_or(Trouble::BrokenHeader))
}

/// Goes from head to head through all files but those that are given up. It
/// fails if another version wrote one of the blocks, or if the disk cannot read
/// them one by one.
pub(crate) fn heads(d: &dyn Reads, state: &State) -> io::Result<BTreeMap<u64, Heads>> {
    check_steps(d, state)?;
    let parts = d.partitions()?.into_iter();
    let parts = parts.filter(|part| !state.dropped.contains(part));
    let of = |part| {
        let confirmed = state.confirmed.get(&part).copied().unwrap_or(0);
        let torn = state.torn.get(&part).map_or(&[][..], Vec::as_slice);
        Ok((part, follow(d, part, confirmed, torn)?))
    };
    parts.map(of).collect()
}

// A block, and what is good of it. `None` is one that the disk does not give
// back. Like a head, it counts as damaged only after a second look.
fn whole(d: &dyn Reads, addr: Address) -> io::Result<Option<io::Result<Decoded>>> {
    let look = || {
        let data = d.probe(&data_path(addr.part), addr.offset, addr.len as usize)?;
        io::Result::Ok(data.map(|data| block::decode(d.home(), &data, addr)))
    };
    match look()? {
        Some(Ok(decoded)) if decoded.bad.is_empty() && !decoded.rebuilt => Ok(Some(Ok(decoded))),
        _ => look(),
    }
}

fn follow(d: &dyn Reads, part: u64, confirmed: u64, torn: &[(u64, u64)]) -> io::Result<Heads> {
    let path = data_path(part);
    let mut heads = Heads {
        len: d.len(&path)?,
        confirmed,
        ..Heads::default()
    };
    let mut offset = 0;
    let mut seq = 0;
    // Where the last one ended, and whether there was none in the place where
    // the next one should be.
    let mut end = 0;
    let mut is_lost = false;
    let mut torn = torn.iter().peekable();
    while heads.len.saturating_sub(offset) >= d.alignment() as u64 {
        if let Some((_, to)) = torn.next_if(|(from, _)| *from <= offset) {
            offset = offset.max(*to);
            is_lost = false;
            continue;
        }
        let left = heads.len - offset;
        let look = || head(d, part, offset, left, heads.len < confirmed);
        let found = match look()? {
            // Between two heads there is none at most places, and what looks
            // like one can be long.
            Err(trouble) if is_lost && trouble != Trouble::Unreadable => Err(trouble),
            Err(_) => look()?,
            found => found,
        };
        let found = found.and_then(|head| {
            let a = head.address;
            // Each of those in between took a page at least.
            let most = (offset - end) / d.alignment() as u64;
            if a.seq.checked_sub(seq).is_none_or(|more| more > most) {
                Err(Trouble::Gap {
                    expected: seq,
                    found: a.seq,
                })
            } else if u64::from(a.len) > left {
                Err(Trouble::CutShort)
            } else {
                Ok(head)
            }
        });
        let counts = heads.trouble.is_none() && offset < confirmed;
        match found {
            Ok(head) => {
                offset += u64::from(head.address.len);
                end = offset;
                let ranges = head.epochs.iter();
                let mut ranges: Vec<_> = ranges.map(|(key, of)| (*key, of.span.last())).collect();
                if offset <= confirmed {
                    heads.file.holds(std::mem::take(&mut ranges));
                }
                heads.blocks.push((head.address, ranges));
                seq = head
                    .address
                    .seq
                    .checked_add(1)
                    .ok_or_else(|| invalid(format!("block sequence overflow in {path}")))?;
                is_lost = false;
                if counts {
                    heads.whole = offset;
                }
            }
            Err(trouble) => {
                if !std::mem::replace(&mut is_lost, true) {
                    heads.unknown.push(offset);
                }
                if trouble == Trouble::Unreadable {
                    heads.unreadable = Some(offset);
                }
                if counts {
                    heads.trouble = Some(trouble);
                }
                offset += d.alignment() as u64;
            }
        }
    }
    if heads.trouble.is_none() && heads.whole < confirmed {
        heads.trouble = Some(Trouble::CutShort);
    }
    Ok(heads)
}

/// Whether a file or its index is there, or may be.
pub(crate) fn is_left(d: &dyn Reads, part: u64) -> bool {
    [data_path(part), index::path(part)].iter().any(|path| {
        let len = d.len(path);
        !len.is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
    })
}

/// What a file and its index take, unless the disk does not tell.
pub(crate) fn allocated(d: &dyn Reads, part: u64) -> Option<u64> {
    let mut file = File::default();
    finish(file.measure(d, part));
    file.allocated()
}

/// Reads all blocks of all files but those that are given up.
pub(crate) fn scan(
    d: &dyn Reads,
    state: &State,
    heads: BTreeMap<u64, Heads>,
    way: &mut dyn OnTheWay,
) -> io::Result<Scan> {
    let is_over = |key: &EpochKey| state.floors.whole(*key);
    let mut ends = Vec::new();
    let mut left_out = Vec::new();
    let mut estimate = state.estimate;
    let mut copies = Vec::new();
    let mut high = state.high;
    let mut decisions = BTreeMap::new();
    let mut coverage: BTreeMap<EpochKey, Verified> = state
        .epochs
        .keys()
        .filter(|key| !is_over(key))
        .map(|k| (*k, Verified::default()))
        .collect();
    let mut blocks = Blocks::default();
    let mut last = state.confirmed.keys().next_back().copied().unwrap_or(0);
    last = last.max(state.last);
    let mut allocations = Files::new();
    let mut files = Vec::new();
    let mut damaged = Vec::new();
    for part in d.partitions()? {
        last = last.max(part);
        if state.dropped.contains(&part) {
            let mut file = File::given_up();
            finish(file.measure(d, part));
            allocations.insert(part, file);
        }
    }
    for (part, heads) in heads {
        let Heads {
            len,
            confirmed,
            mut file,
            unknown,
            mut unreadable,
            ..
        } = heads;
        let path = data_path(part);
        // Of a block that nobody had confirmed counts all of it or nothing.
        // This is through where that is decided: what lies in front of a whole
        // one and is none is left out, and is no damage.
        let mut settled = confirmed;
        let mut torn = Vec::new();
        // What those say is in them that the disk does not give back, behind
        // the last whole one.
        let mut held_back = Vec::new();
        for (addr, holds) in heads.blocks {
            let next = addr.offset + u64::from(addr.len);
            let is_confirmed = next <= confirmed;
            let Some(decoded) = whole(d, addr)? else {
                unreadable = unreadable.max(Some(addr.offset));
                match is_confirmed {
                    true => damaged.push((part, addr.offset, None)),
                    false => held_back.extend(holds),
                }
                continue;
            };
            if is_confirmed && !decoded.as_ref().is_ok_and(|of| of.bad.is_empty()) {
                let bad = decoded.as_ref().ok().map(|of| of.bad.clone());
                damaged.push((part, addr.offset, bad));
            }
            let is_whole = |of: &Decoded| of.bad.is_empty() && !of.rebuilt;
            let Some(decoded) = decoded.ok().filter(|of| is_confirmed || is_whole(of)) else {
                continue;
            };
            if !is_confirmed {
                if settled < addr.offset {
                    torn.push((settled, addr.offset));
                }
                settled = next;
                held_back.clear();
                file.holds(holds);
            }
            let head = &decoded.header;
            if decoded.rebuilt {
                eprintln!("reconstructed message IDs in {path} at {}", addr.offset);
            }
            let mut entry = Block::new(&decoded.header, decoded.stamp);
            let ranges = head.epochs.iter();
            let mut held: Vec<_> = ranges.map(|(key, of)| (*key, of.span)).collect();
            if let Some(stamp) = decoded.stamp {
                let (&key, _) = head.epochs.first_key_value().expect("decoded one copy key");
                if is_over(&key) {
                    continue;
                }
                if decisions
                    .insert(key, stamp.decided_at)
                    .is_some_and(|old| old != stamp.decided_at)
                {
                    return Err(invalid(format!(
                        "conflicting copy decisions in {path} for {key}"
                    )));
                }
                let mut good = Verified::default();
                for (_, record) in &decoded.records {
                    good.add(record)?;
                }
                high = high.max(stamp.required_slot);
                copies.extend(good.spans.iter().map(|&range| CopyRange {
                    key,
                    decided_at: stamp.decided_at,
                    range,
                }));
                // Whatever was there before counts where this is damaged.
                held = good.spans.into_iter().map(|range| (key, range)).collect();
            } else {
                for (key, record) in decoded.records.iter().filter(|(key, _)| !is_over(key)) {
                    let v = coverage
                        .get_mut(key)
                        .ok_or_else(|| invalid(format!("{path}: missing open for {key}")))?;
                    v.add(record)
                        .map_err(|e| crate::io::context("scan", &path, e))?;
                    v.commit = v.commit.max(head.epochs[key].commit);
                }
                // Here too, what is good in an earlier block counts where this
                // one is damaged. Otherwise it is the only one to name.
                if !decoded.bad.is_empty() {
                    let parts = held.into_iter().flat_map(|(key, range)| {
                        let earlier = coverage.get(&key).map_or(&[][..], |own| &own.spans);
                        let bad = shared(damage(&decoded.bad, key), earlier);
                        let parts = without(&[range], &bad).into_iter();
                        parts.map(move |part| (key, part))
                    });
                    held = parts.collect();
                }
            }
            estimate = estimate.max(head.estimate);
            entry.intact = decoded.bad.is_empty();
            let entry = Arc::new(entry);
            way.block(&path, &entry, decoded.listed);
            for (key, range) in held {
                if state.floors.of(key) < range.last() {
                    blocks.add(key, range, &entry);
                }
            }
        }
        // A read failure is not proof of a torn last write.
        let end = if unreadable.is_some_and(|at| at >= settled) {
            file.holds(held_back);
            len
        } else {
            len.min(settled)
        };
        let found = Found {
            part,
            len,
            end,
            // Bytes past the end are not cut off without what is allocated
            // for them.
            cut: len > end || d.has_slack(&path)?,
            confirmed,
        };
        way.end(&path, &found)?;
        files.push(found);
        if settled > confirmed {
            ends.push((part, settled));
        }
        if !torn.is_empty() {
            left_out.push((part, torn));
        }
        // What is cut off or left out was nothing that anybody was told of.
        let mut unknown = unknown.into_iter();
        let unknown = unknown.find(|at| *at < confirmed || (settled..end).contains(at));
        file.unknown = unknown.is_some();
        // How many blocks there were from there on, nobody knows.
        let unknown = unknown.filter(|at| *at < confirmed);
        damaged.extend(unknown.map(|at| (part, at, None)));
        finish(file.measure(d, part));
        allocations.insert(part, file);
    }
    let copies = merge_copies(copies);
    // A copy that was on the disk when the last run ended, and of which the
    // journal did not say so any more.
    let mut news: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for copy in &copies {
        news.entry(copy.key).or_default().push(copy.range);
    }
    news.retain(|key, found| {
        let known = state.copies.get(key).map_or(&[][..], Vec::as_slice);
        *found = without(&above(state.floors.of(*key), found), known);
        !found.is_empty()
    });
    let mut lost = BTreeMap::new();
    for (&key, known) in &state.copies {
        let at = copies.partition_point(|copy| copy.key < key);
        let here = copies[at..].iter().take_while(|copy| copy.key == key);
        let own = coverage.get(&key).map_or(&[][..], |own| &own.spans);
        let here = here.map(|copy| copy.range).chain(own.iter().copied());
        let known = without(known, &union(here.collect()));
        if !known.is_empty() {
            lost.insert(key, known);
        }
    }
    let mut epochs = Vec::new();
    for (&key, v) in &coverage {
        epochs.push(v.survivor(key, state)?);
    }
    let mut kept = Kept::default();
    let own = coverage.iter();
    let own = own.flat_map(|(key, own)| own.spans.iter().map(|range| (*key, *range)));
    let copied = copies.iter().map(|copy| (copy.key, copy.range));
    let here: Vec<_> = own.chain(copied).collect();
    let missing = epochs.iter().map(|of| (of.key, &of.unavailable));
    for (key, ranges) in missing.chain(lost.iter().map(|(key, of)| (*key, of))) {
        kept.lose(key, ranges);
    }
    // What the member lost itself can have been copied since.
    for (key, range) in here {
        for range in above(state.floors.of(key), &[range]) {
            kept.add(key, range);
        }
    }
    let is_missed = |bad: &Option<Bad>| match bad {
        Some(bad) => bad.iter().any(|(key, bad)| kept.is_gone(*key, bad)),
        // Nobody can tell what it had.
        None => kept.is_any_gone(),
    };
    damaged.retain(|(_, _, bad)| is_missed(bad));
    let damaged = damaged.into_iter().map(|(part, at, _)| (part, at));
    let damaged = damaged.collect();
    // An epoch that is not clean stays so, also when a later start finds
    // nothing wrong: a block can be read again, or be trimmed.
    let tails: Vec<_> = epochs
        .iter()
        .filter_map(|epoch| {
            let saved = &state.epochs[&epoch.key];
            let news = saved.tail < epoch.durable || (!epoch.clean && !saved.dirty);
            news.then_some((saved.member, epoch.durable, epoch.saved_commit))
        })
        .collect();
    let retired: Vec<_> = state
        .epochs
        .keys()
        .filter(|key| is_over(key))
        .copied()
        .collect();
    // By now a start has cut off what it can.
    let startup = Startup {
        last_boot: state.boot,
        clean_shutdown: state.clean,
        highest_slot: high,
        full: d.full(0, false)?,
        epochs,
        copies,
    };
    Ok(Scan {
        startup,
        files,
        allocations,
        blocks,
        coverage,
        lost,
        kept,
        news,
        tails,
        retired,
        damaged,
        ends,
        torn: left_out,
        estimate,
        last,
    })
}

pub(crate) fn recover(
    d: &Device,
    config: Config,
    journal: &mut Journal,
    heads: BTreeMap<u64, Heads>,
) -> io::Result<Recovery> {
    let state = &journal.state;
    // One of these can still be there, or be back after a crash.
    let mut removed = Vec::new();
    let mut left = Vec::new();
    for &part in &state.dropped {
        match finish(unlink(d, part)) {
            Ok(()) => removed.push(part),
            Err(e) => {
                eprintln!("remove {}: {e}", data_path(part));
                left.push(part);
            }
        }
    }
    if !removed.is_empty() {
        d.sync_dir(true)?;
    }
    let mut repair = Repair {
        d,
        config: &config,
        index: Some(Index::default()),
    };
    let found = scan(d.reads(), state, heads, &mut repair)?;
    for (part, file) in &found.allocations {
        if file.unknown {
            let path = data_path(*part);
            eprintln!("{path} has a block that nobody can make out");
        }
    }
    let mut changes = Vec::new();
    if !removed.is_empty() {
        changes.push(Entry::Removed(removed));
    }
    if !found.retired.is_empty() {
        changes.push(Entry::Dropped {
            applied: state.high,
            floors: Vec::new(),
            parts: Vec::new(),
            retired: found.retired,
        });
    }
    let high = found.startup.highest_slot;
    let nothing = found.ends.is_empty() && found.tails.is_empty() && found.news.is_empty();
    if !nothing || high > state.high {
        // Do not let the next crash turn a prefix we advertised into
        // an unconfirmed write, or lose a copy that nobody misses. Every
        // contributing file was synced above.
        changes.push(Entry::Rescanned {
            tails: found.tails,
            copies: found.news.into_iter().collect(),
            ends: found.ends,
            torn: found.torn,
        });
        if high > state.high {
            changes.push(Entry::CopyScan(high));
        }
    }
    let mut startup = found.startup;
    if !changes.is_empty() {
        finish(journal.append(d, changes))?;
        // That took room, or made some.
        startup.full = d.full(0, false)?;
    }
    let files = Partitions {
        config,
        part: found
            .last
            .checked_add(1)
            .ok_or_else(|| invalid("partition ids exhausted"))?,
        seq: 0,
        offset: 0,
        allocated: 0,
        opened: MonoTime::ZERO,
        index: Some(Index::default()),
        changed: Files::new(),
    };
    Ok(Recovery {
        files,
        allocations: found.allocations,
        headroom: d.headroom()?,
        startup,
        blocks: found.blocks,
        coverage: found.coverage,
        lost: found.lost,
        kept: found.kept,
        estimate: found.estimate,
        left,
        damaged: found.damaged,
    })
}
