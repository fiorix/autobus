//! Payload allocation, sequential writes and restart verification.

use crate::index::{self, Index, Pointer};
use crate::io::finish;
use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, OnceLock};

use crate::Config;
use crate::block::{self, Address, Header, Keyed};
use crate::blocks::{Blocks, Placed};
use crate::io::{Device, invalid, step};
use crate::journal::{Entry, Journal, State, Status};
use crate::pins::{self, File, Files, Update, Window};
use crate::trim::{Held, above};
use autobus_core::id::{EpochKey, Offset, Slot};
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
            count: h.chunks.iter().map(|c| c.offsets.len()).sum(),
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
            file.measure(d, part).await;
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
            && let Err(e) = index.close(d, self.config.index_bytes).await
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
        while !rest.is_empty() {
            let mut size = block::ENVELOPE;
            let mut count = 0;
            for (_, r) in rest {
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
                addr,
                flush.estimate,
                records,
                &flush.commits,
                stamp,
                d.alignment(),
            );
            let path = data_path(self.part);
            let ranges = block.header.ranges.iter();
            let ranges = ranges.map(|(key, (span, _))| (*key, span.last()));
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
            let mut held = Vec::with_capacity(block.header.ranges.len());
            for (&key, (span, commit)) in &block.header.ranges {
                held.push((key, *span));
                if stamp.is_none() {
                    let m = journal.state.epochs[&key].member;
                    tails.insert(key, (m, span.last(), *commit));
                }
            }
            let entry = Arc::new(Block::new(&block.header, stamp));
            if let Some(index) = &mut self.index
                && let Err(e) = index
                    .add(
                        d,
                        &self.config,
                        flush.now,
                        entry.clone(),
                        &block.header,
                        records,
                    )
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
                let decoded = block::decode(&bytes, addr)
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
}

impl Verified {
    fn add(&mut self, offset: Offset, bytes: usize) -> io::Result<()> {
        if let Some(last) = self.spans.last_mut() {
            if offset <= last.last() {
                return Err(invalid("overlapping block ranges"));
            }
            if last.last().next() == Some(offset) {
                *last = OffsetRange::new(last.first(), offset).expect("ascending offsets");
                let size = self.sizes.last_mut().expect("one for each span");
                *size = size
                    .checked_add(bytes as u64)
                    .ok_or_else(|| invalid("retained size overflow"))?;
                return Ok(());
            }
        }
        self.spans
            .push(OffsetRange::new(offset, offset).expect("record offset"));
        self.sizes.push(bytes as u64);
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
    pub estimate: u64,
    /// Files that are given up and could not be removed.
    pub left: Vec<u64>,
}

pub(crate) fn recover(d: &Device, config: Config, journal: &mut Journal) -> io::Result<Recovery> {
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
    let whole = |key: &EpochKey| state.floors.whole(*key);
    let mut ends = Vec::new();
    let mut estimate = state.estimate;
    let mut copies = Vec::new();
    let mut high = state.high;
    let mut decisions = BTreeMap::new();
    let mut coverage: BTreeMap<EpochKey, Verified> = state
        .epochs
        .keys()
        .filter(|key| !whole(key))
        .map(|k| (*k, Verified::default()))
        .collect();
    let mut blocks = Blocks::default();
    let mut last = state.confirmed.keys().next_back().copied().unwrap_or(0);
    last = last.max(state.last);
    let alignment = d.alignment();
    let mut allocations = Files::new();
    for part in d.partitions()? {
        last = last.max(part);
        if left.contains(&part) {
            let mut file = File::given_up();
            finish(file.measure(d, part));
            allocations.insert(part, file);
            continue;
        }
        let file = allocations.entry(part).or_default();
        let path = data_path(part);
        let len = d.len(&path)?;
        let confirmed = state.confirmed.get(&part).copied().unwrap_or(0);
        let mut offset = 0;
        let mut seq = 0;
        let mut resync = false;
        let mut valid_end = 0;
        let mut unreadable = false;
        let mut index = Index::default();
        let mut indexed = true;
        while len - offset >= alignment as u64 {
            let Some(first) = d.probe(&path, offset, alignment)? else {
                unreadable = true;
                resync = true;
                offset += alignment as u64;
                continue;
            };
            let Some(hlen) = block::header_len(&first)
                .filter(|&n| n <= crate::MAX_BLOCK && n as u64 <= len - offset)
            else {
                resync = true;
                offset += alignment as u64;
                continue;
            };
            let page = if hlen > alignment {
                let n = hlen.next_multiple_of(alignment);
                if n as u64 > len - offset {
                    break;
                }
                let Some(page) = d.probe(&path, offset, n)? else {
                    unreadable = true;
                    resync = true;
                    offset += alignment as u64;
                    continue;
                };
                page
            } else {
                first
            };
            let head = block::header(&page).filter(|h| {
                let a = h.address;
                a.part == part
                    && a.offset == offset
                    && (a.seq == seq || (resync && a.seq >= seq))
                    && a.len > 0
                    && (a.len as usize).is_multiple_of(alignment)
                    && a.len as usize <= crate::MAX_BLOCK
                    && a.len as u64 <= len - offset
            });
            let Some(head) = head else {
                resync = true;
                offset += alignment as u64;
                continue;
            };
            file.unknown |= resync;
            file.holds(
                head.ranges
                    .iter()
                    .map(|(key, (span, _))| (*key, span.last())),
            );
            let addr = head.address;
            let data = d.probe(&path, offset, addr.len as usize)?;
            offset += addr.len as u64;
            seq = addr
                .seq
                .checked_add(1)
                .ok_or_else(|| invalid(format!("block sequence overflow in {path}")))?;
            resync = false;
            let Some(data) = data else {
                unreadable = true;
                continue;
            };
            let Ok(decoded) = block::decode(&data, addr) else {
                continue;
            };
            if offset > confirmed && !decoded.bad.is_empty() {
                continue;
            }
            if decoded.rebuilt {
                eprintln!("reconstructed message IDs in {path} at {}", addr.offset);
            }
            let mut entry = Block::new(&decoded.header, decoded.stamp);
            let mut held: Vec<_> = head.ranges.iter().map(|(k, (of, _))| (*k, *of)).collect();
            if let Some(stamp) = decoded.stamp {
                let (&key, _) = head.ranges.first_key_value().expect("decoded one copy key");
                if whole(&key) {
                    valid_end = offset;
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
                    good.add(record.position().offset(), record.encoded_len())?;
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
                for (key, record) in decoded.records.iter().filter(|(key, _)| !whole(key)) {
                    let v = coverage
                        .get_mut(key)
                        .ok_or_else(|| invalid(format!("{path}: missing open for {key}")))?;
                    v.add(record.position().offset(), record.encoded_len())
                        .map_err(|e| crate::io::context("scan", &path, e))?;
                    v.commit = v.commit.max(head.ranges[key].1);
                }
            }
            estimate = estimate.max(head.estimate);
            entry.intact = decoded.bad.is_empty();
            let entry = Arc::new(entry);
            if indexed
                && let Err(e) = finish(index.add(
                    d,
                    &config,
                    MonoTime::ZERO,
                    entry.clone(),
                    &decoded.header,
                    &decoded.records,
                ))
            {
                eprintln!("rebuild index for {path}: {e}");
                d.discard_handles();
                indexed = false;
            }
            for (key, range) in held {
                if state.floors.of(key) < range.last() {
                    blocks.add(key, range, &entry);
                }
            }
            valid_end = offset;
        }
        // The limit is for files that still grow. This one may date from a
        // time when it was higher.
        if indexed && let Err(e) = finish(index.close(d, u64::MAX)) {
            eprintln!("close index for {path}: {e}");
            d.discard_handles();
        }
        // A read failure is not proof of a torn last write.
        let end = if unreadable {
            len
        } else {
            len.min(valid_end.max(confirmed))
        };
        let trim = len > end || d.has_slack(&path)?;
        if trim {
            d.truncate(&path, end)?;
        }
        if trim || len > confirmed {
            d.sync_data(&path)?;
        }
        if valid_end > confirmed {
            ends.push((part, valid_end));
        }
        file.unknown |= unreadable || (resync && end > valid_end);
        if file.unknown {
            eprintln!("{path} has a block that nobody can make out");
        }
        finish(file.measure(d, part));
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
    let mut changes = Vec::new();
    if !removed.is_empty() {
        changes.push(Entry::Removed(removed));
    }
    let retired: Vec<_> = state
        .epochs
        .keys()
        .filter(|key| whole(key))
        .copied()
        .collect();
    if !retired.is_empty() {
        changes.push(Entry::Dropped {
            applied: state.high,
            floors: Vec::new(),
            parts: Vec::new(),
            retired,
        });
    }
    if !(ends.is_empty() && tails.is_empty() && news.is_empty()) || high > state.high {
        // Do not let the next crash turn a prefix we advertised into
        // an unconfirmed write, or lose a copy that nobody misses. Every
        // contributing file was synced above.
        let copies = news.into_iter().collect();
        changes.push(Entry::Rescanned {
            tails,
            copies,
            ends,
        });
        if high > state.high {
            changes.push(Entry::CopyScan(high));
        }
    }
    if !changes.is_empty() {
        finish(journal.append(d, changes))?;
    }
    let startup = Startup {
        last_boot: journal.state.boot,
        clean_shutdown: journal.state.clean,
        highest_slot: journal.state.high,
        full: d.full(0, false)?,
        epochs,
        copies,
    };
    let files = Partitions {
        config,
        part: last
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
        allocations,
        headroom: d.headroom()?,
        startup,
        blocks,
        coverage,
        lost,
        estimate,
        left,
    })
}
