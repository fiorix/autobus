//! A bounded scan of one contiguous interval, shared by hot and cold reads.

use std::io;
use std::sync::Arc;

use autobus_core::id::{EpochKey, Offset};
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, intersect};
use autobus_core::record::Record;
use autobus_core::store::{IdHit, ReadItems, ReadOp, ReadPage, Select, StoreError};

use crate::block::{self, Address, Bad, Decoded, Home, Place};
use crate::blocks::Part;
use crate::index::{Lookup, Told};
use crate::io::{Device, ReadSlot, step};
use crate::partition::{Block, data_path};
use crate::trim::shared;

pub(crate) enum Purpose {
    Page(ReadOp),
    Compare(Vec<Record>),
    Verify,
}

pub(crate) struct Scan {
    pub key: EpochKey,
    pub range: OffsetRange,
    /// Which block has which part of the range, in order.
    pub blocks: Vec<Part>,
    /// Whether there are blocks behind these. A page that gets that far
    /// goes on with a further scan.
    pub more: bool,
    pub hot: Hot,
    pub purpose: Purpose,
    /// What the scans before this one have of the page.
    pub begun: Option<Collector>,
}

type Result<T> = std::result::Result<T, StoreError>;

/// What a scan came to. A page ends in front of what is missing, so a
/// scan can succeed and still have seen damage.
pub(crate) struct Outcome {
    pub result: Result<Option<ReadPage>>,
    pub broken: Vec<Broken>,
    /// A page that is not through, which takes the place of the result.
    pub rest: Option<Box<(ReadOp, Collector)>>,
}

/// A block that does not give everything back. That concerns whoever relies
/// on it, and not only the stretch and the epoch that were read.
pub(crate) struct Broken {
    pub block: Arc<Block>,
    /// What is gone, if that is not all of it.
    pub bad: Option<Bad>,
}

impl Broken {
    /// The parts of `held`, what the block counts for in `key`, that are
    /// gone.
    pub fn lost(&self, key: EpochKey, held: &[OffsetRange]) -> Vec<OffsetRange> {
        let Some(bad) = &self.bad else {
            return held.to_vec();
        };
        shared(held, damage(bad, key))
    }
}

/// What of `bad` is of the epoch `key`.
pub(crate) fn damage(bad: &Bad, key: EpochKey) -> &[OffsetRange] {
    bad.get(&key).map_or(&[], Vec::as_slice)
}

impl From<StoreError> for Outcome {
    fn from(error: StoreError) -> Self {
        Self {
            result: Err(error),
            broken: Vec::new(),
            rest: None,
        }
    }
}

enum Item {
    Record(Record),
    Id(IdHit),
}

impl Item {
    fn select(op: &ReadOp, r: &Record) -> Option<Self> {
        if op.start_ms.is_some_and(|ms| r.timestamp_ms() < ms) {
            return None;
        }
        match &op.select {
            Select::Copy => Some(Self::Record(r.clone())),
            Select::Queue(q) if q == r.queue() => Some(Self::Record(r.clone())),
            Select::Ids if r.msg_id().is_some() => Some(Self::Id(hit(r))),
            _ => None,
        }
    }

    fn size(&self) -> u64 {
        match self {
            Self::Record(r) => r.encoded_len() as u64,
            Self::Id(id) => id.encoded_len() as u64,
        }
    }

    fn offset(&self) -> Offset {
        match self {
            Self::Record(r) => r.position().offset(),
            Self::Id(id) => id.offset,
        }
    }
}

// A cold prefix may consume some or all of the page. Keep only enough
// matching items for an empty prefix and remember the skipped offsets.
#[derive(Default)]
pub(crate) struct Hot {
    pub first: Option<Offset>,
    through: Offset,
    items: Vec<Item>,
    error: Option<StoreError>,
}

impl Hot {
    pub fn capture<'a>(
        purpose: &Purpose,
        range: OffsetRange,
        records: impl Iterator<Item = &'a Record>,
    ) -> Self {
        let mut hot = Self::default();
        let mut used = 0;
        for r in records {
            let off = r.position().offset();
            if hot.first.is_some() && hot.through.next() != Some(off) {
                break;
            }
            hot.first.get_or_insert(off);
            match purpose {
                Purpose::Compare(expected) => {
                    if expected.get((off.get() - range.first().get()) as usize) != Some(r) {
                        hot.error = Some(StoreError::Conflict);
                        break;
                    }
                }
                Purpose::Page(op) => {
                    if let Some(item) = Item::select(op, r) {
                        let required = item.size();
                        if required > op.max_bytes - used {
                            hot.error = Some(StoreError::TooLarge { required });
                            break;
                        }
                        used += required;
                        hot.items.push(item);
                        if hot.items.len() == op.max_items as usize {
                            hot.through = off;
                            break;
                        }
                    }
                }
                Purpose::Verify => unreachable!("verification always reads from disk"),
            }
            hot.through = off;
            if off == range.last() {
                break;
            }
        }
        hot
    }
}

// Each block of a copy is a read of its own, one after the other, and whoever
// waits for the page has nothing of it if that takes too long. So it ends
// after this many, and the caller goes on. A page of a queue may have found
// nothing by then, and its callers bound it by the offsets.
pub(crate) const COPY_BLOCKS: usize = if cfg!(test) { 12 } else { 4096 };

pub(crate) struct Collector {
    pub next: u64,
    // How many blocks the page went through.
    blocks: usize,
    used: u64,
    page: Option<ReadPage>,
    // The offsets in a row that are not here, once the first of them was
    // met, and whether any of them is damaged.
    lacking: Option<OffsetRange>,
    damaged: bool,
    // Whether it only looks for what contradicts a repeated append. What does
    // not read does not, and whoever appends has it.
    compares: bool,
    broken: Vec<Broken>,
}

impl Collector {
    fn new(scan: &Scan) -> Self {
        let page = match &scan.purpose {
            Purpose::Page(op) => Some(empty(op)),
            _ => None,
        };
        Self {
            next: scan.range.first().get(),
            blocks: 0,
            used: 0,
            page,
            lacking: None,
            damaged: false,
            compares: matches!(scan.purpose, Purpose::Compare(_)),
            broken: Vec::new(),
        }
    }

    fn lack(&mut self, range: OffsetRange) {
        let first = self.lacking.map_or(range.first(), |run| run.first());
        self.lacking = OffsetRange::new(first, range.last());
        self.next = range.last().get().saturating_add(1);
    }

    fn lack_through(&mut self, last: u64) {
        let gap = Offset::new(self.next).zip(Offset::new(last));
        if let Some(gap) = gap.and_then(|(first, last)| OffsetRange::new(first, last)) {
            self.lack(gap);
        }
    }

    fn damage(&mut self, range: OffsetRange) {
        if self.compares {
            self.next = range.last().get().saturating_add(1);
            return;
        }
        self.damaged = true;
        self.lack(range);
    }

    fn end(self, first: Offset, result: Result<()>) -> Outcome {
        let result = result.and_then(|()| match (self.lacking, self.page) {
            (Some(run), page) if page.as_ref().is_none_or(|p| p.scanned_through < first) => {
                Err(match self.damaged {
                    false => StoreError::Unavailable(run),
                    true => StoreError::Corrupt(run),
                })
            }
            (_, page) => Ok(page),
        });
        Outcome {
            result,
            broken: self.broken,
            rest: None,
        }
    }

    fn selected(&mut self, op: &ReadOp, item: Item) -> Result<bool> {
        let page = self.page.as_mut().expect("page collector");
        let off = item.offset();
        let required = item.size();
        if required > op.max_bytes - self.used {
            if self.used == 0 {
                return Err(StoreError::TooLarge { required });
            }
            page.scanned_through = Offset::new(off.get() - 1).expect("valid predecessor");
            return Ok(true);
        }
        self.used += required;
        page.scanned_through = off;
        let count = match (&mut page.items, item) {
            (ReadItems::Records(v), Item::Record(r)) => {
                v.push(r);
                v.len()
            }
            (ReadItems::Ids(v), Item::Id(id)) => {
                v.push(id);
                v.len()
            }
            _ => unreachable!("selection matches read mode"),
        };
        Ok(count == op.max_items as usize)
    }

    // How many records and bytes the page still has room for.
    fn room(&self, op: &ReadOp) -> (u64, u64) {
        let taken = match self.page.as_ref().map(|page| &page.items) {
            Some(ReadItems::Records(records)) => records.len(),
            Some(ReadItems::Ids(ids)) => ids.len(),
            None => 0,
        };
        (
            u64::from(op.max_items) - taken as u64,
            op.max_bytes - self.used,
        )
    }

    // Takes the next record. Returns whether the scan is done.
    fn push(&mut self, scan: &Scan, record: &Record) -> Result<bool> {
        let off = record.position().offset();
        match &scan.purpose {
            Purpose::Compare(expected) => {
                let index = (off.get() - scan.range.first().get()) as usize;
                if expected.get(index) != Some(record) {
                    return Err(StoreError::Conflict);
                }
            }
            Purpose::Verify => {}
            Purpose::Page(op) => {
                if let Some(item) = Item::select(op, record)
                    && self.selected(op, item)?
                {
                    return Ok(true);
                }
                self.page.as_mut().expect("page collector").scanned_through = off;
            }
        }
        self.next += 1;
        Ok(off == scan.range.last())
    }
}

fn hit(r: &Record) -> IdHit {
    IdHit {
        offset: r.position().offset(),
        queue: r.queue().clone(),
        msg_id: r.msg_id().expect("ID selected").clone(),
    }
}

pub(crate) fn empty(op: &ReadOp) -> ReadPage {
    ReadPage {
        items: match op.select {
            Select::Queue(_) | Select::Copy => ReadItems::Records(Vec::new()),
            Select::Ids => ReadItems::Ids(Vec::new()),
        },
        scanned_through: op.after,
    }
}

/// Passes on what was read of a block, unless another version wrote it. That
/// is no damage, and nobody may make up for it as if it were.
fn known(home: Home, bytes: Option<&[u8]>, at: Address) -> io::Result<Option<&[u8]>> {
    if let Some(bytes) = bytes {
        block::check_format(home, bytes, at.part, at.offset)?;
    }
    Ok(bytes)
}

/// Reads a block with all its records. `None` is one that gives nothing
/// back. Both that and what else is damaged of it goes to `broken`.
///
/// It takes a second look before that. A wrong byte can come from the way to
/// the disk, and whoever hears of damage gives up a copy.
pub(crate) async fn load(
    d: &Device,
    slot: &mut ReadSlot,
    block: &Arc<Block>,
    broken: &mut Vec<Broken>,
) -> io::Result<Option<Decoded>> {
    let is_whole = |found: &Option<Decoded>| found.as_ref().is_some_and(|of| of.bad.is_empty());
    let mut decoded = look(d, slot, block).await?;
    if !is_whole(&decoded) {
        decoded = look(d, slot, block).await?;
    }
    if !is_whole(&decoded) {
        broken.push(Broken {
            block: block.clone(),
            bad: decoded.as_mut().map(|of| std::mem::take(&mut of.bad)),
        });
    }
    Ok(decoded)
}

async fn look(d: &Device, slot: &mut ReadSlot, block: &Block) -> io::Result<Option<Decoded>> {
    let addr = block.addr;
    let path = data_path(addr.part);
    step().await;
    // A sector that does not read is damage like any other. Were it only a
    // failed read, whoever checks the copy would try again until the next
    // start, and never make another.
    let bytes = slot
        .probe(d, &path, addr.offset, addr.len as usize)
        .and_then(|bytes| known(d.home(), bytes, addr))
        .inspect_err(|e| eprintln!("{e}"))?;
    Ok(
        match bytes.map(|bytes| block::decode(d.home(), bytes, addr)) {
            Some(Ok(decoded)) if decoded.stamp == block.stamp => Some(decoded),
            Some(other) => {
                let why = other.map_or_else(|e| e.to_string(), |_| "another stamp".into());
                eprintln!("decode {path} at {}: {why}", addr.offset);
                None
            }
            None => None,
        },
    )
}

// The most that is read at once, unless one record is larger. What lies
// between two places is read as well if it is no more than the gap.
pub(crate) const AT_ONCE: usize = if cfg!(test) { 1600 } else { 1 << 20 };
const GAP: usize = if cfg!(test) { 200 } else { 64 << 10 };

// How much of a block is read for its head, before it says how long that is.
const HEAD: usize = if cfg!(test) { 100 } else { 32 << 10 };

/// Reads parts of blocks.
struct Parts<'a> {
    d: &'a Device,
    slot: &'a mut ReadSlot,
    // How many bytes it read.
    cost: u64,
}

impl Parts<'_> {
    // `None` if the disk does not give it back, or the block ends before. The
    // whole block tells what that means.
    async fn bytes(&mut self, block: &Block, at: usize, len: usize) -> io::Result<Option<&[u8]>> {
        let alignment = self.d.alignment();
        let from = at / alignment * alignment;
        let to = (at + len).next_multiple_of(alignment);
        if to > block.addr.len as usize {
            return Ok(None);
        }
        let path = data_path(block.addr.part);
        let offset = block.addr.offset + from as u64;
        self.cost += (to - from) as u64;
        step().await;
        let bytes = self.slot.probe(self.d, &path, offset, to - from);
        let bytes = bytes.inspect_err(|e| eprintln!("{e}"))?;
        Ok(bytes.and_then(|bytes| bytes.get(at - from..at - from + len)))
    }

    // Where the runs of an epoch are by the head of the block, and the list
    // that the epoch has there.
    async fn runs(&mut self, block: &Block, key: EpochKey) -> io::Result<Option<Vec<Place>>> {
        let home = self.d.home();
        let all = block.addr.len as usize;
        let mut len = HEAD.min(all);
        loop {
            let bytes = self.bytes(block, 0, len).await?;
            let Some(head) = bytes.and_then(block::header_len) else {
                return Ok(None);
            };
            if head <= len {
                let header = bytes.and_then(|bytes| block::parse_header(home, bytes));
                let is_it = |(header, stamp): &(block::Header, _)| {
                    header.address == block.addr && *stamp == block.stamp
                };
                let header = header.filter(is_it);
                let own = header.as_ref().and_then(|(of, _)| {
                    let mut stretches = of.stretches(head);
                    stretches.find(|(of, ..)| *of == key)
                });
                let Some((_, at, own)) = own else {
                    return Ok(None);
                };
                let list = self.bytes(block, at, own.list as usize).await?;
                let runs = list.and_then(|list| own.runs(list));
                return Ok(runs.and_then(|runs| own.places(&runs, at)));
            }
            len = head;
        }
    }

    // The records at some places in a row, which are all of one queue if that
    // is given. `None` if any of it is not what it should be.
    async fn records(
        &mut self,
        block: &Block,
        key: EpochKey,
        queue: Option<&QueueName>,
        places: &[Place],
    ) -> io::Result<Option<Vec<Record>>> {
        let start = places[0].at as usize;
        let ends = places.iter().map(|of| of.at as usize + of.len as usize);
        let end = ends.max().expect("there is a place");
        let seed = block::seed(self.d.home(), block.addr, block.stamp, key);
        let bytes = self.bytes(block, start, end - start).await?;
        Ok(bytes.and_then(|bytes| {
            let mut records = Vec::new();
            for place in places {
                let at = (place.at as usize).checked_sub(start)?;
                let bytes = bytes.get(at..at + place.len as usize)?;
                records.extend(open(bytes, seed, key, queue, place)?);
            }
            Some(records)
        }))
    }
}

// The records at one place, in their order.
fn open(
    mut bytes: &[u8],
    seed: u32,
    key: EpochKey,
    queue: Option<&QueueName>,
    place: &Place,
) -> Option<Vec<Record>> {
    let mut records = Vec::new();
    while !bytes.is_empty() {
        let (len, _) = block::frame(bytes)?;
        let (chunk, others) = bytes.split_at_checked(len)?;
        let (name, found) = block::open_chunk(seed, key, chunk)?;
        if queue.is_some_and(|queue| *queue != name) {
            return None;
        }
        records.extend(found);
        bytes = others;
    }
    records.sort_unstable_by_key(offset_of);
    let span = OffsetRange::new(offset_of(records.first()?), offset_of(records.last()?));
    let is_in_order = records.is_sorted_by(|one, next| offset_of(one) < offset_of(next));
    let is_it = is_in_order && span == Some(place.span) && records.len() as u64 == place.records;
    is_it.then_some(records)
}

fn offset_of(record: &Record) -> Offset {
    record.position().offset()
}

// How many of the places are read at once: those that lie close together, and
// no more than it takes for so many records or bytes.
pub(crate) fn together(places: &[Place], records: u64, bytes: u64) -> usize {
    let start = places[0].at as usize;
    let (mut found, mut size) = (0, 0);
    let mut fits = |pair: &[Place]| {
        found += pair[0].records;
        size += u64::from(pair[0].len);
        let next = pair[1].at as usize;
        let end = pair[0].at as usize + pair[0].len as usize;
        let is_near = next >= end && next - end <= GAP;
        found < records && size < bytes && is_near && next + pair[1].len as usize - start <= AT_ONCE
    };
    1 + places
        .windows(2)
        .map_while(|pair| fits(pair).then_some(()))
        .count()
}

/// What tells where the records of an epoch are in a block.
pub(crate) enum By<'a> {
    /// The index, or the head if that cannot tell.
    Index(&'a mut Lookup),
    /// Only the head. A start does not find the records again without it, so
    /// whoever vouches for them has to have seen it.
    Head,
}

/// What a block has of a stretch of an epoch.
pub(crate) struct Stretch {
    pub records: Vec<Record>,
    pub broken: Vec<Broken>,
    /// How many bytes were read for it.
    pub cost: u64,
}

/// Reads the runs of a stretch that a block has, or all of the block if any
/// of that is not as it should be. Only the block as a whole can tell what is
/// damaged.
pub(crate) async fn stretch(
    d: &Device,
    slot: &mut ReadSlot,
    block: &Arc<Block>,
    key: EpochKey,
    range: OffsetRange,
    by: By<'_>,
) -> io::Result<Stretch> {
    let mut cost = 0;
    let mut told = Told::Unknown;
    if let By::Index(lookup) = by {
        let before = lookup.cost;
        told = lookup.find(d, slot, key, None, block).await;
        cost += lookup.cost - before;
    }
    let mut parts = Parts { d, slot, cost };
    let runs = match told {
        Told::Has(runs) => Some(runs),
        _ => parts.runs(block, key).await?,
    };
    let mut records = Vec::new();
    let mut runs = runs.unwrap_or_default();
    runs.retain(|run| intersect(run.span, range).is_some());
    let mut rest = &runs[..];
    while !rest.is_empty() {
        let (runs, others) = rest.split_at(together(rest, u64::MAX, u64::MAX));
        let Some(found) = parts.records(block, key, None, runs).await? else {
            break;
        };
        let found = found.into_iter();
        records.extend(found.filter(|record| range.contains(offset_of(record))));
        rest = others;
    }
    let mut cost = parts.cost;
    let mut broken = Vec::new();
    let is_all = |records: &[Record]| {
        let found = records.iter().map(offset_of);
        found.eq(block::each(std::slice::from_ref(&range)))
    };
    if !is_all(&records) {
        cost += u64::from(block.addr.len);
        let decoded = load(d, slot, block, &mut broken).await?;
        let decoded = decoded.map_or(Vec::new(), |decoded| decoded.records);
        let own = decoded.into_iter().filter(|(of, _)| *of == key);
        let own = own.map(|(_, record)| record);
        records = own
            .filter(|record| range.contains(offset_of(record)))
            .collect();
    }
    Ok(Stretch {
        records,
        broken,
        cost,
    })
}

// How far a scan got with the parts of a block.
enum Got {
    // All that it asked for, or the page is full.
    All,
    // Whatever this block has.
    Block,
    // Something is not as it should be. What came before it is taken.
    Trouble,
}

impl Scan {
    /// A page ends in front of the first offset that is not here. Where
    /// nothing is in front of it, and for everything else, the answer names
    /// the offsets in a row that are missing or damaged from there on.
    ///
    /// Only a verification reads on for the end of them: it is what they
    /// are cut out by, and each part that it did not name would cost it one
    /// more call. It never reads more for that than it does of a stretch
    /// that is intact, and stops at the first record that is good. The
    /// others name what the block or the gap has that stopped them.
    pub async fn run_on(mut self, d: &Device, slot: &mut ReadSlot) -> Outcome {
        let begun = self.begun.take();
        let mut out = begun.unwrap_or_else(|| Collector::new(&self));
        let first = self.range.first();
        let walked = self.walk(d, slot, &mut out).await;
        out.blocks += self.blocks.len();
        let result = match walked {
            Ok(true) if self.more && self.is_enough(&out) => Ok(()),
            Ok(true) if self.more => {
                let Purpose::Page(op) = self.purpose else {
                    unreachable!("only a page is made in several scans");
                };
                return Outcome {
                    result: Ok(None),
                    broken: std::mem::take(&mut out.broken),
                    rest: Some(Box::new((op, out))),
                };
            }
            Ok(true) => self.recall(&mut out),
            Ok(false) => Ok(()),
            Err(error) => Err(error),
        };
        out.end(first, result)
    }

    // Whether the page ends here, though it has room and there are more blocks.
    fn is_enough(&self, out: &Collector) -> bool {
        let is_copy = matches!(&self.purpose, Purpose::Page(op) if op.select == Select::Copy);
        is_copy && out.blocks >= COPY_BLOCKS && out.used > 0
    }

    // Goes through the blocks. Returns whether it got past the last one.
    async fn walk(&self, d: &Device, slot: &mut ReadSlot, out: &mut Collector) -> Result<bool> {
        let mut lookup = Lookup::default();
        let reads_on = matches!(self.purpose, Purpose::Verify);
        for (entry, range) in &self.blocks {
            // Name the hole before a block behind it can turn out to be
            // damaged. The caller goes up to the first offset that is
            // missing here and asks another store for the rest.
            if range.first().get() > out.next {
                out.lack_through(range.first().get() - 1);
                if !reads_on {
                    return Ok(false);
                }
            }
            match self.parts(d, slot, entry, *range, &mut lookup, out).await {
                Ok(Got::All) => return Ok(false),
                Ok(Got::Block) => continue,
                Ok(Got::Trouble) => {}
                Err(StoreError::Io) if self.stands(out) => return Ok(false),
                Err(e) => return Err(e),
            }
            let decoded = match load(d, slot, entry, &mut out.broken).await {
                Ok(Some(decoded)) => decoded,
                Ok(None) => {
                    out.damage(*range);
                    if out.lacking.is_some() && !reads_on {
                        return Ok(false);
                    }
                    continue;
                }
                Err(_) if self.stands(out) => return Ok(false),
                Err(_) => return Err(StoreError::Io),
            };
            // Whatever a decoded block has of its span and gives no record
            // for is damaged.
            let next = out.next;
            let mut records = decoded
                .records
                .iter()
                .filter(|(k, r)| *k == self.key && r.position().offset().get() >= next)
                .map(|(_, r)| r)
                .peekable();
            let last = range.last().get();
            while out.next <= last {
                let at = Offset::new(out.next).expect("within the block");
                if let Some(r) = records.next_if(|r| r.position().offset() == at) {
                    if out.lacking.is_some() || out.push(self, r)? {
                        return Ok(false);
                    }
                } else {
                    out.damage(OffsetRange::new(at, at).expect("record offset"));
                }
            }
            if out.lacking.is_some() && !reads_on {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // A page, and what is known to be missing, stand as far as they go if the
    // disk fails behind that. Whoever goes on from there hears of this. A check
    // that got here has proven nothing.
    fn stands(&self, out: &Collector) -> bool {
        let is_paged = out.page.is_some() && out.next > self.range.first().get();
        is_paged || out.lacking.is_some()
    }

    // Takes from a block what is asked for, and reads no more of it than it
    // has to.
    async fn parts(
        &self,
        d: &Device,
        slot: &mut ReadSlot,
        block: &Block,
        range: OffsetRange,
        lookup: &mut Lookup,
        out: &mut Collector,
    ) -> Result<Got> {
        let (mut queue, mut start_ms) = (None, None);
        if let Purpose::Page(op) = &self.purpose
            && let Select::Queue(of) = &op.select
        {
            (queue, start_ms) = (Some(of), op.start_ms);
        }
        let told = match self.purpose {
            Purpose::Verify => Told::Unknown,
            _ => lookup.find(d, slot, self.key, queue, block).await,
        };
        let mut parts = Parts { d, slot, cost: 0 };
        let mut places = match told {
            Told::Has(places) => places,
            Told::Nothing => Vec::new(),
            // The head has no names, so this is all of the epoch.
            Told::Unknown => {
                queue = None;
                let runs = parts.runs(block, self.key).await;
                match runs.map_err(|_| StoreError::Io)? {
                    Some(runs) => runs,
                    None => return Ok(Got::Trouble),
                }
            }
        };
        places.retain(|place| {
            let is_new = queue.is_none() || start_ms.is_none_or(|ms| ms <= place.last_ms);
            is_new && place.span.last().get() >= out.next && place.span.first() <= range.last()
        });
        let mut rest = &places[..];
        while !rest.is_empty() {
            let (records, bytes) = match &self.purpose {
                Purpose::Page(op) => out.room(op),
                _ => (u64::MAX, u64::MAX),
            };
            let (places, others) = rest.split_at(together(rest, records, bytes));
            let records = parts.records(block, self.key, queue, places).await;
            let Some(records) = records.map_err(|_| StoreError::Io)? else {
                return Ok(Got::Trouble);
            };
            for record in &records {
                let offset = offset_of(record);
                if offset.get() < out.next || offset > range.last() {
                    continue;
                }
                if queue.is_some() {
                    // The others in between are of other queues.
                    out.next = offset.get();
                } else if offset.get() != out.next {
                    return Ok(Got::Trouble);
                }
                if out.lacking.is_some() || out.push(self, record)? {
                    return Ok(Got::All);
                }
            }
            rest = others;
        }
        if queue.is_some() {
            let page = out.page.as_mut().expect("a queue is read in pages");
            page.scanned_through = range.last();
            out.next = range.last().get() + 1;
        }
        Ok(if out.next <= range.last().get() {
            Got::Trouble
        } else if range.last() == self.range.last() {
            Got::All
        } else {
            Got::Block
        })
    }

    // Goes on with what is in memory.
    fn recall(self, out: &mut Collector) -> Result<()> {
        let last = self.range.last();
        if self.hot.first.map(Offset::get) != Some(out.next) {
            let hot = self.hot.first.map_or(u64::MAX, |first| first.get() - 1);
            out.lack_through(hot.min(last.get()));
            return Ok(());
        }
        if let Purpose::Page(op) = &self.purpose {
            for item in self.hot.items {
                if out.selected(op, item)? {
                    return Ok(());
                }
            }
            if self.hot.through != Offset::ZERO {
                out.page.as_mut().expect("page collector").scanned_through = self.hot.through;
            }
        }
        if let Some(error) = self.hot.error {
            if matches!(error, StoreError::TooLarge { .. }) && out.used != 0 {
                return Ok(());
            }
            return Err(error);
        }
        if self.hot.through < last {
            out.next = self.hot.through.get() + 1;
            out.lack_through(last.get());
        }
        Ok(())
    }
}
