//! A bounded scan of one contiguous interval, shared by hot and cold reads.

use std::io;
use std::sync::Arc;

use autobus_core::id::{EpochKey, Offset};
use autobus_core::range::{OffsetRange, intersect, union};
use autobus_core::record::Record;
use autobus_core::store::{IdHit, ReadItems, ReadOp, ReadPage, Select, StoreError};

use crate::block::{self, Address, Decoded};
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
    pub bad: Option<Vec<(EpochKey, Offset)>>,
}

impl Broken {
    /// The parts of `held`, what the block counts for in `key`, that are
    /// gone.
    pub fn lost(&self, key: EpochKey, held: &[OffsetRange]) -> Vec<OffsetRange> {
        let Some(bad) = &self.bad else {
            return held.to_vec();
        };
        shared(held, &damage(bad, key))
    }
}

/// What of `bad` is of the epoch `key`.
pub(crate) fn damage(bad: &[(EpochKey, Offset)], key: EpochKey) -> Vec<OffsetRange> {
    let bad = bad.iter().filter(|(of, _)| *of == key);
    let bad = bad.map(|(_, at)| OffsetRange::new(*at, *at).expect("record offset"));
    union(bad.collect())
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

pub(crate) struct Collector {
    pub next: u64,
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
pub(crate) fn known(bytes: Option<&[u8]>, at: Address) -> io::Result<Option<&[u8]>> {
    if let Some(bytes) = bytes {
        block::check_format(bytes, at.part, at.offset)?;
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
        .and_then(|bytes| known(bytes, addr))
        .inspect_err(|e| eprintln!("{e}"))?;
    Ok(match bytes.map(|bytes| block::decode(bytes, addr)) {
        Some(Ok(decoded)) if decoded.stamp == block.stamp => Some(decoded),
        Some(other) => {
            let why = other.map_or_else(|e| e.to_string(), |_| "another stamp".into());
            eprintln!("decode {path} at {}: {why}", addr.offset);
            None
        }
        None => None,
    })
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
        let result = match self.walk(d, slot, &mut out).await {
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
            if let Purpose::Page(ReadOp {
                select: Select::Queue(queue),
                start_ms,
                ..
            }) = &self.purpose
            {
                let may_match = match lookup.find(d, slot, self.key, queue, entry).await {
                    Told::Unknown => true,
                    Told::Nothing => false,
                    Told::Has(piece) => {
                        intersect(piece.span, *range).is_some()
                            && start_ms.is_none_or(|ms| ms <= piece.last_ms)
                    }
                };
                if !may_match {
                    let through = range.last();
                    out.page.as_mut().expect("page collector").scanned_through = through;
                    if through == self.range.last() {
                        return Ok(false);
                    }
                    out.next = through.get() + 1;
                    continue;
                }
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
                Err(_) => {
                    // A page, and what is known to be missing, stand as far
                    // as they go. Whoever goes on from there hears of this.
                    // A check that got here has proven nothing.
                    let paged = out.page.is_some() && out.next > self.range.first().get();
                    if paged || out.lacking.is_some() {
                        return Ok(false);
                    }
                    return Err(StoreError::Io);
                }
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
