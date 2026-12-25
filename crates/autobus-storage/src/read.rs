//! A bounded scan of one contiguous interval, shared by hot and cold reads.

use std::collections::BTreeMap;
use std::sync::Arc;

use autobus_core::id::{EpochKey, Offset};
use autobus_core::range::OffsetRange;
use autobus_core::record::Record;
use autobus_core::store::{IdHit, ReadItems, ReadOp, ReadPage, Select, StoreError};

use crate::block;
use crate::io::{Device, ReadSlot, step};
use crate::partition::{Block, data_path};

pub(crate) enum Purpose {
    Page(ReadOp),
    Compare(Vec<Record>),
    Verify,
}

pub(crate) struct Scan {
    pub key: EpochKey,
    pub range: OffsetRange,
    pub blocks: Vec<(Arc<Block>, OffsetRange)>,
    pub hot: Hot,
    pub purpose: Purpose,
}

pub(crate) type Result = std::result::Result<Option<ReadPage>, StoreError>;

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

struct Collector {
    next: u64,
    used: u64,
    page: Option<ReadPage>,
}

// A scan proves coverage through the previous offset. Keep that
// information even when it cannot return the requested page.
fn missing(range: OffsetRange, first: u64, next: Option<Offset>) -> StoreError {
    let last = next
        .map_or(range.last().get(), |o| o.get().saturating_sub(1))
        .min(range.last().get());
    let gap = Offset::new(first)
        .zip(Offset::new(last))
        .and_then(|(a, b)| OffsetRange::new(a, b))
        .unwrap_or(range);
    StoreError::Unavailable(gap)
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
        }
    }

    fn selected(&mut self, op: &ReadOp, item: Item) -> std::result::Result<bool, StoreError> {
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

    fn push(&mut self, scan: &Scan, record: &Record) -> std::result::Result<bool, StoreError> {
        let off = record.position().offset();
        if off.get() < self.next {
            return Ok(false);
        }
        if off.get() != self.next {
            return Err(missing(scan.range, self.next, Some(off)));
        }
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

// Apply newer verified copies over the corresponding offsets of older
// blocks. An intact suffix of the original can still follow the copy.
pub(crate) fn plan(key: EpochKey, blocks: Vec<Arc<Block>>) -> Vec<(Arc<Block>, OffsetRange)> {
    if blocks.iter().all(|b| b.stamp.is_none()) {
        return blocks
            .into_iter()
            .map(|b| {
                let range = b.ranges[&key];
                (b, range)
            })
            .collect();
    }
    let mut by_start: BTreeMap<Offset, (Arc<Block>, OffsetRange)> = BTreeMap::new();
    for block in blocks {
        let spans = if block.stamp.is_some() {
            block.copies.as_slice()
        } else {
            std::slice::from_ref(&block.ranges[&key])
        };
        for &range in spans {
            while let Some((&start, (_, old))) = by_start.range(..=range.last()).next_back() {
                if old.last() < range.first() {
                    break;
                }
                let (prior, old) = by_start.remove(&start).expect("selected span");
                if old.first() < range.first() {
                    let last = Offset::new(range.first().get() - 1).expect("positive offset");
                    let left = OffsetRange::new(old.first(), last).expect("nonempty left");
                    by_start.insert(left.first(), (prior.clone(), left));
                }
                if old.last() > range.last() {
                    let first = range.last().next().expect("higher offset exists");
                    let right = OffsetRange::new(first, old.last()).expect("nonempty right");
                    by_start.insert(first, (prior, right));
                }
            }
            by_start.insert(range.first(), (block.clone(), range));
        }
    }
    by_start.into_values().collect()
}

impl Scan {
    pub async fn run_on(self, d: &Device, slot: &mut ReadSlot) -> Result {
        let mut out = Collector::new(&self);
        let mut loaded = None;
        let mut partition = None;
        let copy = matches!(&self.purpose, Purpose::Page(op) if op.select == Select::Copy);
        for (entry, range) in &self.blocks {
            if range.last() < self.range.first() || range.first() > self.range.last() {
                continue;
            }
            // Name the hole before a block behind it can turn out to be
            // damaged. The caller goes up to the first offset that is
            // missing here and asks another store for the rest.
            if range.first().get() > out.next {
                if copy && out.used > 0 {
                    return Ok(out.page);
                }
                return Err(missing(self.range, out.next, Some(range.first())));
            }
            let addr = entry.addr;
            if let Purpose::Page(ReadOp {
                select: Select::Queue(queue),
                start_ms,
                ..
            }) = &self.purpose
                && entry.intact
                && let Some(&ptr) = entry.index.get()
            {
                if let Some(&footer) = entry.footer.get().and_then(|f| f.get())
                    && partition.is_none_or(|(part, _)| part != addr.part)
                {
                    let (path, offset, len) = footer.span();
                    step().await;
                    let absent = slot
                        .read(d, &path, offset, len)
                        .is_ok_and(|bytes| footer.absent(bytes, self.key.shard, queue));
                    partition = Some((addr.part, absent));
                }
                let absent = partition == Some((addr.part, true));
                if !absent && loaded.as_ref().is_none_or(|(last, _)| *last != ptr) {
                    let (path, offset, len) = ptr.span();
                    step().await;
                    loaded = Some((
                        ptr,
                        slot.read(d, &path, offset, len)
                            .ok()
                            .and_then(|bytes| ptr.decode(bytes)),
                    ));
                }
                if absent
                    || matches!(&loaded, Some((_, Some(segment)))
                    if !segment.may_match(self.key, queue, addr, *start_ms))
                {
                    let through = range.last().min(self.range.last());
                    out.page.as_mut().expect("page collector").scanned_through = through;
                    if through == self.range.last() {
                        return Ok(out.page);
                    }
                    out.next = through.get() + 1;
                    continue;
                }
            }
            let path = data_path(addr.part);
            step().await;
            let bytes = slot
                .read(d, &path, addr.offset, addr.len as usize)
                .map_err(|e| {
                    eprintln!("{e}");
                    StoreError::Io
                })?;
            let decoded = block::decode(bytes, addr).map_err(|e| {
                eprintln!("decode {path} at {}: {e}", addr.offset);
                StoreError::Corrupt(*range)
            })?;
            if decoded.stamp != entry.stamp {
                return Err(StoreError::Corrupt(*range));
            }
            if let Some((_, off)) = decoded
                .bad
                .iter()
                .find(|(k, o)| *k == self.key && range.contains(*o) && self.range.contains(*o))
            {
                return Err(StoreError::Corrupt(
                    OffsetRange::new(*off, *off).expect("record offset"),
                ));
            }
            for (k, r) in &decoded.records {
                if *k == self.key && range.contains(r.position().offset()) && out.push(&self, r)? {
                    return Ok(out.page);
                }
            }
        }
        if copy && out.used > 0 {
            return Ok(out.page);
        }
        if self.hot.first.map(Offset::get) != Some(out.next) {
            return Err(missing(self.range, out.next, self.hot.first));
        }
        if let Purpose::Page(op) = &self.purpose {
            for item in self.hot.items {
                if out.selected(op, item)? {
                    return Ok(out.page);
                }
            }
            if self.hot.through != Offset::ZERO {
                out.page.as_mut().expect("page collector").scanned_through = self.hot.through;
            }
        }
        if let Some(error) = self.hot.error {
            if matches!(error, StoreError::TooLarge { .. }) && out.used != 0 {
                return Ok(out.page);
            }
            return Err(error);
        }
        if self.hot.through == self.range.last() {
            return Ok(out.page);
        }
        Err(missing(self.range, self.hot.through.get() + 1, None))
    }
}
