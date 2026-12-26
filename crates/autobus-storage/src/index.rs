//! Rebuildable partition indexes: for each segment of a file, and for the
//! whole of it, a directory of what the queues have there. The read side can
//! always fall back to the blocks.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::io;
use std::ops::{ControlFlow, Range};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader, encode_count};
use autobus_core::codec_struct;
use autobus_core::id::EpochKey;
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::time::MonoTime;
use crc32c::crc32c;

use crate::Config;
use crate::block::{Address, Header, Keyed};
use crate::io::{Device, ReadSlot, step};
use crate::partition::Block;

const SEG: [u8; 8] = *b"ABIDX002";
const FILE: [u8; 8] = *b"ABFILE01";

// The names of an epoch are cut into parts of about this size. A reader who
// wants one queue, or a few names, reads one or two of them.
const PART: usize = if cfg!(test) { 256 } else { 64 << 10 };

// A read takes at least this much, so that a small directory costs one.
const AT_ONCE: usize = 64 << 10;

// The names of a whole file are in memory until it is closed. If they are
// more than this it goes without a directory of its own.
const WHOLE: usize = if cfg!(test) { 64 << 10 } else { 64 << 20 };

pub(crate) fn path(part: u64) -> String {
    format!("log/p-{part:08}.index")
}

/// From the first offset of both through the last one.
pub(crate) fn extend(range: OffsetRange, other: OffsetRange) -> OffsetRange {
    OffsetRange::new(
        range.first().min(other.first()),
        range.last().max(other.last()),
    )
    .expect("union of nonempty spans")
}

/// Some bytes of a directory.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Extent {
    at: u32,
    len: u32,
    crc: u32,
}
codec_struct!(Extent { at, len, crc });
const EXTENT: usize = 12;

/// Where a directory is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Pointer {
    part: u64,
    offset: u64,
    len: u32,
    contents: Extent,
}

/// What a block has of a queue in one epoch, or a file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Piece {
    /// The place of the block in its segment.
    pub block: u32,
    /// From the first of the records through the last one.
    pub span: OffsetRange,
    pub records: u64,
    /// The latest time that any of them is stamped with.
    pub last_ms: u64,
}
codec_struct!(Piece {
    block,
    span,
    records,
    last_ms
});
const PIECE: usize = 36;
const ADDRESS: usize = 28;

impl Piece {
    pub fn extend(&mut self, other: Self) {
        self.span = extend(self.span, other.span);
        self.records += other.records;
        self.last_ms = self.last_ms.max(other.last_ms);
    }
}

type Spans = Vec<(u32, OffsetRange)>;
// What there is of one queue, with the addresses of the blocks.
type Found = Vec<(Address, Piece)>;

/// What a directory has of one epoch.
pub(crate) struct Epoch {
    records: u64,
    // Which part of it each block has.
    spans: Extent,
    // The queues in the order of their names, and each part but the first
    // with the first name in there.
    names: Extent,
    further: Vec<(QueueName, Extent)>,
}
codec_struct!(Epoch {
    records,
    spans,
    names,
    further
});
// The size of one without further parts, and with its key.
const EPOCH: usize = 28 + 8 + 2 * EXTENT + 4;

impl Epoch {
    /// Whether it has the records of `range` once each and no others. For
    /// that all of them have to be in the file, and then it is their number:
    /// it can have a copy of some as well, or what is before or behind them.
    pub fn is_all(&self, range: OffsetRange) -> bool {
        self.records == range.len()
    }

    /// Where the names are, from the part on that can have `first`.
    pub fn names(&self, first: Option<&QueueName>) -> impl Iterator<Item = Extent> {
        let further = &self.further;
        let before = first.map_or(0, |first| further.partition_point(|(of, _)| of <= first));
        let all = std::iter::once(self.names).chain(further.iter().map(|(_, of)| *of));
        all.skip(before)
    }
}

/// What a directory is of. The rest of it can be a great deal more than this,
/// and a reader wants little of that.
#[derive(Default)]
pub(crate) struct Contents {
    // The blocks of a segment, in the order in which they were written.
    blocks: Vec<Address>,
    epochs: BTreeMap<EpochKey, Epoch>,
}
codec_struct!(Contents { blocks, epochs });

impl Contents {
    pub fn epoch(&self, key: EpochKey) -> Option<&Epoch> {
        self.epochs.get(&key)
    }

    /// How many blocks it is of.
    pub fn blocks(&self) -> usize {
        self.blocks.len()
    }

    /// The place of a block.
    pub fn place(&self, addr: Address) -> Option<u32> {
        let at = self.blocks.binary_search_by_key(&addr.seq, |of| of.seq);
        at.ok()
            .filter(|at| self.blocks[*at] == addr)
            .map(|at| at as u32)
    }
}

/// Reads a directory. What it read last stays in the slot.
pub(crate) struct Directory<'a> {
    d: &'a Device,
    slot: &'a mut ReadSlot,
    of: Pointer,
    path: String,
    there: Range<u64>,
    /// How many bytes it read.
    pub cost: u64,
}

impl<'a> Directory<'a> {
    pub fn new(d: &'a Device, slot: &'a mut ReadSlot, of: Pointer) -> Self {
        Self {
            d,
            slot,
            of,
            path: path(of.part),
            there: 0..0,
            cost: 0,
        }
    }

    // `None` if it does not read, or is not what was written.
    async fn bytes(&mut self, extent: Extent) -> Option<&[u8]> {
        let from = u64::from(extent.at);
        let to = from + u64::from(extent.len);
        if from < self.there.start || self.there.end < to {
            let alignment = self.d.alignment() as u64;
            let end = u64::from(self.of.len);
            // What a reader wants first is at the end.
            let start = from.min(end.saturating_sub(AT_ONCE as u64));
            let start = start / alignment * alignment;
            let last = to.max(start + AT_ONCE as u64);
            let last = last.next_multiple_of(alignment).min(end);
            let len = last - start;
            self.there = 0..0;
            step().await;
            let offset = self.of.offset + start;
            let read = self.slot.read(self.d, &self.path, offset, len as usize);
            read.ok()?;
            self.there = start..last;
            self.cost += len;
        }
        let at = (from - self.there.start) as usize;
        let bytes = self.slot.last().get(at..at + extent.len as usize)?;
        (crc32c(bytes) == extent.crc).then_some(bytes)
    }

    pub async fn contents(&mut self) -> Option<Contents> {
        Contents::from_slice(self.bytes(self.of.contents).await?).ok()
    }

    /// Which part of an epoch each block has, by its place.
    pub async fn spans(&mut self, epoch: &Epoch) -> Option<Spans> {
        Spans::from_slice(self.bytes(epoch.spans).await?).ok()
    }

    /// One part of the names of an epoch.
    pub async fn names(&mut self, part: Extent) -> Option<Names<'_>> {
        self.bytes(part).await.map(Names)
    }

    async fn queue(mut self, key: EpochKey, queue: &QueueName) -> Option<Found> {
        let contents = self.contents().await?;
        let mut found = Vec::new();
        let Some(part) = contents
            .epoch(key)
            .and_then(|of| of.names(Some(queue)).next())
        else {
            return Some(found);
        };
        let walked = self.names(part).await?.each(|name, pieces| {
            let order = name.cmp(queue.as_str());
            if order.is_eq() {
                for piece in pieces {
                    let addr = contents.blocks.get(piece.block as usize);
                    let addr = addr.ok_or(DecodeError::InvalidValue("block of a piece"))?;
                    found.push((*addr, *piece));
                }
            }
            Ok(match order {
                Ordering::Less => ControlFlow::Continue(()),
                _ => ControlFlow::Break(()),
            })
        });
        walked.is_ok().then_some(found)
    }

    // Whether a whole file has something of a queue.
    async fn has(mut self, key: EpochKey, queue: &QueueName) -> Option<bool> {
        let contents = self.contents().await?;
        let of = contents.epoch(key);
        let Some(part) = of.and_then(|of| of.names(Some(queue)).next()) else {
            return Some(false);
        };
        let mut has = false;
        let names = self.names(part).await?;
        let walked = names.each(|name, _| {
            has |= name == queue.as_str();
            Ok(match name < queue.as_str() {
                true => ControlFlow::Continue(()),
                false => ControlFlow::Break(()),
            })
        });
        walked.is_ok().then_some(has)
    }
}

/// Queues in the order of their names, as they are on the disk. Nothing is
/// made of those that nobody wants.
pub(crate) struct Names<'a>(&'a [u8]);

impl<'a> Names<'a> {
    /// Goes through them until `f` has enough. Returns whether it has.
    pub fn each(
        &self,
        mut f: impl FnMut(&'a str, &[Piece]) -> Result<ControlFlow<()>, DecodeError>,
    ) -> Result<ControlFlow<()>, DecodeError> {
        let mut pieces = Vec::new();
        let mut reader = Reader::new(self.0);
        while reader.remaining() > 0 {
            let len = reader.count(1)?;
            let name = reader.take(len)?;
            let name = std::str::from_utf8(name).map_err(|_| DecodeError::InvalidUtf8)?;
            pieces.clear();
            for _ in 0..reader.count(PIECE)? {
                pieces.push(Piece::decode(&mut reader)?);
            }
            if f(name, &pieces)?.is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

/// What the index says of one queue in one block.
pub(crate) enum Told {
    /// It cannot be read, or there is none yet. The block itself can tell.
    Unknown,
    Nothing,
    Has(Piece),
}

/// Looks one queue up in the indexes of the blocks that a reader comes by,
/// and reads each of them once.
#[derive(Default)]
pub(crate) struct Lookup {
    // Whether the last file has something of the queue, as far as it tells.
    file: Option<(u64, Option<bool>)>,
    segment: Option<(Pointer, Option<Found>)>,
}

impl Lookup {
    pub async fn find(
        &mut self,
        d: &Device,
        slot: &mut ReadSlot,
        key: EpochKey,
        queue: &QueueName,
        block: &Block,
    ) -> Told {
        let Some(&segment) = block.index.get().filter(|_| block.intact) else {
            return Told::Unknown;
        };
        let part = block.addr.part;
        if let Some(&file) = block.footer.get().and_then(|file| file.get())
            && self.file.is_none_or(|(of, _)| of != part)
        {
            let has = Directory::new(d, slot, file).has(key, queue).await;
            self.file = Some((part, has));
        }
        if self.file == Some((part, Some(false))) {
            return Told::Nothing;
        }
        if self.segment.as_ref().is_none_or(|(of, _)| *of != segment) {
            let found = Directory::new(d, slot, segment).queue(key, queue).await;
            self.segment = Some((segment, found));
        }
        let found = self.segment.as_ref().and_then(|(_, found)| found.as_ref());
        let Some(found) = found else {
            return Told::Unknown;
        };
        let piece = found.iter().find(|(addr, _)| *addr == block.addr);
        piece.map_or(Told::Nothing, |(_, piece)| Told::Has(*piece))
    }
}

// What a directory will have of one epoch.
struct Group<T> {
    spans: Spans,
    names: BTreeMap<QueueName, T>,
}

impl<T> Default for Group<T> {
    fn default() -> Self {
        Self {
            spans: Vec::new(),
            names: BTreeMap::new(),
        }
    }
}

type Groups<T> = BTreeMap<EpochKey, Group<T>>;

fn put(bytes: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>)) -> Extent {
    let at = bytes.len();
    write(bytes);
    Extent {
        at: at as u32,
        len: (bytes.len() - at) as u32,
        crc: crc32c(&bytes[at..]),
    }
}

// A directory as it goes to the disk. The contents come last, since only
// then it is known where everything is.
fn directory<T: AsRef<[Piece]>>(
    kind: [u8; 8],
    blocks: Vec<Address>,
    groups: &Groups<T>,
    alignment: usize,
) -> (Vec<u8>, Extent) {
    let mut bytes = kind.to_vec();
    let mut epochs = BTreeMap::new();
    for (key, group) in groups {
        let spans = put(&mut bytes, |bytes| group.spans.encode(bytes));
        let mut names = group.names.iter().peekable();
        let mut parts = Vec::new();
        let mut records = 0;
        while let Some((first, _)) = names.peek() {
            let first = QueueName::clone(first);
            let extent = put(&mut bytes, |bytes| {
                let start = bytes.len();
                while bytes.len() - start < PART
                    && let Some((name, pieces)) = names.next()
                {
                    let pieces = pieces.as_ref();
                    name.encode(bytes);
                    encode_count(pieces.len(), bytes);
                    for piece in pieces {
                        piece.encode(bytes);
                        records += piece.records;
                    }
                }
            });
            parts.push((first, extent));
        }
        // Without a record there is nothing to tell of an epoch. A block
        // that has lost all of them is not looked up.
        if !parts.is_empty() {
            let (_, names) = parts.remove(0);
            let epoch = Epoch {
                records,
                spans,
                names,
                further: parts,
            };
            epochs.insert(*key, epoch);
        }
    }
    let contents = Contents { blocks, epochs };
    let contents = put(&mut bytes, |bytes| contents.encode(bytes));
    bytes.resize(bytes.len().next_multiple_of(alignment), 0);
    (bytes, contents)
}

/// The index of the file that is written to.
#[derive(Default)]
pub(crate) struct Index {
    bytes: u64,
    window: usize,
    since: MonoTime,
    // The blocks that are in no segment yet, what they have, and what that
    // takes at most.
    open: Vec<Arc<Block>>,
    groups: Groups<Vec<Piece>>,
    size: usize,
    whole: Whole,
    footer: Arc<OnceLock<Pointer>>,
}

// What the segments of a file have between them.
#[derive(Default)]
struct Whole {
    groups: Groups<[Piece; 1]>,
    size: usize,
    is_over: bool,
}

impl Whole {
    fn add(&mut self, groups: Groups<Vec<Piece>>) {
        for (key, group) in groups {
            if self.is_over {
                return;
            }
            let mut size = 0;
            let of = self.groups.entry(key).or_insert_with(|| {
                size += EPOCH;
                Group::default()
            });
            for (name, pieces) in group.names {
                let mut pieces = pieces.into_iter();
                let mut sum = pieces.next().expect("a name comes with a record");
                pieces.for_each(|piece| sum.extend(piece));
                match of.names.entry(name) {
                    Entry::Occupied(mut of) => of.get_mut()[0].extend(sum),
                    Entry::Vacant(of) => {
                        size += entry(of.key()) + PIECE;
                        of.insert([Piece { block: 0, ..sum }]);
                    }
                }
            }
            self.size += size;
            if self.size > WHOLE {
                *self = Self {
                    is_over: true,
                    ..Self::default()
                };
            }
        }
    }
}

// What a name takes beside its pieces.
fn entry(name: &QueueName) -> usize {
    8 + name.as_str().len()
}

impl Index {
    /// How many bytes of blocks can still come. The index takes less than
    /// twice as much for them, and that is with a record of its own for each
    /// queue and each epoch: they are in it twice, for the segment and for
    /// the file.
    pub fn room(&self, limit: u64, alignment: usize) -> u64 {
        let known = self.size + self.whole.size;
        // Each of its parts begins with a name once more.
        let known = known + known / PART * (QueueName::MAX_BYTES + 4 + EXTENT);
        // The segment that is open, the next one and the file can each leave
        // most of a page empty.
        let pages = 2 + usize::from(!self.open.is_empty());
        let taken = self.bytes + (known + pages * alignment) as u64;
        limit.saturating_sub(taken) / 2
    }

    pub async fn add(
        &mut self,
        d: &Device,
        cfg: &Config,
        now: MonoTime,
        block: Arc<Block>,
        header: &Header,
        records: &[Keyed],
    ) -> io::Result<()> {
        let len = block.addr.len as usize;
        if self.window + len > cfg.segment_bytes
            || now.saturating_since(self.since) >= Duration::from_secs(10)
        {
            self.cut(d).await?;
        }
        if self.open.is_empty() {
            self.since = now;
        }
        let at = self.open.len() as u32;
        self.window += len;
        self.size += ADDRESS;
        for (key, (span, _)) in &header.ranges {
            let of = self.groups.entry(*key).or_insert_with(|| {
                self.size += 2 * EPOCH;
                Group::default()
            });
            self.size += 4 + 16;
            of.spans.push((at, *span));
        }
        for (key, record) in records {
            let off = record.position().offset();
            let piece = Piece {
                block: at,
                span: OffsetRange::new(off, off).expect("record offset"),
                records: 1,
                last_ms: record.timestamp_ms(),
            };
            let names = &mut self.groups.entry(*key).or_default().names;
            let pieces = names.entry(record.queue().clone()).or_insert_with(|| {
                self.size += 2 * entry(record.queue()) + PIECE;
                Vec::new()
            });
            match pieces.last_mut().filter(|last| last.block == at) {
                Some(last) => last.extend(piece),
                None => {
                    self.size += PIECE;
                    pieces.push(piece);
                }
            }
        }
        let _ = block.footer.set(self.footer.clone());
        self.open.push(block);
        if self.window == cfg.segment_bytes {
            self.cut(d).await?;
        }
        Ok(())
    }

    pub async fn tick(&mut self, d: &Device, now: MonoTime) -> io::Result<()> {
        if now.saturating_since(self.since) >= Duration::from_secs(10) {
            self.cut(d).await?;
        }
        Ok(())
    }

    async fn write(
        &mut self,
        d: &Device,
        part: u64,
        (bytes, contents): (Vec<u8>, Extent),
    ) -> io::Result<Pointer> {
        let name = path(part);
        let bytes = &*bytes;
        let pointer = Pointer {
            part,
            offset: self.bytes,
            len: bytes.len() as u32,
            contents,
        };
        step().await;
        let len = match d.len(&name) {
            Ok(len) => len,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        let end = self.bytes + bytes.len() as u64;
        let matched = if len >= end {
            step().await;
            d.read(&name, self.bytes, bytes.len())
                .is_ok_and(|b| &*b == bytes)
        } else {
            false
        };
        if !matched {
            if len < end {
                step().await;
                if d.full(end - len, false)? {
                    return Err(io::Error::new(
                        io::ErrorKind::StorageFull,
                        format!("extend {name}: reserve"),
                    ));
                }
                step().await;
                d.preallocate(&name, self.bytes, bytes.len() as u64)?;
            }
            step().await;
            d.write(&name, self.bytes, bytes)?;
            if len == 0 {
                step().await;
                d.sync_dir(true)?;
            }
        }
        self.bytes = end;
        Ok(pointer)
    }

    async fn cut(&mut self, d: &Device) -> io::Result<()> {
        let Some(first) = self.open.first() else {
            return Ok(());
        };
        let part = first.addr.part;
        let blocks = self.open.iter().map(|block| block.addr).collect();
        let groups = std::mem::take(&mut self.groups);
        let segment = directory(SEG, blocks, &groups, d.alignment());
        self.size = 0;
        self.whole.add(groups);
        let pointer = self.write(d, part, segment).await?;
        for block in self.open.drain(..) {
            let _ = block.index.set(pointer);
        }
        self.window = 0;
        Ok(())
    }

    pub async fn close(&mut self, d: &Device, part: u64, limit: u64) -> io::Result<()> {
        self.cut(d).await?;
        if self.bytes == 0 {
            return Ok(());
        }
        let name = path(part);
        let whole = std::mem::take(&mut self.whole);
        let mut footer = None;
        if !whole.is_over {
            let file = directory(FILE, Vec::new(), &whole.groups, d.alignment());
            if self.bytes + file.0.len() as u64 <= limit {
                footer = Some(self.write(d, part, file).await?);
            }
        }
        step().await;
        if d.len(&name)? > self.bytes {
            step().await;
            d.truncate(&name, self.bytes)?;
        }
        step().await;
        d.sync_data(&name)?;
        step().await;
        d.sync_dir(true)?;
        if let Some(footer) = footer {
            let _ = self.footer.set(footer);
        }
        *self = Self::default();
        Ok(())
    }
}
