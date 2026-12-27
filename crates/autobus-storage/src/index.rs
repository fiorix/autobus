//! Rebuildable partition indexes: for each segment of a file a directory of
//! where the blocks have what, by epoch and by queue, and one for the whole of
//! it that only says what is there. The read side can always fall back to the
//! blocks.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::io;
use std::ops::{ControlFlow, Range};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::id::EpochKey;
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::time::MonoTime;
use crc32c::crc32c;

use crate::Config;
use crate::block::{Address, Listed, Place};
use crate::io::{Device, ReadSlot, step};
use crate::packed::{self, put, put_step, take, take_step, take_u32};
use crate::partition::Block;

const SEG: [u8; 8] = *b"ABIDX003";
const FILE: [u8; 8] = *b"ABFILE02";

// The rows are cut into parts of about this size. A reader who wants one
// queue, or a few names, reads one or two of them.
const PART: usize = if cfg!(test) { 256 } else { 32 << 10 };

// A read takes at least this much, so that a small directory costs one.
const AT_ONCE: usize = 32 << 10;

// The names of a whole file are in memory until it is closed. If they are
// more than this it goes without a directory of its own.
const WHOLE: usize = if cfg!(test) { 64 << 10 } else { 64 << 20 };

// A block is found in its segment by how far it is from the first one. That is
// less than this, whatever the blocks say of themselves.
const APART: u64 = 1 << 16;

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

/// Where a directory is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Pointer {
    part: u64,
    offset: u64,
    len: u32,
    contents: Extent,
}

/// Some records that lie together in a block, or all that a file has of them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Piece {
    /// The place of the block in its segment.
    pub block: u32,
    pub place: Place,
}

// What the next piece of a row counts from. Mostly it comes a little behind the
// one before it, in every way.
#[derive(Default)]
struct Before {
    block: u32,
    // Where the last piece ended in its block.
    end: u32,
    last: u64,
    ms: u64,
}

impl Before {
    fn end_in(&self, block: u32) -> u64 {
        if block == self.block {
            self.end.into()
        } else {
            0
        }
    }

    fn follow(&mut self, piece: &Piece) {
        let Piece { block, place } = piece;
        *self = Self {
            block: *block,
            end: place.at.saturating_add(place.len),
            last: place.span.last().get(),
            ms: place.last_ms,
        };
    }

    fn put(&mut self, piece: &Piece, out: &mut Vec<u8>) {
        let Piece { block, place } = piece;
        put_step(out, self.block.into(), (*block).into());
        put_step(out, self.end_in(*block), place.at.into());
        put(out, place.len.into());
        put_step(out, self.last, place.span.first().get());
        put(out, place.span.len());
        put(out, place.records);
        put_step(out, self.ms, place.last_ms);
        self.follow(piece);
    }

    fn take(&mut self, reader: &mut Reader<'_>) -> Result<Piece, DecodeError> {
        let small = |value| u32::try_from(value).map_err(|_| DecodeError::InvalidValue("piece"));
        let block = small(take_step(reader, self.block.into())?)?;
        let at = small(take_step(reader, self.end_in(block))?)?;
        let len = take_u32(reader)?;
        let first = take_step(reader, self.last)?;
        let place = Place {
            at,
            len,
            span: packed::range(first, take(reader)?)?,
            records: take(reader)?,
            last_ms: take_step(reader, self.ms)?,
        };
        let piece = Piece { block, place };
        self.follow(&piece);
        Ok(piece)
    }
}

// What a row is of: all of an epoch, or one queue in it. The first comes
// before the others.
type Of = (EpochKey, Option<QueueName>);

/// The table of a directory. The rest of it can be a great deal more than
/// this, and a reader wants little of that.
pub(crate) struct Contents {
    // The first block of the segment, and how many there are from that on.
    first: u64,
    blocks: u32,
    // Each part of the rows with what its first one is of.
    parts: Vec<(Of, Extent)>,
}
codec_struct!(Contents {
    first,
    blocks,
    parts
});

impl Contents {
    /// How many blocks it is of.
    pub fn blocks(&self) -> usize {
        self.blocks as usize
    }

    /// The place of a block.
    pub fn place(&self, addr: Address) -> Option<u32> {
        let at = addr.seq.checked_sub(self.first)?;
        u32::try_from(at).ok().filter(|at| *at < self.blocks)
    }
}

// The rows of one part, one after the other.
struct Rows<'a> {
    key: EpochKey,
    reader: Reader<'a>,
}

const EPOCH_ROW: u8 = 0;
const QUEUE_ROW: u8 = 1;

impl<'a> Rows<'a> {
    // The next one. What it has goes to `pieces`, and nothing is made of a
    // name that nobody wants.
    fn next(
        &mut self,
        pieces: &mut Vec<Piece>,
    ) -> Result<(EpochKey, Option<&'a str>), DecodeError> {
        let name = match self.reader.u8()? {
            EPOCH_ROW => {
                self.key = EpochKey::decode(&mut self.reader)?;
                None
            }
            QUEUE_ROW => {
                let len = self.reader.count(1)?;
                let name = std::str::from_utf8(self.reader.take(len)?);
                Some(name.map_err(|_| DecodeError::InvalidUtf8)?)
            }
            _ => return Err(DecodeError::InvalidValue("row of an index")),
        };
        pieces.clear();
        let mut before = Before::default();
        for _ in 0..take(&mut self.reader)? {
            pieces.push(before.take(&mut self.reader)?);
        }
        Ok((self.key, name))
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

    /// Goes through the rows from that of `queue` on, or from that of the
    /// whole epoch, until `f` has enough. `None` if it does not read.
    pub async fn rows(
        &mut self,
        contents: &Contents,
        key: EpochKey,
        queue: Option<&QueueName>,
        mut f: impl FnMut(EpochKey, Option<&str>, &[Piece]) -> Option<ControlFlow<()>>,
    ) -> Option<()> {
        let from = (key, queue.map(QueueName::as_str));
        let after = contents.parts.partition_point(|((key, name), _)| {
            let first = (*key, name.as_ref().map(QueueName::as_str));
            first <= from
        });
        let mut pieces = Vec::new();
        for ((key, _), extent) in &contents.parts[after.saturating_sub(1)..] {
            let mut rows = Rows {
                key: *key,
                reader: Reader::new(self.bytes(*extent).await?),
            };
            while rows.reader.remaining() > 0 {
                let (key, name) = rows.next(&mut pieces).ok()?;
                if (key, name) >= from && f(key, name, &pieces)?.is_break() {
                    return Some(());
                }
            }
        }
        Some(())
    }

    /// The row of one queue, or that of the whole epoch. It is empty if there
    /// is none.
    pub async fn row(
        &mut self,
        contents: &Contents,
        key: EpochKey,
        queue: Option<&QueueName>,
    ) -> Option<Vec<Piece>> {
        let mut row = Vec::new();
        let wanted = (key, queue.map(QueueName::as_str));
        self.rows(contents, key, queue, |key, name, pieces| {
            if (key, name) == wanted {
                row = pieces.to_vec();
            }
            Some(ControlFlow::Break(()))
        })
        .await?;
        Some(row)
    }
}

/// What the index says of a queue in one block, or of an epoch.
pub(crate) enum Told {
    /// It cannot be read, or there is none yet. The block itself can tell.
    Unknown,
    Nothing,
    Has(Vec<Place>),
}

// What a directory has of the one row that is looked for.
type Found = (Contents, Vec<Piece>);

/// Looks one queue up in the indexes of the blocks that a reader comes by, or
/// all of an epoch, and reads each of them once.
#[derive(Default)]
pub(crate) struct Lookup {
    // Whether the last file has something of it, as far as it tells.
    file: Option<(u64, Option<bool>)>,
    segment: Option<(Pointer, Option<Found>)>,
    /// How many bytes it read.
    pub cost: u64,
}

impl Lookup {
    pub async fn find(
        &mut self,
        d: &Device,
        slot: &mut ReadSlot,
        key: EpochKey,
        queue: Option<&QueueName>,
        block: &Block,
    ) -> Told {
        let Some(&segment) = block.index.get().filter(|_| block.intact) else {
            return Told::Unknown;
        };
        let part = block.addr.part;
        if queue.is_some()
            && let Some(&file) = block.footer.get().and_then(|file| file.get())
            && self.file.is_none_or(|(of, _)| of != part)
        {
            let row = self.row(d, slot, file, key, queue).await;
            self.file = Some((part, row.map(|(_, row)| !row.is_empty())));
        }
        if self.file == Some((part, Some(false))) {
            return Told::Nothing;
        }
        if self.segment.as_ref().is_none_or(|(of, _)| *of != segment) {
            let row = self.row(d, slot, segment, key, queue).await;
            self.segment = Some((segment, row));
        }
        let found = self.segment.as_ref().and_then(|(_, found)| found.as_ref());
        let Some((contents, row)) = found else {
            return Told::Unknown;
        };
        let Some(at) = contents.place(block.addr) else {
            return Told::Unknown;
        };
        let from = row.partition_point(|piece| piece.block < at);
        let own = row[from..].iter().take_while(|piece| piece.block == at);
        let places: Vec<_> = own.map(|piece| piece.place).collect();
        match places.is_empty() {
            true => Told::Nothing,
            false => Told::Has(places),
        }
    }

    async fn row(
        &mut self,
        d: &Device,
        slot: &mut ReadSlot,
        of: Pointer,
        key: EpochKey,
        queue: Option<&QueueName>,
    ) -> Option<Found> {
        let mut directory = Directory::new(d, slot, of);
        let found = match directory.contents().await {
            Some(contents) => {
                let row = directory.row(&contents, key, queue).await;
                row.map(|row| (contents, row))
            }
            None => None,
        };
        self.cost += directory.cost;
        found
    }
}

// A row as it will be on the disk, and what it comes to.
struct Row {
    bytes: Vec<u8>,
    count: u32,
    before: Before,
    sum: Place,
}

impl Row {
    fn new(first: Piece) -> Self {
        let (mut before, mut bytes) = (Before::default(), Vec::new());
        before.put(&first, &mut bytes);
        Self {
            bytes,
            count: 1,
            before,
            sum: first.place,
        }
    }

    fn add(&mut self, piece: Piece) {
        self.before.put(&piece, &mut self.bytes);
        self.count += 1;
        self.sum.extend(piece.place);
    }
}

fn put_extent(bytes: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>)) -> Extent {
    let at = bytes.len();
    write(bytes);
    Extent {
        at: at as u32,
        len: (bytes.len() - at) as u32,
        crc: crc32c(&bytes[at..]),
    }
}

// A directory as it goes to the disk. The table comes last, since only then
// it is known where everything is.
fn directory<'a>(
    kind: [u8; 8],
    (first, blocks): (u64, u32),
    rows: impl Iterator<Item = (&'a Of, u32, &'a [u8])>,
    alignment: usize,
) -> (Vec<u8>, Extent) {
    let mut bytes = kind.to_vec();
    let mut parts = Vec::new();
    let mut rows = rows.peekable();
    while let Some((first, ..)) = rows.peek() {
        let first = Of::clone(first);
        let extent = put_extent(&mut bytes, |bytes| {
            let start = bytes.len();
            while bytes.len() - start < PART
                && let Some(((key, name), count, pieces)) = rows.next()
            {
                match name {
                    None => {
                        bytes.push(EPOCH_ROW);
                        key.encode(bytes);
                    }
                    Some(name) => {
                        bytes.push(QUEUE_ROW);
                        name.encode(bytes);
                    }
                }
                put(bytes, count.into());
                bytes.extend_from_slice(pieces);
            }
        });
        parts.push((first, extent));
    }
    let contents = Contents {
        first,
        blocks,
        parts,
    };
    let contents = put_extent(&mut bytes, |bytes| contents.encode(bytes));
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
    // takes.
    open: Vec<Arc<Block>>,
    rows: BTreeMap<Of, Row>,
    size: usize,
    whole: Whole,
    footer: Arc<OnceLock<Pointer>>,
}

// What the segments of a file have between them.
#[derive(Default)]
struct Whole {
    rows: BTreeMap<Of, Place>,
    size: usize,
    is_over: bool,
}

impl Whole {
    fn add(&mut self, rows: BTreeMap<Of, Row>) {
        if self.is_over {
            return;
        }
        for (of, row) in rows {
            match self.rows.entry(of) {
                Entry::Occupied(mut of) => of.get_mut().extend(row.sum),
                Entry::Vacant(at) => {
                    self.size += frame(at.key()) + SUM;
                    at.insert(row.sum);
                }
            }
            if self.size > WHOLE {
                *self = Self {
                    is_over: true,
                    ..Self::default()
                };
                return;
            }
        }
    }

    fn directory(self, alignment: usize) -> (Vec<u8>, Extent) {
        let of_file = |sum: Place| {
            Row::new(Piece {
                block: 0,
                place: Place {
                    at: 0,
                    len: 0,
                    ..sum
                },
            })
        };
        let rows = self.rows.into_iter().map(|(of, sum)| (of, of_file(sum)));
        let rows: Vec<_> = rows.collect();
        let rows = rows.iter().map(|(of, row)| (of, row.count, &row.bytes[..]));
        directory(FILE, (0, 0), rows, alignment)
    }
}

// What a row takes beside its pieces, at most.
fn frame((_, name): &Of) -> usize {
    let of = match name {
        None => 28,
        Some(name) => 4 + name.as_str().len(),
    };
    1 + of + 5
}

// What one piece takes that is the sum of others, at most: three numbers that
// are zero, four that can be large.
const SUM: usize = 3 + 4 * 10;

// What a part takes in the table, at most.
const TABLE_ROW: usize = 28 + 1 + 4 + QueueName::MAX_BYTES + 12;

impl Index {
    /// How many bytes of blocks can still come. The index takes less than
    /// three times as much for them, and that is with a record of its own for
    /// each queue and each epoch: they are in it twice, for the segment and
    /// for the file.
    pub fn room(&self, limit: u64, alignment: usize) -> u64 {
        let known = self.size + self.whole.size;
        // The segment that is open, the next one and the file can each leave
        // most of a page empty, and have a part that is not full.
        let pages = 2 + usize::from(!self.open.is_empty());
        let parts = known / PART + pages;
        let known = known + parts * TABLE_ROW + pages * alignment;
        limit.saturating_sub(self.bytes + known as u64) / 3
    }

    pub async fn add(
        &mut self,
        d: &Device,
        cfg: &Config,
        now: MonoTime,
        block: Arc<Block>,
        listed: Listed,
    ) -> io::Result<()> {
        let len = block.addr.len as usize;
        let first = self.open.first().map_or(block.addr.seq, |of| of.addr.seq);
        let is_near = block
            .addr
            .seq
            .checked_sub(first)
            .is_some_and(|at| at < APART);
        if self.window + len > cfg.segment_bytes
            || !is_near
            || now.saturating_since(self.since) >= Duration::from_secs(10)
        {
            self.cut(d).await?;
        }
        if self.open.is_empty() {
            self.since = now;
        }
        self.window += len;
        let _ = block.footer.set(self.footer.clone());
        self.open.push(block);
        let (_, blocks) = self.extent();
        for (key, name, place) in listed {
            let piece = Piece {
                block: blocks - 1,
                place,
            };
            match self.rows.entry((key, name)) {
                Entry::Occupied(row) => {
                    let row = row.into_mut();
                    let before = row.bytes.len();
                    row.add(piece);
                    self.size += row.bytes.len() - before;
                }
                Entry::Vacant(at) => {
                    let row = Row::new(piece);
                    self.size += 2 * frame(at.key()) + SUM + row.bytes.len();
                    at.insert(row);
                }
            }
        }
        if self.window == cfg.segment_bytes {
            self.cut(d).await?;
        }
        Ok(())
    }

    // The first block of the segment that is open, and how many there are from
    // that on. Some can be missing in between: a start leaves out what nobody
    // can make out, and copies that nobody needs any more.
    fn extent(&self) -> (u64, u32) {
        let seq = |block: Option<&Arc<Block>>| block.map_or(0, |block| block.addr.seq);
        let first = seq(self.open.first());
        (first, (seq(self.open.last()) - first) as u32 + 1)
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
        let blocks = self.extent();
        let rows = self.rows.iter();
        let rows = rows.map(|(of, row)| (of, row.count, &row.bytes[..]));
        let segment = directory(SEG, blocks, rows, d.alignment());
        let pointer = self.write(d, part, segment).await?;
        self.whole.add(std::mem::take(&mut self.rows));
        self.size = 0;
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
            let file = whole.directory(d.alignment());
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
