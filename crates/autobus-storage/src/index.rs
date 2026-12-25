//! Rebuildable partition indexes. A segment is published as a whole, so
//! the read side can always fall back to the verified payload directory.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use autobus_core::codec::{Decode, Encode};
use autobus_core::codec_struct;
use autobus_core::hash::xxh64;
use autobus_core::id::{EpochKey, ShardId};
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::time::MonoTime;
use bytes::Bytes;
use crc32c::crc32c;

use crate::Config;
use crate::block::{Address, Header, Keyed};
use crate::io::{Device, invalid, step};
use crate::partition::Block;

const SEG: [u8; 8] = *b"ABIDX001";
const END: [u8; 8] = *b"ABFOOT01";

pub(crate) fn path(part: u64) -> String {
    format!("log/p-{part:08}.index")
}

fn hash(shard: ShardId, queue: &QueueName) -> u64 {
    xxh64(queue.as_str().as_bytes(), shard.0 as u64)
}

fn bits(value: u64, len: usize) -> impl Iterator<Item = usize> {
    (0..6).map(move |i| value.rotate_left(i * 11) as usize % (len * 8))
}

fn bloom(keys: impl Iterator<Item = u64>, count: usize) -> Bytes {
    let mut filter = vec![0u8; (count * 10).div_ceil(8).max(8)];
    for key in keys {
        for bit in bits(key, filter.len()) {
            filter[bit / 8] |= 1 << (bit % 8);
        }
    }
    Bytes::from(filter)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Pointer {
    part: u64,
    offset: u64,
    len: u32,
    crc: u32,
}
codec_struct!(Pointer {
    part,
    offset,
    len,
    crc
});

type Ranges = BTreeMap<EpochKey, OffsetRange>;
type Names = BTreeMap<(ShardId, QueueName), BTreeMap<EpochKey, Run>>;

struct Run {
    span: OffsetRange,
    first_ms: u64,
    last_ms: u64,
    // Delta from the preceding block in this run, then local chunk number.
    chunks: Vec<(u32, u32)>,
}
codec_struct!(Run {
    span,
    first_ms,
    last_ms,
    chunks
});

pub(crate) struct Segment {
    blocks: Vec<(Address, Ranges)>,
    filter: Bytes,
    directory: Names,
}
codec_struct!(Segment {
    blocks,
    filter,
    directory
});

struct Footer {
    part: u64,
    segments: Vec<Pointer>,
    ranges: Ranges,
    filter: Bytes,
}
codec_struct!(Footer {
    part,
    segments,
    ranges,
    filter
});

fn frame(kind: [u8; 8], body: &[u8], align: usize) -> Vec<u8> {
    let len = (16 + body.len()).next_multiple_of(align);
    let mut bytes = Vec::with_capacity(len);
    kind.encode(&mut bytes);
    (body.len() as u32).encode(&mut bytes);
    crc32c(body).encode(&mut bytes);
    bytes.extend_from_slice(body);
    bytes.resize(len, 0);
    bytes
}

impl Pointer {
    fn body<'a>(&self, data: &'a [u8], magic: &[u8; 8]) -> Option<&'a [u8]> {
        if data.get(..8)? != magic || crc32c(data) != self.crc {
            return None;
        }
        let len = u32::from_le_bytes(data[8..12].try_into().ok()?) as usize;
        let body = data.get(16..16 + len)?;
        if crc32c(body).to_le_bytes() != data[12..16] {
            return None;
        }
        Some(body)
    }
    pub fn decode(&self, data: &[u8]) -> Option<Segment> {
        Segment::from_slice(self.body(data, &SEG)?).ok()
    }
    pub fn absent(&self, data: &[u8], shard: ShardId, queue: &QueueName) -> bool {
        let Some(footer) = self
            .body(data, &END)
            .and_then(|body| Footer::from_slice(body).ok())
        else {
            return false;
        };
        footer.part == self.part && negative(&footer.filter, shard, queue)
    }
    pub fn span(self) -> (String, u64, usize) {
        (path(self.part), self.offset, self.len as usize)
    }
}

fn negative(filter: &[u8], shard: ShardId, queue: &QueueName) -> bool {
    !filter.is_empty()
        && bits(hash(shard, queue), filter.len()).any(|n| filter[n / 8] & (1 << (n % 8)) == 0)
}

impl Segment {
    pub fn may_match(
        &self,
        key: EpochKey,
        queue: &QueueName,
        addr: Address,
        start_ms: Option<u64>,
    ) -> bool {
        if self.filter.is_empty() {
            return true;
        }
        if negative(&self.filter, key.shard, queue) {
            return false;
        }
        let Some(run) = self
            .directory
            .get(&(key.shard, queue.clone()))
            .and_then(|runs| runs.get(&key))
        else {
            return false;
        };
        if start_ms.is_some_and(|ms| run.last_ms < ms) {
            return false;
        }
        let mut i = 0;
        for (delta, _) in &run.chunks {
            i += *delta as usize;
            if self.blocks.get(i).is_none_or(|(a, _)| *a == addr) {
                return true;
            }
        }
        false
    }
}

#[derive(Default)]
pub(crate) struct Index {
    bytes: u64,
    window: usize,
    since: MonoTime,
    open: Vec<(Arc<Block>, Ranges)>,
    directory: Names,
    segments: Vec<Pointer>,
    ranges: Ranges,
    footer: Arc<OnceLock<Pointer>>,
    // Store only sorted fixed-width fingerprints for the footer merge.
    // Beyond the merge budget omit the filter rather than risk a false negative.
    keys: BTreeSet<u64>,
    saturated: bool,
}

fn extend(range: OffsetRange, other: OffsetRange) -> OffsetRange {
    OffsetRange::new(
        range.first().min(other.first()),
        range.last().max(other.last()),
    )
    .expect("union of nonempty spans")
}

impl Index {
    pub fn room(&self, limit: u64, alignment: usize) -> u64 {
        let footer = 128 + self.segments.len() * 24 + self.ranges.len() * 40 + self.keys.len() * 2;
        limit.saturating_sub(
            self.bytes + self.window as u64 + footer.next_multiple_of(alignment) as u64,
        ) / 2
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
        let ranges: Ranges = header.ranges.iter().map(|(k, (of, _))| (*k, *of)).collect();
        for (key, span) in &ranges {
            self.ranges
                .entry(*key)
                .and_modify(|s| *s = extend(*s, *span))
                .or_insert(*span);
        }
        let chunks: BTreeMap<_, _> = header
            .chunks
            .iter()
            .enumerate()
            .filter_map(|(i, c)| Some(((c.key, *c.offsets.first()?), i as u32)))
            .collect();
        for (key, record) in records {
            let queue = record.queue();
            let off = record.position().offset();
            let ts = record.timestamp_ms();
            let span = OffsetRange::new(off, off).expect("record offset");
            let runs = self
                .directory
                .entry((key.shard, queue.clone()))
                .or_default();
            let run = runs.entry(*key).or_insert_with(|| Run {
                span,
                first_ms: ts,
                last_ms: ts,
                chunks: Vec::new(),
            });
            run.span = extend(run.span, span);
            run.last_ms = run.last_ms.max(ts);
            run.first_ms = run.first_ms.min(ts);
            if let Some(&chunk) = chunks.get(&(*key, off)) {
                run.chunks.push((at, chunk));
            }
        }
        let _ = block.footer.set(self.footer.clone());
        self.open.push((block, ranges));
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

    async fn write(&mut self, d: &Device, part: u64, bytes: &[u8]) -> io::Result<Pointer> {
        let name = path(part);
        let pointer = Pointer {
            part,
            offset: self.bytes,
            len: bytes.len() as u32,
            crc: crc32c(bytes),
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
        let part = first.0.addr.part;
        let mut directory = std::mem::take(&mut self.directory);
        for runs in directory.values_mut() {
            for run in runs.values_mut() {
                let mut prev = 0;
                for (block, _) in &mut run.chunks {
                    let at = *block;
                    *block -= prev;
                    prev = at;
                }
            }
        }
        let hashes = directory.keys().map(|(shard, q)| hash(*shard, q));
        if !self.saturated {
            for h in hashes.clone() {
                if self.keys.len() >= 1 << 20 {
                    self.saturated = true;
                    self.keys.clear();
                    break;
                }
                self.keys.insert(h);
            }
        }
        let segment = Segment {
            blocks: self
                .open
                .iter_mut()
                .map(|(block, ranges)| (block.addr, std::mem::take(ranges)))
                .collect(),
            filter: bloom(hashes, directory.len()),
            directory,
        };
        let bytes = frame(SEG, &segment.to_bytes(), d.alignment());
        let pointer = self.write(d, part, &bytes).await?;
        self.segments.push(pointer);
        for (block, _) in self.open.drain(..) {
            let _ = block.index.set(pointer);
        }
        self.window = 0;
        Ok(())
    }

    pub async fn close(&mut self, d: &Device, limit: u64) -> io::Result<()> {
        self.cut(d).await?;
        let Some(first) = self.segments.first() else {
            return Ok(());
        };
        let part = first.part;
        let name = path(part);
        let filter = if self.saturated {
            Bytes::new()
        } else {
            bloom(self.keys.iter().copied(), self.keys.len())
        };
        let footer = Footer {
            part,
            segments: std::mem::take(&mut self.segments),
            ranges: std::mem::take(&mut self.ranges),
            filter,
        };
        let bytes = frame(END, &footer.to_bytes(), d.alignment());
        if self.bytes + bytes.len() as u64 > limit {
            return Err(invalid(format!("index budget exceeded in {name}")));
        }
        let footer = self.write(d, part, &bytes).await?;
        step().await;
        if d.len(&name)? > self.bytes {
            step().await;
            d.truncate(&name, self.bytes)?;
        }
        step().await;
        d.sync_data(&name)?;
        step().await;
        d.sync_dir(true)?;
        let _ = self.footer.set(footer);
        *self = Self::default();
        Ok(())
    }
}
