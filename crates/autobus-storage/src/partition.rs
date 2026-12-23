//! Payload allocation, sequential writes and restart verification.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use crate::Config;
use crate::block::{self, Address, Header, Keyed};
use crate::io::{Device, invalid, step};
use crate::journal::{Entry, Journal, State, Status};
use autobus_core::id::{EpochKey, Offset};
use autobus_core::range::OffsetRange;
use autobus_core::store::{Startup, Survivor};
use autobus_core::time::MonoTime;

pub(crate) fn data_path(part: u64) -> String {
    format!("log/p-{part:08}.data")
}

#[derive(Debug)]
pub(crate) struct Block {
    pub addr: Address,
    pub ranges: BTreeMap<EpochKey, OffsetRange>,
}
impl Block {
    fn new(h: &Header) -> Self {
        Self {
            addr: h.address,
            ranges: h.ranges.iter().map(|(k, (span, _))| (*k, *span)).collect(),
        }
    }
}

#[derive(Default)]
pub(crate) struct Batch {
    pub records: Vec<Keyed>,
    pub bytes: usize,
}

pub(crate) struct Flush {
    pub batch: Arc<Batch>,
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
}

impl Partitions {
    fn rotate(&mut self, now: MonoTime) -> io::Result<()> {
        self.part = self
            .part
            .checked_add(1)
            .ok_or_else(|| invalid("partition ids exhausted"))?;
        self.seq = 0;
        self.offset = 0;
        self.allocated = 0;
        self.opened = now;
        Ok(())
    }

    pub async fn flush(
        &mut self,
        d: &Device,
        journal: &mut Journal,
        flush: &Flush,
    ) -> io::Result<Vec<Arc<Block>>> {
        let mut blocks = Vec::new();
        let mut tails = BTreeMap::new();
        let mut ends = BTreeMap::new();
        let mut rest = &flush.batch.records[..];
        while !rest.is_empty() {
            let mut size = block::ENVELOPE;
            let mut count = 0;
            for (_, r) in rest {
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
                && (self.config.partition_bytes - self.offset < bound
                    || flush.now.saturating_since(self.opened) >= self.config.partition_age)
            {
                step().await;
                d.sync_data(&data_path(self.part))?;
                self.rotate(flush.now)?;
            }
            let addr = Address {
                part: self.part,
                seq: self.seq,
                offset: self.offset,
                len: 0,
            };
            let block = block::encode(addr, flush.estimate, records, &flush.commits, d.alignment());
            let path = data_path(self.part);
            let end = self.offset + block.bytes.len() as u64;
            if end > self.allocated {
                let target = end
                    .checked_next_multiple_of(self.config.allocation_step)
                    .unwrap_or(u64::MAX)
                    .min(self.config.partition_bytes);
                let growth = target - self.allocated;
                step().await;
                if d.full(growth, false)? {
                    return Err(io::Error::new(
                        io::ErrorKind::StorageFull,
                        format!("extend {path}: space reserve"),
                    ));
                }
                step().await;
                d.preallocate(&path, self.allocated, growth)?;
                self.allocated = target;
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
            for (&key, (span, commit)) in &block.header.ranges {
                let m = journal.state.epochs[&key].member;
                tails.insert(key, (m, span.last(), *commit));
            }
            blocks.push(Arc::new(Block::new(&block.header)));
        }
        step().await;
        d.sync_data(&data_path(self.part))?;
        journal
            .append(
                d,
                vec![Entry::Progress {
                    tails: tails.into_values().collect(),
                    ends: ends.into_iter().collect(),
                    estimate: flush.estimate,
                }],
            )
            .await?;
        Ok(blocks)
    }
}

#[derive(Default)]
pub(crate) struct Verified {
    pub prefix_bytes: u64,
    pub spans: Vec<OffsetRange>,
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
            } else {
                self.spans
                    .push(OffsetRange::new(offset, offset).expect("record offset"));
            }
        } else {
            self.spans
                .push(OffsetRange::new(offset, offset).expect("record offset"));
        }
        if self.spans.len() == 1 && self.spans[0].first().get() == 1 {
            self.prefix_bytes = self
                .prefix_bytes
                .checked_add(bytes as u64)
                .ok_or_else(|| invalid("retained size overflow"))?;
        }
        Ok(())
    }

    fn survivor(&self, key: EpochKey, state: &State) -> io::Result<Survivor> {
        let saved = state
            .epochs
            .get(&key)
            .ok_or_else(|| invalid(format!("missing journal history for {key}")))?;
        let mut beyond = self.spans.clone();
        let durable = if beyond.first().is_some_and(|s| s.first().get() == 1) {
            beyond.remove(0).last()
        } else {
            Offset::ZERO
        };
        let mut unavailable = Vec::new();
        let mut at = durable;
        for span in &beyond {
            let before = Offset::new(span.first().get() - 1).expect("valid range start");
            unavailable.extend(OffsetRange::after(at, before.min(saved.tail)));
            at = span.last();
        }
        unavailable.extend(OffsetRange::after(at, saved.tail));
        let clean = !saved.dirty
            && saved.tail == durable
            && beyond.is_empty()
            && !matches!(saved.status, Status::Open);
        Ok(Survivor {
            key,
            member: Some(saved.member),
            marker: saved.marker(),
            clean,
            fenced: saved.fence.is_some(),
            durable,
            beyond,
            unavailable,
            saved_commit: saved.committed.max(self.commit).min(durable),
        })
    }
}

pub(crate) struct Recovery {
    pub files: Partitions,
    pub startup: Startup,
    pub blocks: Vec<Arc<Block>>,
    pub coverage: BTreeMap<EpochKey, Verified>,
    pub estimate: u64,
}

pub(crate) fn recover(d: &Device, config: Config, state: &State) -> io::Result<Recovery> {
    let mut estimate = state.estimate;
    let mut coverage: BTreeMap<EpochKey, Verified> = state
        .epochs
        .keys()
        .map(|k| (*k, Verified::default()))
        .collect();
    let mut blocks = Vec::new();
    let mut last = state.confirmed.keys().next_back().copied().unwrap_or(0);
    let alignment = d.alignment();
    for part in d.partitions()? {
        last = last.max(part);
        let path = data_path(part);
        let len = d.len(&path)?;
        let confirmed = state.confirmed.get(&part).copied().unwrap_or(0);
        let mut offset = 0;
        let mut seq = 0;
        let mut resync = false;
        let mut valid_end = 0;
        while len - offset >= alignment as u64 {
            let first = d.read(&path, offset, alignment)?;
            let Some(hlen) = block::header_len(&first)
                .filter(|&n| n <= config.segment_bytes && n as u64 <= len - offset)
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
                d.read(&path, offset, n)?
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
                    && a.len as usize <= config.segment_bytes
                    && a.len as u64 <= len - offset
            });
            let Some(head) = head else {
                resync = true;
                offset += alignment as u64;
                continue;
            };
            let addr = head.address;
            let data = d.read(&path, offset, addr.len as usize)?;
            offset += addr.len as u64;
            seq = addr
                .seq
                .checked_add(1)
                .ok_or_else(|| invalid("block sequence overflow"))?;
            resync = false;
            let Ok(decoded) = block::decode(&data, addr) else {
                continue;
            };
            if offset > confirmed && !decoded.bad.is_empty() {
                continue;
            }
            if decoded.rebuilt {
                eprintln!("reconstructed message IDs in {path} at {}", addr.offset);
            }
            for (key, record) in &decoded.records {
                let v = coverage
                    .get_mut(key)
                    .ok_or_else(|| invalid(format!("{path}: missing open for {key}")))?;
                v.add(record.position().offset(), record.encoded_len())?;
                v.commit = v.commit.max(head.ranges[key].1);
            }
            estimate = estimate.max(head.estimate);
            blocks.push(Arc::new(Block::new(&decoded.header)));
            valid_end = offset;
        }
        if len > valid_end.max(confirmed) {
            d.truncate(&path, valid_end.max(confirmed))?;
        }
        if len > confirmed {
            d.sync_data(&path)?;
        }
    }
    let mut epochs = Vec::new();
    for (&key, v) in &coverage {
        epochs.push(v.survivor(key, state)?);
    }
    let startup = Startup {
        last_boot: state.boot,
        clean_shutdown: state.clean,
        highest_slot: state.high,
        full: d.full(0, false)?,
        epochs,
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
    };
    Ok(Recovery {
        files,
        startup,
        blocks,
        coverage,
        estimate,
    })
}
