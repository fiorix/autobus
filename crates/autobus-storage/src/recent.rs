//! Records that are on disk and still in memory, by epoch.

use std::collections::{BTreeMap, VecDeque};

use autobus_core::id::{EpochKey, Offset};
use autobus_core::record::Record;

use crate::batch::{Batch, Chunk, RECORDS};

/// The records of the blocks that were written last. A block leaves as a
/// whole, so of each epoch its newest records are here, without a gap.
#[derive(Default)]
pub(crate) struct Recent {
    // What each batch has of the epoch, the oldest first.
    epochs: BTreeMap<EpochKey, VecDeque<Part>>,
    // Of all batches one after the other, and how many were here before.
    chunks: VecDeque<Chunk>,
    gone: u64,
    // Where each block ends, and of which epochs it has something.
    blocks: VecDeque<(u64, Vec<EpochKey>)>,
    // Where the first block begins. Its chunk can have records of one that has
    // left, and nobody gets those any more.
    from: u64,
    bytes: usize,
}

// Places count on from one batch to the next: they are `RECORDS` for each chunk
// that ever was here before, and those in the own one.
struct Part {
    base: u64,
    places: Vec<u32>,
}

impl Part {
    fn place(&self, at: &u32) -> u64 {
        self.base + u64::from(*at)
    }

    fn last(&self) -> Option<u64> {
        self.places.last().map(|at| self.place(at))
    }
}

impl Recent {
    /// Takes over a batch. For each of its blocks, in their order, `blocks` has
    /// the number of its records and their epochs.
    pub fn add(&mut self, batch: Batch, blocks: impl IntoIterator<Item = (usize, Vec<EpochKey>)>) {
        let base = self.end();
        let mut chunks = batch.chunks.iter().map(|chunk| chunk.records.len());
        let (mut before, mut len, mut at) = (base, chunks.next().unwrap_or(0), 0);
        for (count, keys) in blocks {
            at += count;
            while at >= len && len > 0 {
                before += RECORDS as u64;
                at -= len;
                len = chunks.next().unwrap_or(0);
            }
            self.blocks.push_back((before + at as u64, keys));
        }
        for (key, share) in batch.shares {
            let part = Part {
                base,
                places: share.places,
            };
            self.epochs.entry(key).or_default().push_back(part);
        }
        self.bytes += batch.bytes;
        self.chunks.extend(batch.chunks);
        // There can be many batches with next to nothing in them.
        if let Some(last) = self.chunks.back_mut() {
            last.records.shrink_to_fit();
        }
    }

    /// Lets the oldest blocks go until the rest fits `limit`. Returns what is
    /// in none of the others.
    pub fn shrink(&mut self, limit: usize) -> Vec<Chunk> {
        let mut left = Vec::new();
        while self.bytes > limit {
            let (end, keys) = self.blocks.pop_front().expect("they have all the bytes");
            self.from = end;
            for key in keys {
                let Some(parts) = self.epochs.get_mut(&key) else {
                    continue;
                };
                while parts.front().is_some_and(|part| part.last() < Some(end)) {
                    parts.pop_front();
                }
                if parts.is_empty() {
                    self.epochs.remove(&key);
                }
            }
            while (self.gone + 1) * RECORDS as u64 <= end {
                let chunk = self.chunks.pop_front().expect("the block ends behind it");
                self.gone += 1;
                self.bytes -= chunk.bytes;
                left.push(chunk);
            }
        }
        left
    }

    /// The memory that the records are charged for.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The number of epochs, of blocks and of chunks that are known.
    #[cfg(test)]
    pub fn size(&self) -> usize {
        self.epochs.len() + self.blocks.len() + self.chunks.len()
    }

    /// What is here of an epoch, from `first` on.
    pub fn of(&self, key: EpochKey, first: Offset) -> impl Iterator<Item = &Record> {
        let parts = self.epochs.get(&key).into_iter();
        parts.flat_map(move |parts| {
            let is_before = move |at: u64| at < self.from || self.offset(at) < first;
            let from = parts.partition_point(|part| part.last().is_none_or(is_before));
            parts.range(from..).flat_map(move |part| {
                let from = part.places.partition_point(|at| is_before(part.place(at)));
                let places = part.places[from..].iter();
                places.map(|at| self.record(part.place(at)))
            })
        })
    }

    // Where the next batch begins.
    fn end(&self) -> u64 {
        (self.gone + self.chunks.len() as u64) * RECORDS as u64
    }

    fn offset(&self, at: u64) -> Offset {
        self.record(at).position().offset()
    }

    fn record(&self, at: u64) -> &Record {
        let chunk = at / RECORDS as u64 - self.gone;
        &self.chunks[chunk as usize].records[at as usize % RECORDS].1
    }
}
