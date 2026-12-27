//! Records in memory that are to be written together.

use std::collections::BTreeMap;

use autobus_core::id::{EpochKey, Offset};
use autobus_core::record::Record;

use crate::block::{self, Keyed};

/// How many records a chunk has at most, and what they count for if there is
/// more than one.
pub(crate) const RECORDS: usize = if cfg!(test) { 4 } else { 512 };
pub(crate) const BYTES: usize = if cfg!(test) { 1_000 } else { 1 << 20 };

/// Records that came one after the other. There can be a million of them in a
/// batch, and whoever drives the store has no time to touch each one again. So
/// they are handed on and let go by the chunk.
#[derive(Clone, Default)]
pub(crate) struct Chunk {
    pub records: Vec<Keyed>,
    pub bytes: usize,
}

impl Chunk {
    fn takes(&self, bytes: usize) -> bool {
        self.records.is_empty()
            || self.records.len() < RECORDS && self.bytes.saturating_add(bytes) <= BYTES
    }
}

/// What a batch has of an epoch.
#[derive(Clone, Default)]
pub(crate) struct Share {
    /// Where its records are, in their order: `RECORDS` for each chunk before,
    /// however many are in that, and those before it in its own.
    pub places: Vec<u32>,
    /// Their size, as a store counts what it has of an epoch.
    pub size: u64,
}

#[derive(Clone, Default)]
pub(crate) struct Batch {
    pub chunks: Vec<Chunk>,
    pub bytes: usize,
    // Every read looks here, and there can be a great many records.
    pub shares: BTreeMap<EpochKey, Share>,
}

impl Batch {
    /// Records that are only written, and that nobody looks for in here.
    pub fn of_copy(records: Vec<Keyed>) -> Self {
        Self {
            chunks: vec![Chunk { records, bytes: 0 }],
            ..Self::default()
        }
    }

    /// Takes further records of an epoch, in their order.
    pub fn extend(&mut self, key: EpochKey, records: impl IntoIterator<Item = Record>) {
        let share = self.shares.entry(key).or_default();
        for record in records {
            let bytes = block::charge(&record);
            if !self.chunks.last().is_some_and(|last| last.takes(bytes)) {
                self.chunks.push(Chunk::default());
            }
            let before = (self.chunks.len() - 1) * RECORDS;
            let chunk = self.chunks.last_mut().expect("there is one now");
            share.places.push((before + chunk.records.len()) as u32);
            share.size += record.encoded_len() as u64;
            chunk.records.push((key, record));
            chunk.bytes += bytes;
            self.bytes += bytes;
        }
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.iter().all(|chunk| chunk.records.is_empty())
    }

    /// All records, in the order in which they came.
    pub fn iter(&self) -> impl Iterator<Item = &Keyed> {
        self.chunks.iter().flat_map(|chunk| &chunk.records)
    }

    /// The epochs of which something is in here.
    pub fn keys(&self) -> impl Iterator<Item = EpochKey> {
        self.shares.keys().copied()
    }

    pub fn has(&self, key: EpochKey) -> bool {
        self.shares.contains_key(&key)
    }

    /// Of each epoch the last offset that is in here, and the size of all.
    pub fn ends(&self) -> impl Iterator<Item = (EpochKey, Offset, u64)> {
        self.shares.iter().filter_map(|(key, share)| {
            let last = self.record(*share.places.last()?);
            Some((*key, last.position().offset(), share.size))
        })
    }

    /// What is here of an epoch, from `first` on.
    pub fn of(&self, key: EpochKey, first: Offset) -> impl Iterator<Item = &Record> {
        let places = self.shares.get(&key).map_or(&[][..], |of| &of.places);
        let is_before = |at: &u32| self.record(*at).position().offset() < first;
        let from = places.partition_point(is_before);
        places[from..].iter().map(|at| self.record(*at))
    }

    /// Goes through all records, so it is only for when something failed.
    pub fn retain(&mut self, keeps: impl Fn(EpochKey) -> bool) {
        for chunk in std::mem::take(self).chunks {
            for (key, record) in chunk.records {
                if keeps(key) {
                    self.extend(key, [record]);
                }
            }
        }
    }

    fn record(&self, at: u32) -> &Record {
        let at = at as usize;
        &self.chunks[at / RECORDS].records[at % RECORDS].1
    }
}
