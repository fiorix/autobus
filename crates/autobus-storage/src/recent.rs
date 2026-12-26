//! Records that are on disk and still in memory, by epoch.

use std::collections::{BTreeMap, VecDeque};

use autobus_core::id::{EpochKey, Offset};
use autobus_core::range::OffsetRange;
use autobus_core::record::Record;

use crate::block::{self, Keyed};

/// The records of the blocks that were written last. A block leaves as a
/// whole, so of each epoch its newest records are here, without a gap.
#[derive(Default)]
pub(crate) struct Recent {
    epochs: BTreeMap<EpochKey, VecDeque<Record>>,
    // What each block has of which epoch, the oldest first.
    blocks: VecDeque<(Vec<(EpochKey, Offset)>, usize)>,
    bytes: usize,
}

impl Recent {
    /// Takes the records of a block, in the order in which they came.
    pub fn add(&mut self, held: &[(EpochKey, OffsetRange)], records: impl Iterator<Item = Keyed>) {
        let mut bytes = 0;
        let mut records = records.peekable();
        while let Some((key, first)) = records.next() {
            let of = self.epochs.entry(key).or_default();
            let mut next = Some(first);
            while let Some(record) = next {
                bytes += block::charge(&record);
                of.push_back(record);
                next = records.next_if(|(of, _)| *of == key).map(|(_, r)| r);
            }
        }
        let held = held.iter().map(|(key, range)| (*key, range.last()));
        self.blocks.push_back((held.collect(), bytes));
        self.bytes += bytes;
    }

    /// Lets the oldest blocks go until the rest fits `limit`.
    pub fn shrink(&mut self, limit: usize) {
        while self.bytes > limit {
            let (held, bytes) = self.blocks.pop_front().expect("they have all the bytes");
            self.bytes -= bytes;
            for (key, last) in held {
                let of = self.epochs.get_mut(&key).expect("it came with the block");
                while of.front().is_some_and(|r| r.position().offset() <= last) {
                    of.pop_front();
                }
                if of.is_empty() {
                    self.epochs.remove(&key);
                }
            }
        }
    }

    /// The memory that the records are charged for.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The number of epochs and of blocks that are known.
    #[cfg(test)]
    pub fn size(&self) -> usize {
        self.epochs.len() + self.blocks.len()
    }

    /// What is here of an epoch, from `first` on.
    pub fn of(&self, key: EpochKey, first: Offset) -> impl Iterator<Item = &Record> {
        let of = self.epochs.get(&key).into_iter();
        of.flat_map(move |of| {
            let from = of.partition_point(|r| r.position().offset() < first);
            of.range(from..)
        })
    }
}
