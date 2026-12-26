//! What there is of each epoch, and what there was and is gone.
//!
//! Which block has what is in [`Blocks`](crate::blocks::Blocks), and there
//! can be very many of them. Whether anything is missing is asked again and
//! again, for one epoch after the other, so it is kept as a few stretches.

use std::collections::BTreeMap;

use autobus_core::id::{Epoch, EpochKey, Offset};
use autobus_core::range::{OffsetRange, union, without};

use crate::trim::{above, shared};

#[derive(Default)]
pub(crate) struct Kept {
    epochs: BTreeMap<EpochKey, Spans>,
}

// Both are in order.
#[derive(Default)]
struct Spans {
    // All that was ever here, and is not trimmed.
    had: Vec<OffsetRange>,
    gone: Vec<OffsetRange>,
}

impl Kept {
    /// These are on the disk, or were read and found to be good.
    pub fn add(&mut self, key: EpochKey, range: OffsetRange) {
        let of = self.epochs.entry(key).or_default();
        match of.had.last_mut() {
            // Mostly it goes on where the last one ended.
            Some(last) if last.last().next() == Some(range.first()) => {
                *last = OffsetRange::new(last.first(), range.last()).expect("it is longer");
            }
            Some(last) if last.last() >= range.first() => {
                of.had.push(range);
                of.had = union(std::mem::take(&mut of.had));
            }
            _ => of.had.push(range),
        }
        if !of.gone.is_empty() {
            of.gone = without(&of.gone, &[range]);
        }
    }

    /// These were here once, and are not any more. Returns whether that is
    /// news.
    pub fn lose(&mut self, key: EpochKey, ranges: &[OffsetRange]) -> bool {
        let ranges = union(ranges.to_vec());
        let known = self.epochs.get(&key).map_or(&[][..], |of| &of.gone);
        if without(&ranges, known).is_empty() {
            return false;
        }
        let of = self.epochs.entry(key).or_default();
        of.gone.extend(ranges);
        of.gone = union(std::mem::take(&mut of.gone));
        true
    }

    /// Forgets what is trimmed, in the epochs of the shard before `key` too.
    pub fn trim(&mut self, key: EpochKey, floor: Offset) {
        let first = EpochKey {
            epoch: Epoch::FIRST,
            ..key
        };
        let over = self.epochs.range(first..key).map(|(of, _)| *of);
        for of in over.collect::<Vec<_>>() {
            self.epochs.remove(&of);
        }
        if let Some(of) = self.epochs.get_mut(&key) {
            of.had = above(floor, &of.had);
            of.gone = above(floor, &of.gone);
            if of.had.is_empty() && of.gone.is_empty() {
                self.epochs.remove(&key);
            }
        }
    }

    /// Whether anything of `ranges` is gone.
    pub fn is_gone(&self, key: EpochKey, ranges: &[OffsetRange]) -> bool {
        let known = self.epochs.get(&key).map_or(&[][..], |of| &of.gone);
        !shared(&union(ranges.to_vec()), known).is_empty()
    }

    /// Whether anything is gone at all.
    pub fn is_any_gone(&self) -> bool {
        self.epochs.values().any(|of| !of.gone.is_empty())
    }

    /// What is not here of `ranges`, which are in order, and all that is gone.
    pub fn lacks(&self, key: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        let Some(of) = self.epochs.get(&key) else {
            return ranges.to_vec();
        };
        let mut lacks = without(ranges, &of.had);
        lacks.extend_from_slice(&of.gone);
        union(lacks)
    }
}
