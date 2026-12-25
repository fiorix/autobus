//! Which block counts for which offsets of which epoch.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use autobus_core::id::{Epoch, EpochKey, Offset};
use autobus_core::range::{OffsetRange, intersect};

use crate::block::Address;
use crate::partition::Block;

/// A block, with what it has of each epoch.
pub(crate) type Placed = (Arc<Block>, Vec<(EpochKey, OffsetRange)>);

/// The part of an epoch that a block counts for.
pub(crate) type Part = (Arc<Block>, OffsetRange);

/// Every block with something that is not trimmed. There is one a second on
/// a store in use, and each has something of many epochs, so nothing here
/// goes through all of them, or through all of one epoch, for one read.
#[derive(Default)]
pub(crate) struct Blocks {
    epochs: BTreeMap<EpochKey, Parts>,
}

#[derive(Default)]
struct Parts {
    // In the order of their offsets. No two have one in common.
    parts: VecDeque<Part>,
    // Whether they are not in the order in which the blocks were written.
    mixed: bool,
}

fn place(addr: Address) -> (u64, u64) {
    (addr.part, addr.seq)
}

impl Parts {
    // From the first one that has something behind `offset`.
    fn behind(&self, offset: Offset) -> usize {
        self.parts.partition_point(|(_, of)| of.last() <= offset)
    }

    fn add(&mut self, block: &Arc<Block>, range: OffsetRange) {
        let part = (block.clone(), range);
        let Some((last, of)) = self.parts.back() else {
            self.parts.push_back(part);
            return;
        };
        debug_assert!(place(last.addr) <= place(block.addr));
        if of.last() < range.first() {
            self.parts.push_back(part);
            return;
        }
        // What is there already, and is no longer what counts, can go on
        // before the new one and behind it.
        self.mixed = true;
        let before = |offset: Offset| Offset::new(offset.get() - 1).expect("they begin at one");
        let from = self.behind(before(range.first()));
        let to = self
            .parts
            .partition_point(|(_, of)| of.first() <= range.last());
        let rest = self.parts.split_off(to);
        let replaced = self.parts.split_off(from);
        if let Some((block, of)) = replaced.front()
            && of.first() < range.first()
        {
            let left = OffsetRange::new(of.first(), before(range.first()));
            let left = left.expect("it begins before the new one");
            self.parts.push_back((block.clone(), left));
        }
        self.parts.push_back(part);
        if let Some((block, of)) = replaced.back()
            && let Some(right) = OffsetRange::after(range.last(), of.last())
        {
            self.parts.push_back((block.clone(), right));
        }
        self.parts.extend(rest);
    }
}

impl Blocks {
    /// A later block counts for all that it has, whatever was there before:
    /// that is how a copy takes the place of what is broken. They come in
    /// the order in which they were written.
    pub fn add(&mut self, key: EpochKey, range: OffsetRange, block: &Arc<Block>) {
        self.epochs.entry(key).or_default().add(block, range);
    }

    /// Forgets what is trimmed, in the epochs of the shard before `key` too.
    pub fn trim(&mut self, key: EpochKey, floor: Offset) {
        let first = EpochKey {
            epoch: Epoch::FIRST,
            ..key
        };
        let whole = |of: EpochKey| of != key || floor == Offset::MAX;
        let over = self.epochs.range(first..=key).map(|(of, _)| *of);
        for of in over.filter(|of| whole(*of)).collect::<Vec<_>>() {
            self.epochs.remove(&of);
        }
        if let Some(of) = self.epochs.get_mut(&key) {
            of.parts.drain(..of.behind(floor));
            if of.parts.is_empty() {
                self.epochs.remove(&key);
            }
        }
    }

    /// Which block counts for which part of a stretch, in order.
    pub fn parts(&self, key: EpochKey, range: OffsetRange) -> impl Iterator<Item = Part> {
        let of = self.epochs.get(&key);
        let from = of.map_or(0, |of| {
            of.parts
                .partition_point(|(_, of)| of.last() < range.first())
        });
        let parts = of.into_iter().flat_map(move |of| of.parts.range(from..));
        parts.map_while(move |(block, of)| Some((block.clone(), intersect(*of, range)?)))
    }

    /// The number of epochs, and of parts in all of them.
    #[cfg(test)]
    pub fn size(&self) -> (usize, usize) {
        let parts = self.epochs.values().map(|of| of.parts.len());
        (self.epochs.len(), parts.sum())
    }

    /// What `block` counts for. Only one that turns out to be broken is
    /// looked for in this way, in every epoch.
    pub fn held_by(&self, block: &Arc<Block>) -> Vec<(EpochKey, Vec<OffsetRange>)> {
        let mut held = Vec::new();
        for (key, of) in &self.epochs {
            let from = match of.mixed {
                true => 0,
                false => {
                    let before = |(of, _): &Part| place(of.addr) < place(block.addr);
                    of.parts.partition_point(before)
                }
            };
            let own = |(of, _): &&Part| Arc::ptr_eq(of, block);
            let parts = of.parts.range(from..);
            let parts: Vec<_> = match of.mixed {
                true => parts.filter(own).map(|(_, part)| *part).collect(),
                false => parts.take_while(own).map(|(_, part)| *part).collect(),
            };
            if !parts.is_empty() {
                held.push((*key, parts));
            }
        }
        held
    }
}
