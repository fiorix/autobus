//! Which block counts for which offsets of which epoch.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use autobus_core::id::{Epoch, EpochKey, Offset};
use autobus_core::range::{OffsetRange, intersect};

use crate::partition::Block;

/// A block, with what it has of each epoch.
pub(crate) type Placed = (Arc<Block>, Vec<(EpochKey, OffsetRange)>);

/// The part of an epoch that a block counts for.
pub(crate) type Part = (Arc<Block>, OffsetRange);

// The same with the number of the block.
type Numbered = (u64, OffsetRange);

// How many parts in a row of an epoch are packed together.
const PACK: usize = if cfg!(test) { 4 } else { 64 };

/// Every block with something that is not trimmed. There is one a second on
/// a store in use, and each has something of many epochs, so nothing here
/// goes through all of them, or through all of one epoch, for one read. For
/// the same reason a part may take no more than a few bytes.
#[derive(Default)]
pub(crate) struct Blocks {
    epochs: BTreeMap<EpochKey, Parts>,
    list: List,
}

// The blocks by number, in the order in which they came.
#[derive(Default)]
struct List {
    // The number of the first one.
    first: u64,
    // Each with the number of parts it counts for. Without any it is gone.
    blocks: VecDeque<(Option<Arc<Block>>, u32)>,
    // The numbers of the first and the last one of each file.
    files: BTreeMap<u64, (u64, u64)>,
}

impl List {
    fn number(&mut self, block: &Arc<Block>) -> u64 {
        let last = self.blocks.back().and_then(|(last, _)| last.as_ref());
        if last.is_none_or(|last| !Arc::ptr_eq(last, block)) {
            push(&mut self.blocks, (Some(block.clone()), 0));
            let number = self.first + self.blocks.len() as u64 - 1;
            let of = self.files.entry(block.addr.part);
            of.or_insert((number, number)).1 = number;
        }
        self.first + self.blocks.len() as u64 - 1
    }

    fn find(&self, block: &Arc<Block>) -> Option<u64> {
        let is_it = |of: &Option<Arc<Block>>| of.as_ref().is_some_and(|of| Arc::ptr_eq(of, block));
        let at = self.blocks.iter().position(|(of, _)| is_it(of))?;
        Some(self.first + at as u64)
    }

    fn get(&self, number: u64) -> &Arc<Block> {
        let (block, _) = &self.blocks[(number - self.first) as usize];
        block.as_ref().expect("it counts for a part")
    }

    fn hold(&mut self, number: u64) {
        self.blocks[(number - self.first) as usize].1 += 1;
    }

    fn release(&mut self, number: u64) {
        let (block, parts) = &mut self.blocks[(number - self.first) as usize];
        *parts -= 1;
        if *parts == 0 {
            *block = None;
        }
        while let Some((None, _)) = self.blocks.front() {
            self.blocks.pop_front();
            self.first += 1;
        }
        while let Some(of) = self.files.first_entry()
            && of.get().1 < self.first
        {
            of.remove();
        }
    }
}

// A ring that is full would double, and be half empty for days.
fn push<T>(ring: &mut VecDeque<T>, item: T) {
    if ring.len() == ring.capacity() {
        ring.reserve_exact(ring.len() / 4 + 2);
    }
    ring.push_back(item);
}

fn give_back<T>(ring: &mut VecDeque<T>) {
    if ring.len() < ring.capacity() / 2 {
        ring.shrink_to(ring.len() + ring.len() / 4);
    }
}

// What there is of one epoch, in the order of the offsets. No two parts have
// one in common.
#[derive(Default)]
struct Parts {
    packs: VecDeque<Pack>,
    // What comes behind them, until it is enough for another one.
    tail: Vec<Numbered>,
    // Whether they are not in the order of the blocks.
    mixed: bool,
}

// Some parts in a row. Mostly each is of the next block and begins where the
// one before it ends, so that only its length is written down.
struct Pack {
    // From the first offset through the last one.
    span: OffsetRange,
    // The number of the first block.
    block: u64,
    bytes: Box<[u8]>,
}

impl Pack {
    fn new(parts: &[Numbered]) -> Self {
        let ((block, first), (_, last)) = (parts[0], parts[parts.len() - 1]);
        let mut bytes = Vec::with_capacity(2 * parts.len());
        let (mut number, mut offset) = (block, first.first().get());
        for &(of, part) in parts {
            let skipped = part.first().get() - offset;
            let is_next = of == number && skipped == 0;
            put(&mut bytes, (part.len() - 1) << 1 | u64::from(!is_next));
            if !is_next {
                put(&mut bytes, skipped);
                // Mostly some blocks ahead, and at times back.
                let ahead = of.wrapping_sub(number) as i64;
                put(&mut bytes, (ahead << 1 ^ ahead >> 63) as u64);
            }
            (number, offset) = (of + 1, part.last().get() + 1);
        }
        Self {
            span: OffsetRange::new(first.first(), last.last()).expect("they are in order"),
            block,
            bytes: bytes.into(),
        }
    }

    fn parts(&self) -> Unpack<'_> {
        Unpack {
            bytes: &self.bytes,
            number: self.block,
            offset: self.span.first().get(),
        }
    }
}

struct Unpack<'a> {
    bytes: &'a [u8],
    // What the next part is of, unless it says otherwise.
    number: u64,
    offset: u64,
}

impl Iterator for Unpack<'_> {
    type Item = Numbered;

    fn next(&mut self) -> Option<Numbered> {
        if self.bytes.is_empty() {
            return None;
        }
        let len = take(&mut self.bytes);
        if len & 1 == 1 {
            self.offset += take(&mut self.bytes);
            let ahead = take(&mut self.bytes);
            let ahead = (ahead >> 1) ^ (ahead & 1).wrapping_neg();
            self.number = self.number.wrapping_add(ahead);
        }
        let last = self.offset + (len >> 1);
        let part = Offset::new(self.offset).zip(Offset::new(last));
        let part = part.and_then(|(first, last)| OffsetRange::new(first, last));
        let found = (self.number, part.expect("it was a range"));
        (self.number, self.offset) = (self.number + 1, last + 1);
        Some(found)
    }
}

// Seven bits in each byte, the lowest ones first.
fn put(bytes: &mut Vec<u8>, mut value: u64) {
    while value > 0x7f {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

fn take(bytes: &mut &[u8]) -> u64 {
    let (mut value, mut shift) = (0, 0);
    while let Some((byte, rest)) = bytes.split_first() {
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    value
}

// What is there already, and is no longer what counts, can go on before the
// new part and behind it.
fn replace(parts: &mut Vec<Numbered>, new: Numbered) {
    let (_, range) = new;
    let from = parts.partition_point(|(_, of)| of.last() < range.first());
    let to = parts.partition_point(|(_, of)| of.first() <= range.last());
    let old = &parts[from..to];
    let left = old.first().and_then(|(block, of)| {
        let end = Offset::new(range.first().get() - 1)?;
        Some((*block, OffsetRange::new(of.first(), end)?))
    });
    let right = old.last().and_then(|(block, of)| {
        let rest = OffsetRange::after(range.last(), of.last())?;
        Some((*block, rest))
    });
    parts.splice(from..to, left.into_iter().chain([new]).chain(right));
}

impl Parts {
    fn is_empty(&self) -> bool {
        self.packs.is_empty() && self.tail.is_empty()
    }

    fn last(&self) -> Option<Offset> {
        let packed = || self.packs.back().map(|pack| pack.span.last());
        self.tail.last().map(|(_, of)| of.last()).or_else(packed)
    }

    // From the first one on that has `offset` or something behind it.
    fn from(&self, offset: Offset) -> impl Iterator<Item = Numbered> {
        let is_before = |of: &OffsetRange| of.last() < offset;
        let from = self.packs.partition_point(|pack| is_before(&pack.span));
        let packs = self.packs.range(from..).flat_map(Pack::parts);
        let from = self.tail.partition_point(|(_, of)| is_before(of));
        let parts = packs.chain(self.tail[from..].iter().copied());
        parts.skip_while(move |(_, of)| of.last() < offset)
    }

    fn all(&self) -> impl Iterator<Item = Numbered> {
        self.from(Offset::ZERO)
    }

    fn of_block(&self, number: u64) -> impl Iterator<Item = OffsetRange> {
        let packs = match self.mixed {
            true => 0..self.packs.len(),
            false => {
                // The one in front of it can end with the same block.
                let from = self.packs.partition_point(|pack| pack.block < number);
                let to = self.packs.partition_point(|pack| pack.block <= number);
                from.saturating_sub(1)..to
            }
        };
        let packs = self.packs.range(packs).flat_map(Pack::parts);
        let parts = packs.chain(self.tail.iter().copied());
        parts.filter_map(move |(of, part)| (of == number).then_some(part))
    }

    fn add(&mut self, list: &mut List, new: Numbered) {
        let (number, range) = new;
        if self.last().is_none_or(|last| last < range.first()) {
            list.hold(number);
            self.tail.push(new);
            if self.tail.len() == PACK {
                push(&mut self.packs, Pack::new(&self.tail));
                self.tail.clear();
            }
            return;
        }
        self.mixed = true;
        let packs = &self.packs;
        let from = packs.partition_point(|pack| pack.span.last() < range.first());
        let to = packs.partition_point(|pack| pack.span.first() <= range.last());
        let mut parts: Vec<_> = packs.range(from..to).flat_map(Pack::parts).collect();
        let first = self.tail.first();
        let is_in_tail = first.is_some_and(|(_, of)| of.first() <= range.last());
        if is_in_tail {
            parts.append(&mut self.tail);
        }
        let before: Vec<_> = parts.iter().map(|(block, _)| *block).collect();
        replace(&mut parts, new);
        parts.iter().for_each(|(block, _)| list.hold(*block));
        before.into_iter().for_each(|block| list.release(block));
        if is_in_tail {
            self.tail = parts.split_off(parts.len() / PACK * PACK);
        }
        let behind = self.packs.split_off(to);
        self.packs.truncate(from);
        let packed = parts.chunks(PACK).map(Pack::new);
        packed
            .chain(behind)
            .for_each(|pack| push(&mut self.packs, pack));
    }

    fn trim(&mut self, list: &mut List, floor: Offset) {
        let is_gone = |of: &OffsetRange| of.last() <= floor;
        let whole = self.packs.partition_point(|pack| is_gone(&pack.span));
        for pack in self.packs.drain(..whole) {
            pack.parts().for_each(|(block, _)| list.release(block));
        }
        if let Some(pack) = self.packs.front_mut()
            && pack.span.first() <= floor
        {
            let mut parts: Vec<_> = pack.parts().collect();
            let gone = parts.partition_point(|(_, of)| is_gone(of));
            parts.drain(..gone).for_each(|(of, _)| list.release(of));
            *pack = Pack::new(&parts);
        }
        let gone = self.tail.partition_point(|(_, of)| is_gone(of));
        let gone = self.tail.drain(..gone);
        gone.for_each(|(block, _)| list.release(block));
        give_back(&mut self.packs);
    }
}

impl Blocks {
    /// A later block counts for all that it has, whatever was there before:
    /// that is how a copy takes the place of what is broken. They come in
    /// the order in which they were written.
    pub fn add(&mut self, key: EpochKey, range: OffsetRange, block: &Arc<Block>) {
        let number = self.list.number(block);
        let of = self.epochs.entry(key).or_default();
        of.add(&mut self.list, (number, range));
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
            let gone = self.epochs.remove(&of).expect("it was there");
            gone.all().for_each(|(block, _)| self.list.release(block));
        }
        if let Some(of) = self.epochs.get_mut(&key) {
            of.trim(&mut self.list, floor);
            if of.is_empty() {
                self.epochs.remove(&key);
            }
        }
        give_back(&mut self.list.blocks);
    }

    /// Which block counts for which part of a stretch, in order.
    pub fn parts(&self, key: EpochKey, range: OffsetRange) -> impl Iterator<Item = Part> {
        let of = self.epochs.get(&key).into_iter();
        let parts = of.flat_map(move |of| of.from(range.first()));
        parts.map_while(move |(block, of)| {
            let part = intersect(of, range)?;
            Some((self.list.get(block).clone(), part))
        })
    }

    /// The first block of a file from the one with the number `from` on, with
    /// its own number.
    pub fn next_in(&self, part: u64, from: u64) -> Option<(u64, &Arc<Block>)> {
        let first = self.list.first;
        let (one, last) = *self.list.files.get(&part)?;
        let mut rest = (from.max(one).max(first)..=last).filter_map(|number| {
            let (of, _) = &self.list.blocks[(number - first) as usize];
            Some((number, of.as_ref()?))
        });
        rest.find(|(_, of)| of.addr.part == part)
    }

    /// Whether the block with that number still counts for anything.
    pub fn counts(&self, number: u64) -> bool {
        let at = number.checked_sub(self.list.first);
        let of = at.and_then(|at| self.list.blocks.get(at as usize));
        of.is_some_and(|(of, _)| of.is_some())
    }

    /// The number of epochs, and of parts in all of them.
    #[cfg(test)]
    pub fn size(&self) -> (usize, usize) {
        let parts = self.epochs.values().map(|of| of.all().count());
        (self.epochs.len(), parts.sum())
    }

    /// How many blocks are there, and for how many of them, and of packs,
    /// there is room.
    #[cfg(test)]
    pub fn room(&self) -> (usize, usize, usize) {
        let there = self.list.blocks.iter().filter(|(of, _)| of.is_some());
        let packs = self.epochs.values().map(|of| of.packs.capacity());
        (there.count(), self.list.blocks.capacity(), packs.sum())
    }

    /// The files of which it knows where their blocks are.
    #[cfg(test)]
    pub fn files(&self) -> usize {
        self.list.files.len()
    }

    /// What `block` counts for. Only one that turns out to be broken is
    /// looked for in this way, in every epoch.
    pub fn held_by(&self, block: &Arc<Block>) -> Vec<(EpochKey, Vec<OffsetRange>)> {
        let Some(number) = self.list.find(block) else {
            return Vec::new();
        };
        let held = self.epochs.iter();
        let held = held.map(|(key, of)| (*key, of.of_block(number).collect::<Vec<_>>()));
        held.filter(|(_, parts)| !parts.is_empty()).collect()
    }
}
