//! What is trimmed, and what that leaves of the ranges on record.

use std::collections::BTreeMap;

use autobus_core::codec_struct;
use autobus_core::id::{Epoch, EpochKey, GenerationId, Offset, ShardId};
use autobus_core::range::{OffsetRange, without};

/// Per shard and generation the oldest epoch of which something may be left,
/// and through where it is trimmed. A floor only ever rises.
#[derive(Clone, Default)]
pub(crate) struct Floors {
    shards: BTreeMap<(GenerationId, ShardId), (Epoch, Offset)>,
}
codec_struct!(Floors { shards });

impl Floors {
    /// Through where `key` is trimmed. All of it is where that is the highest
    /// offset there can be.
    pub fn of(&self, key: EpochKey) -> Offset {
        match self.shards.get(&(key.generation, key.shard)) {
            Some((oldest, _)) if key.epoch < *oldest => Offset::MAX,
            Some((oldest, floor)) if key.epoch == *oldest => *floor,
            _ => Offset::ZERO,
        }
    }

    pub fn whole(&self, key: EpochKey) -> bool {
        self.of(key) == Offset::MAX
    }

    /// Returns whether that is news.
    pub fn rise(&mut self, key: EpochKey, floor: Offset) -> bool {
        let told = (key.epoch, floor);
        let shard = (key.generation, key.shard);
        let news = self.shards.get(&shard).is_none_or(|known| *known < told);
        if news {
            self.shards.insert(shard, told);
        }
        news
    }

    /// The floor of each shard and generation that has one.
    pub fn all(&self) -> impl Iterator<Item = (EpochKey, Offset)> {
        self.shards
            .iter()
            .map(|(&(generation, shard), &(epoch, floor))| {
                let key = EpochKey {
                    generation,
                    shard,
                    epoch,
                };
                (key, floor)
            })
    }

    /// The floor of the shard that `key` is an epoch of.
    pub fn beside(&self, key: EpochKey) -> Option<(EpochKey, Offset)> {
        let (epoch, floor) = *self.shards.get(&(key.generation, key.shard))?;
        Some((EpochKey { epoch, ..key }, floor))
    }
}

pub(crate) fn part_above(floor: Offset, range: OffsetRange) -> Option<OffsetRange> {
    OffsetRange::new(range.first().max(floor.next()?), range.last())
}

pub(crate) fn above(floor: Offset, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
    let ranges = ranges.iter();
    ranges
        .filter_map(|range| part_above(floor, *range))
        .collect()
}

/// What two lists have in common, both in order and without overlaps.
pub(crate) fn shared(ranges: &[OffsetRange], others: &[OffsetRange]) -> Vec<OffsetRange> {
    without(ranges, &without(ranges, others))
}

/// What is there of an epoch, with the size of each stretch.
#[derive(Default)]
pub(crate) struct Held {
    /// Through here from the floor on.
    pub through: Offset,
    pub bytes: u64,
    /// What lies behind a hole.
    pub beyond: Vec<(OffsetRange, u64)>,
}

impl Held {
    /// What `spans`, which are in order and touch nowhere, leave above
    /// `floor`. A stretch that it cuts keeps its size: nobody reads the
    /// records to find out how much less it is.
    pub fn above(floor: Offset, spans: impl IntoIterator<Item = (OffsetRange, u64)>) -> Self {
        let spans = spans.into_iter();
        let mut beyond: Vec<_> = spans
            .filter_map(|(span, bytes)| Some((part_above(floor, span)?, bytes)))
            .collect();
        let follows = |(span, _): &(OffsetRange, u64)| Some(span.first()) == floor.next();
        let (through, bytes) = if beyond.first().is_some_and(follows) {
            let (span, bytes) = beyond.remove(0);
            (span.last(), bytes)
        } else {
            (floor, 0)
        };
        Self {
            through,
            bytes,
            beyond,
        }
    }
}
