//! What a store has that a state of the registry does not know of.
//!
//! After the loss of a majority the cluster goes on from the best state of the
//! registry that is left. A store can have come further than that. It is not
//! let in again, and this says what is lost with it.

use std::collections::BTreeMap;

use autobus_core::id::{EpochKey, Incarnation, Member, Offset, ShardId, Slot};
use autobus_core::range::{OffsetRange, union, without};
use autobus_core::registry::{EpochView, RegistryView, ShardView, Trimmed};

use crate::inspect::Report;
use crate::trim::{Floors, above};

/// What a store has that a state of the registry does not know of.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Surplus {
    /// The last slot of that state.
    pub applied: Slot,
    /// The highest slot that the store names.
    pub highest_slot: Slot,
    /// The run that wrote to the store last. Its boot has a slot as well, and
    /// that is not part of [`Surplus::highest_slot`].
    pub last_boot: Option<Incarnation>,
    /// One for each epoch of which there is something, in their order.
    pub epochs: Vec<EpochSurplus>,
}

/// What there is of one epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EpochSurplus {
    /// The epoch.
    pub key: EpochKey,
    /// Why the state does not know of it.
    pub why: Why,
    /// The records that the store has, by their offsets. There can be none in
    /// an epoch that is [forgotten](Why::Forgotten).
    pub ranges: Vec<OffsetRange>,
    /// How many of these the store knows to be committed, or to have been
    /// kept when the epoch was closed. The others can be as well.
    pub proven: u64,
}

/// Why a state does not know of records.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Why {
    /// It has no such epoch, or one with other members.
    Forgotten,
    /// It has the epoch without an end, and no proof that these were
    /// committed. An epoch that is written to always has some, also in a store
    /// that is not ahead.
    Unproven,
    /// It counts them as lost.
    Lost,
}

/// What there is of a shard, in numbers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Count {
    /// Epochs.
    pub epochs: u64,
    /// Records.
    pub records: u64,
    /// The [proven](EpochSurplus::proven) ones among these.
    pub proven: u64,
}

impl Surplus {
    /// Whether the store took part in anything that came after the state.
    /// What it has does not matter for that.
    pub fn is_ahead(&self) -> bool {
        let boot = self.last_boot.map(|boot| boot.boot_slot);
        boot.max(Some(self.highest_slot)) > Some(self.applied)
    }

    /// The numbers for each shard of which there is something.
    pub fn shards(&self) -> BTreeMap<(ShardId, Why), Count> {
        let mut shards = BTreeMap::<_, Count>::new();
        for epoch in &self.epochs {
            let count = shards.entry((epoch.key.shard, epoch.why)).or_default();
            count.epochs += 1;
            count.records += records(&epoch.ranges);
            count.proven += epoch.proven;
        }
        shards
    }
}

// What the store has of an epoch.
#[derive(Default)]
struct Held {
    member: Option<Member>,
    ranges: Vec<OffsetRange>,
    // What is committed, or was kept under a decision. It can name more than
    // is there.
    proven: Vec<OffsetRange>,
}

impl Held {
    fn copied(&mut self, ranges: &[OffsetRange]) {
        self.ranges.extend(ranges);
        self.proven.extend(ranges);
    }
}

impl Report {
    /// Compares the store with `state`.
    ///
    /// If the records were [checked](Report::checked), it goes by those that
    /// are there. Otherwise it goes by the journal: what was written last may
    /// be missing here, and what is damaged is not known.
    pub fn surplus(&self, state: &RegistryView) -> Surplus {
        let checked = self.checked.as_ref().map(|checked| &checked.startup);
        let epochs = self.held().into_iter().filter_map(|(key, held)| {
            let (why, ranges) = unknown(state, key, &held)?;
            let proven = records(&shared(&ranges, &union(held.proven)));
            Some(EpochSurplus {
                key,
                why,
                ranges,
                proven,
            })
        });
        Surplus {
            applied: state.applied,
            highest_slot: checked.map_or(self.highest_slot, |startup| startup.highest_slot),
            last_boot: self.last_boot,
            epochs: epochs.collect(),
        }
    }

    fn held(&self) -> BTreeMap<EpochKey, Held> {
        let mut floors = Floors::default();
        for floor in &self.floors {
            let through = match floor.trimmed {
                Trimmed::Nothing => Offset::ZERO,
                Trimmed::Through(through) => through,
                Trimmed::Whole => Offset::MAX,
            };
            floors.rise(floor.key, through);
        }
        let mut epochs = BTreeMap::<_, Held>::new();
        for epoch in &self.epochs {
            let receipts = epoch.receipts.iter().flat_map(|receipt| &receipt.ranges);
            let committed = OffsetRange::after(Offset::ZERO, epoch.committed);
            let held = epochs.entry(epoch.member.key).or_default();
            held.member = Some(epoch.member);
            held.proven = committed.iter().chain(receipts).copied().collect();
        }
        // Whoever read the records knows better which are there.
        if let Some(checked) = &self.checked {
            for epoch in &checked.startup.epochs {
                let through = OffsetRange::after(epoch.floor, epoch.durable);
                let committed = OffsetRange::after(Offset::ZERO, epoch.saved_commit);
                let held = epochs.entry(epoch.key).or_default();
                held.ranges.extend(through.iter().chain(&epoch.beyond));
                held.proven.extend(committed);
            }
            for copy in &checked.startup.copies {
                epochs.entry(copy.key).or_default().copied(&[copy.range]);
            }
        } else {
            for epoch in &self.epochs {
                let held = epochs.entry(epoch.member.key).or_default();
                held.ranges
                    .extend(OffsetRange::after(Offset::ZERO, epoch.tail));
            }
            for (key, ranges) in &self.copies {
                epochs.entry(*key).or_default().copied(ranges);
            }
        }
        epochs.retain(|key, _| !floors.whole(*key));
        for (key, held) in &mut epochs {
            held.ranges = union(above(floors.of(*key), &held.ranges));
        }
        // Of copies nothing is left once they are gone.
        epochs.retain(|_, held| held.member.is_some() || !held.ranges.is_empty());
        epochs
    }
}

// What `state` does not know of what is `held` of the epoch `key`.
fn unknown(state: &RegistryView, key: EpochKey, held: &Held) -> Option<(Why, Vec<OffsetRange>)> {
    let trimmed = state.trimmed(key);
    if trimmed == Some(Trimmed::Whole) {
        return None;
    }
    let is_same = |epoch: &&EpochView| {
        held.member.is_none_or(|member| {
            epoch.sequencer == member.sequencer && epoch.replicas.contains(&member.replica)
        })
    };
    let shard = state.shard(key.shard);
    let epoch = shard.and_then(|shard| shard.epoch(key)).filter(is_same);
    let (Some(shard), Some(epoch)) = (shard, epoch) else {
        return Some((Why::Forgotten, held.ranges.clone()));
    };
    let (why, ranges) = match &epoch.decision {
        None => (Why::Unproven, above(committed(shard, epoch), &held.ranges)),
        Some(decision) => {
            let losses = decision.losses.iter();
            let lost = losses.filter_map(|loss| {
                OffsetRange::new(loss.first(), loss.last().unwrap_or(Offset::MAX))
            });
            let lost = union(above(epoch.floor, &lost.collect::<Vec<_>>()));
            (Why::Lost, shared(&held.ranges, &lost))
        }
    };
    (!ranges.is_empty()).then_some((why, ranges))
}

// Through where `shard` proves its `epoch` to be committed. A mark tells of
// what was readable, and can be ahead of what was reported otherwise.
fn committed(shard: &ShardView, epoch: &EpochView) -> Offset {
    let (generation, number) = (epoch.key.generation, epoch.key.epoch);
    let marks = shard.marks.iter().map(|mark| mark.through);
    let own = marks.filter(|point| (point.generation, point.epoch) == (generation, number));
    let marked = own.map(|point| point.offset).max();
    epoch
        .committed_prefix
        .max(epoch.floor)
        .max(marked.unwrap_or(Offset::ZERO))
}

// What two lists have in common, both in order and without overlaps.
fn shared(ranges: &[OffsetRange], others: &[OffsetRange]) -> Vec<OffsetRange> {
    without(ranges, &without(ranges, others))
}

fn records(ranges: &[OffsetRange]) -> u64 {
    ranges.iter().map(OffsetRange::len).sum()
}
