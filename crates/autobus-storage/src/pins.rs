//! Charge a partition and its index once, regardless of how many
//! unresolved epochs or readers hold it. Only the writer and startup
//! inspect the filesystem. Admission runs on the last completed write.

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use autobus_core::id::{EpochKey, Offset, ShardId, Slot};
use autobus_core::record::Record;
use autobus_core::store::{StoreError, Ticket};
use autobus_core::time::MonoTime;

use crate::batch::Batch;
use crate::block;
use crate::io::{Device, Reads, step};
use crate::numbers::Space;
use crate::trim::Floors;
use crate::{Config, index, partition};

/// Physical file usage through the last completed writer operation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PinUsage {
    /// All payload and index allocation, including unpinned files.
    pub allocated_bytes: u64,
    /// Allocation held by recovery or outstanding disk reads.
    pub pinned_partition_bytes: u64,
    /// Further growth and files reserved for buffered or flushing writes.
    pub reserved_bytes: u64,
    /// Recovery or a reader can hold more than the allowance. Further
    /// capped writes must wait while this is true.
    pub over_budget: bool,
    /// Allocation of files with a block that nobody could make out when the
    /// store started. They stay while anything is missing that could be in
    /// there, however old they are.
    pub unreadable_bytes: u64,
    /// Allocation held by each shard. A shared file counts once for
    /// each contributing shard, so these values need not sum to the total.
    pub by_shard: BTreeMap<ShardId, u64>,
}

#[derive(Default)]
pub(crate) struct File {
    // With the highest offset of each that is in here.
    keys: BTreeMap<EpochKey, Offset>,
    // One of them that was still needed at the last look. Those before it
    // are not, and never will be again.
    needed: Option<EpochKey>,
    // Its records are given up, and it takes up space until it is gone.
    dropped: bool,
    // An unreadable header leaves the file's owners uncertain.
    pub unknown: bool,
    data: u64,
    index: u64,
}

impl File {
    pub fn holds(&mut self, ranges: impl IntoIterator<Item = (EpochKey, Offset)>) {
        for (key, last) in ranges {
            let known = self.keys.entry(key).or_insert(last);
            *known = last.max(*known);
        }
        // The new ones can come before it.
        self.needed = None;
    }

    /// One that a start could not remove. Nobody looks into it.
    pub fn given_up() -> Self {
        Self {
            dropped: true,
            ..Self::default()
        }
    }

    /// What it and its index take, unless the disk did not tell.
    pub fn allocated(&self) -> Option<u64> {
        let known = self.data != u64::MAX && self.index != u64::MAX;
        known.then(|| self.data.saturating_add(self.index))
    }

    // How much more it can take before the next one is begun.
    fn growth(&self, cfg: &Config) -> u64 {
        let data = cfg.partition_bytes.saturating_sub(self.data);
        data.saturating_add(cfg.index_bytes.saturating_sub(self.index))
    }

    // Whether all of it is trimmed, as far as one can tell what it holds.
    fn trimmed(&mut self, floors: &Floors) -> bool {
        let mut rest = match self.needed {
            Some(key) => self.keys.range(key..),
            None => self.keys.range(..),
        };
        self.needed = rest
            .find(|(key, last)| floors.of(**key) < **last)
            .map(|(key, _)| *key);
        self.needed.is_none()
    }

    pub async fn measure(&mut self, d: &dyn Reads, part: u64) {
        async fn bytes(d: &dyn Reads, path: String) -> u64 {
            step().await;
            match d.allocated(&path) {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
                Err(e) => {
                    // An unknown allocation blocks capped writes without
                    // invalidating the sync or stopping recovery.
                    eprintln!("measure {path}: {e}");
                    u64::MAX
                }
            }
        }
        self.data = bytes(d, partition::data_path(part)).await;
        self.index = bytes(d, index::path(part)).await;
    }
}

/// What the disk has left above its reserve. Nothing if it cannot tell.
pub(crate) async fn headroom(d: &Device) -> u64 {
    step().await;
    d.headroom().unwrap_or_else(|e| {
        eprintln!("measure headroom: {e}");
        0
    })
}

pub(crate) type Files = BTreeMap<u64, File>;

/// What the files take that are needed or read.
#[derive(Clone, Copy, Default)]
struct Charge {
    /// All there can be if the disk did not tell the size of one.
    held: u64,
    /// The same without those.
    measured: u64,
    /// How far they can grow.
    growth: u64,
}

pub(crate) struct Window {
    pub part: u64,
    pub room: u64,
    pub opened: MonoTime,
}

#[derive(Default)]
pub(crate) struct Update {
    pub files: Files,
    pub open: Option<Window>,
    pub headroom: Option<u64>,
}

// The writer can rotate between blocks, never inside one. Hold a full
// file pair per block containing pinned records until placement is known.
#[derive(Clone, Copy, Default)]
struct Plan {
    blocks: usize,
    pinned: u64,
    tail_bytes: usize,
    tail_pinned: bool,
    shared: Option<MonoTime>,
}

impl Plan {
    fn push(&mut self, record: &Record, pinned: bool, segment: usize) {
        let cost = block::charge(record);
        if self.tail_bytes == 0 || self.tail_bytes + cost > segment {
            self.blocks += 1;
            self.tail_bytes = block::ENVELOPE;
            self.tail_pinned = false;
        }
        if pinned && !self.tail_pinned {
            self.tail_pinned = true;
            self.pinned += 1;
        }
        self.tail_bytes += cost;
    }

    fn files(&self, shared: bool) -> u64 {
        self.pinned
            .saturating_sub(u64::from(shared && self.shared.is_some()))
    }
}

#[derive(Default, Eq, PartialEq)]
struct View {
    applied: Slot,
    unresolved: BTreeSet<EpochKey>,
    capped: BTreeSet<EpochKey>,
}

impl View {
    fn is_empty(&self) -> bool {
        self.capped.is_empty() && self.unresolved.is_empty()
    }

    fn pins(&self, key: &EpochKey) -> bool {
        self.unresolved.contains(key) || self.capped.contains(key)
    }
}

#[derive(Default)]
pub(crate) struct Pins {
    view: Option<View>,
    pub floors: Floors,
    // Whether a file can have become one that nobody needs.
    due: bool,
    // Whether only a reader stood in the way at the last look.
    waits: bool,
    files: Files,
    open: Option<Window>,
    readers: BTreeMap<Ticket, (ShardId, BTreeSet<u64>)>,
    buffer: Plan,
    flushing: Plan,
    // Cache only the disk part of the charge, what is held and how far it
    // can grow. The two pending write buffers change on the hot path and
    // cost constant time to add.
    disk_charge: Option<Charge>,
    headroom: u64,
    // For whoever watches the store.
    space: Space,
}

impl Pins {
    pub fn new(files: Files, headroom: u64, floors: Floors) -> Self {
        let mut pins = Self {
            files,
            floors,
            due: true,
            headroom,
            ..Self::default()
        };
        pins.add_up();
        pins
    }

    /// What the files take of the disk. What is pinned of it goes back to the
    /// last [`Self::look`].
    pub fn space(&self) -> Space {
        Space {
            free: self.headroom,
            ..self.space
        }
    }

    /// Takes stock of what is pinned. That can take a look at every file, so
    /// it is not for whoever only wants to see the number.
    pub fn look(&mut self, cfg: &Config) {
        let charge = self.charge(cfg);
        let reserved = u128::from(charge.growth) + self.pending(cfg, self.buffer);
        let limit = self.limit(cfg, charge.held);
        let most = |bytes: u128| bytes.try_into().unwrap_or(u64::MAX);
        self.space.pinned = charge.measured;
        self.space.reserved = most(reserved);
        self.space.limit = most(limit);
    }

    fn add_up(&mut self) {
        let sum = |files: &mut dyn Iterator<Item = &File>| {
            let bytes = files.filter_map(File::allocated);
            bytes.fold(0, u64::saturating_add)
        };
        self.space.held = sum(&mut self.files.values());
        self.space.unreadable = sum(&mut self.files.values().filter(|file| file.unknown));
    }

    pub fn replace(
        &mut self,
        applied: Slot,
        unresolved: Vec<EpochKey>,
        capped: Vec<EpochKey>,
    ) -> Result<(), StoreError> {
        let view = View {
            applied,
            unresolved: unresolved.into_iter().collect(),
            capped: capped.into_iter().collect(),
        };
        if let Some(prev) = &self.view
            && (applied < prev.applied || (applied == prev.applied && *prev != view))
        {
            return Err(StoreError::Stale);
        }
        self.view = Some(view);
        self.disk_charge = None;
        Ok(())
    }

    pub fn update(&mut self, delta: Update) {
        self.headroom = delta.headroom.unwrap_or(self.headroom);
        if delta.files.is_empty() {
            return;
        }
        // Only one that is closed can go.
        let part = |open: &Option<Window>| open.as_ref().map(|window| window.part);
        self.due |= part(&self.open) != part(&delta.open);
        self.open = delta.open;
        self.disk_charge = None;
        for (part, file) in delta.files {
            if let Some(old) = self.files.get_mut(&part) {
                old.holds(file.keys);
                old.data = file.data;
                old.index = file.index;
            } else {
                self.files.insert(part, file);
            }
        }
        self.add_up();
    }

    pub fn hold(&mut self, ticket: Ticket, key: EpochKey, parts: impl Iterator<Item = u64>) {
        self.readers.insert(ticket, (key.shard, parts.collect()));
        self.disk_charge = None;
    }

    pub fn release(&mut self, ticket: Ticket) {
        self.readers.remove(&ticket);
        self.due |= std::mem::take(&mut self.waits);
        self.disk_charge = None;
    }

    /// Returns whether that is news.
    pub fn rise(&mut self, key: EpochKey, floor: Offset) -> bool {
        let news = self.floors.rise(key, floor);
        if news {
            self.due = true;
            self.disk_charge = None;
        }
        news
    }

    /// Something is here again that was missing.
    pub fn look_again(&mut self) {
        self.due = true;
    }

    pub fn is_due(&self) -> bool {
        self.due
    }

    /// Whether all is trimmed in the file that is written to.
    pub fn is_open_trimmed(&mut self) -> bool {
        let open = self.open.as_ref();
        open.and_then(|window| self.files.get_mut(&window.part))
            .is_some_and(|file| file.trimmed(&self.floors))
    }

    /// The closed files of which all is trimmed and that nobody reads. What
    /// is in one with a header that does not read, nobody knows, and those
    /// come apart: something that is missing can be in there.
    pub fn trimmed(&mut self) -> (Vec<u64>, Vec<u64>) {
        self.due = false;
        let open = self.open.as_ref().map(|window| window.part);
        let mut parts = Vec::new();
        let mut unknown = Vec::new();
        for (&part, file) in &mut self.files {
            if file.dropped || Some(part) == open || !file.trimmed(&self.floors) {
                continue;
            }
            if self.readers.values().any(|(_, held)| held.contains(&part)) {
                self.waits = true;
                continue;
            }
            if file.unknown {
                unknown.push(part);
            } else {
                parts.push(part);
            }
        }
        (parts, unknown)
    }

    /// What a start would miss without `parts`: how far the epochs are
    /// trimmed that had something in them.
    pub fn floors_of(&self, parts: &[u64]) -> BTreeMap<EpochKey, Offset> {
        let files = parts.iter().map(|part| &self.files[part]);
        let keys = files.flat_map(|file| file.keys.keys());
        keys.filter_map(|key| self.floors.beside(*key)).collect()
    }

    /// Nothing of `parts` counts any more except the space they take.
    pub fn drop_files(&mut self, parts: &[u64]) {
        for part in parts {
            let file = self.files.get_mut(part).expect("it was named");
            file.dropped = true;
            file.unknown = false;
            file.keys.clear();
        }
        self.add_up();
        self.disk_charge = None;
    }

    pub fn removed(&mut self, part: u64) {
        self.files.remove(&part);
        self.add_up();
    }

    // Whether recovery needs what `file` has of `key`.
    fn pinned(&self, view: &View, key: &EpochKey, last: &Offset) -> bool {
        view.pins(key) && self.floors.of(*key) < *last
    }

    fn held(&self, file: &File) -> bool {
        self.view.as_ref().is_some_and(|v| {
            // Mostly there is nothing to recover, and a file has much more.
            let mut keys = v.unresolved.iter().chain(&v.capped);
            keys.any(|key| {
                let last = file.keys.get(key);
                file.unknown || last.is_some_and(|last| self.floors.of(*key) < *last)
            })
        })
    }

    fn open_pinned(&self) -> bool {
        self.open
            .as_ref()
            .is_some_and(|w| self.held(&self.files[&w.part]))
    }

    fn charge(&mut self, cfg: &Config) -> Charge {
        if let Some(charge) = self.disk_charge {
            return charge;
        }
        let read = self.readers.values().flat_map(|(_, parts)| parts);
        let read: BTreeSet<_> = read.collect();
        let open = self.open.as_ref().map(|window| window.part);
        let mut charge = Charge::default();
        for (part, file) in &self.files {
            let is_needed = self.held(file);
            if is_needed || read.contains(part) {
                let bytes = file.data.saturating_add(file.index);
                charge.held = charge.held.saturating_add(bytes);
                charge.measured += file.allocated().unwrap_or(0);
            }
            if is_needed && open == Some(*part) {
                charge.growth = file.growth(cfg);
            }
        }
        *self.disk_charge.insert(charge)
    }

    fn disk_usage(&self, cfg: &Config) -> PinUsage {
        let mut usage = PinUsage::default();
        for (&part, file) in &self.files {
            let bytes = file.data.saturating_add(file.index);
            usage.allocated_bytes = usage.allocated_bytes.saturating_add(bytes);
            if file.unknown {
                usage.unreadable_bytes = usage.unreadable_bytes.saturating_add(bytes);
            }
            let mut shards = BTreeSet::new();
            if let Some(v) = &self.view {
                if file.unknown {
                    shards.extend(v.unresolved.iter().chain(&v.capped).map(|k| k.shard));
                } else {
                    let keys = file.keys.iter();
                    let keys = keys.filter(|(key, last)| self.pinned(v, key, last));
                    shards.extend(keys.map(|(key, _)| key.shard));
                }
            }
            for (shard, parts) in self.readers.values() {
                if parts.contains(&part) {
                    shards.insert(*shard);
                }
            }
            if shards.is_empty() {
                continue;
            }
            for shard in shards {
                let total = usage.by_shard.entry(shard).or_default();
                *total = total.saturating_add(bytes);
            }
            usage.pinned_partition_bytes = usage.pinned_partition_bytes.saturating_add(bytes);
            if self.open.as_ref().is_some_and(|w| w.part == part) && self.held(file) {
                usage.reserved_bytes = file.growth(cfg);
            }
        }
        usage
    }

    fn pending(&self, cfg: &Config, buffer: Plan) -> u128 {
        let shared = self.open_pinned();
        let files = buffer.files(shared) + self.flushing.files(shared);
        u128::from(files) * u128::from(cfg.partition_bytes + cfg.index_bytes)
    }

    // Most that may be held and reserved while `held` is on disk. Files
    // that are held already took their space from the headroom, and half
    // of what is left stays for the shards that are not behind anything.
    fn limit(&self, cfg: &Config, held: u64) -> u128 {
        match cfg.max_pinned_partition_bytes {
            Some(budget) => budget.into(),
            // The size of a file could not be measured.
            None if held == u64::MAX => 0,
            None => u128::from(held) + u128::from(self.headroom / 2),
        }
    }

    pub fn usage(&self, cfg: &Config) -> PinUsage {
        let mut usage = self.disk_usage(cfg);
        let reserved = u128::from(usage.reserved_bytes) + self.pending(cfg, self.buffer);
        usage.over_budget = u128::from(usage.pinned_partition_bytes) + reserved
            > self.limit(cfg, usage.pinned_partition_bytes);
        usage.reserved_bytes = reserved.try_into().unwrap_or(u64::MAX);
        usage
    }

    pub fn rebuild(&mut self, buffer: &Batch, active: Option<&Batch>, cfg: &Config) {
        // Mostly there is nothing to recover, and the records are many.
        let view = self.view.as_ref().filter(|view| !view.is_empty());
        let plans = [
            (&mut self.buffer, Some(buffer)),
            (&mut self.flushing, active),
        ];
        for (plan, batch) in plans {
            *plan = Plan {
                shared: plan.shared,
                ..Plan::default()
            };
            let Some(view) = view else { continue };
            for (key, record) in batch.into_iter().flat_map(Batch::iter) {
                plan.push(record, view.pins(key), cfg.segment_bytes);
            }
        }
    }

    pub fn shared_at(&self) -> Option<MonoTime> {
        self.buffer.shared
    }

    pub fn start_flush(&mut self) {
        self.flushing = std::mem::take(&mut self.buffer);
    }

    pub fn end_flush(&mut self) {
        self.flushing = Plan::default();
    }

    pub fn reserve(
        &mut self,
        cfg: &Config,
        key: EpochKey,
        records: &[Record],
        now: MonoTime,
        idle: bool,
        alignment: usize,
    ) -> Result<(), StoreError> {
        if records.is_empty() {
            return Ok(());
        }
        if self.shared_at().is_some() {
            return Err(StoreError::Busy);
        }
        let Some(view) = &self.view else {
            return Ok(());
        };
        if view.is_empty() {
            return Ok(());
        }
        let pinned = view.pins(&key);
        let mut plan = self.buffer;
        for record in records {
            plan.push(record, pinned, cfg.segment_bytes);
        }
        if view.capped.contains(&key) {
            if cfg.max_pinned_partition_bytes == Some(0) {
                return Err(StoreError::RecoveryStalled);
            }
            let Charge { held, growth, .. } = self.charge(cfg);
            let limit = self.limit(cfg, held);
            let disk = u128::from(held) + u128::from(growth);
            if disk + self.pending(cfg, plan) > limit {
                // When room is tight the next block can use the already
                // reserved file. Freeze its size and rotation time, and
                // send it before any other work can move that file.
                if !idle
                    || plan.blocks != 1
                    || !self.open_pinned()
                    || disk > limit
                    || !self.open.as_ref().is_some_and(|w| {
                        now.saturating_since(w.opened) < cfg.partition_age
                            && plan.tail_bytes.next_multiple_of(alignment) as u64 <= w.room
                    })
                {
                    return Err(StoreError::RecoveryStalled);
                }
                plan.shared = Some(now);
            }
        }
        self.buffer = plan;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_of_unknown_size_leaves_nothing_to_reserve() {
        let config = Config::default();
        let mut pins = Pins::new(Files::new(), u64::MAX, Floors::default());
        let limit = |pins: &Pins, held| pins.limit(&config, held);
        assert!(limit(&pins, u64::MAX - 1) > u128::from(u64::MAX));
        assert_eq!(limit(&pins, u64::MAX), 0);
        pins.headroom = 0;
        assert_eq!(limit(&pins, 7), 7);
    }

    // It holds everything back, and is still no size that anybody can add up.
    #[test]
    fn a_file_of_unknown_size_is_not_shown_as_one_that_takes_everything() {
        let size = |data| File {
            data,
            index: 4_096,
            ..File::default()
        };
        let files = [(1, size(8_192)), (2, size(u64::MAX)), (3, size(4_096))];
        let mut pins = Pins::new(Files::from(files), 1 << 20, Floors::default());
        let key = EpochKey {
            generation: autobus_core::id::GenerationId([7; 16]),
            shard: autobus_core::id::ShardId(0),
            epoch: autobus_core::id::Epoch::FIRST,
        };
        pins.hold(Ticket(1), key, 1..=3);
        pins.look(&Config::default());
        let space = pins.space();
        assert_eq!((space.pinned, space.limit), (12_288 + 8_192, 0));
        assert_eq!(space.held, space.pinned);
    }
}
