//! A store beside the records that it may not lose. It is told floors, the
//! disk fails, fills up and loses blocks, and it stops at any moment.

use super::damage::{Dice, Written};
use super::*;
use crate::trace::Trace;
use autobus_core::hash::shard_of;
use removal::parts;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

pub(super) const SHARDS: u32 = 3;
const WHOLE: u64 = Offset::MAX.get();

pub(super) fn small() -> Config {
    Config {
        shards: SHARDS,
        checkpoint_bytes: 4_096,
        ..config()
    }
}

fn queue_of(shard: ShardId) -> QueueName {
    let mut names = (0..).map(|n| QueueName::new(&format!("q{n}")).unwrap());
    names.find(|name| shard_of(name, SHARDS) == shard).unwrap()
}

pub(super) fn record_of(key: EpochKey, n: u64) -> Record {
    record_with(key, n, 0)
}

fn record_with(key: EpochKey, n: u64, mask: u8) -> Record {
    Record::new(RecordFields {
        position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
        queue: queue_of(key.shard),
        timestamp_ms: n,
        headers: Bytes::new(),
        payload: Bytes::from(vec![key.epoch.get() as u8 ^ n as u8 ^ mask; 128]),
        msg_id: n.is_multiple_of(4).then(|| Bytes::from(format!("id-{n}"))),
    })
}

fn covers(ranges: &[OffsetRange], n: u64) -> bool {
    ranges.iter().any(|range| range.contains(off(n)))
}

// What the store has to have of an epoch.
#[derive(Clone, Default)]
struct Kept {
    // As far as it said so, or what was copied.
    held: BTreeSet<u64>,
    member: Option<Member>,
    // The last record that was given to it, and that it took.
    given: u64,
    taken: u64,
    // The highest that `given` ever was. One start can leave out a block
    // that the next one finds.
    most: u64,
    floor: u64,
    // It takes no more records in this boot, or never again.
    closed: bool,
    fenced: bool,
    // A record that it took can be missing. No start may call it clean.
    failed: bool,
    // It can be right not to call it clean in this boot.
    doubted: bool,
    // What was in blocks that are damaged, and what of it is gone.
    hit: BTreeSet<u64>,
    lost: BTreeSet<u64>,
    // What another member gave in place of what was lost.
    copied: BTreeSet<u64>,
}

impl Kept {
    // What has to be there.
    fn due(&self) -> impl Iterator<Item = u64> {
        let kept = self.held.range(self.floor.saturating_add(1)..);
        kept.filter(|n| !self.lost.contains(n)).copied()
    }
    // Every member had what is trimmed, and this one never did.
    fn is_behind(&self) -> bool {
        self.floor != WHOLE && self.floor > self.given
    }
}

// Something of the epoch is trimmed or lost, or was never copied.
fn is_missing(due: &BTreeSet<u64>, hole: OffsetRange) {
    let mut named = hole.first().get()..=hole.last().get();
    assert!(named.all(|n| !due.contains(&n)), "{hole:?} of {due:?}");
}

// What the store was asked, and has not answered.
enum Asked {
    Append(EpochKey, u64),
    // Up to where, and which record is not the one that is there.
    Repeat(EpochKey, u64, Option<u64>),
    Copy(EpochKey, OffsetRange),
    // With what has to be there of the epoch.
    Read(ReadOp, BTreeSet<u64>),
    // Through where it was trimmed then, and what had to be there.
    Count(CountOp, u64, BTreeSet<u64>),
    Fence(EpochKey),
    Seal(EpochKey),
    Verify(EpochKey, OffsetRange),
    Shutdown,
}

// The registry has nothing left of this generation in the shard.
fn through(generation: GenerationId, shard: ShardId) -> Floor {
    let key = EpochKey {
        generation,
        shard,
        epoch: Epoch::MAX,
    };
    Floor {
        key,
        trimmed: Trimmed::Whole,
    }
}

struct Rig {
    d: Memory,
    s: Store,
    dice: Dice,
    boot: Incarnation,
    now: MonoTime,
    slot: u64,
    // The last boot on record of each generation that the store was in.
    boots: BTreeMap<GenerationId, Incarnation>,
    kept: BTreeMap<EpochKey, Kept>,
    // Where nothing is left of a generation.
    over: BTreeSet<(GenerationId, ShardId)>,
    asked: BTreeMap<Ticket, Asked>,
    // The failure that is still to come, and whether one was set up since
    // the start.
    armed: Option<&'static str>,
    trouble: bool,
    full: bool,
    // Whether the store said that it is full.
    refuses: bool,
    down: bool,
    broken: BTreeSet<(String, usize)>,
    // The files, and those that were removed.
    parts: BTreeSet<u64>,
    removed: BTreeSet<u64>,
    // The last record in each of them that has to be there, for each epoch.
    contents: BTreeMap<u64, BTreeMap<EpochKey, u64>>,
    seen: BTreeMap<&'static str, u32>,
}

fn lose(d: Memory, power: bool, dice: &mut Dice) -> Memory {
    if !power {
        return d.after_process_loss();
    }
    d.settle_removals(|_| dice.roll(2) == 0);
    d.crash();
    d
}

fn any_block(d: &Memory, dice: &mut Dice) -> Option<Written> {
    any_of(damage::written(d), dice)
}

fn any_of(mut blocks: Vec<Written>, dice: &mut Dice) -> Option<Written> {
    let at = dice.roll(blocks.len().max(1) as u64) as usize;
    (at < blocks.len()).then(|| blocks.swap_remove(at))
}

fn part_of(block: &Written) -> u64 {
    block.path["log/p-".len()..][..8].parse().unwrap()
}

// Which files have each record that can be read.
fn in_files(d: &Memory) -> BTreeMap<(EpochKey, u64), BTreeSet<u64>> {
    let mut left: BTreeMap<_, BTreeSet<u64>> = BTreeMap::new();
    for block in damage::written(d) {
        for (key, (_, offsets)) in block.keys.iter().zip(&block.chunks) {
            for n in offsets {
                left.entry((*key, *n)).or_default().insert(part_of(&block));
            }
        }
    }
    left
}

// The first file that a start reads at this place, and how long it can be once
// that has failed. It is cut off behind what was confirmed, or is whole, and
// stays as it is if this is the last place that can have anything.
fn read_first(d: &Memory, at: usize) -> Option<(String, RangeInclusive<usize>)> {
    let copy = d.after_process_loss();
    copy.make_room();
    let state = unreadable::on_record(&copy);
    let blocks = damage::written(d);
    let mut parts = parts(d).into_iter();
    parts.find_map(|part| {
        let mut torn = state.torn.get(&part).into_iter().flatten();
        let is_left_out = torn.any(|(from, to)| (*from..*to).contains(&(at as u64)));
        let path = partition::data_path(part);
        let len = d.bytes(&path).unwrap().len();
        if state.dropped.contains(&part) || is_left_out || len < at + 4096 {
            return None;
        }
        let confirmed = state.confirmed.get(&part).map_or(0, |end| *end as usize);
        let mut behind = blocks.iter().filter(|of| of.path == path && of.at > at);
        let least = match at < confirmed || behind.next().is_some() {
            true => confirmed.max(at).min(len),
            false => len,
        };
        Some((path, least..=len))
    })
}

// Where only another file has a record any more, that is the one to ask for it
// from now on, also if it is damaged later. The first one is gone, or a start
// cut it off there.
fn hand_over(d: &Memory, contents: &mut BTreeMap<u64, BTreeMap<EpochKey, u64>>) {
    let left = in_files(d);
    for (part, of) in contents {
        of.retain(|key, last| {
            let others = left.get(&(*key, *last));
            others.is_none_or(|others| others.contains(part))
        });
    }
}

// Whether the last write to the file was cut off within a page.
fn is_torn(d: &Memory, path: &str) -> bool {
    !d.bytes(path).unwrap().len().is_multiple_of(4096)
}

// The bits that make the header of a block one that nobody can make out. They
// can be of its length, which then goes on until the last page of the file.
fn spoil(d: &Memory, block: &Written, dice: &mut Dice) -> (usize, u8) {
    let pages = (d.bytes(&block.path).unwrap().len() - block.at) / 4096;
    match u8::try_from(pages << 4) {
        Ok(bits) if is_torn(d, &block.path) || dice.roll(2) == 0 => (block.at + 9, bits),
        _ => (block.at, 0x40),
    }
}

// A block or a part of it is gone for good.
fn damage_any(
    d: &Memory,
    dice: &mut Dice,
    broken: &mut BTreeSet<(String, usize)>,
    kept: &mut BTreeMap<EpochKey, Kept>,
) -> bool {
    let Some(block) = any_block(d, dice) else {
        return false;
    };
    let chunk = dice.roll(block.chunks.len() as u64 + 1) as usize;
    let ((at, bits), gone) = match block.chunks.get(chunk) {
        Some((start, _)) => ((start + 8, 0x80), chunk..chunk + 1),
        None => (spoil(d, &block, dice), 0..block.chunks.len()),
    };
    // Twice would make it good again.
    if !broken.insert((block.path.clone(), at)) {
        return false;
    }
    d.corrupt(&block.path, at, bits).unwrap();
    for (key, (_, offsets)) in block.keys[gone.clone()].iter().zip(&block.chunks[gone]) {
        kept.get_mut(key).unwrap().hit.extend(offsets);
    }
    true
}

// Somebody makes room if there is none. The power can go before that.
fn start(d: &Memory, dice: &mut Dice, seen: &mut BTreeMap<&'static str, u32>) -> Store {
    // A read that fails once would fail for the look and not for the start.
    if !d.is_armed() {
        let report = inspect::foretells(d, small()).unwrap();
        for repair in &report.checked.unwrap().repairs {
            *seen.entry(inspect::kind(repair)).or_default() += 1;
        }
    }
    let error = match d.open(small()) {
        Ok(store) => return store,
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
    *seen.entry("a start had no room").or_default() += 1;
    // It would take a failure along that is still to come.
    if !d.is_armed() && dice.roll(2) == 0 {
        d.crash();
    }
    d.make_room();
    d.open(small()).unwrap()
}

impl Rig {
    fn new(seed: u64) -> Self {
        let d = Memory::default();
        let mut rig = Self {
            s: d.open(small()).unwrap(),
            d,
            dice: Dice(seed),
            boot: boot(1),
            now: NOW,
            slot: 100,
            boots: BTreeMap::new(),
            kept: BTreeMap::new(),
            over: BTreeSet::new(),
            asked: BTreeMap::new(),
            armed: None,
            trouble: false,
            full: false,
            refuses: false,
            down: false,
            broken: BTreeSet::new(),
            parts: BTreeSet::new(),
            removed: BTreeSet::new(),
            contents: BTreeMap::new(),
            seen: BTreeMap::new(),
        };
        rig.begin();
        rig
    }

    fn begin(&mut self) {
        self.refuses = self.s.startup().full;
        self.boots.insert(self.boot.generation, self.boot);
        let begun = self.s.submit(StoreOp::BeginBoot(self.boot), self.now);
        assert!(matches!(begun, Ok(Started::Pending(_))), "{begun:?}");
        self.settle();
    }

    fn next_boot(&mut self) {
        self.slot += 1;
        self.boot.boot_slot = Slot(self.slot);
    }

    // What the store has on record of its boots, and that it goes back to
    // none of the generations before.
    fn look_at_boots(&mut self) {
        let found = self.s.startup().last_boot.unwrap();
        let known = self.boots.values().map(|boot| boot.boot_slot).max();
        assert!(known.is_none_or(|known| known <= found.boot_slot));
        self.boots.insert(found.generation, found);
        for generation in self.boots.keys().filter(|of| **of != found.generation) {
            let back = Incarnation {
                generation: *generation,
                ..self.boot
            };
            let refused = self.s.submit(StoreOp::BeginBoot(back), self.now);
            assert_eq!(refused, Err(StoreError::GenerationOver));
        }
    }

    // The cluster was recovered. Whatever this store has seen came before.
    fn recover(&mut self) {
        let startup = self.s.startup();
        let seen = startup.last_boot.unwrap().boot_slot;
        let seen = seen.max(startup.highest_slot);
        self.boot.generation = self.dice.generation();
        self.boot.boot_slot = seen;
        let refused = self.s.submit(StoreOp::BeginBoot(self.boot), self.now);
        assert_eq!(refused, Err(StoreError::Stale));
        self.next_boot();
        self.note("in another generation");
    }

    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }

    fn note_of(&mut self, key: EpochKey, now: &'static str, before: &'static str) {
        let is_now = key.generation == self.boot.generation;
        self.note(if is_now { now } else { before });
    }

    fn pick(&mut self, fits: impl Fn(&Kept) -> bool) -> Option<EpochKey> {
        let fit = self.kept.iter().filter(|(_, of)| fits(of));
        let keys: Vec<_> = fit.map(|(key, _)| *key).collect();
        let at = self.dice.roll(keys.len().max(1) as u64) as usize;
        keys.get(at).copied()
    }

    // Whether the store may say that something went wrong.
    fn excused(&self, error: StoreError) -> bool {
        self.trouble && matches!(error, StoreError::Io | StoreError::Full)
    }

    // The epoch of a shard that records go to, or a new one.
    fn current(&mut self) -> EpochKey {
        let shard = ShardId(self.dice.roll(SHARDS.into()) as u32);
        let generation = self.boot.generation;
        let of_shard = |key: &&EpochKey| (key.generation, key.shard) == (generation, shard);
        let last = self.kept.keys().rfind(of_shard).copied();
        let ours = last.filter(|key| {
            let of = &self.kept[key];
            let open = !of.closed && of.floor != WHOLE && !of.is_behind();
            open && of.member.is_some_and(|m| m.replica == self.boot)
        });
        if let Some(key) = ours
            && self.dice.roll(12) != 0
        {
            return key;
        }
        let epoch = last.map_or(Epoch::FIRST, |key| key.epoch.next().unwrap());
        EpochKey {
            generation,
            shard,
            epoch,
        }
    }

    // One of a generation before that this node has not heard of so far.
    fn earlier(&mut self) -> Option<EpochKey> {
        let shard = ShardId(self.dice.roll(SHARDS.into()) as u32);
        let mut of = self.boots.keys().map(|generation| (*generation, shard));
        let at = self.dice.roll(self.boots.len() as u64) as usize;
        let (generation, shard) = of.nth(at)?;
        if generation == self.boot.generation || self.over.contains(&(generation, shard)) {
            return None;
        }
        let of_shard = |key: &&EpochKey| (key.generation, key.shard) == (generation, shard);
        let last = self.kept.keys().rfind(of_shard);
        Some(EpochKey {
            generation,
            shard,
            epoch: last.map_or(Epoch::FIRST, |key| key.epoch.next().unwrap()),
        })
    }

    // Records that it has already, and sometimes others behind them. One of
    // them can be another one than it was.
    fn repeat(&mut self) {
        let boot = self.boot;
        let open = |of: &Kept| {
            let ours = of.member.is_some_and(|m| m.replica == boot);
            ours && of.given > 0 && !of.closed && !of.is_behind()
        };
        let Some(key) = self.pick(|of| open(of) && of.floor != WHOLE) else {
            return;
        };
        let given = self.kept[&key].given;
        let first = 1 + self.dice.roll(given);
        let last = (first + self.dice.roll(6)).min(given + self.dice.roll(3));
        let other = first + self.dice.roll(last.min(given) + 1 - first);
        let other = Some(other).filter(|_| self.dice.roll(4) == 0);
        let record = |n| match other {
            Some(other) if other == n => record_with(key, n, 0x55),
            _ => record_of(key, n),
        };
        let append = Append {
            member: self.kept[&key].member.unwrap(),
            required_slot: Slot(12),
            committed: off(0),
            records: (first..=last).map(record).collect(),
        };
        match self.s.submit(StoreOp::Append(append), self.now) {
            Ok(Started::Pending(ticket)) => {
                self.asked.insert(ticket, Asked::Repeat(key, last, other));
            }
            Err(StoreError::Busy) => self.settle(),
            Err(StoreError::Full) => assert!(self.refuses),
            result => self.repeated(key, last, other, result.map(drop)),
        }
    }

    fn repeated(
        &mut self,
        key: EpochKey,
        last: u64,
        other: Option<u64>,
        result: Result<(), StoreError>,
    ) {
        let full = self.full || self.refuses;
        let of = self.kept.get_mut(&key).unwrap();
        match result {
            Ok(()) => {
                // Nobody compares what is trimmed.
                assert!(other.is_none_or(|n| n <= of.floor), "{key} {other:?}");
                of.given = of.given.max(last);
                of.most = of.most.max(last);
                of.taken = of.taken.max(last);
                self.note("repeated");
            }
            Err(StoreError::Conflict) => {
                assert!(other.is_some());
                self.note("repeated as something else");
            }
            Err(StoreError::Trimmed { floor }) => {
                assert_eq!(floor.get(), of.floor);
                assert!(last <= of.floor);
            }
            // Some of it is trimmed meanwhile, or there is no room for more.
            Err(StoreError::Busy) => {}
            Err(StoreError::Full) => assert!(full),
            Err(StoreError::Dirty | StoreError::Fenced) => {
                assert!(of.closed || of.is_behind(), "{key}");
            }
            Err(error) => panic!("{error:?}"),
        }
    }

    fn append(&mut self) {
        let key = self.current();
        let member = Member {
            key,
            replica: self.boot,
            sequencer: self.boot,
        };
        let first = self.kept.get(&key).map_or(0, |of| of.given) + 1;
        let last = first + self.dice.roll(4);
        let append = Append {
            member,
            required_slot: Slot(12),
            committed: off(0),
            records: (first..=last).map(|n| record_of(key, n)).collect(),
        };
        let started = match self.s.submit(StoreOp::Append(append), self.now) {
            Ok(started) => started,
            Err(StoreError::Busy) => return self.settle(),
            Err(StoreError::Full) => {
                assert!(self.refuses);
                return self.note("refused for want of room");
            }
            Err(error) => panic!("{error:?}"),
        };
        let of = self.kept.entry(key).or_default();
        of.member = Some(member);
        of.given = last;
        of.most = of.most.max(last);
        match started {
            Started::Ready(_) => of.taken = last,
            Started::Pending(t) => drop(self.asked.insert(t, Asked::Append(key, last))),
        }
    }

    // Some of an epoch that others wrote, or again what is damaged of it.
    fn copy(&mut self) {
        let copies = |asked: &Asked| matches!(asked, Asked::Copy(..));
        if self.asked.values().any(copies) {
            return;
        }
        let gone = |of: &Kept| of.lost.range(of.floor.saturating_add(1)..).next().copied();
        let again = self.pick(|of| (of.member.is_none() || of.fenced) && gone(of).is_some());
        // One that was behind when its epoch ended gets the rest as well.
        let behind = match self.dice.roll(3) {
            0 => self.pick(|of| of.fenced && of.floor != WHOLE),
            _ => None,
        };
        let new = match self.dice.roll(4) {
            0 => self.earlier(),
            _ => None,
        };
        let new = new.unwrap_or_else(|| self.current());
        let mut known = self.kept.iter().filter(|(_, of)| of.member.is_none());
        let known = known.next_back().filter(|(_, of)| of.floor != WHOLE);
        let (key, first, last) = match (again, known) {
            (Some(key), _) => {
                let first = gone(&self.kept[&key]).unwrap();
                (key, first, first)
            }
            _ if behind.is_some() => {
                let key = behind.unwrap();
                let of = &self.kept[&key];
                let held = of.held.last().copied().unwrap_or(0);
                let first = held.max(of.given).max(of.floor) + 1;
                (key, first, first + self.dice.roll(3))
            }
            (_, Some((&key, of))) if self.dice.roll(3) != 0 => {
                let held = of.held.last().copied().unwrap_or(0);
                let first = held.max(of.floor) + 1 + self.dice.roll(2);
                (key, first, first + self.dice.roll(3))
            }
            _ if self.kept.contains_key(&new) => return,
            _ => (new, 1, 1 + self.dice.roll(3)),
        };
        let range = range(first, last);
        let original = self.kept.get(&key).and_then(|of| of.member);
        let install = StoreOp::Install(Install {
            key,
            decided_at: Slot(35),
            required_slot: Slot(42),
            original,
            range,
            records: (first..=last).map(|n| record_of(key, n)).collect(),
        });
        self.kept.entry(key).or_default();
        match self.s.submit(install, self.now) {
            Ok(Started::Pending(ticket)) => {
                self.asked.insert(ticket, Asked::Copy(key, range));
            }
            // Records of its own are still on their way.
            Err(StoreError::Busy) if original.is_some() => self.settle(),
            other => panic!("{other:?}"),
        }
    }

    // Nothing is trimmed that not every member held. This one can have lost
    // some of it, or was never sent it.
    fn trim(&mut self) {
        let mut floors = Vec::new();
        for _ in 0..1 + self.dice.roll(3) {
            let Some(key) = self.pick(|_| true) else {
                return;
            };
            let shard =
                |other: &EpochKey| (other.generation, other.shard) == (key.generation, key.shard);
            if key.generation != self.boot.generation && self.dice.roll(4) == 0 {
                for (_, of) in self.kept.iter_mut().filter(|(other, _)| shard(other)) {
                    of.floor = WHOLE;
                }
                self.over.insert((key.generation, key.shard));
                floors.push(through(key.generation, key.shard));
                self.note("told that a generation is through");
                continue;
            }
            let of = &self.kept[&key];
            let newest = *self.kept.keys().rfind(|key| shard(key)).unwrap() == key;
            let held = of.held.last().copied().unwrap_or(0);
            let given = of.given.max(held);
            // The shard can have gone on without this node.
            let done = !newest || key.generation != self.boot.generation || self.dice.roll(4) == 0;
            let (through, trimmed) = if done && self.dice.roll(3) != 0 {
                (WHOLE, Trimmed::Whole)
            } else {
                let through = match self.dice.roll(8) {
                    0 => given + self.dice.roll(3),
                    _ => self.dice.roll(held + 1),
                };
                (through, Trimmed::Through(off(through)))
            };
            for (other, of) in &mut self.kept {
                if shard(other) && other.epoch < key.epoch {
                    of.floor = WHOLE;
                }
            }
            let of = self.kept.get_mut(&key).unwrap();
            of.floor = of.floor.max(through);
            if of.member.is_some() && of.is_behind() {
                of.doubted = true;
                self.note("trimmed what never came here");
            }
            floors.push(Floor { key, trimmed });
        }
        self.tell(floors);
    }

    // Before any of the files goes.
    fn look_into_files(&mut self) {
        for block in damage::written(&self.d) {
            let of = self.contents.entry(part_of(&block)).or_default();
            for (key, (_, offsets)) in block.keys.iter().zip(&block.chunks) {
                let of_it = self.kept.get(key);
                let there =
                    |n: &u64| of_it.is_some_and(|of| of.held.contains(n) && !of.lost.contains(n));
                if let Some(last) = offsets.iter().filter(|n| there(n)).max() {
                    let known = of.entry(*key).or_default();
                    *known = (*known).max(*last);
                }
            }
        }
    }

    // Only the journal tells a start what was in a file that is removed,
    // if no other file has it.
    fn look_at_floors(&self) {
        let state = unreadable::on_record(&self.d.after_process_loss());
        let left = in_files(&self.d);
        for (part, of) in &self.contents {
            for (key, last) in of.iter().filter(|_| self.removed.contains(part)) {
                let known = *last <= state.floors.of(*key).get();
                assert!(
                    known || left.contains_key(&(*key, *last)),
                    "{key} {last} {part}"
                );
            }
        }
    }

    fn tell(&mut self, floors: Vec<Floor>) {
        self.look_into_files();
        self.slot += 1;
        let applied = Slot(self.slot);
        let floors = StoreOp::SetFloors { applied, floors };
        let told = self.s.submit(floors, self.now);
        assert_eq!(told, Ok(Started::Ready(StoreReply::Done)));
    }

    fn tell_all(&mut self) {
        let over = self.over.iter().map(|(of, shard)| through(*of, *shard));
        let over: Vec<_> = over.collect();
        let is_left = |key: &EpochKey| !self.over.contains(&(key.generation, key.shard));
        let floors = self.kept.iter().filter(|(_, of)| of.floor > 0);
        let floors = floors.filter(|(key, _)| is_left(key));
        let floors = floors.map(|(&key, of)| Floor {
            key,
            trimmed: match of.floor {
                WHOLE => Trimmed::Whole,
                through => Trimmed::Through(off(through)),
            },
        });
        let floors = floors.chain(over).collect();
        self.tell(floors);
    }

    fn read(&mut self) {
        let Some(key) = self.pick(|of| !of.held.is_empty()) else {
            return;
        };
        let of = &self.kept[&key];
        let through = *of.held.last().unwrap();
        let select = match self.dice.roll(2) {
            0 => Select::Copy,
            _ => Select::Queue(queue_of(key.shard)),
        };
        let op = ReadOp {
            key,
            after: off(self.dice.roll(through)),
            through: off(through),
            select,
            deadline: self.now + Duration::from_secs(1_000_000),
            ..read(1)
        };
        let below = op.after.get() < of.floor;
        match self.s.submit(StoreOp::Read(op.clone()), self.now) {
            Ok(Started::Pending(ticket)) => {
                let due = of.due().collect();
                self.asked.insert(ticket, Asked::Read(op, due));
            }
            Err(StoreError::Trimmed { floor }) => {
                assert!(below, "{op:?} at {floor}, not {}", of.floor);
                assert_eq!(floor.get(), of.floor);
                self.note("refused");
            }
            Err(StoreError::Busy) => {}
            Err(StoreError::Unavailable(hole) | StoreError::Corrupt(hole)) => {
                is_missing(&of.due().collect(), hole);
            }
            other => panic!("{other:?}"),
        }
    }

    fn count(&mut self) {
        let Some(key) = self.pick(|of| !of.held.is_empty()) else {
            return;
        };
        let of = &self.kept[&key];
        let last = *of.held.last().unwrap();
        let queue = queue_of(key.shard);
        let op = CountOp {
            key,
            after: off(self.dice.roll(last)),
            through: off(last + self.dice.roll(3)),
            of: match self.dice.roll(3) {
                0 => CountOf::Queue(queue),
                _ => counts::all(),
            },
            deadline: self.now + Duration::from_secs(1_000_000),
        };
        let (floor, due) = (of.floor, of.due().collect());
        match self.s.submit(StoreOp::Count(op.clone()), self.now) {
            Ok(Started::Pending(ticket)) => {
                self.asked.insert(ticket, Asked::Count(op, floor, due));
            }
            Ok(Started::Ready(StoreReply::Counted(page))) => {
                self.counted(&op, floor, &due, &page);
            }
            Err(StoreError::Busy) => {}
            other => panic!("{other:?}"),
        }
    }

    fn counted(&mut self, op: &CountOp, floor: u64, due: &BTreeSet<u64>, page: &CountPage) {
        counts::verify(op, page, floor, |_| queue_of(op.key.shard));
        for hole in &page.missing {
            is_missing(due, *hole);
        }
        self.note(match page.missing.is_empty() {
            true => "counted",
            false => "counted, but not all",
        });
    }

    fn fence(&mut self) {
        // Nobody sent it anything of some epochs that it was a member of.
        let earlier = match self.dice.roll(6) {
            0 => self.earlier(),
            _ => None,
        };
        if let Some(key) = earlier {
            let boot = self.boots[&key.generation];
            let of = self.kept.entry(key).or_default();
            of.member = Some(Member {
                key,
                replica: boot,
                sequencer: boot,
            });
        }
        let known = |of: &Kept| of.member.is_some();
        let Some(key) = earlier.or_else(|| self.pick(known)) else {
            return;
        };
        let of = self.kept.get_mut(&key).unwrap();
        let fence = StoreOp::Fence {
            member: of.member.unwrap(),
            applied: Slot(self.slot),
        };
        match self.s.submit(fence, self.now) {
            Ok(Started::Pending(ticket)) => {
                of.closed = true;
                self.asked.insert(ticket, Asked::Fence(key));
            }
            Ok(Started::Ready(StoreReply::Fenced(receipt))) => {
                assert!(of.fenced);
                assert_eq!(receipt.answered_by, self.boot);
                assert_eq!(receipt.member, of.member.unwrap().replica);
            }
            Err(StoreError::Trimmed { floor }) => {
                assert_eq!((floor.get(), of.floor), (WHOLE, WHOLE));
            }
            Err(StoreError::Busy) => assert!(of.closed && !of.fenced),
            other => panic!("{other:?}"),
        }
    }

    fn seal(&mut self) {
        let Some(key) = self.pick(|of| of.fenced) else {
            return;
        };
        let of = &self.kept[&key];
        let member = of.member.unwrap();
        match self.s.submit(StoreOp::Seal { member }, self.now) {
            Ok(Started::Pending(ticket)) => drop(self.asked.insert(ticket, Asked::Seal(key))),
            Ok(Started::Ready(StoreReply::Sealed(report))) => self.sealed(key, &report),
            Err(StoreError::Trimmed { floor }) => {
                assert_eq!((floor.get(), of.floor), (WHOLE, WHOLE));
            }
            other => panic!("{other:?}"),
        }
    }

    fn sealed(&mut self, key: EpochKey, report: &TailReport) {
        self.listen();
        let of = &self.kept[&key];
        let has = |n: u64| n <= report.tail.get() || covers(&report.beyond, n);
        let due = |n: u64| has(n) || of.copied.contains(&n);
        assert!(of.due().all(due), "{key} {report:?}");
        let mut lost = of.lost.range(of.floor.saturating_add(1)..);
        let named = |n: u64| covers(&report.unavailable, n) || of.copied.contains(&n);
        assert!(lost.all(|n| named(*n) && !has(*n)), "{key} {report:?}");
        if report.clean {
            assert!(!of.failed && of.taken <= report.tail.get(), "{report:?}");
        } else {
            assert!(of.failed || of.doubted, "{key} {report:?}");
        }
        self.note_of(key, "sealed", "sealed in a generation before");
    }

    fn verify(&mut self) {
        let readable = |of: &Kept| (of.member.is_none() || of.fenced) && of.due().next().is_some();
        let Some(key) = self.pick(readable) else {
            return;
        };
        let due: Vec<_> = self.kept[&key].due().collect();
        let first = due[self.dice.roll(due.len() as u64) as usize];
        let most = first + self.dice.roll(4);
        let run = (first..=most).take_while(|n| due.contains(n));
        let range = range(first, run.last().unwrap());
        let check = StoreOp::Verify {
            key,
            decided_at: Slot(35),
            range,
        };
        match self.s.submit(check, self.now) {
            Ok(Started::Pending(ticket)) => {
                self.asked.insert(ticket, Asked::Verify(key, range));
            }
            Err(StoreError::Busy) => {}
            other => panic!("{other:?}"),
        }
    }

    // Something is about to go wrong once.
    fn arm(&mut self) {
        let (what, fault) = match self.dice.roll(11) {
            0..=4 => {
                let after = self.dice.roll(3) as u32;
                ("a removal failed", Fault::Remove(after))
            }
            5 => ("a directory did not sync", Fault::DirectorySync),
            6 => ("a file did not grow", Fault::NoSpace),
            7 => ("a block did not sync", Fault::DataSync),
            8..=9 => {
                let left = self.dice.roll(6_000) as usize;
                ("a block was torn", Fault::Tear(left))
            }
            _ => ("the journal did not sync", Fault::MetaSync),
        };
        self.d.inject(fault);
        self.armed = Some(what);
        self.trouble = true;
    }

    fn fill(&mut self) {
        self.full = !self.full;
        self.d.set_full(self.full);
        if !self.full {
            self.d.make_room();
        } else if self.dice.roll(3) == 0 {
            // Not even the journal has any.
            self.d.fill();
            self.trouble = true;
        }
    }

    fn listen(&mut self) {
        while let Some(event) = self.s.poll() {
            match event {
                StoreEvent::Durable { member, through } => {
                    let of = self.kept.get_mut(&member.key).unwrap();
                    let through = through.get();
                    assert!(through <= of.given.max(of.floor));
                    // What a floor calls durable can still be on its way.
                    if through > of.floor {
                        of.held.extend(1..=through);
                    }
                }
                StoreEvent::Fault {
                    key, last_durable, ..
                } => {
                    assert!(self.trouble);
                    let of = self.kept.get_mut(&key).unwrap();
                    of.closed = true;
                    of.doubted = true;
                    of.failed |= of.taken > last_durable.get();
                }
                StoreEvent::Complete { ticket, result } => self.ended(ticket, result),
                StoreEvent::Capacity { full } => self.refuses = full,
                StoreEvent::Halted => assert!(self.trouble),
                StoreEvent::Damage { key } => panic!("nothing of {key} is damaged"),
            }
        }
        if let Some(what) = self.armed.take_if(|_| !self.d.is_armed()) {
            self.note(what);
        }
        let now: BTreeSet<u64> = parts(&self.d).into_iter().collect();
        let before = std::mem::take(&mut self.parts);
        for part in before.difference(&now) {
            self.removed.insert(*part);
            self.note(if self.full {
                "removed from a full disk"
            } else {
                "removed"
            });
        }
        // The number of one that was removed never comes back.
        let last = self.removed.last().copied().unwrap_or(0);
        let mut new = now.difference(&before);
        assert!(new.all(|part| *part > last), "{now:?} over {last}");
        self.parts = now;
    }

    fn ended(&mut self, ticket: Ticket, result: Result<StoreReply, StoreError>) {
        // Only the boot is not on the list.
        let Some(asked) = self.asked.remove(&ticket) else {
            return drop(result.unwrap());
        };
        if let Err(error) = result
            && self.excused(error)
        {
            return;
        }
        match asked {
            Asked::Append(key, last) => {
                assert!(matches!(result, Ok(StoreReply::Stored { .. })));
                let of = self.kept.get_mut(&key).unwrap();
                of.taken = of.taken.max(last);
            }
            Asked::Repeat(key, last, other) => self.repeated(key, last, other, result.map(drop)),
            Asked::Copy(key, range) => {
                let of = self.kept.get_mut(&key).unwrap();
                match result {
                    Ok(_) => {
                        for n in range.first().get()..=range.last().get() {
                            of.copied.insert(n);
                            of.held.insert(n);
                            of.lost.remove(&n);
                            of.hit.remove(&n);
                        }
                    }
                    Err(StoreError::Trimmed { .. }) => assert!(range.first().get() <= of.floor),
                    Err(error) => panic!("{error:?}"),
                }
                let own = of.member.is_some();
                self.note(if own { "copied for a member" } else { "copied" });
                self.note_of(key, "copied now", "copied of a generation before");
            }
            Asked::Fence(key) => {
                let of = self.kept.get_mut(&key).unwrap();
                let Ok(StoreReply::Fenced(receipt)) = result else {
                    panic!("{result:?}");
                };
                assert_eq!(receipt.answered_by, self.boot);
                assert_eq!(receipt.member, of.member.unwrap().replica);
                of.fenced = true;
                self.note_of(key, "fenced", "fenced in a generation before");
            }
            Asked::Seal(key) => match result {
                Ok(StoreReply::Sealed(report)) => self.sealed(key, &report),
                Err(StoreError::Trimmed { .. }) => assert_eq!(self.kept[&key].floor, WHOLE),
                other => panic!("{other:?}"),
            },
            Asked::Verify(key, range) => {
                match result {
                    Ok(StoreReply::Verified(receipt)) => assert_eq!(receipt.ranges, [range]),
                    Err(StoreError::Trimmed { .. }) => {
                        assert!(range.first().get() <= self.kept[&key].floor);
                    }
                    other => panic!("{other:?}"),
                }
                self.note("checked");
            }
            Asked::Shutdown => {
                assert!(matches!(result, Ok(StoreReply::Done)), "{result:?}");
                self.down = true;
            }
            Asked::Read(op, due) => self.served(&op, &due, result),
            Asked::Count(op, floor, due) => match result {
                Ok(StoreReply::Counted(page)) => self.counted(&op, floor, &due, &page),
                other => panic!("{other:?}"),
            },
        }
    }

    fn served(&mut self, op: &ReadOp, due: &BTreeSet<u64>, result: Result<StoreReply, StoreError>) {
        let floor = self.kept[&op.key].floor;
        match result {
            Ok(StoreReply::Page(page)) => {
                let read = op.after.get() + 1..=page.scanned_through.get();
                let records = read.map(|n| record_of(op.key, n)).collect();
                assert_eq!(page.items, ReadItems::Records(records));
                if op.after.get() < floor {
                    self.note("read what is trimmed by now");
                }
            }
            Err(StoreError::Unavailable(hole) | StoreError::Corrupt(hole)) => {
                is_missing(due, hole);
            }
            // It found nothing where the floor is by now.
            Err(StoreError::Trimmed { floor: at }) => {
                assert!(op.after.get() < floor);
                assert_eq!(at.get(), floor);
            }
            other => panic!("{other:?}"),
        }
    }

    fn step(&mut self) {
        for _ in 0..self.dice.roll(12) {
            let worker = match self.dice.roll(7) {
                0..=2 => Worker::Flusher,
                3 => Worker::Cold(self.dice.roll(2) as usize),
                4 => Worker::Checker,
                _ => Worker::Remover,
            };
            if self.s.step(worker) && worker == Worker::Checker {
                self.note("looked for damage");
            }
            if self.dice.roll(3) == 0 {
                self.listen();
            }
        }
    }

    fn settle(&mut self) {
        while {
            self.listen();
            self.s.step(Worker::Flusher)
                || self.s.step(Worker::Cold(0))
                || self.s.step(Worker::Cold(1))
        } {}
    }

    fn remove_all(&mut self) {
        self.settle();
        while self.s.step(Worker::Remover) {
            self.settle();
        }
    }

    fn wait(&mut self, ms: u64) {
        self.now = self.now + Duration::from_millis(ms);
        let before = self.s.pin_usage();
        self.s.advance(self.now, 0);
        let after = self.s.pin_usage();
        let page = numbers::page(&self.s);
        let shows = |name: &str, bytes: u64| {
            let name = format!("autobus_store_{name}_bytes");
            assert_eq!(page[&name], bytes as f64, "{name}");
        };
        shows("held", after.allocated_bytes);
        shows("unreadable", after.unreadable_bytes);
        // It takes stock of these once a second, before anything else.
        if ms >= 1_000 {
            shows("pinned", before.pinned_partition_bytes);
            shows("reserved", before.reserved_bytes);
        }
    }

    // The process ends, and sometimes the power goes as well.
    fn stop(mut self, power: bool) -> Self {
        self.look_into_files();
        self.down = false;
        if self.s.is_halted() {
            self.note("halted");
        } else if self.dice.roll(3) == 0 {
            self.settle();
            // It can have halted on the way.
            if let Ok(Started::Pending(ticket)) = self.s.submit(StoreOp::Shutdown, self.now) {
                self.asked.insert(ticket, Asked::Shutdown);
            }
            self.settle();
        }
        self.listen();
        drop(self.s);
        self.asked.clear();
        self.armed = None;
        self.trouble = false;
        self.d = lose(self.d, power, &mut self.dice);
        while self.dice.roll(3) == 0 {
            // The next start does not get far either.
            let steps = self.dice.roll(80) as usize;
            drop(self.d.open_until(small(), &Trace::default(), steps));
            let power = power || self.dice.roll(2) == 0;
            self.d = lose(self.d, power, &mut self.dice);
        }
        hand_over(&self.d, &mut self.contents);
        if self.dice.roll(6) == 0
            && damage_any(&self.d, &mut self.dice, &mut self.broken, &mut self.kept)
        {
            *self.seen.entry("damaged").or_default() += 1;
        }
        // Sometimes there is a block that the next start cannot make out, or
        // that the disk does not read.
        let mut blocks = damage::written(&self.d);
        let in_torn = |block: &Written| is_torn(&self.d, &block.path);
        let torn = blocks.iter().any(in_torn);
        if torn {
            blocks.retain(in_torn);
        }
        let block = any_of(blocks, &mut self.dice);
        let block = block.filter(|_| torn || self.dice.roll(3) == 0);
        let reads = self.dice.roll(2) == 0;
        let mut spoiled = None;
        if let Some(block) = &block {
            if reads {
                let (at, bits) = spoil(&self.d, block, &mut self.dice);
                if torn {
                    let what = "a start met a header that ends in a torn page";
                    *self.seen.entry(what).or_default() += 1;
                }
                self.d.corrupt(&block.path, at, bits).unwrap();
                spoiled = Some((at, bits));
            } else {
                self.d.inject(Fault::ReadError(block.at as u64));
            }
        }
        let unread = block.as_ref().filter(|_| !reads);
        let unread = unread.and_then(|block| read_first(&self.d, block.at));
        self.s = start(&self.d, &mut self.dice, &mut self.seen);
        if let Some(Written { path, .. }) = block {
            if let Some((path, lens)) = unread
                && !self.d.is_armed()
            {
                self.note("a block did not read");
                // It can read again the next time.
                let left = self.d.bytes(&path).map(|bytes| bytes.len());
                assert!(left.is_some_and(|left| lens.contains(&left)), "{path}");
            }
            self.d.disarm();
            self.run_without_it();
            self.look_into_files();
            drop(self.s);
            self.d = lose(self.d, power, &mut self.dice);
            // The next one can make it out again.
            if let Some((at, bits)) = spoiled
                && self.d.bytes(&path).is_some_and(|bytes| bytes.len() > at)
            {
                self.d.corrupt(&path, at, bits).unwrap();
            }
            self.s = start(&self.d, &mut self.dice, &mut self.seen);
        }
        self.parts = parts(&self.d).into_iter().collect();
        let back = self.parts.intersection(&self.removed);
        assert_eq!(back.count(), 0, "{:?}", self.parts);
        self.look_at_floors();
        self.look();
        self.look_at_boots();
        if self.dice.roll(6) == 0 {
            self.recover();
            // Not even its first boot there need get through, and the next
            // generation can come before it does.
            if self.dice.roll(3) == 0 {
                let begun = self.s.submit(StoreOp::BeginBoot(self.boot), self.now);
                assert!(matches!(begun, Ok(Started::Pending(_))), "{begun:?}");
                for _ in 0..self.dice.roll(4) {
                    self.s.step(Worker::Flusher);
                }
                self.note("stopped in its first boot of a generation");
                return self.stop(power);
            }
        } else {
            self.next_boot();
        }
        self.begin();
        self.tell_all();
        self.look_at_records();
        self
    }

    // Nothing may go now that is needed once the block reads again.
    fn run_without_it(&mut self) {
        self.parts = parts(&self.d).into_iter().collect();
        self.next_boot();
        self.begin();
        self.tell_all();
        for _ in 0..self.dice.roll(20) {
            self.settle();
            if self.dice.roll(8) == 0 {
                self.trim();
            }
            self.s.step(Worker::Remover);
        }
        self.listen();
        if self.s.pin_usage().unreadable_bytes > 0 {
            self.note("kept what it could not make out");
        }
    }

    // What a start finds: nothing is missing but what is trimmed or damaged,
    // and it says so of what is damaged.
    fn look(&mut self) {
        let startup = self.s.startup().clone();
        assert!(startup.highest_slot.0 <= self.slot);
        let mut forgotten = 0;
        for (key, of) in &mut self.kept {
            of.closed = true;
            // A copy that a start names has to stay, also one of which
            // nobody was told before.
            let copies = startup.copies.iter().filter(|copy| copy.key == *key);
            let copies: Vec<_> = copies.map(|copy| copy.range).collect();
            for n in copies.iter().flat_map(|c| c.first().get()..=c.last().get()) {
                of.held.insert(n);
                of.copied.insert(n);
                of.lost.remove(&n);
                of.hit.remove(&n);
            }
            let Some(member) = of.member else {
                assert!(startup.epochs.iter().all(|found| found.key != *key));
                for n in of.due().collect::<Vec<_>>() {
                    if !covers(&copies, n) {
                        assert!(of.hit.contains(&n), "{key} {n} {copies:?}");
                        of.lost.insert(n);
                    }
                }
                continue;
            };
            let Some(found) = startup.epochs.iter().find(|found| found.key == *key) else {
                assert!(of.floor == WHOLE || of.held.is_empty(), "{key}");
                forgotten += u32::from(of.floor == WHOLE);
                (of.given, of.taken) = (0, 0);
                of.doubted = of.is_behind();
                continue;
            };
            let durable = found.durable.get();
            let floor = found.floor.get();
            let own = |n: u64| n <= durable || covers(&found.beyond, n);
            let has = |n: u64| own(n) || covers(&copies, n);
            assert!(floor <= of.floor.min(durable), "{found:?}");
            assert!(found.floor <= found.saved_commit && found.saved_commit <= found.durable);
            let last = found
                .beyond
                .last()
                .map_or(durable, |range| range.last().get());
            assert!(last <= of.most.max(floor), "{found:?}");
            for n in of.held.range(floor.saturating_add(1)..) {
                if has(*n) {
                    assert!(!of.lost.contains(n), "{n} {found:?}");
                } else {
                    assert!(of.hit.contains(n), "{n} {found:?}");
                    // Copies do not count as what the member had.
                    let named = covers(&found.unavailable, *n);
                    assert!(named || of.copied.contains(n), "{n} {found:?}");
                    of.lost.insert(*n);
                }
            }
            if found.clean {
                assert!(!of.failed && of.taken <= durable, "{found:?}");
            } else if self.down && member.replica == self.boot {
                let known = of.failed || of.doubted || !of.hit.is_empty();
                assert!(known, "{found:?}");
            }
            of.failed |= !found.clean;
            assert!(!of.fenced || found.fenced, "{found:?}");
            of.fenced = found.fenced;
            // What the start found is there from now on. Nothing on record
            // speaks of what lies behind a hole.
            (of.given, of.taken) = (last, last);
            of.held.extend(floor + 1..=durable);
            of.doubted = of.is_behind();
        }
        if forgotten > 0 {
            self.note("forgotten");
        }
    }

    fn look_at_records(&mut self) {
        for (key, of) in self.kept.clone() {
            for n in of.due() {
                let op = StoreOp::Read(ReadOp {
                    key,
                    after: off(n - 1),
                    through: off(n),
                    select: Select::Copy,
                    deadline: self.now + Duration::from_secs(1),
                    ..read(1)
                });
                let page = match call(&mut self.s, op) {
                    Ok(StoreReply::Page(page)) => page,
                    other => panic!("{key} at {n}: {other:?}"),
                };
                let expected = vec![record_of(key, n)];
                assert_eq!(page.items, ReadItems::Records(expected));
            }
        }
    }

    // Once all is trimmed no file is left, and no number comes back.
    fn end(mut self) -> BTreeMap<&'static str, u32> {
        self.d.disarm();
        self.d.make_room();
        self.armed = None;
        self.settle();
        // What would not go is tried again while there is no room.
        self.full = true;
        self.d.set_full(true);
        for _ in 0..3 {
            self.wait(1_000);
            self.remove_all();
        }
        self.full = false;
        self.d.set_full(false);
        self.wait(1_000);
        self.settle();
        assert!(!self.refuses);
        call(&mut self.s, StoreOp::Flush).unwrap();
        self.remove_all();
        let left = !parts(&self.d).is_empty();
        let mut newest = BTreeMap::new();
        for key in self.kept.keys() {
            newest.insert((key.generation, key.shard), *key);
        }
        let mut floors = Vec::new();
        for (key, of) in &mut self.kept {
            if key.generation != self.boot.generation {
                of.floor = WHOLE;
                floors.push(through(key.generation, key.shard));
                continue;
            }
            let last = newest[&(key.generation, key.shard)] == *key;
            let sound = of.member.is_some_and(|m| m.replica == self.boot)
                && !(of.closed || of.failed || of.is_behind() || of.floor == WHOLE);
            let (floor, trimmed) = if last && sound {
                (of.given, Trimmed::Through(off(of.given)))
            } else {
                (WHOLE, Trimmed::Whole)
            };
            of.floor = floor;
            floors.push(Floor { key: *key, trimmed });
        }
        self.tell(floors);
        for _ in 0..3 {
            self.wait(3_600_000);
            self.remove_all();
        }
        assert_eq!(parts(&self.d), []);
        for part in 1..=self.removed.last().copied().unwrap_or(0) {
            assert_eq!(self.d.bytes(&crate::index::path(part)), None);
        }
        assert_eq!(self.s.pin_usage(), PinUsage::default());
        drop(self.s);
        self.d.crash();
        self.down = false;
        self.s = self.d.open(small()).unwrap();
        self.look();
        let found = &self.s.startup().epochs;
        assert!(found.iter().all(|found| found.floor == found.durable));
        // From which state the floors were is on record with the last file.
        assert!(!left || self.s.startup().highest_slot == Slot(self.slot));
        self.next_boot();
        self.begin();
        self.append();
        call(&mut self.s, StoreOp::Flush).unwrap();
        assert!(Some(&parts(&self.d)[0]) > self.removed.last());
        self.seen
    }
}

// Says which one it was that failed.
struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("seed {}", self.0);
        }
    }
}

fn schedule(seed: u64) -> BTreeMap<&'static str, u32> {
    let _seed = Seed(seed);
    let mut rig = Rig::new(seed);
    rig.append();
    for _ in 0..160 {
        match rig.dice.roll(42) {
            0..=7 => rig.append(),
            8..=9 => rig.repeat(),
            10..=12 => rig.copy(),
            13..=15 => rig.trim(),
            16..=18 => rig.read(),
            19 => rig.wait(1_000),
            20 => rig.wait(40_000),
            21 => {
                rig.wait(3_600_000);
                if rig.dice.roll(2) == 0 {
                    // No read waits for that long.
                    rig.settle();
                    rig.wait(200 * 3_600_000);
                }
            }
            22 => rig = rig.stop(false),
            23 => rig = rig.stop(true),
            24 => rig.settle(),
            25 => rig.fence(),
            26..=27 => rig.seal(),
            28 => rig.verify(),
            29..=30 => rig.arm(),
            31 if !rig.full && rig.dice.roll(4) == 0 => rig.fill(),
            32..=33 if rig.full => rig.fill(),
            34..=35 => rig.count(),
            _ => rig.step(),
        }
        rig.listen();
        if rig.s.is_halted() {
            let power = rig.dice.roll(2) == 0;
            rig = rig.stop(power);
        }
    }
    if rig.s.is_halted() {
        rig = rig.stop(true);
    }
    rig.end()
}

#[test]
fn nothing_goes_that_is_still_needed_and_all_that_is_not_goes() {
    let mut seen: BTreeMap<_, u32> = BTreeMap::new();
    std::thread::scope(|scope| {
        let part =
            |first| scope.spawn(move || (first..400).step_by(4).map(schedule).collect::<Vec<_>>());
        let parts = [0, 1, 2, 3].map(part);
        for one in parts.into_iter().flat_map(|part| part.join().unwrap()) {
            for (what, times) in one {
                *seen.entry(what).or_default() += times;
            }
        }
    });
    println!("{seen:?}");
    // A run in which hardly anything went proves nothing.
    assert_eq!(seen.len(), 42, "{seen:?}");
    let least = |what: &str| match what {
        "a start met a header that ends in a torn page" => 5,
        _ if what.starts_with("a start ") => 10,
        _ => 50,
    };
    assert!(
        seen.iter().all(|(what, times)| *times > least(what)),
        "{seen:?}"
    );
}
