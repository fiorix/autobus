use super::damage::Dice;
use super::*;
use crate::io::{Backend, Device};
use crate::journal::Journal;
use crate::trace::{JournalKind, Operation, Trace};
use autobus_core::hash::shard_of;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const SHARDS: u32 = 3;

fn small() -> Config {
    Config {
        shards: SHARDS,
        checkpoint_bytes: 4_096,
        ..config()
    }
}

pub(super) fn parts(d: &Memory) -> Vec<u64> {
    d.partitions().unwrap()
}

fn queue_of(shard: ShardId) -> QueueName {
    let mut names = (0..).map(|n| QueueName::new(&format!("q{n}")).unwrap());
    names.find(|name| shard_of(name, SHARDS) == shard).unwrap()
}

// What the store has to have of an epoch.
#[derive(Clone, Default)]
struct Kept {
    // As far as it said so, or what was copied.
    held: BTreeSet<u64>,
    member: Option<Member>,
    accepted: u64,
    floor: u64,
}

// A store beside the records that it may not lose. It is told floors, and
// stops at any moment.
pub(super) struct Rig {
    d: Memory,
    s: Store,
    dice: Dice,
    boot: Incarnation,
    now: MonoTime,
    slot: u64,
    kept: BTreeMap<EpochKey, Kept>,
    reading: BTreeMap<Ticket, ReadOp>,
    copying: Option<(Ticket, EpochKey, u64, u64)>,
    // The files, and those that were removed.
    parts: BTreeSet<u64>,
    removed: BTreeSet<u64>,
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

// Sometimes there is a block that the next start cannot make out.
fn misread_any(d: &Memory, dice: &mut Dice) -> Option<(String, usize)> {
    let blocks = damage::written(d);
    if blocks.is_empty() || dice.roll(3) != 0 {
        return None;
    }
    let block = &blocks[dice.roll(blocks.len() as u64) as usize];
    d.corrupt(&block.path, block.at, 0x80).unwrap();
    Some((block.path.clone(), block.at))
}

const WHOLE: u64 = Offset::MAX.get();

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
            kept: BTreeMap::new(),
            reading: BTreeMap::new(),
            copying: None,
            parts: BTreeSet::new(),
            removed: BTreeSet::new(),
            seen: BTreeMap::new(),
        };
        rig.begin();
        rig
    }

    fn begin(&mut self) {
        self.slot = self.slot.max(self.boot.boot_slot.0);
        let begun = self.s.submit(StoreOp::BeginBoot(self.boot), self.now);
        assert!(matches!(begun, Ok(Started::Pending(_))), "{begun:?}");
        self.settle();
    }

    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }

    pub(super) fn record(key: EpochKey, n: u64) -> Record {
        Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
            queue: queue_of(key.shard),
            timestamp_ms: n,
            headers: Bytes::new(),
            payload: Bytes::from(vec![key.epoch.get() as u8 ^ n as u8; 128]),
            msg_id: n.is_multiple_of(4).then(|| Bytes::from(format!("id-{n}"))),
        })
    }

    // The epoch of a shard that records go to, or a new one.
    fn current(&mut self) -> EpochKey {
        let shard = ShardId(self.dice.roll(SHARDS.into()) as u32);
        let generation = self.boot.generation;
        let of_shard = |key: &&EpochKey| (key.generation, key.shard) == (generation, shard);
        let last = self.kept.keys().rfind(of_shard).copied();
        let ours = last.filter(|key| {
            let of = &self.kept[key];
            of.floor != WHOLE && of.member.is_some_and(|m| m.replica == self.boot)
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

    fn append(&mut self) {
        let key = self.current();
        let member = Member {
            key,
            replica: self.boot,
            sequencer: self.boot,
        };
        let first = self.kept.get(&key).map_or(0, |of| of.accepted) + 1;
        let last = first + self.dice.roll(4);
        let append = Append {
            member,
            required_slot: Slot(12),
            committed: off(0),
            records: (first..=last).map(|n| Self::record(key, n)).collect(),
        };
        match self.s.submit(StoreOp::Append(append), self.now) {
            Ok(_) => {
                let of = self.kept.entry(key).or_default();
                of.member = Some(member);
                of.accepted = last;
            }
            Err(StoreError::Busy) => self.settle(),
            Err(error) => panic!("{error:?}"),
        }
    }

    // Some of an epoch that others wrote.
    fn copy(&mut self) {
        if self.copying.is_some() {
            return;
        }
        let new = self.current();
        let known: Vec<_> = self
            .kept
            .iter()
            .filter(|(_, of)| of.member.is_none())
            .collect();
        let known = known
            .last()
            .map(|(key, of)| (**key, of.held.last().copied(), of.floor));
        let (key, first) = match known {
            Some((key, held, floor)) if floor != WHOLE && self.dice.roll(3) != 0 => {
                (key, held.unwrap_or(0).max(floor) + 1 + self.dice.roll(2))
            }
            _ if self.kept.contains_key(&new) => return,
            _ => (new, 1),
        };
        let last = first + self.dice.roll(3);
        let install = StoreOp::Install(Install {
            key,
            decided_at: Slot(35),
            required_slot: Slot(42),
            original: None,
            range: range(first, last),
            records: (first..=last).map(|n| Self::record(key, n)).collect(),
        });
        self.kept.entry(key).or_default();
        let Ok(Started::Pending(ticket)) = self.s.submit(install, self.now) else {
            panic!()
        };
        self.copying = Some((ticket, key, first, last));
    }

    // Nothing is trimmed that not every member held.
    fn trim(&mut self) {
        let mut floors = Vec::new();
        for _ in 0..1 + self.dice.roll(3) {
            let at = self.dice.roll(self.kept.len() as u64) as usize;
            let (&key, of) = self.kept.iter().nth(at).unwrap();
            let shard =
                |other: &EpochKey| (other.generation, other.shard) == (key.generation, key.shard);
            let newest = *self.kept.keys().rfind(|key| shard(key)).unwrap() == key;
            let held = of.held.last().copied().unwrap_or(0);
            let trimmed =
                if (!newest || key.generation != self.boot.generation) && self.dice.roll(3) != 0 {
                    Trimmed::Whole
                } else {
                    Trimmed::Through(off(self.dice.roll(held + 1)))
                };
            let through = match trimmed {
                Trimmed::Through(offset) => offset.get(),
                _ => WHOLE,
            };
            for (other, of) in &mut self.kept {
                if shard(other) && other.epoch < key.epoch {
                    of.floor = WHOLE;
                }
            }
            let of = self.kept.get_mut(&key).unwrap();
            of.floor = of.floor.max(through);
            floors.push(Floor { key, trimmed });
        }
        self.tell(floors);
    }

    fn tell(&mut self, floors: Vec<Floor>) {
        self.slot += 1;
        let applied = Slot(self.slot);
        let told = self
            .s
            .submit(StoreOp::SetFloors { applied, floors }, self.now);
        assert_eq!(told, Ok(Started::Ready(StoreReply::Done)));
    }

    fn read(&mut self) {
        let at = self.dice.roll(self.kept.len() as u64) as usize;
        let (&key, of) = self.kept.iter().nth(at).unwrap();
        let Some(&through) = of.held.last() else {
            return;
        };
        let op = ReadOp {
            key,
            after: off(self.dice.roll(through)),
            through: off(through),
            select: Select::Copy,
            deadline: self.now + Duration::from_secs(1_000_000),
            ..read(1)
        };
        let below = op.after.get() < of.floor;
        match self.s.submit(StoreOp::Read(op.clone()), self.now) {
            Ok(Started::Pending(ticket)) => drop(self.reading.insert(ticket, op)),
            Err(StoreError::Trimmed { floor }) => {
                assert!(below, "{op:?} at {floor}, not {}", of.floor);
                assert_eq!(floor.get(), of.floor);
                self.note("refused");
            }
            Err(StoreError::Busy) => {}
            // A copy need not begin where the epoch does.
            Err(StoreError::Unavailable(_)) if of.member.is_none() => {}
            other => panic!("{other:?}"),
        }
    }

    fn listen(&mut self) {
        while let Some(event) = self.s.poll() {
            match event {
                StoreEvent::Durable { member, through } => {
                    let of = self.kept.get_mut(&member.key).unwrap();
                    of.held.extend(1..=through.get());
                }
                StoreEvent::Complete { ticket, result } => self.ended(ticket, result),
                other => panic!("{other:?}"),
            }
        }
        // The number of one that was removed never comes back.
        let now: BTreeSet<u64> = parts(&self.d).into_iter().collect();
        for part in &self.parts {
            if !now.contains(part) {
                self.removed.insert(*part);
                *self.seen.entry("removed").or_default() += 1;
            }
        }
        let last = self.removed.last().copied().unwrap_or(0);
        let mut new = now.difference(&self.parts);
        assert!(new.all(|part| *part > last), "{now:?} over {last}");
        self.parts = now;
    }

    fn ended(&mut self, ticket: Ticket, result: Result<StoreReply, StoreError>) {
        if let Some((_, key, first, last)) = self.copying.take_if(|copy| copy.0 == ticket) {
            let of = self.kept.get_mut(&key).unwrap();
            match result {
                Ok(_) => of.held.extend(first..=last),
                Err(StoreError::Trimmed { .. }) => assert!(first <= of.floor),
                Err(error) => panic!("{error:?}"),
            }
            return self.note("copied");
        }
        let Some(op) = self.reading.remove(&ticket) else {
            return drop(result.unwrap());
        };
        let of = &self.kept[&op.key];
        match result {
            Ok(StoreReply::Page(page)) => {
                let read = op.after.get() + 1..=page.scanned_through.get();
                let records = read.map(|n| Self::record(op.key, n)).collect();
                assert_eq!(page.items, ReadItems::Records(records));
                if op.after.get() < of.floor {
                    self.note("read what is trimmed by now");
                }
            }
            Err(StoreError::Unavailable(_)) if of.member.is_none() => {}
            // It found nothing where the floor is by now.
            Err(StoreError::Trimmed { floor }) if of.member.is_none() => {
                assert!(op.after.get() < of.floor);
                assert_eq!(floor.get(), of.floor);
            }
            other => panic!("{other:?}"),
        }
    }

    fn step(&mut self) {
        for _ in 0..self.dice.roll(12) {
            let worker = match self.dice.roll(6) {
                0..=2 => Worker::Flusher,
                3 => Worker::Cold(self.dice.roll(2) as usize),
                _ => Worker::Remover,
            };
            self.s.step(worker);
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

    fn wait(&mut self, ms: u64) {
        self.now = self.now + Duration::from_millis(ms);
        self.s.advance(self.now, 0);
    }

    // The process ends, and sometimes the power goes as well.
    fn stop(mut self, power: bool) -> Self {
        let clean = self.dice.roll(3) == 0;
        if clean {
            self.settle();
            let down = self.s.submit(StoreOp::Shutdown, self.now);
            assert!(matches!(down, Ok(Started::Pending(_))), "{down:?}");
            self.settle();
        }
        drop(self.s);
        self.reading.clear();
        self.copying = None;
        self.d = lose(self.d, power, &mut self.dice);
        while self.dice.roll(3) == 0 {
            // The next start does not get far either.
            let steps = self.dice.roll(80) as usize;
            drop(self.d.open_until(small(), &Trace::default(), steps));
            self.d = lose(self.d, power, &mut self.dice);
        }
        let block = misread_any(&self.d, &mut self.dice);
        self.s = self.d.open(small()).unwrap();
        if let Some((path, at)) = block {
            self.run_without_it();
            drop(self.s);
            self.d = lose(self.d, power, &mut self.dice);
            // The next one can make it out again.
            if self.d.bytes(&path).is_some_and(|bytes| bytes.len() > at) {
                self.d.corrupt(&path, at, 0x80).unwrap();
            }
            self.s = self.d.open(small()).unwrap();
        }
        self.parts = parts(&self.d).into_iter().collect();
        let back = self.parts.intersection(&self.removed);
        assert_eq!(back.count(), 0, "{:?}", self.parts);
        self.look(clean);
        self.boot.boot_slot.0 += 20;
        if self.dice.roll(6) == 0 {
            self.boot.generation.0[0] += 1;
        }
        self.begin();
        self.tell_all();
        self.look_at_records();
        self
    }

    fn tell_all(&mut self) {
        let floors = self.kept.iter().filter(|(_, of)| of.floor > 0);
        let floors = floors.map(|(&key, of)| Floor {
            key,
            trimmed: match of.floor {
                WHOLE => Trimmed::Whole,
                through => Trimmed::Through(off(through)),
            },
        });
        let floors = floors.collect();
        self.tell(floors);
    }

    // Nothing may go now that is needed once the block reads again.
    fn run_without_it(&mut self) {
        self.parts = parts(&self.d).into_iter().collect();
        self.boot.boot_slot.0 += 20;
        self.begin();
        self.tell_all();
        for _ in 0..self.dice.roll(20) {
            self.settle();
            self.s.step(Worker::Remover);
        }
        self.listen();
        if self.s.pin_usage().unreadable_bytes > 0 {
            self.note("kept what it could not make out");
        }
    }

    // What a start finds: nothing is missing but what is trimmed.
    fn look(&mut self, clean: bool) {
        let startup = self.s.startup().clone();
        assert!(startup.highest_slot.0 <= self.slot);
        let mut whole = 0;
        for (key, of) in &self.kept {
            let found = startup.epochs.iter().find(|found| found.key == *key);
            let copied = |n: &u64| {
                let mut copies = startup.copies.iter().filter(|copy| copy.key == *key);
                copies.any(|copy| copy.range.contains(off(*n)))
            };
            if of.member.is_none() {
                let mut above = of.held.iter().filter(|n| **n > of.floor);
                assert!(found.is_none(), "{key} {found:?}");
                assert!(
                    above.all(copied),
                    "{key} {:?} {} {:?}",
                    of.held,
                    of.floor,
                    startup.copies
                );
                continue;
            }
            let Some(found) = found else {
                let held = of.held.last().copied().unwrap_or(0);
                assert!(of.floor == WHOLE || held == 0, "{key}");
                whole += u32::from(of.floor == WHOLE);
                continue;
            };
            let held = of.held.last().copied().unwrap_or(0);
            let durable = found.durable.get();
            assert!(found.floor.get() <= of.floor.min(durable), "{found:?}");
            assert!(held <= durable && durable <= of.accepted, "{found:?}");
            assert!(found.beyond.is_empty() && found.unavailable.is_empty());
            assert!(found.floor <= found.saved_commit && found.saved_commit <= found.durable);
            let ours = of.member.unwrap().replica == self.boot;
            assert!(!(clean && ours) || found.clean, "{found:?}");
        }
        if whole > 0 {
            self.note("forgotten");
        }
        // What the start found is there from now on.
        for found in startup.epochs {
            let of = self.kept.get_mut(&found.key).unwrap();
            of.accepted = found.durable.get();
            of.held.extend(1..=of.accepted);
        }
    }

    fn look_at_records(&mut self) {
        for (key, of) in self.kept.clone() {
            for n in of.held.range(of.floor.saturating_add(1)..) {
                let op = ReadOp {
                    key,
                    after: off(n - 1),
                    through: off(*n),
                    select: Select::Copy,
                    deadline: self.now + Duration::from_secs(1),
                    ..read(1)
                };
                let op = StoreOp::Read(op);
                let page = match call(&mut self.s, op) {
                    Ok(StoreReply::Page(page)) => page,
                    other => panic!("{key} at {n}: {other:?}"),
                };
                let expected = vec![Self::record(key, *n)];
                assert_eq!(page.items, ReadItems::Records(expected));
            }
        }
    }

    // Once all is trimmed no file is left, and no number comes back.
    fn end(mut self) -> BTreeMap<&'static str, u32> {
        self.settle();
        call(&mut self.s, StoreOp::Flush).unwrap();
        while self.s.step(Worker::Remover) {
            self.listen();
        }
        let left = !parts(&self.d).is_empty();
        for of in self.kept.values_mut().filter(|of| of.member.is_some()) {
            of.held.extend(1..=of.accepted);
        }
        let mut newest = BTreeMap::new();
        for key in self.kept.keys() {
            newest.insert((key.generation, key.shard), *key);
        }
        let mut floors = Vec::new();
        for (key, of) in &mut self.kept {
            let ours = of.member.is_some_and(|m| m.replica == self.boot);
            let last = newest[&(key.generation, key.shard)] == *key;
            let (floor, trimmed) = match of.held.last() {
                Some(&held) if ours && last && of.floor != WHOLE => {
                    (held, Trimmed::Through(off(held)))
                }
                _ => (WHOLE, Trimmed::Whole),
            };
            of.floor = floor;
            floors.push(Floor { key: *key, trimmed });
        }
        self.tell(floors);
        for _ in 0..3 {
            self.wait(3_600_000);
            self.settle();
            while self.s.step(Worker::Remover) {
                self.listen();
            }
        }
        assert_eq!(parts(&self.d), []);
        for part in 1..=self.removed.last().copied().unwrap_or(0) {
            assert_eq!(self.d.bytes(&crate::index::path(part)), None);
        }
        assert_eq!(self.s.pin_usage(), PinUsage::default());
        drop(self.s);
        self.d.crash();
        self.s = self.d.open(small()).unwrap();
        self.look(false);
        let found = &self.s.startup().epochs;
        assert!(found.iter().all(|found| found.floor == found.durable));
        // From which state the floors were is on record with the last file.
        assert!(!left || self.s.startup().highest_slot == Slot(self.slot));
        self.boot.boot_slot.0 += 20;
        self.begin();
        self.append();
        call(&mut self.s, StoreOp::Flush).unwrap();
        assert!(Some(&parts(&self.d)[0]) > self.removed.last());
        self.seen
    }
}

fn schedule(seed: u64) -> BTreeMap<&'static str, u32> {
    let mut rig = Rig::new(seed);
    rig.append();
    for _ in 0..120 {
        match rig.dice.roll(32) {
            0..=9 => rig.append(),
            10..=11 => rig.copy(),
            12..=14 => rig.trim(),
            15..=17 => rig.read(),
            18 => rig.wait(1_000),
            19 => rig.wait(40_000),
            20 => rig.wait(3_600_000),
            21 => rig = rig.stop(false),
            22 => rig = rig.stop(true),
            23 => rig.settle(),
            _ => rig.step(),
        }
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
    assert_eq!(seen.len(), 6, "{seen:?}");
    assert!(seen.values().all(|times| *times > 50), "{seen:?}");
}

// Three blocks with three records each: two in a file that is closed, and
// one in the file that is written to.
pub(super) fn two_files() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

pub(super) fn remove(s: &mut Store) {
    drive(s);
    while s.step(Worker::Remover) {
        drive(s);
    }
}

#[test]
fn the_journal_gives_a_file_up_before_it_goes() {
    let d = Memory::default();
    let trace = Trace::default();
    let mut s = d.open_traced(config(), &trace).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    trace.take();
    let pins = StoreOp::SetPins {
        applied: Slot(20),
        unresolved: vec![member().key],
        capped: vec![],
    };
    call(&mut s, pins).unwrap();
    raise(&mut s, 5);
    remove(&mut s);
    assert_eq!(trace.take(), []);
    let before = s.pin_usage();
    assert_eq!(before.pinned_partition_bytes, before.allocated_bytes);

    raise(&mut s, 6);
    drive(&mut s);
    // It takes up space until it is gone, and holds nothing that is needed.
    let between = s.pin_usage();
    assert_eq!(between.allocated_bytes, before.allocated_bytes);
    assert!(between.pinned_partition_bytes < before.pinned_partition_bytes);
    remove(&mut s);
    let after = s.pin_usage();
    assert_eq!(after.pinned_partition_bytes, after.allocated_bytes);
    assert_eq!(after.allocated_bytes, between.pinned_partition_bytes);
    let done: Vec<_> = trace.take().into_iter().map(|event| event.io).collect();
    let done: Vec<_> = done
        .iter()
        .filter(|io| !matches!(io.operation, Operation::Len | Operation::Allocated))
        .map(|io| (io.path.as_str(), io.operation.clone(), io.entries.clone()))
        .collect();
    let dropped = vec![JournalKind::Dropped];
    let expected = [
        ("meta.journal", Operation::WriteMeta, dropped.clone()),
        ("meta.journal", Operation::Sync, dropped),
        ("log/p-00000001.index", Operation::Remove, vec![]),
        ("log/p-00000001.data", Operation::Remove, vec![]),
        ("log", Operation::SyncDir, vec![]),
    ];
    assert_eq!(done, expected);
}

#[test]
fn a_file_that_cannot_be_removed_is_tried_again() {
    for fault in [Fault::Remove(0), Fault::Remove(1), Fault::DirectorySync] {
        let (d, mut s) = two_files();
        d.inject(fault);
        raise(&mut s, 6);
        remove(&mut s);
        let left = d.bytes(FILE).is_some();
        assert_eq!(left, fault != Fault::DirectorySync);
        let left = s.pin_usage().allocated_bytes;
        assert!(left > 0);
        // The next one is not held up by it, and it goes as well then.
        s.advance(MonoTime::from_millis(3_600_000), 0);
        raise(&mut s, 9);
        remove(&mut s);
        assert_eq!(parts(&d), []);
        assert_eq!(s.pin_usage(), PinUsage::default());
        let s = restart(s, &d);
        assert_eq!(parts(&d), []);
        assert_eq!(s.pin_usage(), PinUsage::default());
    }
}

#[test]
fn a_start_reads_nothing_of_a_file_that_it_cannot_remove() {
    let steps = |removes| {
        let (d, mut s) = two_files();
        d.inject(Fault::Remove(0));
        raise(&mut s, 6);
        remove(&mut s);
        drop(s);
        // It could not even be read.
        d.corrupt(FILE, 0, 0x80).unwrap();
        d.inject(Fault::Remove(removes));
        let trace = Trace::default();
        let s = d.open_traced(config(), &trace).unwrap();
        assert!(d.bytes(FILE).is_some());
        let looked = trace.take().into_iter().map(|event| event.io);
        let looked: Vec<_> = looked
            .filter(|io| io.path.contains("p-00000001"))
            .map(|io| io.operation)
            .collect();
        let harmless = |of: &Operation| matches!(of, Operation::Remove | Operation::Allocated);
        assert!(looked.iter().all(harmless), "{looked:?}");
        assert_eq!(s.pin_usage().unreadable_bytes, 0);
        let found = s.startup().epochs[0].clone();
        assert_eq!((found.floor, found.durable), (off(6), off(9)));
        assert!(found.beyond.is_empty() && found.unavailable.is_empty());
        (d, s)
    };
    // The store that starts there does it, without waiting for a floor.
    for removes in [0, 1] {
        let (d, mut s) = steps(removes);
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
        assert_eq!(d.bytes(&crate::index::path(1)), None);
        let mut s = restart(s, &d);
        raise(&mut s, 6);
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
    }
}

#[test]
fn an_index_without_its_file_goes_as_well() {
    let (d, mut s) = two_files();
    raise(&mut s, 6);
    drive(&mut s);
    // The directory is not synced by then.
    while d.bytes(FILE).is_some() {
        assert!(s.step(Worker::Remover));
    }
    drop(s);
    d.settle_removals(|path| path.ends_with(".data"));
    d.crash();
    let index = crate::index::path(1);
    assert!(d.bytes(FILE).is_none() && d.bytes(&index).is_some());
    d.inject(Fault::Remove(0));
    let mut s = d.open(config()).unwrap();
    assert!(d.bytes(&index).is_some());
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    remove(&mut s);
    assert!(d.bytes(&index).is_none());
}

#[test]
fn a_panic_in_a_removal_stops_neither_the_store_nor_the_next_one() {
    let d = Memory::default();
    drop(d.open(config()).unwrap());
    let mut s = Store::open(Device(Arc::new(d.clone())), config(), None, |writer| {
        let waker = std::task::Waker::noop().clone();
        Ok(Box::new(crate::threaded::Threaded::new(writer, waker)?))
    })
    .unwrap();
    let run = |s: &mut Store, op| {
        let ticket = match s.submit(op, NOW).unwrap() {
            Started::Pending(ticket) => ticket,
            Started::Ready(_) => return,
        };
        let begun = std::time::Instant::now();
        loop {
            if let Some(StoreEvent::Complete { ticket: of, result }) = s.poll()
                && of == ticket
            {
                result.unwrap();
                return;
            }
            assert!(begun.elapsed() < Duration::from_secs(5), "it never came");
        }
    };
    run(&mut s, StoreOp::BeginBoot(boot(1)));
    for first in [1, 4, 7, 10, 13] {
        run(&mut s, append(first, first + 2));
        run(&mut s, StoreOp::Flush);
    }
    assert_eq!(parts(&d), [1, 2, 3]);
    d.inject(Fault::RemovePanic);
    // One file goes with each of them. The first is tried again with the last.
    for (through, last) in [(6, 3), (12, 3), (15, 0)] {
        run(&mut s, floor(Trimmed::Through(off(through))));
        if through == 15 {
            s.advance(MonoTime::from_millis(3_600_000), 0);
        }
        let begun = std::time::Instant::now();
        let is_left = |part| parts(&d).contains(&part);
        while through == 12 && is_left(2) || through == 15 && !parts(&d).is_empty() {
            assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", parts(&d));
            s.poll();
        }
        assert_eq!(is_left(3), last == 3);
    }
    assert!(!s.is_halted());
}

#[test]
fn the_file_that_is_written_to_goes_when_the_store_is_full() {
    let (d, mut s) = two_files();
    raise(&mut s, 8);
    remove(&mut s);
    d.set_full(true);
    let mut seconds = 0;
    let mut wait = |s: &mut Store| {
        for _ in 0..3 {
            seconds += 1;
            s.advance(MonoTime::from_millis(seconds * 1_000), 0);
            remove(s);
        }
    };
    wait(&mut s);
    assert_eq!(call(&mut s, append(10, 10)), Err(StoreError::Full));
    // A record in it is still needed.
    assert_eq!(parts(&d), [2]);
    raise(&mut s, 9);
    wait(&mut s);
    assert_eq!(parts(&d), []);
    d.set_full(false);
    wait(&mut s);
    call(&mut s, append(10, 12)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(parts(&d), [3]);
    // With room left there is no hurry.
    raise(&mut s, 12);
    wait(&mut s);
    assert_eq!(parts(&d), [3]);
}

// Not a byte is left on the disk, and a file is still on its way out.
#[test]
fn a_start_without_room_makes_some_of_what_is_given_up() {
    for safe in [true, false] {
        let (d, mut s) = two_files();
        raise(&mut s, 6);
        drive(&mut s);
        if safe {
            // The journal goes on, and so what it said before is on the disk.
            call(&mut s, append(10, 10)).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        assert_eq!(parts(&d), [1, 2]);
        drop(s);
        d.crash();
        d.fill();
        if !safe {
            // Nobody knows whether the last that it said would be there
            // after a power cut. The file is needed if not.
            let error = d.open(config()).err().unwrap();
            assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
            assert_eq!(parts(&d), [1, 2]);
            continue;
        }
        let mut s = d.open(config()).unwrap();
        assert_eq!(parts(&d), [2]);
        let found = &s.startup().epochs[0];
        assert_eq!((found.floor, found.durable), (off(6), off(10)));
        assert!(found.unavailable.is_empty());
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    }
}

// The journal cannot say that a file goes, and so it stays.
#[test]
fn a_file_stays_if_there_is_no_room_to_give_it_up() {
    let (d, mut s) = two_files();
    d.fill();
    raise(&mut s, 6);
    remove(&mut s);
    assert!(s.is_halted());
    assert_eq!(parts(&d), [1, 2]);
    drop(s);
    let error = d.open(config()).err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
    assert_eq!(parts(&d), [1, 2]);
}

#[test]
fn a_copy_of_what_is_trimmed_meanwhile_is_not_written() {
    let (d, mut s) = two_files();
    // The journal is busy, and the copy waits for its turn.
    s.submit(fence(), NOW).unwrap();
    let key = EpochKey {
        shard: ShardId(0),
        epoch: Epoch::new(2).unwrap(),
        ..member().key
    };
    let mut copy = install::page(1, 3, None);
    copy.key = key;
    copy.records = (1..=3).map(|n| Rig::record(key, n)).collect();
    let Ok(Started::Pending(ticket)) = s.submit(StoreOp::Install(copy), NOW) else {
        panic!()
    };
    let trimmed = StoreOp::SetFloors {
        applied: Slot(10_000),
        floors: vec![Floor {
            key,
            trimmed: Trimmed::Through(off(3)),
        }],
    };
    s.submit(trimmed, NOW).unwrap();
    let written = damage::written(&d).len();
    let events = drive(&mut s);
    let result = events.into_iter().find_map(|event| match event {
        StoreEvent::Complete { ticket: of, result } if of == ticket => Some(result),
        _ => None,
    });
    assert_eq!(result, Some(Err(StoreError::Trimmed { floor: off(3) })));
    let blocks = damage::written(&d);
    assert!(blocks.len() <= written, "{}", blocks.len());
}

#[test]
fn how_far_all_is_trimmed_is_on_record_as_the_holes_are() {
    let (d, s) = two_files();
    let blocks = damage::written(&d);
    for block in [&blocks[0], &blocks[2]] {
        d.corrupt(&block.path, block.chunks[0].0 + 6, 0x80).unwrap();
    }
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!(found.durable, off(0));
    assert!(!found.unavailable.is_empty());
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(parts(&d), []);
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!(
        (found.floor, found.durable, found.clean),
        (off(9), off(9), false)
    );
    assert!(found.unavailable.is_empty());
    let said = report(&mut s);
    assert_eq!(
        (said.tail, said.retained_bytes, said.clean),
        (off(9), 0, false)
    );
    assert_eq!(said.committed, off(9));
}

#[test]
fn a_file_stays_until_the_last_reader_is_through_with_it() {
    let (d, mut s) = two_files();
    let Ok(Started::Pending(_)) = s.submit(install::copy(1, 6), NOW) else {
        panic!()
    };
    raise(&mut s, 6);
    for _ in 0..20 {
        s.step(Worker::Flusher);
        s.step(Worker::Remover);
        assert_eq!(s.poll(), None);
    }
    assert_eq!(parts(&d), [1, 2]);
    while s.step(Worker::Cold(0)) {}
    let Some(StoreEvent::Complete { result: Ok(_), .. }) = s.poll() else {
        panic!()
    };
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
}

// Records from the first on, to a later epoch of the same shard.
fn append_to(epoch: u32, last: u64) -> Append {
    let StoreOp::Append(mut append) = append(1, last) else {
        unreachable!()
    };
    append.member.key.epoch = Epoch::new(epoch).unwrap();
    let key = append.member.key;
    append.records = (1..=last).map(|n| Rig::record(key, n)).collect();
    append
}

// A reader holds the first file until the epoch is trimmed whole.
fn held_up() -> (Memory, Store) {
    let (d, mut s) = two_files();
    let held = s.submit(install::copy(1, 6), NOW);
    assert!(matches!(held, Ok(Started::Pending(_))));
    (d, s)
}

#[test]
fn an_epoch_with_records_to_write_is_not_forgotten_before_they_are() {
    // They were committed or not, and the floor can be past them.
    for through in [0, 9, 10, 11] {
        for flushing in [false, true] {
            let (d, mut s) = held_up();
            s.submit(append(10, 11), NOW).unwrap();
            if flushing {
                s.submit(StoreOp::Flush, NOW).unwrap();
            }
            raise(&mut s, through);
            call(&mut s, floor(Trimmed::Whole)).unwrap();
            remove(&mut s);
            assert_eq!(parts(&d), [2], "{through} {flushing}");
            call(&mut s, StoreOp::Flush).unwrap();
            s.advance(MonoTime::from_millis(3_600_000), 0);
            remove(&mut s);
            assert_eq!(parts(&d), []);
            assert_eq!(call(&mut s, StoreOp::Shutdown), Ok(StoreReply::Done));
            let s = restart(s, &d);
            assert_eq!(s.startup().epochs, []);
        }
    }
}

#[test]
fn an_epoch_does_not_rest_while_records_are_on_their_way() {
    let (d, mut s) = held_up();
    s.submit(append(10, 11), NOW).unwrap();
    // The next epoch keeps the file that both are written to, so that the
    // floor stays off the record.
    s.submit(StoreOp::Append(append_to(2, 1)), NOW).unwrap();
    s.submit(StoreOp::Flush, NOW).unwrap();
    // No floor makes the records durable that were accepted.
    raise(&mut s, 11);
    s.advance(MonoTime::from_millis(60_000), 0);
    d.inject(Fault::Tear(0));
    while s.step(Worker::Flusher) {
        while s.poll().is_some() {}
    }
    let s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!((found.floor, found.durable), (off(0), off(9)));
    assert!(!found.clean, "{found:?}");
}

// Two files have something of it, and only the first of them goes.
#[test]
fn an_epoch_can_be_forgotten_while_a_file_still_has_its_blocks() {
    for copied in [false, true] {
        let d = Memory::default();
        let trace = Trace::default();
        let mut s = d.open_traced(config(), &trace).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        for first in [1, 4, 7] {
            let copy = StoreOp::Install(install::page(first, first + 2, None));
            let op = if copied {
                copy
            } else {
                append(first, first + 2)
            };
            call(&mut s, op).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        let said = |trace: &Trace| {
            let events = trace.take().into_iter();
            let written = events.filter(|event| event.io.operation == Operation::WriteMeta);
            let kinds = written.flat_map(|event| event.io.entries);
            kinds.collect::<Vec<_>>()
        };
        said(&trace);
        call(&mut s, floor(Trimmed::Whole)).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
        assert_eq!(said(&trace), [JournalKind::Dropped]);
        let reopen = |s: Store| {
            drop(s);
            d.crash();
            let s = d.open_traced(config(), &trace).unwrap();
            assert_eq!(s.startup().epochs, []);
            assert_eq!(s.startup().copies, []);
            s
        };
        // Once a start has made sure that a file is gone, nobody looks for
        // it any more.
        let s = reopen(s);
        assert!(said(&trace).contains(&JournalKind::Removed));
        let mut s = reopen(s);
        let events = trace.take();
        assert!(
            events
                .iter()
                .all(|event| event.io.operation != Operation::Remove)
        );
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), []);
        said(&trace);

        // A store that goes on running says so with the next one.
        let next = Member {
            key: EpochKey {
                epoch: Epoch::FIRST.next().unwrap(),
                ..member().key
            },
            replica: boot(21),
            sequencer: boot(21),
        };
        let StoreOp::Append(mut append) = append(1, 1) else {
            unreachable!()
        };
        append.member = next;
        append.records = vec![Rig::record(next.key, 1)];
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        s.advance(MonoTime::from_millis(3_600_000), 0);
        let floors = vec![Floor {
            key: next.key,
            trimmed: Trimmed::Through(off(1)),
        }];
        let applied = Slot(10_001);
        call(&mut s, StoreOp::SetFloors { applied, floors }).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), []);
        let last = said(&trace);
        assert_eq!(
            last[last.len() - 2..],
            [JournalKind::Removed, JournalKind::Dropped]
        );
        drop(s);
        let journal = Journal::recover(&Device(Arc::new(d)), 4_096).unwrap();
        assert!(journal.state.copies.is_empty());
    }
}

#[test]
fn a_hole_in_what_is_trimmed_whole_holds_no_file() {
    let (d, s) = two_files();
    d.corrupt(FILE, 0, 0x80).unwrap();
    let mut s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].unavailable, [range(1, 3)]);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

#[test]
fn the_last_file_goes_when_it_is_old_though_nobody_writes() {
    let (d, mut s) = two_files();
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    s.advance(MonoTime::from_millis(3_599_999), 0);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    // The writer looks once a second, whatever else there is to do.
    s.advance(MonoTime::from_millis(3_600_999), 0);
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

#[test]
fn no_file_goes_if_the_journal_cannot_say_so() {
    for fault in [Fault::MetaSync, Fault::MetaTear(5)] {
        let (d, mut s) = two_files();
        d.inject(fault);
        raise(&mut s, 6);
        remove(&mut s);
        assert!(s.is_halted());
        assert_eq!(parts(&d), [1, 2]);

        let mut s = restart(s, &d);
        let found = &s.startup().epochs[0];
        assert_eq!((found.floor, found.durable), (off(0), off(9)));
        assert!(found.unavailable.is_empty());
        raise(&mut s, 6);
        remove(&mut s);
        assert_eq!(parts(&d), [2]);
    }
}
