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

fn parts(d: &Memory) -> Vec<u64> {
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
struct Rig {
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

    fn record(key: EpochKey, n: u64) -> Record {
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
fn two_files() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

fn remove(s: &mut Store) {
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
fn a_file_that_cannot_be_removed_goes_with_the_next_start_that_can() {
    let (d, mut s) = two_files();
    d.inject(Fault::Remove);
    raise(&mut s, 6);
    remove(&mut s);
    // The others are not held up by it.
    assert_eq!(parts(&d), [1, 2]);
    s.advance(MonoTime::from_millis(3_600_000), 0);
    raise(&mut s, 9);
    remove(&mut s);
    assert_eq!(parts(&d), [1]);

    // Nothing depends on what it has. If a start cannot remove it either,
    // that store tries again as soon as it runs.
    let mut s = restart(s, &d);
    assert_eq!(parts(&d), []);
    remove(&mut s);
    let (d, mut s) = two_files();
    d.inject(Fault::Remove);
    raise(&mut s, 6);
    remove(&mut s);
    drop(s);
    d.corrupt(FILE, 0, 0x80).unwrap();
    d.inject(Fault::Remove);
    let mut s = d.open(config()).unwrap();
    assert_eq!(parts(&d), [1, 2]);
    let found = &s.startup().epochs[0];
    assert_eq!((found.floor, found.durable), (off(6), off(9)));
    assert!(found.beyond.is_empty() && found.unavailable.is_empty());
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
}

#[test]
fn a_file_with_a_header_that_does_not_read_stays_while_anything_is_missing() {
    let (d, mut s) = two_files();
    call(&mut s, fence()).unwrap();
    // A later file of the member has a hole, and the first one a block that
    // could be anything.
    let blocks = damage::written(&d);
    for block in [&blocks[0], &blocks[2]] {
        d.corrupt(&block.path, block.at, 0x80).unwrap();
    }
    let mut s = restart(s, &d);
    assert_eq!(
        s.startup().epochs[0].unavailable,
        [range(1, 3), range(7, 9)]
    );
    // The epoch is not clean, so nobody knows how far it went here.
    for through in [8, 9] {
        raise(&mut s, through);
        remove(&mut s);
        assert_eq!(parts(&d), [1, 2]);
    }
    let usage = s.pin_usage();
    assert_eq!(usage.unreadable_bytes, usage.allocated_bytes);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
    assert_eq!(s.pin_usage().unreadable_bytes, 0);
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

// The second file has two copies, made when the originals failed to read once.
// Those are good again when the store starts, and the header of the first copy
// does not read.
fn unreadable_copy() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, StoreOp::Shutdown).unwrap();
    let mut s = restart(s, &d);
    call(&mut s, fence()).unwrap();
    for (at, first) in [(4096, 4), (0, 1)] {
        d.inject(Fault::ReadError(at));
        let copy = install::page(first, first + 2, Some(member()));
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    d.corrupt(&partition::data_path(2), 0, 0x80).unwrap();
    let mut s = restart(s, &d);
    let found = &s.startup().epochs[0];
    assert_eq!((found.durable, found.clean), (off(6), true));
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

#[test]
fn a_file_that_nobody_can_make_out_stays_once_its_records_can_be_the_last() {
    let (d, mut s) = unreadable_copy();
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1]);

    let (d, mut s) = unreadable_copy();
    let original = &damage::written(&d)[1];
    let at = original.chunks[0].0 + 6;
    d.corrupt(&original.path, at, 1).unwrap();
    assert!(call(&mut s, verify(4, 6)).is_err());
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), []);
}

// A file with two copies of what others wrote, and one after it. Only the
// first copy is trimmed, and a start cannot make out the second.
fn misread_copy() -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        let copy = install::page(first, first + 2, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
    }
    assert_eq!(parts(&d), [1, 2]);
    misread(&d);
    let mut s = restart(s, &d);
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    (d, s)
}

// The header of the second block of the first file, or as it was again.
fn misread(d: &Memory) {
    d.corrupt(FILE, 4096, 0x80).unwrap();
}

#[test]
fn a_copy_that_one_start_cannot_make_out_is_there_for_the_next() {
    let (d, s) = misread_copy();
    let there = |s: &Store| {
        s.startup()
            .copies
            .iter()
            .map(|c| c.range)
            .collect::<Vec<_>>()
    };
    assert_eq!(there(&s), [range(1, 3), range(7, 9)]);
    let usage = s.pin_usage();
    assert!(0 < usage.unreadable_bytes && usage.unreadable_bytes < usage.allocated_bytes);
    misread(&d);
    let mut s = restart(s, &d);
    assert_eq!(there(&s), [range(1, 9)]);
    assert_eq!(s.pin_usage().unreadable_bytes, 0);
    assert!(call(&mut s, verify(4, 9)).is_ok());

    // It is on record also if the journal was replaced since.
    misread(&d);
    drop(s);
    d.crash();
    let small = Config {
        checkpoint_bytes: 1,
        ..config()
    };
    let mut s = d.open(small).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(100))).unwrap();
    let mut s = restart(s, &d);
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1, 2]);
    // Trimmed, it is not missing.
    raise(&mut s, 6);
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
}

#[test]
fn a_file_that_nobody_can_make_out_goes_once_its_copy_was_made_again() {
    let (d, mut s) = misread_copy();
    for (first, last, left) in [(4, 5, vec![1, 2, 3]), (6, 6, vec![2, 3])] {
        let copy = install::page(first, last, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
        remove(&mut s);
        assert_eq!(parts(&d), left);
    }
}

// The second copy was made twice, the first time in the file that nobody can
// make out now. Returns where the good one is.
fn copied_twice() -> (Memory, Store, damage::Written) {
    let d = Memory::default();
    let mut s = running(&d);
    let mut copy = |first, last| {
        let copy = install::page(first, last, None);
        call(&mut s, StoreOp::Install(copy)).unwrap();
    };
    copy(1, 3);
    copy(4, 6);
    d.inject(Fault::ReadError(4096));
    copy(4, 6);
    let new = damage::written(&d).pop().unwrap();
    assert_eq!(new.path, partition::data_path(2));
    misread(&d);
    let s = restart(s, &d);
    (d, s, new)
}

fn left_above(d: &Memory, s: &mut Store, floor: u64) -> Vec<u64> {
    raise(s, floor);
    remove(s);
    parts(d)
}

#[test]
fn a_copy_that_goes_bad_can_have_its_like_in_a_file_that_nobody_can_make_out() {
    let (d, mut s, _) = copied_twice();
    assert_eq!(left_above(&d, &mut s, 3), [2]);

    let (d, mut s, new) = copied_twice();
    d.corrupt(&new.path, new.chunks[0].0 + 6, 1).unwrap();
    assert!(call(&mut s, verify(4, 6)).is_err());
    assert_eq!(left_above(&d, &mut s, 3), [1, 2]);

    // An error that passes, as the next check finds.
    let (d, mut s, _) = copied_twice();
    d.inject(Fault::ReadError(0));
    assert!(call(&mut s, verify(4, 6)).is_err());
    assert_eq!(left_above(&d, &mut s, 3), [1, 2]);
    call(&mut s, verify(4, 6)).unwrap();
    assert_eq!(left_above(&d, &mut s, 3), [2]);
}

#[test]
fn an_install_that_relies_on_what_goes_bad_finds_nothing_again() {
    let mut relied = 0;
    for steps in 0..12 {
        let (d, mut s, new) = copied_twice();
        let copy = StoreOp::Install(install::page(4, 7, None));
        let Ok(Started::Pending(copy)) = s.submit(copy, NOW) else {
            panic!()
        };
        for _ in 0..steps {
            s.step(Worker::Flusher);
        }
        d.corrupt(&new.path, 0, 0x80).unwrap();
        assert!(matches!(
            s.submit(verify(4, 6), NOW),
            Ok(Started::Pending(_))
        ));
        while s.step(Worker::Cold(0)) {}
        let copied = drive(&mut s).into_iter().find_map(|event| match event {
            StoreEvent::Complete { ticket, result } if ticket == copy => Some(result),
            _ => None,
        });
        let fails = copied.unwrap().is_err();
        relied += u32::from(fails);
        let left = left_above(&d, &mut s, 3);
        assert_eq!(left.contains(&1), fails, "{left:?}");
    }
    assert!(relied > 5);
}

// The records are on the disk, and the journal could not say so any more.
#[test]
fn what_no_journal_tells_of_can_be_in_a_file_that_nobody_can_make_out() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(4, 6)).unwrap();
    d.inject(Fault::MetaSync);
    assert!(call(&mut s, StoreOp::Flush).is_err());
    drop(s);
    d.crash();
    d.inject(Fault::ReadError(4096));
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    let found = &s.startup().epochs[0];
    assert_eq!((found.durable, found.unavailable.len()), (off(3), 0));
    raise(&mut s, 3);
    remove(&mut s);
    assert_eq!(parts(&d), [1]);
    let s = restart(s, &d);
    assert_eq!(s.startup().epochs[0].durable, off(6));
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

#[test]
fn an_epoch_with_records_to_write_is_not_forgotten_before_they_are() {
    let (d, mut s) = two_files();
    // They were never committed, and the epoch ended without them.
    s.submit(append(10, 11), NOW).unwrap();
    call(&mut s, floor(Trimmed::Whole)).unwrap();
    remove(&mut s);
    assert_eq!(parts(&d), [2]);
    call(&mut s, StoreOp::Flush).unwrap();
    s.advance(MonoTime::from_millis(3_600_000), 0);
    remove(&mut s);
    assert_eq!(parts(&d), []);
    assert_eq!(call(&mut s, StoreOp::Shutdown), Ok(StoreReply::Done));
    let s = restart(s, &d);
    assert_eq!(s.startup().epochs, []);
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
