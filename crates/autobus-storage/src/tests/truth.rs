//! What a store says of its epochs, beside what its disk has.
use super::damage::{Dice, written};
use super::pages::queue_of;
use super::schedules::SHARDS;
use super::*;
use crate::io::{AlignedBuf, Backend, Reads};
use std::collections::BTreeSet;
use std::time::Duration;

fn record_of(key: EpochKey, n: u64) -> Record {
    Record::new(RecordFields {
        position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
        queue: queue_of(key.shard.0, n.is_multiple_of(3)),
        timestamp_ms: n * 10,
        headers: Bytes::new(),
        payload: Bytes::from(vec![n as u8; 20 + n as usize % 90]),
        msg_id: n.is_multiple_of(4).then(|| Bytes::from(format!("id-{n}"))),
    })
}

fn each(ranges: &[OffsetRange]) -> BTreeSet<u64> {
    let all = ranges
        .iter()
        .flat_map(|of| of.first().get()..=of.last().get());
    all.collect()
}

// An epoch as far as it can be known without a look at the disk.
struct Known {
    member: Member,
    // The last record that the store took, and that it called durable.
    accepted: u64,
    durable: u64,
    // What it was told is trimmed.
    floor: u64,
    fenced: bool,
    // A flush failed with records of it.
    failed: bool,
    // It was closed with all that it had, or still can be.
    whole: bool,
    // What the store has called damaged since it started, and whether it said
    // that the epoch is not clean.
    lacks: BTreeSet<u64>,
    unclean: bool,
    // What the registry makes of the reports.
    evidence: MemberEvidence,
}

struct Rig {
    cfg: Config,
    d: Memory,
    s: Store,
    now: MonoTime,
    dice: Dice,
    boot: u64,
    slot: u64,
    epochs: BTreeMap<EpochKey, Known>,
    // The last epoch of each shard, which only this boot can have open.
    open: BTreeMap<u32, EpochKey>,
    last: u32,
    // What was ever damaged, on any block.
    hurt: BTreeSet<(EpochKey, u64)>,
    // What went bad in one block since the start and is good in an earlier
    // one. The store finds that again when it starts, and not before.
    hidden: BTreeSet<(EpochKey, u64)>,
    // What the store said last that it lacks.
    gone: BTreeMap<EpochKey, BTreeSet<u64>>,
    seen: BTreeMap<&'static str, u32>,
}

impl Rig {
    fn new(seed: u64) -> Self {
        let cfg = Config {
            shards: SHARDS,
            // Some of them keep in memory what they wrote.
            tail_bytes: [0, 2_000][(seed % 2) as usize],
            partition_bytes: [8_192, 32_768][(seed / 2 % 2) as usize],
            ..config()
        };
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        super::call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        Self {
            cfg,
            d,
            s,
            now: NOW,
            dice: Dice(seed),
            boot: 1,
            slot: 100,
            epochs: BTreeMap::new(),
            open: BTreeMap::new(),
            last: 0,
            hurt: BTreeSet::new(),
            hidden: BTreeSet::new(),
            gone: BTreeMap::new(),
            seen: BTreeMap::new(),
        }
    }

    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.dice.roll(n) == 0
    }

    // What of each epoch the disk gives back.
    fn disk(&self) -> BTreeMap<EpochKey, BTreeSet<u64>> {
        let mut good: BTreeMap<EpochKey, BTreeSet<u64>> = BTreeMap::new();
        for of in written(&self.d) {
            let bytes = &self.d.bytes(&of.path).unwrap()[of.at..][..of.len];
            let address = block::header(home(), bytes).unwrap().address;
            let Ok(decoded) = block::decode(home(), bytes, address) else {
                continue;
            };
            for (key, record) in decoded.records {
                let n = record.position().offset().get();
                assert_eq!(record, record_of(key, n));
                good.entry(key).or_default().insert(n);
            }
        }
        good
    }

    fn good(&self, key: EpochKey) -> BTreeSet<u64> {
        self.disk().remove(&key).unwrap_or_default()
    }

    // Whether the store has no excuse to miss it: one that was never called
    // durable can be left from a flush that failed.
    fn has_to_be_here(&self, key: EpochKey) -> BTreeSet<u64> {
        let durable = self.epochs[&key].durable;
        let mut good = self.good(key);
        good.retain(|n| *n <= durable && !self.hidden.contains(&(key, *n)));
        good
    }

    fn call(&mut self, op: StoreOp) -> Result<StoreReply, StoreError> {
        let started = self.s.submit(op, self.now);
        let mut answer = None;
        let mut told = Vec::new();
        for event in drive(&mut self.s) {
            match event {
                StoreEvent::Complete { ticket, result } => {
                    if started == Ok(Started::Pending(ticket)) {
                        answer = Some(result);
                    }
                }
                StoreEvent::Durable { member, through } => {
                    let known = self.epochs.get_mut(&member.key).unwrap();
                    assert!(through.get() <= known.accepted);
                    known.durable = known.durable.max(through.get());
                }
                StoreEvent::Fault { key, .. } => {
                    self.epochs.get_mut(&key).unwrap().failed = true;
                }
                StoreEvent::Capacity { .. } => {}
                StoreEvent::Damage { key } => told.push(key),
                StoreEvent::Halted => panic!("halted"),
            }
        }
        self.look_what_lacks(&told);
        match started? {
            Started::Ready(reply) => Ok(reply),
            Started::Pending(_) => answer.unwrap(),
        }
    }

    // The store tells of each piece of damage once, and of nothing else, and
    // what it lacks is that.
    fn look_what_lacks(&mut self, told: &[EpochKey]) {
        for (key, known) in &self.epochs {
            // A store that has just started can know of a lower floor.
            let above = |of: BTreeSet<u64>| of.into_iter().filter(|n| *n > known.floor);
            let gone: BTreeSet<u64> = above(each(&self.s.lacks(*key, &[]))).collect();
            let before = self.gone.remove(key).unwrap_or_default();
            let before: BTreeSet<u64> = above(before).collect();
            assert!(before.is_subset(&gone), "{key}: {gone:?} of {before:?}");
            let news = gone.len() - before.len();
            let times = told.iter().filter(|of| *of == key).count();
            let is_right = (times == 0) == (news == 0) && times <= news;
            assert!(is_right, "{key}: {times} for {gone:?} after {before:?}");
            if news > 0 {
                assert!(gone.is_disjoint(&self.has_to_be_here(*key)), "{key}");
            }
            // Of what it is asked for it says no more than that, unless it
            // never got to the disk, and never will.
            let asked = OffsetRange::after(Offset::ZERO, off(known.accepted));
            let lacks = above(each(&self.s.lacks(*key, asked.as_slice())));
            let mut lacks: BTreeSet<u64> = lacks.collect();
            let is_over = known.failed || known.member.replica != boot(self.boot);
            let is_known = |n: &u64| !is_over || *n <= known.durable;
            lacks.retain(is_known);
            let named: BTreeSet<u64> = gone.iter().copied().filter(is_known).collect();
            assert_eq!(lacks, named, "{key}");
            self.gone.insert(*key, gone);
        }
        let unknown = blocks::key_of(7, 1);
        assert_eq!(self.s.lacks(unknown, &[range(2, 5)]), [range(2, 5)]);
        if !told.is_empty() {
            self.note("tells of damage");
        }
    }

    fn any(&mut self) -> Option<EpochKey> {
        let at = self.dice.roll(self.epochs.len().max(1) as u64) as usize;
        self.epochs.keys().nth(at).copied()
    }

    // The one that takes records now, mostly.
    fn current(&mut self) -> EpochKey {
        let shard = self.dice.roll(2) as u32;
        if let Some(key) = self.open.get(&shard) {
            return *key;
        }
        self.last += 1;
        let key = blocks::key_of(shard, self.last);
        let member = Member {
            key,
            sequencer: boot(self.boot),
            replica: boot(self.boot),
        };
        let known = Known {
            member,
            accepted: 0,
            durable: 0,
            floor: 0,
            fenced: false,
            failed: false,
            whole: true,
            lacks: BTreeSet::new(),
            unclean: false,
            evidence: MemberEvidence::default(),
        };
        self.epochs.insert(key, known);
        self.open.insert(shard, key);
        key
    }

    // Damage is no reason to refuse anything, and neither is it if the store
    // has to compare a repeat with what is damaged.
    fn append(&mut self) {
        let key = self.current();
        let known = &self.epochs[&key];
        let (member, floor, accepted) = (known.member, known.floor, known.accepted);
        let repeated = match self.dice.roll(3) {
            0 => self.dice.roll(accepted - floor + 1),
            _ => 0,
        };
        let first = accepted - repeated + 1;
        let last = first + self.dice.roll(5 + repeated);
        let op = StoreOp::Append(Append {
            member,
            required_slot: Slot(12),
            committed: off(floor),
            records: (first..=last).map(|n| record_of(key, n)).collect(),
        });
        let result = match self.call(op.clone()) {
            Err(StoreError::Busy) => {
                self.flush();
                self.call(op)
            }
            other => other,
        };
        let known = self.epochs.get_mut(&key).unwrap();
        match result {
            Ok(StoreReply::Stored { tail }) => {
                assert!(!known.fenced);
                known.accepted = accepted.max(last);
                assert_eq!(tail, off(known.accepted));
                if !known.lacks.is_empty() {
                    self.note("goes on over damage");
                }
                if (first..=last).any(|n| self.epochs[&key].lacks.contains(&n)) {
                    self.note("repeats what is damaged");
                }
            }
            Err(StoreError::Fenced) => assert!(known.fenced),
            Err(error) => {
                assert!(known.failed, "{error:?} without a failure");
                assert!(matches!(error, StoreError::Dirty | StoreError::Io));
            }
            other => panic!("{other:?}"),
        }
    }

    // All that was taken is durable after that, whatever else is damaged.
    fn flush(&mut self) {
        assert_eq!(self.call(StoreOp::Flush), Ok(StoreReply::Done));
        for key in self.open.values() {
            let known = &self.epochs[key];
            assert!(known.failed || known.durable == known.accepted, "{key}");
        }
    }

    // What one epoch has in memory outlives the failure of another one.
    fn fail(&mut self) {
        // Mostly something of what is open is known to be damaged by then.
        for _ in 0..3 {
            self.append();
            self.append();
            self.flush();
            self.damage();
            self.read();
            self.read();
        }
        let failed = |rig: &Self| rig.epochs.values().filter(|of| of.failed).count();
        let before = failed(self);
        self.append();
        self.d.inject(Fault::DataSync);
        let flush = self.s.submit(StoreOp::Flush, self.now);
        self.append();
        if flush == Ok(Started::Ready(StoreReply::Done)) {
            self.d.disarm();
        }
        self.flush_anyhow();
        self.d.disarm();
        if failed(self) > before {
            self.note("a flush failed");
            let current = self.open.values().map(|key| &self.epochs[key]);
            if current.clone().any(|of| !of.failed && !of.lacks.is_empty()) {
                self.note("a damaged epoch outlives it");
            }
        }
        self.flush();
        // These take no more.
        let over = |key: &EpochKey| self.epochs[key].failed;
        let over: Vec<_> = self.open.values().copied().filter(over).collect();
        for key in over {
            if self.dice.roll(2) == 0 {
                self.seal(key);
            }
        }
    }

    fn flush_anyhow(&mut self) {
        let done = self.call(StoreOp::Flush);
        assert!(matches!(done, Ok(StoreReply::Done) | Err(StoreError::Io)));
    }

    fn damage(&mut self) {
        let mut blocks = written(&self.d);
        if blocks.is_empty() {
            return;
        }
        // Mostly in epochs that are open.
        let among = match self.dice.roll(3) {
            0 => blocks.len(),
            _ => blocks.len().min(3),
        };
        let of = blocks.swap_remove(blocks.len() - 1 - self.dice.roll(among as u64) as usize);
        let chunk = self.dice.roll(of.chunks.len() as u64) as usize;
        let whole = self.one_in(3);
        let at = if whole { of.at } else { of.chunks[chunk].0 + 8 };
        // Another bit each time, so that nothing is made good again.
        if self.d.bytes(&of.path).unwrap()[at] & 0x80 != 0 {
            return;
        }
        self.d.corrupt(&of.path, at, 0x80).unwrap();
        let (disk, nothing) = (self.disk(), BTreeSet::new());
        let hit = of.chunks.iter().zip(&of.keys).enumerate();
        for (_, ((_, offsets), key)) in hit.filter(|(i, _)| whole || *i == chunk) {
            let good = disk.get(key).unwrap_or(&nothing);
            for n in offsets {
                self.hurt.insert((*key, *n));
                if good.contains(n) {
                    self.hidden.insert((*key, *n));
                    self.note("an earlier block has it");
                }
            }
        }
    }

    // One bad read is no damage.
    fn glitch(&mut self) {
        let at = self.dice.roll(8 * 4096);
        self.d.inject(match self.dice.roll(2) {
            0 => Fault::ReadGlitch(at),
            _ => Fault::ReadFlip(at),
        });
    }

    fn lost(&mut self, key: EpochKey, named: OffsetRange) {
        let here = self.has_to_be_here(key);
        let known = self.epochs.get_mut(&key).unwrap();
        for n in each(&[named]) {
            assert!(!here.contains(&n), "{n} of {key} is here");
            assert!(n > known.floor);
            if n <= known.durable {
                known.lacks.insert(n);
            }
        }
    }

    fn read(&mut self) {
        let open = self.open.get(&(self.dice.roll(2) as u32)).copied();
        let Some(key) = open.or_else(|| self.any()) else {
            return;
        };
        let known = &self.epochs[&key];
        let (floor, accepted) = (known.floor, known.accepted);
        if accepted == floor {
            return;
        }
        let first = floor + 1 + self.dice.roll(accepted - floor);
        let glitches = self.one_in(2);
        if glitches {
            self.glitch();
        }
        let page = self.call(StoreOp::Read(ReadOp {
            key,
            after: off(first - 1),
            select: Select::Copy,
            deadline: self.now + Duration::from_secs(60),
            ..read(accepted)
        }));
        if glitches && !self.d.is_armed() {
            self.note("a read failed once");
        }
        self.d.disarm();
        match page {
            Ok(StoreReply::Page(page)) => {
                let through = page.scanned_through.get();
                let expected = (first..=through).map(|n| record_of(key, n)).collect();
                assert_eq!(page.items, ReadItems::Records(expected));
                let lacks = through < accepted && self.has_to_be_here(key).contains(&(through + 1));
                assert!(!lacks, "{} of {key} is here", through + 1);
            }
            Err(StoreError::Corrupt(named) | StoreError::Unavailable(named)) => {
                assert!(named.contains(off(first)));
                self.lost(key, named);
            }
            other => panic!("{other:?}"),
        }
    }

    // The floor of a shard is in one epoch, and nothing is left of those
    // before it.
    fn trim(&mut self) {
        let Some(key) = self.any() else { return };
        let known = &self.epochs[&key];
        let floor = known.floor + self.dice.roll(known.durable - known.floor + 1);
        self.epochs
            .retain(|of, _| of.shard != key.shard || of.epoch >= key.epoch);
        let known = self.epochs.get_mut(&key).unwrap();
        known.floor = floor;
        known.lacks.retain(|n| *n > floor);
        self.tell(key);
        let before = written(&self.d).len();
        for _ in 0..self.dice.roll(4) {
            self.s.step(Worker::Remover);
            assert_eq!(self.s.poll(), None);
        }
        if written(&self.d).len() < before {
            self.note("a file went");
        }
        // Nothing went that is still needed.
        let disk = self.disk();
        for (key, known) in &self.epochs {
            for n in known.floor + 1..=known.durable {
                let there = disk.get(key).is_some_and(|good| good.contains(&n));
                assert!(there || self.hurt.contains(&(*key, n)), "{n} of {key}");
            }
        }
    }

    fn tell(&mut self, key: EpochKey) {
        self.slot += 1;
        let trimmed = Trimmed::Through(off(self.epochs[&key].floor));
        let told = self.call(StoreOp::SetFloors {
            applied: Slot(self.slot),
            floors: vec![Floor { key, trimmed }],
        });
        assert_eq!(told, Ok(StoreReply::Done));
    }

    fn seal(&mut self, key: EpochKey) -> TailReport {
        let member = self.epochs[&key].member;
        let applied = Slot(self.slot);
        self.call(StoreOp::Fence { member, applied }).unwrap();
        self.epochs.get_mut(&key).unwrap().fenced = true;
        if self.open.get(&key.shard.0) == Some(&key) {
            // Now and then somebody still tries.
            if self.one_in(4) {
                self.append();
            }
            self.open.remove(&key.shard.0);
        }
        let Ok(StoreReply::Sealed(said)) = self.call(StoreOp::Seal { member }) else {
            panic!("no report of {key}")
        };
        self.weigh(key, &said);
        said
    }

    // Holds a report against the disk.
    fn weigh(&mut self, key: EpochKey, said: &TailReport) {
        let good = self.good(key);
        let lost = each(&said.unavailable);
        let here = self.has_to_be_here(key);
        assert!(here.is_disjoint(&lost), "{key}: {said:?} over {here:?}");
        let known = self.epochs.get_mut(&key).unwrap();
        let hurt = self.hurt.range((key, 0)..=(key, u64::MAX));
        let hurt: BTreeSet<u64> = hurt.map(|(_, n)| *n).collect();
        let held = each(&said.held());
        assert_eq!(said.floor, off(known.floor));
        for n in &held {
            // What the store has not looked at since, it cannot know.
            let unknown = hurt.contains(n) && !known.lacks.contains(n);
            assert!(
                good.contains(n) || unknown,
                "{n} of {key} is not here: {said:?}"
            );
            assert!(!known.lacks.contains(n), "{n} of {key}: {said:?}");
        }
        for n in known.floor + 1..=known.durable {
            let words = [&held, &lost].map(|of| of.contains(&n));
            assert_ne!(words[0], words[1], "{n} of {key}: {said:?}");
        }
        assert!(known.lacks.is_subset(&lost), "{:?}: {said:?}", known.lacks);
        let is_whole = said.tail == off(known.accepted) && lost.is_empty();
        assert!(!said.clean || is_whole && !known.failed && !known.unclean);
        // It says so if there is no reason not to.
        let no_reason = known.whole && !known.failed && !known.unclean && hurt.is_empty();
        assert!(said.clean || !no_reason, "{key}: {said:?}");
        let own = (known.floor + 1..=said.tail.get()).map(|n| record_of(key, n));
        let bytes: u64 = own.map(|r| r.encoded_len() as u64).sum();
        assert!(said.retained_bytes >= bytes);
        assert_eq!(said.retained_bytes == 0, bytes == 0);
        let newest = held.last().map_or(0, |n| n * 10);
        assert!(said.newest_ms >= newest && said.newest_ms <= known.accepted * 10);
        assert!(!held.is_empty() || said.newest_ms == 0);
        // The registry takes it, and goes by it if it says more than the last.
        let member = known.member;
        let (key, answered_by) = (member.key, boot(self.boot));
        let answer = SealAnswer {
            fence: FenceReceipt {
                key,
                member: member.replica,
                answered_by,
                applied: Slot(self.slot),
            },
            tail: Some(said.clone()),
        };
        let (floor, proven) = (off(known.floor), off(known.durable));
        let merged = known.evidence.merged(floor, proven, &answer);
        known.evidence = merged.unwrap_or_else(|e| panic!("{e:?} for {key}: {said:?}"));
        // A later word of a boot never has more than an earlier one.
        let on_record = known.evidence.tail.as_ref().unwrap();
        let above = |of: &TailReport| crate::trim::above(floor, &of.held());
        let words = [on_record, said].map(|of| (of.clean, above(of)));
        assert_eq!(words[0], words[1], "{key}: {said:?}");
        known.lacks.extend(&lost);
        known.unclean |= !said.clean;
        let is_new = !lost.is_empty() && known.member.replica == boot(self.boot);
        self.note(match said.clean {
            true => "clean",
            false if is_new => "damage in the boot that wrote it",
            false => "not clean",
        });
    }

    // Has everything read. What the store says after that is the truth.
    fn look_through(&mut self) {
        let by_itself = self.one_in(2);
        if by_itself {
            // It can be at a piece of a file that went since. That takes two
            // steps, and then it goes on when it takes stock again.
            self.check(3);
            self.check(u64::MAX);
            self.note("looked by itself");
        }
        for key in self.epochs.keys().copied().collect::<Vec<_>>() {
            self.seal(key);
            let known = &self.epochs[&key];
            // Behind damage there can be some that nobody was told of.
            let (mut next, end) = (known.floor + 1, known.accepted);
            while !by_itself && next <= end {
                let checked = self.call(StoreOp::Verify {
                    key,
                    decided_at: Slot(35),
                    range: range(next, end),
                });
                match checked {
                    Ok(_) => break,
                    Err(StoreError::Corrupt(named) | StoreError::Unavailable(named)) => {
                        self.lost(key, named);
                        next = named.last().get() + 1;
                    }
                    other => panic!("{other:?}"),
                }
            }
            let said = self.seal(key);
            self.compare(key, &said.held(), &said.unavailable);
        }
    }

    // Lets the store look by itself, for so many pieces.
    fn check(&mut self, most: u64) {
        // It takes stock once a second. From there on it counts for how long
        // nothing was read.
        self.now = self.now + Duration::from_secs(1);
        self.s.advance(self.now, 0);
        self.now = self.now + Duration::from_secs(8 * 24 * 3600);
        self.s.advance(self.now, 0);
        self.flush();
        if self.one_in(2) {
            self.glitch();
        }
        for _ in 0..most {
            let mut told = Vec::new();
            while let Some(event) = self.s.poll() {
                // Nobody has asked for it, so there is nothing to answer.
                let StoreEvent::Damage { key } = event else {
                    panic!("{event:?}")
                };
                told.push(key);
            }
            if !told.is_empty() {
                self.look_what_lacks(&told);
                self.note("tells of what it found by itself");
            }
            if !self.s.step(Worker::Checker) {
                break;
            }
        }
        self.d.disarm();
    }

    fn compare(&self, key: EpochKey, held: &[OffsetRange], lost: &[OffsetRange]) {
        let known = &self.epochs[&key];
        let above = |n: &u64| *n > known.floor;
        let hides = |n: &u64| self.hidden.contains(&(key, *n));
        let mut good = self.good(key);
        good.retain(|n| above(n) && !hides(n));
        let [mut held, mut lost] = [held, lost].map(each);
        held.retain(above);
        lost.retain(above);
        let told = known.floor + 1..=known.durable;
        let gone: BTreeSet<u64> = told.clone().filter(|n| !good.contains(n)).collect();
        let missed: Vec<_> = gone.difference(&lost).filter(|n| !hides(n)).collect();
        assert!(missed.is_empty(), "{missed:?} of {key}: {lost:?}");
        let here: Vec<_> = lost
            .intersection(&good)
            .filter(|n| told.contains(n))
            .collect();
        assert!(here.is_empty(), "{here:?} of {key}: {lost:?}");
        // What a failed flush left behind is found by the next start.
        let is_told = |n: &u64| told.contains(n);
        let missed: Vec<_> = held.difference(&good).filter(|n| !hides(n)).collect();
        assert!(missed.is_empty(), "{missed:?} of {key}: {held:?}");
        let known_lost: BTreeSet<u64> = lost.iter().copied().filter(is_told).collect();
        let lacks = each(&self.s.lacks(key, &[]));
        let lacks: BTreeSet<u64> = lacks.into_iter().filter(is_told).collect();
        assert_eq!(lacks, known_lost, "{key}");
        let there: BTreeSet<u64> = good.iter().copied().filter(is_told).collect();
        assert!(there.is_subset(&held), "{key}: {held:?} of {good:?}");
    }

    // Writes records again, or some that are good, or both, behind all else.
    fn write_again(&mut self) {
        let Some(key) = self.any() else { return };
        let known = &self.epochs[&key];
        let durable = known.durable;
        let Some(last) = written(&self.d).pop().filter(|_| durable > 0) else {
            return;
        };
        let bytes = self.d.bytes(&last.path).unwrap();
        let end = last.at + last.len;
        // Nobody can go on behind a block that does not tell where it ends.
        let newest = self.d.partitions().unwrap().pop().unwrap();
        if bytes.len() != end || last.path != partition::data_path(newest) {
            return;
        }
        let first = 1 + self.dice.roll(durable);
        let through = durable.min(first + self.dice.roll(6));
        let before = self.good(key);
        let address = block::header(home(), &bytes[last.at..]).unwrap().address;
        let address = block::Address {
            seq: address.seq + 1,
            offset: end as u64,
            len: 0,
            ..address
        };
        let records: Vec<_> = (first..=through)
            .map(|n| (key, record_of(key, n)))
            .collect();
        let commits = [(key, off(0))].into();
        let new = block::encode(home(), address, 0, &records, &commits, None, 4096);
        let mut buf = AlignedBuf::new(new.bytes.len(), 4096).unwrap();
        buf.copy_from_slice(&new.bytes);
        self.d.write_at(&last.path, end as u64, buf).1.unwrap();
        self.d.sync_data(&last.path).unwrap();
        let there = (first..=through).filter(|n| before.contains(n)).count() as u64;
        self.note(match there {
            0 => "written again",
            n if n > through - first => "written twice",
            _ => "written again beside what is good",
        });
    }

    fn restart(&mut self) {
        if self.one_in(2) {
            self.look_through();
        }
        let shuts_down = self.one_in(2);
        if shuts_down {
            assert_eq!(self.call(StoreOp::Shutdown), Ok(StoreReply::Done));
        } else if self.one_in(2) {
            // It ends on the way.
            let _ = self.s.submit(StoreOp::Flush, self.now);
            for _ in 0..self.dice.roll(12) {
                self.s.step(Worker::Flusher);
            }
        }
        for key in self.open.values() {
            self.epochs.get_mut(key).unwrap().whole = shuts_down;
        }
        self.open.clear();
        let idle = Memory::default().open(config()).unwrap();
        drop(std::mem::replace(&mut self.s, idle));
        self.d.crash();
        for _ in 0..self.dice.roll(4) {
            self.write_again();
        }
        self.start();
        // It reads the same the next time, whatever was found.
        if self.one_in(4) {
            let idle = Memory::default().open(config()).unwrap();
            drop(std::mem::replace(&mut self.s, idle));
            self.start();
        }
    }

    fn start(&mut self) {
        inspect::foretells(&self.d, self.cfg.clone());
        if self.one_in(2) {
            self.glitch();
        }
        self.s = self.d.open(self.cfg.clone()).unwrap();
        self.d.disarm();
        self.hidden.clear();
        self.gone.clear();
        let found = self.s.startup().epochs.clone();
        for (key, known) in &mut self.epochs {
            let Some(found) = found.iter().find(|of| of.key == *key) else {
                assert_eq!(known.durable, 0, "{key} is forgotten");
                known.accepted = 0;
                continue;
            };
            assert!(found.floor <= off(known.floor));
            // One that rests is closed as well, before the store is.
            let is_whole = known.accepted == known.durable;
            assert!(
                !found.clean || is_whole && !known.failed && !known.unclean,
                "{key}"
            );
            let no_reason = known.whole && !known.failed && !known.unclean;
            let hurt = self.hurt.range((*key, 0)..=(*key, u64::MAX));
            assert!(found.clean || !no_reason || hurt.count() > 0);
            known.unclean |= !found.clean;
            // Now it is on record that they were here.
            known.durable = known.durable.max(found.durable.get());
            known.lacks = each(&found.unavailable);
            known.lacks.retain(|n| *n > known.floor);
        }
        for key in self.epochs.keys() {
            self.gone.insert(*key, each(&self.s.lacks(*key, &[])));
        }
        // Of an epoch that never got to the disk nothing is known.
        self.epochs.retain(|_, known| known.durable > 0);
        for of in &found {
            if self.epochs.contains_key(&of.key) {
                let own = OffsetRange::after(of.floor, of.durable);
                let held: Vec<_> = own.into_iter().chain(of.beyond.iter().copied()).collect();
                self.compare(of.key, &held, &of.unavailable);
            }
        }
        self.boot += 1;
        self.slot += 1;
        self.now = NOW;
        let boot = boot(self.boot);
        self.call(StoreOp::BeginBoot(boot)).unwrap();
        for key in self.epochs.keys().copied().collect::<Vec<_>>() {
            if self.epochs[&key].floor > 0 {
                self.tell(key);
            }
        }
        self.note("started");
    }

    fn wait(&mut self) {
        self.now = self.now + Duration::from_millis(1 + self.dice.roll(90_000));
        self.s.advance(self.now, 0);
        self.flush();
    }
}

fn schedule(seed: u64) -> BTreeMap<&'static str, u32> {
    let mut rig = Rig::new(seed);
    for _ in 0..90 {
        match rig.dice.roll(41) {
            0..=13 => rig.append(),
            14..=18 => rig.flush(),
            19..=23 => rig.damage(),
            24..=30 => rig.read(),
            31..=32 => rig.trim(),
            33..=34 => {
                if let Some(key) = rig.any() {
                    rig.seal(key);
                }
            }
            35 => rig.wait(),
            40 => {
                let most = rig.dice.roll(8);
                rig.check(most);
            }
            36..=37 => rig.fail(),
            _ => rig.restart(),
        }
    }
    rig.look_through();
    rig.restart();
    rig.look_through();
    rig.seen
}

#[test]
fn whatever_a_store_says_of_an_epoch_is_what_its_disk_has() {
    if let Ok(seed) = std::env::var("SEED") {
        for seed in seed.split(',') {
            schedule(seed.parse().unwrap());
        }
        return;
    }
    let run = |first: u64| {
        let mut seen: BTreeMap<&'static str, u32> = BTreeMap::new();
        for seed in (first..=60).step_by(3) {
            let part = std::panic::catch_unwind(|| schedule(seed));
            let part = part.unwrap_or_else(|_| panic!("seed {seed}"));
            for (what, n) in part {
                *seen.entry(what).or_default() += n;
            }
        }
        seen
    };
    let mut seen: BTreeMap<&'static str, u32> = BTreeMap::new();
    std::thread::scope(|scope| {
        let parts: Vec<_> = (1..=3)
            .map(|first| scope.spawn(move || run(first)))
            .collect();
        for part in parts {
            for (what, n) in part.join().unwrap() {
                *seen.entry(what).or_default() += n;
            }
        }
    });
    for what in [
        "goes on over damage",
        "repeats what is damaged",
        "a read failed once",
        "a flush failed",
        "a damaged epoch outlives it",
        "a file went",
        "an earlier block has it",
        "clean",
        "not clean",
        "damage in the boot that wrote it",
        "written again",
        "written twice",
        "written again beside what is good",
        "started",
        "looked by itself",
        "tells of damage",
        "tells of what it found by itself",
    ] {
        let n = seen.get(what).copied().unwrap_or(0);
        assert!(n >= 10, "{what}: {n} of {seen:?}");
    }
}

fn written_through(first: u64, last: u64, s: &mut Store) {
    call(s, append(first, last)).unwrap();
    call(s, StoreOp::Flush).unwrap();
}

fn copy(first: u64, last: u64) -> StoreOp {
    StoreOp::Read(ReadOp {
        after: off(first - 1),
        select: Select::Copy,
        ..read(last)
    })
}

// Puts a block with these records behind all others of the first file.
fn write_behind(d: &Memory, first: u64, last: u64) {
    let of = written(d).pop().unwrap();
    let bytes = d.bytes(&of.path).unwrap();
    let address = block::header(home(), &bytes[of.at..]).unwrap().address;
    let address = block::Address {
        seq: address.seq + 1,
        offset: (of.at + of.len) as u64,
        len: 0,
        ..address
    };
    let records: Vec<_> = (first..=last).map(|n| (member().key, record(n))).collect();
    let commits = [(member().key, off(0))].into();
    let new = block::encode(home(), address, 0, &records, &commits, None, 4096);
    let mut buf = AlignedBuf::new(new.bytes.len(), 4096).unwrap();
    buf.copy_from_slice(&new.bytes);
    d.write_at(&of.path, address.offset, buf).1.unwrap();
    d.sync_data(&of.path).unwrap();
}

#[test]
fn an_open_epoch_goes_on_over_damage_and_names_it_at_the_end() {
    let d = Memory::default();
    let mut s = running(&d);
    written_through(1, 3, &mut s);
    written_through(4, 6, &mut s);
    damage::ruin(&d, &written(&d)[1]);
    let lost = Err(StoreError::Corrupt(range(4, 6)));
    assert_eq!(call(&mut s, copy(4, 6)), lost);
    // It takes more, and tells how far that is durable.
    call(&mut s, append(7, 8)).unwrap();
    s.submit(StoreOp::Flush, NOW).unwrap();
    let through = drive(&mut s).into_iter().find_map(|event| match event {
        StoreEvent::Durable { through, .. } => Some(through),
        _ => None,
    });
    assert_eq!(through, Some(off(8)));
    // What is damaged contradicts no repeat, and what is good still can.
    let stored = |tail| Ok(StoreReply::Stored { tail: off(tail) });
    assert_eq!(call(&mut s, append(2, 9)), stored(9));
    assert_eq!(call(&mut s, append(4, 5)), stored(9));
    let StoreOp::Append(mut other) = append(5, 7) else {
        unreachable!()
    };
    other.records[2] = {
        let r = record(7);
        Record::new(RecordFields {
            position: r.position(),
            queue: r.queue().clone(),
            timestamp_ms: r.timestamp_ms(),
            headers: Bytes::new(),
            payload: Bytes::from_static(b"another"),
            msg_id: None,
        })
    };
    let conflict = Err(StoreError::Conflict);
    assert_eq!(call(&mut s, StoreOp::Append(other)), conflict);
    let live = report(&mut s);
    assert_eq!((live.clean, live.tail), (false, off(3)));
    assert_eq!(live.beyond, [range(7, 9)]);
    assert_eq!(live.unavailable, [range(4, 6)]);
    // The next start finds the same, and the right size.
    let mut s = restart(s, &d);
    let found = report(&mut s);
    let bytes = (1..=3).map(|n| record(n).encoded_len() as u64).sum();
    assert!(found.retained_bytes == bytes && bytes <= live.retained_bytes);
    let live = TailReport {
        retained_bytes: bytes,
        ..live
    };
    assert_eq!(found, live);
}

// Nobody hears of a clean member that has something damaged, also if that is
// found while its word is on the way to the journal.
#[test]
fn a_seal_that_damage_overtakes_is_made_again() {
    for is_first in [true, false] {
        let mut overtaken = 0;
        for steps in 0..8 {
            let d = Memory::default();
            let mut s = running(&d);
            written_through(1, 2, &mut s);
            written_through(3, 4, &mut s);
            let ends = written(&d);
            // If it is not the first, there is a hole in front of it.
            let (mut lost, mut bad) = (vec![range(1, 2)], range(1, 2));
            let damaged = |bad| Err(StoreError::Corrupt(bad));
            if !is_first {
                damage::ruin(&d, &ends[0]);
                assert_eq!(call(&mut s, copy(1, 2)), damaged(bad));
                (lost, bad) = (vec![range(1, 4)], range(3, 4));
            }
            call(&mut s, fence()).unwrap();
            let Ok(Started::Pending(sealing)) = s.submit(seal(), NOW) else {
                panic!()
            };
            for _ in 0..steps {
                s.step(Worker::Flusher);
            }
            let block = &ends[usize::from(!is_first)];
            damage::ruin(&d, block);
            let last = bad.last().get();
            s.submit(copy(last - 1, last), NOW).unwrap();
            while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
            let mut found = false;
            let mut said = None;
            for event in drive(&mut s) {
                match event {
                    StoreEvent::Complete { ticket, result } if ticket == sealing => {
                        let Ok(StoreReply::Sealed(report)) = result else {
                            panic!("{result:?}")
                        };
                        assert!(!found || report.unavailable == lost, "after {steps}");
                        overtaken += u32::from(found);
                        said = Some(report);
                    }
                    StoreEvent::Complete { result, .. } => {
                        assert_eq!(result, damaged(bad));
                        found = true;
                    }
                    _ => {}
                }
            }
            let said = said.unwrap();
            assert_eq!(said.clean, said.unavailable.is_empty());
            assert_eq!(lacks(&mut s), lost);
            let s = restart(s, &d);
            assert!(!s.startup().epochs[0].clean);
        }
        assert!(overtaken > 0);
    }
}

#[test]
fn what_a_damaged_epoch_has_in_memory_outlives_the_failure_of_another() {
    let d = Memory::default();
    let cfg = Config {
        shards: SHARDS,
        ..config()
    };
    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let member_of = |shard| Member {
        key: blocks::key_of(shard, 1),
        ..member()
    };
    let append = |shard, first, last| {
        let member = member_of(shard);
        StoreOp::Append(Append {
            member,
            required_slot: Slot(12),
            committed: off(0),
            records: (first..=last).map(|n| record_of(member.key, n)).collect(),
        })
    };
    call(&mut s, append(0, 1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, append(1, 1, 2)).unwrap();
    damage::ruin(&d, &written(&d)[0]);
    d.inject(Fault::DataSync);
    s.submit(StoreOp::Flush, NOW).unwrap();
    s.submit(append(0, 3, 4), NOW).unwrap();
    let StoreOp::Read(op) = copy(1, 2) else {
        unreachable!()
    };
    let key = member_of(0).key;
    let found = s.submit(StoreOp::Read(ReadOp { key, ..op }), NOW);
    assert!(matches!(found, Ok(Started::Pending(_))));
    while s.step(Worker::Cold(0)) {}
    let events = drive(&mut s);
    let faults = events.iter().filter_map(|event| match event {
        StoreEvent::Fault { key, .. } => Some(*key),
        _ => None,
    });
    assert_eq!(faults.collect::<Vec<_>>(), [member_of(1).key]);
    call(&mut s, StoreOp::Flush).unwrap();
    for (shard, beyond, lost) in [
        (0, vec![range(3, 4)], vec![range(1, 2)]),
        (1, vec![], vec![]),
    ] {
        let (member, applied) = (member_of(shard), Slot(30));
        call(&mut s, StoreOp::Fence { member, applied }).unwrap();
        let Ok(StoreReply::Sealed(said)) = call(&mut s, StoreOp::Seal { member }) else {
            panic!()
        };
        assert_eq!((said.clean, said.tail), (false, off(0)));
        assert_eq!((said.beyond, said.unavailable), (beyond, lost));
    }
}

#[test]
fn one_bad_read_is_no_damage_and_two_are() {
    let page = |last| {
        let items = ReadItems::Records((1..=last).map(record).collect());
        let scanned_through = off(last);
        Ok(StoreReply::Page(ReadPage {
            items,
            scanned_through,
        }))
    };
    let damaged = |s: &Store| numbers::shown(s, "damaged_blocks_total");
    for fault in [Fault::ReadGlitch, Fault::ReadFlip] {
        for at in [0, 9, 200, 4095] {
            let d = Memory::default();
            let mut s = running(&d);
            written_through(1, 4, &mut s);
            d.inject(fault(at));
            assert_eq!(call(&mut s, copy(1, 4)), page(4));
            assert!(!d.is_armed());
            call(&mut s, fence()).unwrap();
            d.inject(fault(at));
            assert!(call(&mut s, damage::verify(1, 4)).is_ok());
            assert!(!d.is_armed());
            assert_eq!(damaged(&s), 0.0);
            assert!(report(&mut s).clean);
            drop(s);
            // A start does not take it for the end of the file either.
            d.inject(fault(at));
            let mut s = d.open(config()).unwrap();
            assert!(!d.is_armed());
            let found = &s.startup().epochs[0];
            assert_eq!((found.clean, found.durable), (true, off(4)));
            assert_eq!(damaged(&s), 0.0);
            call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
            d.inject(Fault::ReadLost(at));
            let lost = Err(StoreError::Corrupt(range(1, 4)));
            assert_eq!(call(&mut s, copy(1, 4)), lost);
            assert!(!d.is_armed());
            assert_eq!(damaged(&s), 1.0);
        }
    }
}

// A start reads the head of a block first, and the rest later.
#[test]
fn a_start_looks_twice_behind_the_head_of_a_block() {
    let cfg = Config {
        buffer_bytes: 1 << 16,
        segment_bytes: 1 << 14,
        partition_bytes: 1 << 16,
        index_bytes: 1 << 18,
        ..config()
    };
    let at = 4_096 + 500;
    for (fault, damaged) in [
        (Fault::ReadGlitch(at), false),
        (Fault::ReadFlip(at), false),
        (Fault::ReadError(at), true),
    ] {
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        written_through(1, 40, &mut s);
        assert!(written(&d)[0].len > at as usize);
        call(&mut s, StoreOp::Shutdown).unwrap();
        drop(s);
        d.inject(fault);
        let s = d.open(cfg.clone()).unwrap();
        assert!(!d.is_armed());
        let found = &s.startup().epochs[0];
        assert_eq!(found.clean, !damaged);
        assert_eq!(found.unavailable.is_empty(), !damaged);
    }
}

#[test]
fn a_start_takes_what_a_later_block_has_of_earlier_offsets() {
    // What is damaged, by block, and what is written behind that.
    type Case = (&'static [usize], &'static [(u64, u64)], TailReport);
    let said = |tail, beyond: &[OffsetRange], unavailable: &[OffsetRange]| TailReport {
        clean: false,
        floor: off(0),
        tail: off(tail),
        beyond: beyond.to_vec(),
        unavailable: unavailable.to_vec(),
        committed: off(0),
        retained_bytes: (1..=tail).map(|n| record(n).encoded_len() as u64).sum(),
        newest_ms: 10 * beyond.last().map_or(tail, |of| of.last().get()),
    };
    let cases: [Case; 8] = [
        // Just the hole, a part of it, and all of it in two parts.
        (&[1], &[(4, 6)], said(9, &[], &[])),
        (
            &[1],
            &[(5, 5)],
            said(3, &[range(5, 5), range(7, 9)], &[range(4, 4), range(6, 6)]),
        ),
        (&[1], &[(6, 6), (4, 5)], said(9, &[], &[])),
        // More than that, on both sides.
        (&[1], &[(2, 8)], said(9, &[], &[])),
        (&[1], &[(6, 8)], said(3, &[range(6, 9)], &[range(4, 5)])),
        // Beyond the end of what can be made out.
        (&[2], &[(5, 9)], said(9, &[], &[])),
        (
            &[0, 2],
            &[(2, 8)],
            said(0, &[range(2, 8)], &[range(1, 1), range(9, 9)]),
        ),
        // Some that are here already do not count twice.
        (&[], &[(2, 5), (2, 5)], said(9, &[], &[])),
    ];
    for (bad, again, expected) in cases {
        let d = Memory::default();
        let cfg = Config {
            partition_bytes: 1 << 16,
            ..config()
        };
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        for first in [1, 4, 7] {
            let StoreOp::Append(append) = append(first, first + 2) else {
                unreachable!()
            };
            let committed = off(0);
            let append = StoreOp::Append(Append {
                committed,
                ..append
            });
            call(&mut s, append).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        let blocks = written(&d);
        drop(s);
        for &(first, last) in again {
            write_behind(&d, first, last);
        }
        for &block in bad {
            d.corrupt(FILE, blocks[block].at, 0x80).unwrap();
        }
        for boots in [21, 41] {
            inspect::foretells(&d, cfg.clone());
            let mut s = d.open(cfg.clone()).unwrap();
            call(&mut s, StoreOp::BeginBoot(boot(boots))).unwrap();
            let found = report(&mut s);
            assert_eq!(found, expected, "{bad:?} {again:?}");
            // A reader gets all that is said to be here, and nothing else.
            for of in found.held() {
                let (first, last) = (of.first().get(), of.last().get());
                let Ok(StoreReply::Page(page)) = call(&mut s, copy(first, last)) else {
                    panic!("{of:?} of {found:?}")
                };
                let items = (first..=last).map(record).collect();
                assert_eq!(page.items, ReadItems::Records(items));
            }
            for of in &found.unavailable {
                let (first, last) = (of.first().get(), of.last().get());
                assert!(call(&mut s, copy(first, last)).is_err());
            }
        }
    }
}

// The one before it is good, and nobody may come to think that it is not.
#[test]
fn a_later_block_that_is_damaged_hides_nothing() {
    let d = Memory::default();
    let mut s = running(&d);
    written_through(1, 6, &mut s);
    drop(s);
    write_behind(&d, 2, 5);
    // The start that makes it known.
    drop(d.open(config()).unwrap());
    let later = &written(&d)[1];
    let (at, offsets) = &later.chunks[1];
    assert_eq!(offsets, &[2, 4]);
    d.corrupt(&later.path, at + 8, 0x80).unwrap();
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    assert_eq!(numbers::shown(&s, "damaged_blocks_total"), 0.0);
    assert_eq!(s.lacks(member().key, &[range(1, 6)]), []);
    let said = report(&mut s);
    assert_eq!((said.tail, said.unavailable), (off(6), vec![]));
    assert!(call(&mut s, damage::verify(1, 6)).is_ok());
}
