use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) fn verify(first: u64, last: u64) -> StoreOp {
    StoreOp::Verify {
        key: member().key,
        decided_at: Slot(35),
        range: range(first, last),
    }
}

// One block: where it is, and what each of its chunks has.
pub(super) struct Written {
    pub(super) path: String,
    pub(super) at: usize,
    pub(super) len: usize,
    // The offsets of each chunk, and where its bytes begin.
    pub(super) chunks: Vec<(usize, Vec<u64>)>,
    // The epoch that each of them is of.
    pub(super) keys: Vec<EpochKey>,
}

impl Written {
    fn offsets(&self) -> impl Iterator<Item = u64> {
        self.chunks.iter().flat_map(|(_, offsets)| offsets).copied()
    }
}

/// The chunks of the block that begins here, and where each of them is.
pub(super) fn chunks(data: &[u8]) -> Vec<(EpochKey, usize, block::Chunk)> {
    chunks_in(home(), data)
}

pub(super) fn chunks_in(home: block::Home, data: &[u8]) -> Vec<(EpochKey, usize, block::Chunk)> {
    let header = block::header(home, data).unwrap();
    let mut chunks = Vec::new();
    for (key, at, own) in header.stretches(block::header_len(data).unwrap()) {
        let mut at = at + own.list as usize;
        let runs = own.runs(&data[at - own.list as usize..]).unwrap();
        for chunk in runs.into_iter().flatten() {
            let len = chunk.len as usize;
            chunks.push((key, at, chunk));
            at += len;
        }
    }
    chunks
}

/// Where the last chunk of the block ends that begins here.
pub(super) fn end(data: &[u8]) -> usize {
    let (_, at, chunk) = chunks(data).pop().unwrap();
    at + chunk.len as usize
}

pub(super) fn written(d: &Memory) -> Vec<Written> {
    let mut blocks = Vec::new();
    // Some can have been removed.
    for part in 1..500 {
        let path = partition::data_path(part);
        let Some(bytes) = d.bytes(&path) else {
            continue;
        };
        let mut at = 0;
        while at < bytes.len() {
            // Blocks begin at sectors. One can be damaged, cut off, or not used
            // yet.
            let header = block::header(home(), &bytes[at..]);
            let whole = |of: &block::Header| of.address.len as usize <= bytes.len() - at;
            let Some(header) = header.filter(whole) else {
                at += 4096;
                continue;
            };
            let found = chunks(&bytes[at..]);
            let offsets = |of: &block::Chunk| block::each(&of.offsets).map(Offset::get).collect();
            blocks.push(Written {
                path: path.clone(),
                at,
                len: header.address.len as usize,
                chunks: found
                    .iter()
                    .map(|(_, from, of)| (at + from, offsets(of)))
                    .collect(),
                keys: found.iter().map(|(key, ..)| *key).collect(),
            });
            at += header.address.len as usize;
        }
    }
    blocks
}

// Nothing comes of it, and it takes the place of another.
const NO_FAULT: Fault = Fault::ShortReads {
    most: usize::MAX,
    times: 1,
};

pub(super) struct Dice(pub(super) u64);

impl Dice {
    pub(super) fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % sides
    }

    // The number of an ID does not say which of two came first.
    pub(super) fn generation(&mut self) -> GenerationId {
        GenerationId(std::array::from_fn(|_| self.roll(256) as u8))
    }
}

// A store beside a plain list of what can still be read of it.
struct Rig {
    cfg: Config,
    d: Memory,
    s: Store,
    dice: Dice,
    boot: Incarnation,
    // The last one that was given out.
    slot: u64,
    end: u64,
    queues: BTreeMap<u64, &'static str>,
    // All blocks, the originals first, and what of each is broken.
    blocks: Vec<Written>,
    originals: usize,
    bad: BTreeSet<(usize, u64)>,
    // Which block has each offset now. A copy takes over from what was there.
    owner: BTreeMap<u64, usize>,
    gone: BTreeSet<u64>,
    // What went bad while the store ran.
    live: BTreeSet<u64>,
    // Whether the store can have met anything of that, or an error, and
    // whether it has named some of what the member had.
    doubted: bool,
    told: BTreeSet<u64>,
    // All that it can have found by now, and what its last report lacks.
    suspect: BTreeSet<u64>,
    lacks: BTreeSet<u64>,
    // Everything through here is trimmed, in the schedules that do that.
    floor: u64,
    trims: bool,
    removed: BTreeSet<String>,
    // The floor that the last start knew of.
    on_record: u64,
    // What a start found broken of the blocks of the member, and all that
    // it reported so far.
    holes: BTreeSet<u64>,
    // Whether any start did, or a report said that the member is not clean.
    found: bool,
    evidence: MemberEvidence,
    seen: BTreeMap<&'static str, u32>,
}

impl Rig {
    fn new(seed: u64) -> Self {
        let mut dice = Dice(seed);
        let d = Memory::default();
        // A block for each segment of the index, and two for each file, or
        // many.
        let cfg = match seed / 2 % 2 {
            0 => config(),
            _ => Config {
                segment_bytes: 1 << 14,
                partition_bytes: 1 << 15,
                index_bytes: 1 << 16,
                buffer_bytes: 1 << 14,
                ..config()
            },
        };
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let end = 4 + dice.roll(20);
        let queues = (1..=end)
            .map(|n| (n, ["a", "b", "c"][dice.roll(3) as usize]))
            .collect();
        let mut rig = Self {
            cfg,
            d,
            s,
            dice,
            boot: boot(1),
            slot: 50,
            end,
            queues,
            blocks: Vec::new(),
            originals: 0,
            bad: BTreeSet::new(),
            owner: BTreeMap::new(),
            gone: BTreeSet::new(),
            live: BTreeSet::new(),
            doubted: false,
            told: BTreeSet::new(),
            suspect: BTreeSet::new(),
            lacks: BTreeSet::new(),
            floor: 0,
            trims: seed % 2 == 1,
            removed: BTreeSet::new(),
            on_record: 0,
            holes: BTreeSet::new(),
            found: false,
            evidence: MemberEvidence::default(),
            seen: BTreeMap::new(),
        };
        let mut first = 1;
        while first <= end {
            let last = end.min(first + rig.dice.roll(6));
            let op = StoreOp::Append(Append {
                member: member(),
                required_slot: Slot(12),
                committed: off(first - 1),
                records: rig.records(first, last),
            });
            call(&mut rig.s, op).unwrap();
            call(&mut rig.s, StoreOp::Flush).unwrap();
            first = last + 1;
        }
        rig.take_over();
        rig.originals = rig.blocks.len();
        if rig.dice.roll(2) == 0 {
            rig.seal();
        }
        rig
    }

    // Of a copy only what is good counts from the next start on. Where it
    // is broken, what it had replaced counts again.
    fn restart(mut self) -> Self {
        let dice = &mut self.dice;
        self.d.settle_removals(|_| dice.roll(2) == 0);
        self.s = reopen_with(self.s, &self.d, &self.cfg);
        // Sometimes the cluster was recovered since, or that even twice.
        let changes = self.dice.roll(8).saturating_sub(5);
        for change in 1..=changes.max(1) {
            if changes > 0 {
                self.boot.generation = self.dice.generation();
                self.note("in another generation");
            }
            self.slot += 1;
            self.boot.boot_slot = Slot(self.slot);
            call(&mut self.s, StoreOp::BeginBoot(self.boot)).unwrap();
            if change < changes {
                self.s = reopen_with(self.s, &self.d, &self.cfg);
            }
        }
        for path in &self.removed {
            assert!(self.d.bytes(path).is_none(), "{path} is back");
        }
        for (index, block) in self.blocks.iter().enumerate() {
            for offset in block.offsets() {
                if index < self.originals || !self.bad.contains(&(index, offset)) {
                    self.owner.insert(offset, index);
                }
            }
        }
        self.settle();
        self.live.clear();
        self.doubted = false;
        self.told.clear();
        self.suspect.clear();
        self.lacks.clear();
        let found = self.s.startup().epochs[0].clone();
        let floor = found.floor.get();
        assert!(self.on_record <= floor && floor <= self.floor);
        self.on_record = floor;
        let own = self.bad.iter().filter(|(block, _)| *block < self.originals);
        let own = own.map(|(_, n)| *n).filter(|n| *n > floor);
        self.holes = own.collect();
        self.found |= !self.holes.is_empty();
        assert!(!(self.found && found.clean));
        let there = (found.durable, found.beyond, found.unavailable);
        assert_eq!(there, self.there(floor, &self.holes));
        self.raise(self.floor);
        self.lacks();
        self
    }

    fn raise(&mut self, through: u64) {
        self.slot += 1;
        let told = StoreOp::SetFloors {
            applied: Slot(self.slot),
            floors: vec![Floor {
                key: member().key,
                trimmed: Trimmed::Through(off(through)),
            }],
        };
        assert_eq!(call(&mut self.s, told), Ok(StoreReply::Done));
    }

    // A floor only ever rises, whatever the store is told.
    fn trim(&mut self) {
        let through = self.end.min(self.floor + self.dice.roll(4));
        self.raise(through);
        self.floor = through;
        let less = self.dice.roll(through + 1);
        self.raise(less);
    }

    // What the store lacks, without looking. It can be less than what is gone
    // by now, and never less than what it has come across.
    fn lacks(&mut self) -> BTreeSet<u64> {
        let all = range(1, self.end);
        let lacks = self.s.lacks(member().key, &[all]);
        let lacks = lacks
            .iter()
            .flat_map(|of| of.first().get()..=of.last().get());
        let lacks: BTreeSet<u64> = lacks.collect();
        let above = |n: &&u64| **n > self.floor;
        assert!(lacks.iter().all(|n| *n > self.floor));
        let can_be = |n: &u64| self.gone.contains(n) || self.suspect.contains(n);
        assert!(lacks.iter().all(can_be), "{lacks:?} of {:?}", self.gone);
        let mut known = self.gone.iter().filter(above);
        let missed = known.find(|n| !self.live.contains(n) && !lacks.contains(n));
        assert_eq!(missed, None, "{lacks:?} of {:?}", self.gone);
        lacks
    }

    fn trimmed(&self) -> StoreError {
        let floor = off(self.floor);
        StoreError::Trimmed { floor }
    }

    fn settle(&mut self) {
        let owned = self.owner.iter().map(|(n, block)| (*block, *n));
        let gone = owned.filter(|owned| self.bad.contains(owned));
        self.gone = gone.map(|(_, n)| n).collect();
    }

    fn records(&self, first: u64, last: u64) -> Vec<Record> {
        (first..=last)
            .map(|n| {
                Record::new(RecordFields {
                    position: record(n).position(),
                    queue: QueueName::new(self.queues[&n]).unwrap(),
                    timestamp_ms: n * 10,
                    headers: Bytes::new(),
                    payload: Bytes::from(vec![n as u8; 128]),
                    msg_id: n.is_multiple_of(3).then(|| Bytes::from(format!("id-{n}"))),
                })
            })
            .collect()
    }

    fn take_over(&mut self) {
        for block in written(&self.d) {
            let known = |b: &Written| (&b.path, b.at) == (&block.path, block.at);
            if self.blocks.iter().any(known) {
                continue;
            }
            assert!(!self.removed.contains(&block.path), "{} twice", block.path);
            for offset in block.offsets() {
                self.owner.insert(offset, self.blocks.len());
                self.live.remove(&offset);
            }
            self.blocks.push(block);
        }
        self.settle();
    }

    // Lets the store remove some of what it gave up. A file may go only with
    // nothing in it that is above the floor, as far as a start can make out
    // what it has.
    fn remove(&mut self) {
        let fails = self.dice.roll(6) == 0;
        if fails {
            self.d.inject(Fault::Remove(0));
        }
        for _ in 0..self.dice.roll(8) {
            self.s.step(Worker::Remover);
            assert_eq!(self.s.poll(), None);
        }
        if fails {
            self.d.inject(NO_FAULT);
        }
        self.look_what_went();
    }

    fn look_what_went(&mut self) {
        for part in 1..500 {
            let path = partition::data_path(part);
            if self.removed.contains(&path) || self.d.bytes(&path).is_some() {
                continue;
            }
            let blocks = self.blocks.iter().enumerate();
            let blocks: Vec<_> = blocks.filter(|(_, block)| block.path == path).collect();
            if blocks.is_empty() {
                continue;
            }
            let floor = self.floor;
            for (index, block) in blocks {
                let trimmed = block.offsets().all(|n| n <= floor);
                let broken = block.offsets().all(|n| self.bad.contains(&(index, n)));
                assert!(trimmed || broken, "{path} over {floor}");
            }
            self.removed.insert(path);
            self.note("removed");
        }
    }

    // Takes a chunk or a whole block from the disk. Returns what went.
    fn damage(&mut self, live: bool) -> Vec<u64> {
        let index = self.dice.roll(self.blocks.len() as u64) as usize;
        let block = &self.blocks[index];
        if self.d.bytes(&block.path).is_none() {
            return Vec::new();
        }
        let chunk = |of: &(usize, Vec<u64>)| of.0 + 8;
        let (places, offsets) = match self.dice.roll(3) {
            // Whichever way a reader takes, it finds none of it.
            0 => {
                let mut places = vec![block.at];
                places.extend(block.chunks.iter().map(chunk));
                (places, block.offsets().collect())
            }
            _ => {
                let of = self.dice.roll(block.chunks.len() as u64) as usize;
                let of = &block.chunks[of];
                (vec![chunk(of)], of.1.clone())
            }
        };
        // Another bit each time, so that nothing is made good again.
        let bytes = self.d.bytes(&block.path).unwrap();
        for at in places.into_iter().filter(|at| bytes[*at] & 0x80 == 0) {
            self.d.corrupt(&block.path, at, 0x80).unwrap();
        }
        let before = self.gone.clone();
        self.bad.extend(offsets.into_iter().map(|n| (index, n)));
        self.settle();
        let new: Vec<u64> = self.gone.difference(&before).copied().collect();
        if live {
            self.live.extend(&new);
            self.suspect.extend(&new);
            self.doubted |= !new.is_empty();
        }
        new
    }

    fn copy(&mut self) {
        let first = 1 + self.dice.roll(self.end);
        let last = self.end.min(first + self.dice.roll(4));
        self.make(first, last);
    }

    fn make(&mut self, mut first: u64, last: u64) {
        if first <= self.floor {
            let page = self.install(first, last);
            assert_eq!(call(&mut self.s, page), Err(self.trimmed()));
            first = self.floor + 1;
        }
        if first > last {
            return;
        }
        // It looks at what is there, and the member has lost that for good.
        for n in first..=last {
            if self.live.contains(&n) && self.owner[&n] < self.originals {
                let block = self.beside(n);
                self.told
                    .extend(block.iter().filter(|n| !self.holes.contains(n)));
            }
        }
        let page = self.install(first, last);
        call(&mut self.s, page).unwrap();
        self.take_over();
        assert_eq!(self.lacks().range(first..=last).next(), None);
        self.hands_out(first, last);
    }

    // What the store has just vouched for is what a read gets.
    fn hands_out(&mut self, first: u64, last: u64) {
        let page = ReadPage {
            items: ReadItems::Records(self.records(first, last)),
            scanned_through: off(last),
        };
        let handed = call(&mut self.s, install::copy(first, last));
        assert_eq!(handed, Ok(StoreReply::Page(page)));
    }

    // The disk fails to read a block, and can read it the next time.
    fn hiccup(&mut self, first: u64, last: u64) {
        let hit = first + self.dice.roll(last - first + 1);
        // One that a start could not make out is not read at all, and one
        // that is trimmed may not be.
        if !self.is_good(hit) || hit <= self.floor {
            return;
        }
        let at = self.blocks[self.owner[&hit]].at;
        // Once is nothing, and a wrong byte is as good as an error.
        self.d.inject(match self.dice.roll(4) {
            0 => Fault::ReadGlitch(at as u64),
            1 => Fault::ReadFlip(at as u64),
            _ => {
                self.doubted = true;
                // It is any file that does not read there.
                let has = |of: &Written| (of.at..of.at + of.len).contains(&at);
                let hit = self.owner.iter().filter(|(_, of)| has(&self.blocks[**of]));
                self.suspect.extend(hit.map(|(n, _)| *n));
                Fault::ReadLost(at as u64)
            }
        });
        match self.dice.roll(3) {
            0 => self.make(first, last),
            1 => drop(call(&mut self.s, verify(first, last))),
            _ => drop(call(&mut self.s, install::copy(first, last))),
        }
        // Whoever stopped in front of that block has not met the error.
        self.d.inject(NO_FAULT);
        self.note("after an error");
        self.check(first, last);
    }

    // The report is about the member's own blocks. It stands until one of
    // them, or a copy in its place, was in doubt.
    fn seal(&mut self) {
        let StoreReply::Fenced(fence) = call(&mut self.s, fence()).unwrap() else {
            panic!()
        };
        assert_eq!(
            (fence.member, fence.answered_by),
            (member().replica, self.boot)
        );
        let report = match call(&mut self.s, seal()) {
            Ok(StoreReply::Sealed(report)) => report,
            other => panic!("{other:?}"),
        };
        assert_eq!(report.floor, off(self.floor));
        // It lacks what it knows to be damaged, and nothing that nobody ever
        // had a doubt about. What it lacked before it lacks again.
        let lost = report.unavailable.iter();
        let lost = lost.flat_map(|of| of.first().get()..=of.last().get());
        let lost: BTreeSet<u64> = lost.collect();
        let known = self.holes.iter().chain(&self.told).chain(&self.lacks);
        for n in known.filter(|n| **n > self.floor) {
            assert!(lost.contains(n), "{n} is not in {lost:?}");
        }
        let new: Vec<u64> = lost.difference(&self.holes).copied().collect();
        for n in &new {
            assert!(self.suspect.contains(n), "{n} is in {lost:?}");
        }
        if !new.is_empty() {
            self.note("damage since the start is named");
        }
        self.lacks = lost;
        let there = (
            report.tail,
            report.beyond.clone(),
            report.unavailable.clone(),
        );
        assert_eq!(there, self.there(self.floor, &self.lacks));
        // The first start finds a member that was not closed.
        let before = self.evidence.tail.as_ref().is_none_or(|tail| !tail.clean);
        assert!(report.clean || before || self.doubted || self.found);
        assert!(!(report.clean && self.found));
        self.found |= !report.clean;
        if self.holes.range(..=self.floor).next().is_some() {
            self.note("a hole is trimmed");
        }
        let answer = SealAnswer {
            fence,
            tail: Some(report),
        };
        let [floor, end] = [self.floor, self.end].map(off);
        self.evidence = self.evidence.merged(floor, end, &answer).unwrap();
    }

    // How far the blocks of the member reach from `floor` on, and what is
    // there and what is not behind the first hole.
    fn there(
        &self,
        floor: u64,
        holes: &BTreeSet<u64>,
    ) -> (Offset, Vec<OffsetRange>, Vec<OffsetRange>) {
        let above = (floor + 1..=self.end).map(|n| (n, holes.contains(&n)));
        let mut runs: Vec<(bool, OffsetRange)> = Vec::new();
        for (n, hole) in above {
            match runs.last_mut() {
                Some((of, run)) if *of == hole => *run = range(run.first().get(), n),
                _ => runs.push((hole, range(n, n))),
            }
        }
        let mut tail = off(floor);
        if runs.first().is_some_and(|(hole, _)| !hole) {
            tail = runs.remove(0).1.last();
        }
        let of = |hole| runs.iter().filter(move |run| run.0 == hole);
        let of = |hole| of(hole).map(|run| run.1).collect::<Vec<_>>();
        (tail, of(false), of(true))
    }

    fn install(&self, first: u64, last: u64) -> StoreOp {
        StoreOp::Install(Install {
            key: member().key,
            decided_at: Slot(35),
            required_slot: Slot(42),
            original: Some(member()),
            range: range(first, last),
            records: self.records(first, last),
        })
    }

    fn is_good(&self, n: u64) -> bool {
        n <= self.end && !self.gone.contains(&n)
    }

    // What `error` names begins with the first offset that is not here, and
    // has nothing in it that is. Returns how far it goes.
    fn names(&self, error: StoreError, first: u64) -> u64 {
        let (named, damaged) = match error {
            StoreError::Corrupt(named) => (named, true),
            StoreError::Unavailable(named) => (named, false),
            other => panic!("{other:?}"),
        };
        let (from, to) = (named.first().get(), named.last().get());
        assert!(from > self.floor, "{named:?} over {}", self.floor);
        assert!(from <= first && first <= to, "{named:?} for {first}");
        assert!((from..=to).all(|n| !self.is_good(n)), "{named:?}");
        let live = (from..=to).any(|n| self.live.contains(&n));
        assert!(damaged || !live, "{named:?} was damaged");
        to
    }

    fn check(&mut self, first: u64, last: u64) {
        let result = call(&mut self.s, verify(first, last));
        if first <= self.floor {
            assert_eq!(result, Err(self.trimmed()));
            return self.note("trimmed");
        }
        let Some(lacks) = (first..=last).find(|n| !self.is_good(*n)) else {
            let Ok(StoreReply::Verified(receipt)) = result else {
                panic!("{result:?} for {first} to {last}")
            };
            assert_eq!(receipt.ranges, [range(first, last)]);
            assert_eq!(self.lacks().range(first..=last).next(), None);
            self.hands_out(first, last);
            return self.note("verified");
        };
        let through = (lacks..=last).take_while(|n| !self.is_good(*n)).last();
        let error = result.unwrap_err();
        let named = self.names(error, lacks);
        // All that is gone of the block goes with it, as far as it is in a row.
        if let StoreError::Corrupt(all) = error
            && self.live.contains(&lacks)
        {
            let block = self.beside(lacks);
            if self.owner[&lacks] < self.originals {
                // The report says of the holes that they are not there.
                let told = block.iter().filter(|n| !self.holes.contains(n));
                self.told.extend(told);
            }
            let below = (self.floor + 1..lacks)
                .rev()
                .take_while(|n| block.contains(n))
                .last();
            assert!(below.is_none_or(|n| all.first().get() <= n), "{all:?}");
            let above = (lacks..).take_while(|n| block.contains(n)).last();
            assert!(above.is_none_or(|n| all.last().get() >= n), "{all:?}");
        }
        assert_eq!(Some(named.min(last)), through, "{lacks} to {last}");
        let missing = self.lacks();
        let mut named_here = lacks..=named.min(self.end);
        assert!(named_here.all(|n| missing.contains(&n)), "{missing:?}");
        self.note(match named {
            _ if named > last => "reaches out",
            _ if self.owner.get(&lacks) != self.owner.get(&named) => "over blocks",
            _ => "in a block",
        });
    }

    fn page(&mut self, first: u64, last: u64) {
        let (select, takes): (_, &dyn Fn(u64) -> bool) = match self.dice.roll(5) {
            0 => (Select::Copy, &|_| true),
            1 => (Select::Ids, &|n| n.is_multiple_of(3)),
            _ => (read(1).select, &|n| self.queues.get(&n) == Some(&"a")),
        };
        let by_queue = matches!(select, Select::Queue(_));
        let max_items = 1 + self.dice.roll(8) as u32;
        let op = ReadOp {
            after: off(first - 1),
            select,
            max_items,
            ..read(last)
        };
        let page = match call(&mut self.s, StoreOp::Read(op)) {
            Err(error) if first <= self.floor => return assert_eq!(error, self.trimmed()),
            Ok(StoreReply::Page(page)) => page,
            Err(error) => {
                assert!(!self.is_good(first), "{error:?} at {first}");
                self.names(error, first);
                return self.note("nothing to serve");
            }
            other => panic!("{other:?}"),
        };
        assert!(first > self.floor);
        let through = page.scanned_through.get();
        assert!((first..=last).contains(&through), "no progress");
        // An index can tell that a queue has nothing in a block that is
        // damaged. Nothing else is passed over.
        let passed = (first..=through).filter(|n| !self.is_good(*n));
        let passed: Vec<u64> = passed.collect();
        assert!(by_queue || passed.is_empty(), "{passed:?}");
        assert!(!passed.iter().any(|n| takes(*n)), "{passed:?}");
        let wanted: Vec<u64> = (first..=through).filter(|n| takes(*n)).collect();
        match page.items {
            ReadItems::Records(records) => {
                let expected = wanted.iter().flat_map(|n| self.records(*n, *n));
                assert_eq!(records, expected.collect::<Vec<_>>());
            }
            ReadItems::Ids(ids) => {
                let ids: Vec<u64> = ids.iter().map(|id| id.offset.get()).collect();
                assert_eq!(ids, wanted);
            }
        }
        if wanted.len() == max_items as usize {
            return;
        }
        // It ends at the end of the stretch or in front of what is gone.
        assert!(through == last || !self.is_good(through + 1));
        if through < last {
            self.note("served up to it");
        }
    }

    fn count(&mut self, first: u64, last: u64) {
        let of = match self.dice.roll(2) {
            0 => CountOf::Queue(QueueName::new("b").unwrap()),
            _ => counts::all(),
        };
        let mut op = CountOp {
            key: member().key,
            after: off(first - 1),
            through: off(last),
            of,
            deadline: read(1).deadline,
        };
        while op.after < op.through {
            let Ok(StoreReply::Counted(page)) = call(&mut self.s, StoreOp::Count(op.clone()))
            else {
                panic!("{op:?}");
            };
            let queue_of = |n| QueueName::new(self.queues[&n]).unwrap();
            counts::verify(&op, &page, self.floor, queue_of);
            let missing = |n: &u64| page.missing.iter().any(|hole| hole.contains(off(*n)));
            let above = op.after.get().max(self.floor) + 1..=page.scanned_through.get();
            for n in above {
                // The index still has the number of what went bad since.
                let counted = self.is_good(n) || self.live.contains(&n);
                assert!(counted || missing(&n), "{n} by {op:?}");
                assert!(!self.is_good(n) || !missing(&n), "{n} by {op:?}");
            }
            let told = self.live.iter().filter(|n| missing(n));
            let told = told.filter(|n| self.owner[n] < self.originals);
            let told: Vec<u64> = told.filter(|n| !self.holes.contains(n)).copied().collect();
            self.told.extend(told);
            self.note(match page.missing.is_empty() {
                true => "counted",
                false => "counted, but not all",
            });
            op.after = page.scanned_through;
        }
    }

    // What is gone of the block that has `n`.
    fn beside(&self, n: u64) -> Vec<u64> {
        let gone = self.gone.iter().copied();
        gone.filter(|other| self.owner[other] == self.owner[&n])
            .collect()
    }

    // A check or a copy is out while a block goes bad, and something else
    // can find that. Neither vouches for what the store knows is gone.
    fn overlap(&mut self, [first, last]: [u64; 2], [from, to]: [u64; 2]) {
        let gone = self.gone.clone();
        let making = self.dice.roll(3) == 0;
        let (op, worker) = match making {
            true => (self.install(first, last), Worker::Flusher),
            false => (verify(first, last), Worker::Cold(0)),
        };
        let Ok(Started::Pending(out)) = self.s.submit(op, NOW) else {
            return;
        };
        for _ in 0..self.dice.roll(10) {
            self.s.step(worker);
        }
        let new = self.damage(true);
        let rises = if self.trims { self.dice.roll(6) } else { 2 };
        if rises == 0 {
            self.trim();
        }
        // Only one copy is made at a time.
        let kind = match making {
            true => 1 + self.dice.roll(2),
            false => self.dice.roll(3),
        };
        let to = if kind == 0 { to.min(self.end) } else { to };
        let other = match kind {
            0 => self.install(from, to),
            1 => verify(from, to),
            _ => StoreOp::Read(ReadOp {
                after: off(from - 1),
                select: Select::Copy,
                ..read(to)
            }),
        };
        let other = self.s.submit(other, NOW);
        if rises == 1 {
            self.trim();
        }
        let mut results = Vec::new();
        if rises < 2 && !making && self.dice.roll(2) == 0 {
            // What they still read has to stay.
            for _ in 0..20 {
                results.extend(ended(&mut self.s));
                self.s.step(Worker::Flusher);
                self.s.step(Worker::Remover);
            }
            self.look_what_went();
        }
        if kind == 0 {
            // The writer goes first, unless the check is done reading.
            for _ in 0..20 {
                results.extend(ended(&mut self.s));
                self.s.step(Worker::Flusher);
            }
        }
        while self.s.step(Worker::Cold(1)) || self.s.step(Worker::Cold(0)) {}
        while {
            results.extend(ended(&mut self.s));
            self.s.step(Worker::Flusher) || self.s.step(Worker::Cold(0))
        } {}
        let take = |ticket| {
            let at = results.iter().position(|(of, _)| *of == ticket).unwrap();
            (at, results[at].1.clone())
        };
        let (at, result) = take(out);
        let (early, other) = match other {
            Ok(Started::Pending(ticket)) => {
                let (other_at, other) = take(ticket);
                (at < other_at, other)
            }
            Ok(Started::Ready(reply)) => (false, Ok(reply)),
            Err(error) => (false, Err(error)),
        };
        // Which of the records that went the other one came across.
        let found = match &other {
            // It reads every block that counts for some of its stretch.
            Ok(StoreReply::Verified(_)) if kind == 0 => (from..=to).collect(),
            Ok(StoreReply::Page(page)) => {
                let next = page.scanned_through.get() + 1;
                (next <= to).then_some(next).into_iter().collect()
            }
            Err(StoreError::Corrupt(named)) => {
                (named.first().get().max(from)..=named.last().get().min(to)).collect()
            }
            _ => Vec::new(),
        };
        let mut known: BTreeSet<u64> = found
            .into_iter()
            .filter(|n| new.contains(n))
            .flat_map(|n| self.beside(n))
            .collect();
        self.take_over();
        known.retain(|n| self.gone.contains(n));
        let mut stretch = first..=last;
        match result {
            // What began before the floor rose cannot vouch for it.
            Err(error) if first <= self.floor => {
                assert_eq!(error, self.trimmed());
                self.note("trimmed on the way");
            }
            Ok(_) => {
                assert!(first > self.floor);
                assert!(making || stretch.clone().all(|n| !gone.contains(&n)));
                let vouched = stretch.find(|n| known.contains(n));
                assert!(early || vouched.is_none(), "{vouched:?} of {known:?}");
            }
            Err(StoreError::Corrupt(named) | StoreError::Unavailable(named)) => {
                let named = named.first().get()..=named.last().get();
                assert!(stretch.any(|n| named.contains(&n)), "{named:?}");
                // A copy can have come after it was read.
                let lost = |n: &u64| gone.contains(n) || new.contains(n) || *n > self.end;
                assert!(named.clone().all(|n| lost(&n)), "{named:?}");
                if known.iter().any(|n| (first..=last).contains(n)) {
                    self.note(match (making, kind) {
                        (true, _) => "found beside an install",
                        (_, 0) => "install found it",
                        (_, 1) => "check found it",
                        _ => "page found it",
                    });
                }
            }
            Err(error) => panic!("{error:?}"),
        }
        if making {
            // Once more, and it is made good.
            self.make(first, last);
        }
    }

    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }
}

fn schedule(seed: u64) -> BTreeMap<&'static str, u32> {
    let mut rig = Rig::new(seed);
    for _ in 0..rig.dice.roll(3) {
        rig.damage(false);
    }
    rig = rig.restart();
    call(&mut rig.s, fence()).unwrap();
    rig.seal();
    for _ in 0..32 {
        let first = 1 + rig.dice.roll(rig.end + 1);
        let last = first + rig.dice.roll(rig.end);
        let end = rig.end;
        let held = [first.min(end), last.min(end)];
        match rig.dice.roll(if rig.trims { 31 } else { 27 }) {
            27 => rig.trim(),
            29..=30 => rig.remove(),
            28 => {
                rig.trim();
                rig.seal();
            }
            0 => drop(rig.damage(true)),
            1 => rig.copy(),
            2 => rig.seal(),
            3 => rig = rig.restart(),
            4..=5 => {
                rig.damage(false);
                rig = rig.restart();
                rig.seal();
            }
            6..=8 => rig.hiccup(held[0], held[1]),
            9..=12 => rig.check(first, last),
            13..=16 => rig.page(first, last),
            24..=26 => rig.count(first, last),
            _ => {
                let from = 1 + rig.dice.roll(end);
                let to = from + rig.dice.roll(6);
                rig.overlap(held, [from, to]);
            }
        }
    }
    rig.seen
}

#[test]
fn every_answer_names_all_that_is_missing_and_serves_what_is_in_front_of_it() {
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
    assert_eq!(seen.len(), 19, "{seen:?}");
    assert!(seen.values().all(|times| *times > 5), "{seen:?}");
}

#[test]
fn damage_behind_a_page_that_was_served_is_remembered() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 4)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, fence()).unwrap();
    call(&mut s, seal()).unwrap();
    s.advance(MonoTime::from_millis(5_000), 1);
    let Ok(Started::Pending(check)) = s.submit(verify(1, 4), NOW) else {
        panic!()
    };
    while s.step(Worker::Cold(0)) {}
    // The chunk with the second and the fourth record.
    let (at, offsets) = written(&d)[0].chunks[1].clone();
    assert_eq!(offsets, [2, 4]);
    d.corrupt(FILE, at + 8, 1).unwrap();
    let Ok(Started::Pending(page)) = s.submit(install::copy(1, 4), NOW) else {
        panic!()
    };
    // The receipt is not synced yet when the damage is found.
    while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
    let results: BTreeMap<_, _> = drive(&mut s)
        .into_iter()
        .filter_map(|event| match event {
            StoreEvent::Complete { ticket, result } => Some((ticket, result)),
            _ => None,
        })
        .collect();
    let front = ReadPage {
        items: ReadItems::Records(vec![record(1)]),
        scanned_through: off(1),
    };
    assert_eq!(results[&page], Ok(StoreReply::Page(front.clone())));
    let second = StoreError::Corrupt(range(2, 2));
    assert_eq!(results[&check], Err(second));
    assert_eq!(lacks(&mut s), [range(2, 2), range(4, 4)]);
    // It is known now, and the next read is not sent into it.
    assert_eq!(
        call(&mut s, install::copy(1, 4)),
        Ok(StoreReply::Page(front))
    );
    assert_eq!(call(&mut s, install::copy(2, 4)), Err(second));
}

#[test]
fn a_read_that_fails_after_good_records_proves_nothing_of_the_rest() {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 5] {
        call(&mut s, append(first, first + 3)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    let refused = |s: &mut Store, op| {
        d.inject(Fault::ReadRefused(4096));
        call(s, op)
    };
    // A repeat is compared with what is stored.
    assert_eq!(refused(&mut s, append(1, 8)), Err(StoreError::Io));
    call(&mut s, fence()).unwrap();
    assert_eq!(refused(&mut s, verify(1, 8)), Err(StoreError::Io));
    // A page has what came before.
    let page = ReadPage {
        items: ReadItems::Records(vec![record(1), record(3)]),
        scanned_through: off(4),
    };
    let copy = |after| ReadOp {
        after: off(after),
        ..read(8)
    };
    assert_eq!(
        refused(&mut s, StoreOp::Read(copy(0))),
        Ok(StoreReply::Page(page))
    );
    assert_eq!(refused(&mut s, StoreOp::Read(copy(4))), Err(StoreError::Io));
    // It was no damage.
    call(&mut s, verify(1, 8)).unwrap();
    assert!(report(&mut s).clean);
}

#[test]
fn a_sector_that_does_not_read_is_damage_while_the_store_runs() {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 5, 9] {
        call(&mut s, append(first, first + 3)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert!(report(&mut s).clean);
    d.inject(Fault::ReadLost(4096 + 512));
    let block = StoreError::Corrupt(range(5, 8));
    assert_eq!(call(&mut s, verify(1, 12)), Err(block));
    assert_eq!(lacks(&mut s), [range(5, 8)]);
    // What is not in it stands, and a copy takes its place.
    call(&mut s, verify(1, 4)).unwrap();
    call(&mut s, verify(9, 12)).unwrap();
    let page = install::page(5, 8, Some(member()));
    d.inject(Fault::ReadLost(4096 + 512));
    call(&mut s, StoreOp::Install(page)).unwrap();
    call(&mut s, verify(1, 12)).unwrap();
}

// Both cold readers are at work, and only the second one meets the damage:
// the first was past it already.
#[test]
fn damage_that_is_found_takes_back_a_check_that_still_reads() {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 5] {
        call(&mut s, append(first, first + 3)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, fence()).unwrap();
    call(&mut s, seal()).unwrap();
    let start = |s: &mut Store, op| {
        let Ok(Started::Pending(ticket)) = s.submit(op, NOW) else {
            panic!()
        };
        ticket
    };
    let check = start(&mut s, verify(1, 8));
    // It has read the first block, and waits to read the second.
    for _ in 0..3 {
        assert!(s.step(Worker::Cold(0)));
    }
    d.corrupt(FILE, 300, 0xff).unwrap();
    let found = start(&mut s, StoreOp::Read(read(4)));
    while s.step(Worker::Cold(1)) {}
    let mut results = BTreeMap::new();
    let mut take = |s: &mut Store| {
        while let Some(event) = s.poll() {
            if let StoreEvent::Complete { ticket, result } = event {
                results.insert(ticket, result);
            }
        }
    };
    take(&mut s);
    while s.step(Worker::Cold(0)) {}
    for _ in 0..20 {
        take(&mut s);
        s.step(Worker::Flusher);
    }
    take(&mut s);
    let first = Err(StoreError::Corrupt(range(1, 1)));
    assert_eq!(results[&found], first);
    assert_eq!(results[&check], first);
    // What it has not to do with stands.
    call(&mut s, verify(5, 8)).unwrap();
}

// A record of the epoch after the first one.
pub(super) fn later(n: u64) -> Record {
    let first = record(n);
    Record::new(RecordFields {
        position: Position::new(member().key.generation, second().key.epoch, off(n)).unwrap(),
        queue: first.queue().clone(),
        timestamp_ms: first.timestamp_ms(),
        headers: Bytes::new(),
        payload: Bytes::from(vec![n as u8; 128]),
        msg_id: first.msg_id().cloned(),
    })
}

pub(super) fn second() -> Member {
    Member {
        key: EpochKey {
            epoch: Epoch::new(2).unwrap(),
            ..member().key
        },
        ..member()
    }
}

fn started(s: &mut Store, op: StoreOp) -> Ticket {
    match s.submit(op, NOW) {
        Ok(Started::Pending(ticket)) => ticket,
        other => panic!("{other:?}"),
    }
}

type Ended = (Ticket, Result<StoreReply, StoreError>);

// What ended by now, in that order.
fn ended(s: &mut Store) -> Vec<Ended> {
    let events = std::iter::from_fn(|| s.poll());
    let results = events.filter_map(|event| match event {
        StoreEvent::Complete { ticket, result } => Some((ticket, result)),
        _ => None,
    });
    results.collect()
}

fn completed(s: &mut Store) -> BTreeMap<Ticket, Result<StoreReply, StoreError>> {
    let results = drive(s).into_iter().filter_map(|event| match event {
        StoreEvent::Complete { ticket, result } => Some((ticket, result)),
        _ => None,
    });
    results.collect()
}

// `check` has read all it needs and waits for its sync. Then a byte goes
// bad, and `other` finds that. Returns what each comes to.
/// Nothing that the disk has of a block checks any more, wherever a reader
/// begins with it.
pub fn ruin(d: &Memory, block: &Written) {
    d.corrupt(&block.path, block.at, 0x80).unwrap();
    spoil(d, block, |_| true);
}

/// The chunks go bad of which the first record is one of these.
pub fn spoil(d: &Memory, block: &Written, is_bad: impl Fn(u64) -> bool) {
    for (at, _) in block.chunks.iter().filter(|(_, of)| is_bad(of[0])) {
        d.corrupt(&block.path, at + 8, 0x80).unwrap();
    }
}

fn found_beside(
    s: &mut Store,
    d: &Memory,
    check: StoreOp,
    at: usize,
    other: StoreOp,
) -> [Result<StoreReply, StoreError>; 2] {
    let check = started(s, check);
    while s.step(Worker::Cold(0)) {}
    d.corrupt(FILE, at, 0x80).unwrap();
    let other = started(s, other);
    while s.step(Worker::Cold(0)) || s.step(Worker::Cold(1)) {}
    let mut results = completed(s);
    [check, other].map(|ticket| results.remove(&ticket).unwrap())
}

#[test]
fn a_broken_block_takes_back_checks_of_its_other_stretches() {
    // The only block there is, a copy.
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, StoreOp::Install(install::page(1, 10, None))).unwrap();
    let whole = Err(StoreError::Corrupt(range(1, 10)));
    let both = found_beside(&mut s, &d, verify(1, 5), 0, verify(6, 10));
    assert_eq!(both, [whole.clone(), whole]);
}

#[test]
fn a_broken_block_takes_back_checks_of_what_lies_behind_a_copy() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 4)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, fence()).unwrap();
    // The second and the fourth record go bad, and are copied.
    let (at, _) = written(&d)[0].chunks[1];
    d.corrupt(FILE, at + 8, 1).unwrap();
    let page = install::page(1, 4, Some(member()));
    call(&mut s, StoreOp::Install(page)).unwrap();
    // Then the others do.
    let both = found_beside(&mut s, &d, verify(3, 4), 0, verify(1, 2));
    let lost = [range(3, 3), range(1, 1)];
    assert_eq!(both, lost.map(|bad| Err(StoreError::Corrupt(bad))));
    call(&mut s, verify(2, 2)).unwrap();
    call(&mut s, verify(4, 4)).unwrap();
}

#[test]
fn a_page_takes_back_checks_of_all_that_its_block_has_lost() {
    // Where the page ends in front of the first, and where it has its fill
    // before that.
    for through in [2, 1] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 4)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        call(&mut s, fence()).unwrap();
        let (at, offsets) = written(&d)[0].chunks[1].clone();
        assert_eq!(offsets, [2, 4]);
        let page = install::copy(1, through);
        let [check, page] = found_beside(&mut s, &d, verify(3, 4), at + 8, page);
        assert_eq!(check, Err(StoreError::Corrupt(range(4, 4))));
        assert_eq!(
            page,
            Ok(StoreReply::Page(ReadPage {
                items: ReadItems::Records(vec![record(1)]),
                scanned_through: off(1),
            }))
        );
        assert_eq!(lacks(&mut s), [range(2, 2), range(4, 4)]);
    }
}

#[test]
fn a_broken_block_takes_back_checks_of_other_epochs() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 4)).unwrap();
    let other = StoreOp::Append(Append {
        member: second(),
        required_slot: Slot(12),
        committed: off(0),
        records: (1..=3).map(later).collect(),
    });
    call(&mut s, other).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    assert_eq!(written(&d).len(), 1);
    for member in [member(), second()] {
        let applied = Slot(30);
        call(&mut s, StoreOp::Fence { member, applied }).unwrap();
    }
    call(&mut s, StoreOp::Seal { member: second() }).unwrap();
    let check = StoreOp::Verify {
        key: second().key,
        decided_at: Slot(35),
        range: range(1, 3),
    };
    let both = found_beside(&mut s, &d, check, 0, verify(1, 4));
    let lost = [range(1, 3), range(1, 4)];
    assert_eq!(both, lost.map(|bad| Err(StoreError::Corrupt(bad))));
    // Nor does its report stand.
    let sealed = call(&mut s, StoreOp::Seal { member: second() });
    let Ok(StoreReply::Sealed(said)) = sealed else {
        panic!("{sealed:?}")
    };
    assert_eq!((said.clean, said.unavailable), (false, vec![range(1, 3)]));
}

// The writer finds the damage, while the check reads on elsewhere.
#[test]
fn an_install_takes_back_checks_of_a_block_that_it_finds_broken() {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 5] {
        call(&mut s, append(first, first + 3)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, fence()).unwrap();
    let check = started(&mut s, verify(1, 8));
    // It is through with the first block.
    for _ in 0..3 {
        assert!(s.step(Worker::Cold(0)));
    }
    d.corrupt(FILE, 0, 0x80).unwrap();
    let page = install::page(1, 2, Some(member()));
    let copy = started(&mut s, StoreOp::Install(page));
    let mut copied = None;
    while copied.is_none() {
        s.step(Worker::Flusher);
        copied = s.poll();
    }
    assert!(
        matches!(copied, Some(StoreEvent::Complete { ticket, result: Ok(_) }) if ticket == copy)
    );
    // The first two it can vouch for.
    let lost = Err(StoreError::Corrupt(range(3, 4)));
    assert_eq!(completed(&mut s)[&check], lost);
    call(&mut s, verify(1, 2)).unwrap();
    assert_eq!(call(&mut s, verify(1, 8)), lost);
}

#[test]
fn a_read_goes_on_until_nothing_more_comes() {
    use crate::io::{Backend, Device};
    let d = Memory::default();
    let device = Device(Arc::new(d.clone()));
    let bytes: Vec<u8> = (0..4 * 4096u32).map(|n| (n % 251) as u8).collect();
    device.write(FILE, 0, &bytes).unwrap();
    let asked = &bytes[4096..];
    let probe = || device.reads().probe(FILE, 4096, asked.len()).unwrap();
    // One call brings a part, or each of them does.
    let once = [1, 512, 4095, 4096, 4097, 8192, asked.len() - 1].map(|most| (most, 1));
    let each = [4096, 4097, 8191, 8192].map(|most| (most, 9));
    for (most, times) in once.into_iter().chain(each) {
        let short = Fault::ShortReads { most, times };
        d.inject(short);
        assert!(probe().is_some_and(|got| *got == *asked), "{short:?}");
        d.inject(short);
        let got = device.read(FILE, 4096, asked.len()).unwrap();
        assert!(*got == *asked, "{short:?}");
    }
    d.inject(Fault::ShortReads { most: 0, times: 1 });
    assert!(probe().is_none());
    // The file ends within a sector, between two, and before all of it.
    for len in [bytes.len() as u64 - 1, 5_000, 8_192, 4_096, 100] {
        d.truncate(FILE, len).unwrap();
        assert!(probe().is_none(), "{len}");
        let error = device.read(FILE, 4096, asked.len()).err().unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{len}");
    }
}

#[test]
fn a_block_that_comes_in_parts_is_not_damaged() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 4)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    call(&mut s, fence()).unwrap();
    d.inject(Fault::ShortReads {
        most: 512,
        times: 1,
    });
    call(&mut s, verify(1, 4)).unwrap();
    assert!(report(&mut s).clean);
}

// A sealed member with so many records in one block.
fn sealed(records: u64) -> (Memory, Store) {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, records)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    report(&mut s);
    (d, s)
}

fn page(first: u64, last: u64) -> StoreOp {
    StoreOp::Install(install::page(first, last, Some(member())))
}

fn handed(first: u64, last: u64) -> Result<StoreReply, StoreError> {
    Ok(StoreReply::Page(ReadPage {
        items: ReadItems::Records((first..=last).map(record).collect()),
        scanned_through: off(last),
    }))
}

#[test]
fn damage_that_is_found_takes_back_what_an_install_relies_on() {
    let mut relied = 0;
    for steps in 0..13 {
        let (d, mut s) = sealed(5);
        let copy = started(&mut s, page(1, 10));
        for _ in 0..steps {
            s.step(Worker::Flusher);
        }
        d.corrupt(FILE, 0, 0x80).unwrap();
        let check = started(&mut s, verify(1, 5));
        while s.step(Worker::Cold(0)) {}
        let mut results = completed(&mut s);
        let lost = Err(StoreError::Corrupt(range(1, 5)));
        assert_eq!(results[&check], lost);
        let copied = results.remove(&copy).unwrap();
        if copied.is_err() {
            assert_eq!(copied, lost);
            relied += 1;
            // What it wrote is here, and the rest is made up for.
            call(&mut s, verify(6, 10)).unwrap();
            call(&mut s, page(1, 10)).unwrap();
        }
        assert_eq!(call(&mut s, install::copy(1, 10)), handed(1, 10));
    }
    // One that had not looked yet wrote all of it.
    assert_eq!(relied, 11);
}

#[test]
fn an_install_that_waits_finds_the_damage_itself() {
    let (d, mut s) = sealed(5);
    // The journal is written for a check, and the install is next.
    let first = started(&mut s, verify(1, 1));
    while s.step(Worker::Cold(0)) {}
    assert_eq!(s.poll(), None);
    let copy = started(&mut s, page(1, 10));
    d.corrupt(FILE, 0, 0x80).unwrap();
    let check = started(&mut s, verify(1, 5));
    while s.step(Worker::Cold(0)) {}
    let results = completed(&mut s);
    let lost = Err(StoreError::Corrupt(range(1, 5)));
    assert_eq!([&results[&first], &results[&check]], [&lost, &lost]);
    assert!(results[&copy].is_ok(), "{:?}", results[&copy]);
    assert_eq!(call(&mut s, install::copy(1, 10)), handed(1, 10));
}

#[test]
fn what_is_vouched_for_after_an_error_that_passed_is_handed_out() {
    for vouch in [verify(1, 10), page(1, 10)] {
        let (d, mut s) = sealed(10);
        d.inject(Fault::ReadLost(0));
        let lost = Err(StoreError::Corrupt(range(1, 10)));
        assert_eq!(call(&mut s, install::copy(1, 10)), lost);
        assert!(matches!(call(&mut s, vouch), Ok(StoreReply::Verified(_))));
        assert_eq!(call(&mut s, install::copy(1, 10)), handed(1, 10));
        // Nobody looks at the tail again before the next start, and what it
        // has said once is not clean after that.
        assert_eq!(lacks(&mut s), [range(1, 10)]);
        let mut s = restart(s, &d);
        assert_eq!(lacks(&mut s), []);
        assert_eq!(report(&mut s).tail, off(10));
    }
}

// An error that passes makes for a copy of what is here. Then that breaks.
fn broken_copy_of_what_is_here(whole: bool) -> (Memory, Store) {
    let (d, mut s) = sealed(10);
    d.inject(Fault::ReadLost(0));
    call(&mut s, page(1, 5)).unwrap();
    let blocks = written(&d);
    assert_eq!(blocks.len(), 2);
    let copy = &blocks[1];
    match whole {
        true => d.corrupt(&copy.path, copy.at, 0x80).unwrap(),
        false => {
            for (at, _) in &copy.chunks {
                d.corrupt(&copy.path, at + 8, 1).unwrap();
            }
        }
    }
    (d, s)
}

#[test]
fn an_install_makes_a_broken_copy_again_though_the_original_is_good() {
    for whole in [true, false] {
        let (_, mut s) = broken_copy_of_what_is_here(whole);
        let lost = Err(StoreError::Corrupt(range(1, 5)));
        assert_eq!(call(&mut s, verify(1, 5)), lost);
        call(&mut s, page(1, 5)).unwrap();
        assert_eq!(call(&mut s, install::copy(1, 10)), handed(1, 10));
        call(&mut s, verify(1, 10)).unwrap();
    }
}

#[test]
fn a_copy_that_a_start_found_broken_takes_nothing_from_the_original() {
    for whole in [true, false] {
        let (d, s) = broken_copy_of_what_is_here(whole);
        let mut s = restart(s, &d);
        assert!(s.startup().copies.is_empty());
        let sealed = report(&mut s);
        assert!(sealed.clean);
        call(&mut s, page(1, 5)).unwrap();
        assert_eq!(call(&mut s, install::copy(1, 10)), handed(1, 10));
        assert_eq!(report(&mut s), sealed);
        assert_eq!(written(&d).len(), 2 - usize::from(whole));
    }
}

#[test]
fn a_broken_copy_past_the_tail_is_nothing_that_the_member_reported() {
    let (d, mut s) = sealed(3);
    let sealed = report(&mut s);
    call(&mut s, page(4, 9)).unwrap();
    let copy = &written(&d)[1];
    d.corrupt(&copy.path, copy.at, 0x80).unwrap();
    let lost = Err(StoreError::Corrupt(range(4, 9)));
    assert_eq!(call(&mut s, verify(1, 9)), lost);
    assert_eq!(report(&mut s), sealed);
    let mut s = restart(s, &d);
    assert_eq!(report(&mut s), sealed);
}

// Whoever comes upon it first, what the member had itself is damaged, and what
// a copy puts in its place is no part of what it was asked to seal.
#[test]
fn a_copy_over_damage_withdraws_the_seal_as_a_read_does() {
    for reads_first in [true, false] {
        for whole_block in [true, false] {
            let d = Memory::default();
            let mut s = running(&d);
            for first in [1, 4] {
                call(&mut s, append(first, first + 2)).unwrap();
                call(&mut s, StoreOp::Flush).unwrap();
            }
            call(&mut s, fence()).unwrap();
            let Ok(StoreReply::Sealed(report)) = call(&mut s, seal()) else {
                panic!()
            };
            assert_eq!((report.clean, report.tail), (true, off(6)));
            let block = &written(&d)[1];
            let at = if whole_block {
                block.at
            } else {
                block.chunks[0].0 + 6
            };
            d.corrupt(&block.path, at, 0x80).unwrap();
            if reads_first {
                assert!(call(&mut s, verify(4, 6)).is_err());
            }
            let copy = StoreOp::Install(install::page(4, 6, Some(member())));
            let Ok(StoreReply::Verified(receipt)) = call(&mut s, copy) else {
                panic!()
            };
            assert_eq!(receipt.ranges, [range(4, 6)]);
            let lost = lacks(&mut s);
            assert_eq!(block.chunks[0].1, [5]);
            let gone = if whole_block {
                range(4, 6)
            } else {
                range(5, 5)
            };
            assert_eq!(lost, [gone]);
            // The copy is good for all else.
            call(&mut s, verify(1, 6)).unwrap();

            let s = restart(s, &d);
            let found = &s.startup().epochs[0];
            assert!(!found.clean && found.durable < off(6), "{found:?}");
            assert_eq!(found.unavailable, lost);
            assert_eq!(s.startup().copies.len(), 1);
        }
    }
}
