//! What a stretch has of each queue, by the index, the blocks and memory.

use super::damage::Dice;
use super::*;
use autobus_core::hash::shard_of;
use autobus_core::range::union;

/// Checks an answer against the records one by one. `queue_of` says whose
/// record an offset has, `floor` is where the epoch was trimmed when the
/// count began. What the answer calls missing is for the caller to judge.
pub(super) fn verify(
    op: &CountOp,
    page: &CountPage,
    floor: u64,
    queue_of: impl Fn(u64) -> QueueName,
) {
    let first = op.after.get() + 1;
    let last = page.scanned_through.get();
    assert!(first <= last && last <= op.through.get(), "{page:?}");
    let trimmed = (first <= floor).then(|| range(first, floor.min(op.through.get())));
    assert_eq!(page.trimmed, trimmed, "{op:?}");
    let first = first.max(floor.saturating_add(1));
    let mut end = 0;
    for hole in &page.missing {
        assert!(end == 0 || hole.first().get() > end + 1, "{page:?}");
        assert!(first <= hole.first().get(), "{page:?}");
        end = hole.last().get();
    }
    assert!(end <= last && page.missing.len() <= CountPage::MAX_MISSING);
    let mut all: BTreeMap<QueueName, QueueCount> = BTreeMap::new();
    for n in first..=last {
        if page.missing.iter().any(|hole| hole.contains(off(n))) {
            continue;
        }
        let queue = queue_of(n);
        let count = all.entry(queue.clone()).or_insert(QueueCount {
            queue,
            span: range(n, n),
            records: 0,
        });
        count.span = range(count.span.first().get(), n);
        count.records += 1;
    }
    let (items, bytes) = match &op.of {
        CountOf::Queue(queue) => {
            all.retain(|name, _| name == queue);
            (1, u64::MAX)
        }
        CountOf::Names {
            after,
            max_items,
            max_bytes,
        } => {
            all.retain(|name, _| after.as_ref().is_none_or(|after| after < name));
            (*max_items as usize, *max_bytes)
        }
    };
    let mut left = bytes;
    let fits = |count: &QueueCount| {
        let size = count.encoded_len() as u64;
        let fits = size <= left;
        left = left.saturating_sub(size);
        fits
    };
    let wanted: Vec<_> = all.values().take(items).cloned().take_while(fits).collect();
    assert_eq!(page.more, wanted.len() < all.len(), "{op:?}");
    assert_eq!(page.queues, wanted, "{op:?}");
}

fn names(after: Option<QueueName>, max_items: u32, max_bytes: u64) -> CountOf {
    CountOf::Names {
        after,
        max_items,
        max_bytes,
    }
}

pub(super) fn all() -> CountOf {
    names(None, u32::MAX, u64::MAX)
}

fn stretch(after: u64, through: u64, of: CountOf) -> CountOp {
    CountOp {
        key: member().key,
        after: off(after),
        through: off(through),
        of,
        deadline: MonoTime::from_millis(60_000),
    }
}

fn counted(reply: StoreReply) -> CountPage {
    match reply {
        StoreReply::Counted(page) => page,
        other => panic!("{other:?}"),
    }
}

fn count(s: &mut Store, op: &CountOp) -> Result<CountPage, StoreError> {
    call(s, StoreOp::Count(op.clone())).map(counted)
}

// Without a step of the flusher, so that a flush can be under way.
fn beside(s: &mut Store, op: &CountOp) -> CountPage {
    let ticket = match s.submit(StoreOp::Count(op.clone()), NOW).unwrap() {
        Started::Ready(reply) => return counted(reply),
        Started::Pending(ticket) => ticket,
    };
    loop {
        s.step(Worker::Cold(0));
        while let Some(event) = s.poll() {
            if let StoreEvent::Complete { ticket: of, result } = event
                && of == ticket
            {
                return counted(result.unwrap());
            }
        }
    }
}

fn name(shard: u32, n: u64) -> QueueName {
    let tail = "x".repeat((n * 37 % 120) as usize);
    let names = (0..).map(|i| QueueName::new(&format!("q{n}.{i}{tail}")).unwrap());
    let mut names = names.filter(|name| shard_of(name, 2).0 == shard);
    names.next().unwrap()
}

fn member_of(epoch: u32, shard: u32) -> Member {
    Member {
        key: EpochKey {
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).unwrap(),
            ..member().key
        },
        ..member()
    }
}

const WHOLE: u64 = Offset::MAX.get();

struct Rig {
    d: Memory,
    s: Store,
    dice: Dice,
    now: u64,
    slot: u64,
    member: Vec<Member>,
    names: Vec<Vec<QueueName>>,
    records: BTreeMap<EpochKey, Vec<Record>>,
    floors: BTreeMap<EpochKey, u64>,
    seen: BTreeMap<&'static str, u32>,
}

impl Rig {
    fn new(seed: u64) -> Self {
        let mut dice = Dice(seed);
        let segment_bytes = [4_096, 16_384, 65_536][dice.roll(3) as usize];
        let cfg = Config {
            shards: 2,
            segment_bytes,
            buffer_bytes: 65_536,
            partition_bytes: segment_bytes as u64 * (1 + dice.roll(4)),
            index_bytes: 1 << 20,
            ..config()
        };
        let d = Memory::default();
        let mut s = d.open(cfg).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let kinds = 1 + dice.roll(12);
        Self {
            d,
            s,
            dice,
            now: 0,
            slot: 100,
            member: vec![member_of(1, 0), member_of(1, 1), member_of(2, 0)],
            names: [0, 1]
                .map(|shard| (0..kinds).map(|n| name(shard, n)).collect())
                .into(),
            records: BTreeMap::new(),
            floors: BTreeMap::new(),
            seen: BTreeMap::new(),
        }
    }

    fn append(&mut self) {
        let member = self.member[self.dice.roll(3) as usize];
        if self.floors.get(&member.key) == Some(&WHOLE) {
            return;
        }
        let of = &self.names[member.key.shard.0 as usize];
        let known = self.records.entry(member.key).or_default();
        let first = known.len() as u64 + 1;
        let last = first + self.dice.roll(6);
        let records = (first..=last).map(|n| {
            let at = self.dice.roll(of.len() as u64) as usize;
            Record::new(RecordFields {
                position: Position::new(member.key.generation, member.key.epoch, off(n)).unwrap(),
                queue: of[at].clone(),
                timestamp_ms: n,
                headers: Bytes::new(),
                payload: Bytes::from(vec![n as u8; self.dice.roll(90) as usize]),
                msg_id: None,
            })
        });
        let append = Append {
            member,
            required_slot: Slot(12),
            committed: off(0),
            records: records.collect(),
        };
        known.extend(append.records.iter().cloned());
        call(&mut self.s, StoreOp::Append(append)).unwrap();
    }

    fn trim(&mut self) {
        let key = self.member[self.dice.roll(3) as usize].key;
        let end = self.records.get(&key).map_or(0, Vec::len) as u64;
        let floor = self.floors.entry(key).or_default();
        // Little is left of an epoch if one behind it is trimmed as well.
        if *floor == WHOLE || (key == self.member[2].key && self.dice.roll(8) > 0) {
            return;
        }
        *floor += self.dice.roll(1 + (end - *floor) / 3);
        let through = off(*floor);
        if key == self.member[2].key {
            self.floors.insert(self.member[0].key, WHOLE);
        }
        self.slot += 1;
        let told = StoreOp::SetFloors {
            applied: Slot(self.slot),
            floors: vec![Floor {
                key,
                trimmed: Trimmed::Through(through),
            }],
        };
        call(&mut self.s, told).unwrap();
    }

    // Any index file gets a bit wrong, anywhere.
    fn spoil(&mut self) {
        let part = 1 + self.dice.roll(6);
        let path = index::path(part);
        let len = self.d.bytes(&path).map_or(0, |bytes| bytes.len());
        if len > 0 {
            let at = self.dice.roll(len as u64) as usize;
            self.d.corrupt(&path, at, 1 << self.dice.roll(8)).unwrap();
        }
    }

    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }

    // Asks for a stretch until all of it is answered for.
    fn count(&mut self) {
        let member = self.member[self.dice.roll(3) as usize];
        let key = member.key;
        let Some(records) = self.records.get(&key).cloned() else {
            return;
        };
        let of = &self.names[key.shard.0 as usize];
        let some = of[self.dice.roll(of.len() as u64) as usize].clone();
        let of = match self.dice.roll(4) {
            0 => CountOf::Queue(some),
            1 => all(),
            2 => names(Some(some), 1 + self.dice.roll(4) as u32, u64::MAX),
            _ => names(
                None,
                1 + self.dice.roll(12) as u32,
                283 + self.dice.roll(900),
            ),
        };
        let end = records.len() as u64;
        let after = self.dice.roll(end);
        let through = match self.dice.roll(2) {
            0 => end,
            _ => after + 1 + self.dice.roll(end - after),
        };
        let mut op = CountOp {
            key,
            ..stretch(after, through, of)
        };
        let floor = self.floors.get(&key).copied().unwrap_or(0);
        for answers in 1.. {
            let page = beside(&mut self.s, &op);
            let queue_of = |n| records[n as usize - 1].queue().clone();
            verify(&op, &page, floor, queue_of);
            assert_eq!(page.missing, [], "{op:?}");
            if page.more {
                self.note("not all names");
            }
            if page.trimmed.is_some() {
                self.note("partly trimmed");
            }
            op.after = page.scanned_through;
            if op.after == op.through {
                self.note(match answers {
                    1 => "one answer",
                    _ => "several answers",
                });
                return;
            }
        }
    }

    fn turn(&mut self) {
        match self.dice.roll(20) {
            0..=6 => self.append(),
            7..=9 => drop(self.s.submit(StoreOp::Flush, NOW)),
            10 => {
                self.now += 11_000;
                self.s.advance(MonoTime::from_millis(self.now % 50_000), 0);
            }
            11 => self.trim(),
            12 => self.spoil(),
            13 => {
                drive(&mut self.s);
            }
            _ => self.count(),
        }
        for _ in 0..self.dice.roll(12) {
            self.s.step(Worker::Flusher);
        }
        while self.s.poll().is_some() {}
    }
}

#[test]
fn a_count_agrees_with_the_records_wherever_they_are() {
    let mut seen: BTreeMap<_, u32> = BTreeMap::new();
    for seed in 0..200 {
        let mut rig = Rig::new(seed);
        for _ in 0..80 {
            rig.turn();
        }
        for (what, times) in rig.seen {
            *seen.entry(what).or_default() += times;
        }
    }
    println!("{seen:?}");
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert!(seen.values().all(|times| *times > 200), "{seen:?}");
}

fn begin(d: &Memory, slot: u64, segment_bytes: usize) -> Store {
    let cfg = Config {
        segment_bytes,
        partition_bytes: 1 << 20,
        index_bytes: 4 << 20,
        buffer_bytes: 1 << 20,
        ..config()
    };
    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(slot))).unwrap();
    s
}

fn again(s: Store, d: &Memory, slot: u64) -> Store {
    drop(s);
    d.crash();
    begin(d, slot, 1 << 20)
}

// Two queues in turn, with this many records in each block.
fn blocks_of(records: u64, each: u64, segment_bytes: usize) -> (Memory, Store) {
    let d = Memory::default();
    let mut s = begin(&d, 1, segment_bytes);
    for first in (1..=records).step_by(each as usize) {
        call(&mut s, append(first, records.min(first + each - 1))).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    (d, s)
}

#[test]
fn a_closed_file_tells_of_itself_at_once_and_what_it_is_made_from_stands_in_for_that() {
    let (d, s) = blocks_of(9, 3, 4_096);
    drop(s);
    d.crash();
    let mut s = begin(&d, 60, 4_096);
    let index = index::path(1);
    // A segment for each block, and what they have between them.
    assert_eq!(d.bytes(&index).unwrap().len(), 4 * 4_096);
    assert_eq!(&d.bytes(&index).unwrap()[3 * 4_096..][..8], b"ABFILE01");
    let segments = || (0..3).for_each(|n| d.corrupt(&index, n * 4_096 + 9, 1).unwrap());
    let file = || d.corrupt(&index, 3 * 4_096 + 20, 1).unwrap();
    let blocks = || (0..3).for_each(|n| d.corrupt(FILE, n * 4_096 + 20, 1).unwrap());
    let ops = [all(), CountOf::Queue(record(2).queue().clone())].map(|of| stretch(0, 9, of));
    let mut check = |missing: &[OffsetRange]| {
        for op in &ops {
            assert_eq!(lacks(&mut s, op), missing);
        }
    };
    blocks();
    segments();
    check(&[]);
    segments();
    file();
    check(&[]);
    blocks();
    segments();
    check(&[]);
    blocks();
    check(&[range(1, 9)]);
}

fn single(shard: u32, offset: u64, queue: QueueName) -> StoreOp {
    let member = member_of(1, shard);
    let record = Record::new(RecordFields {
        position: Position::new(member.key.generation, member.key.epoch, off(offset)).unwrap(),
        queue,
        timestamp_ms: 0,
        headers: Bytes::new(),
        payload: Bytes::new(),
        msg_id: None,
    });
    StoreOp::Append(Append {
        member,
        required_slot: Slot(12),
        committed: off(0),
        records: vec![record],
    })
}

#[test]
fn a_file_with_very_many_names_is_counted_by_its_segments() {
    let d = Memory::default();
    let mut s = begin(&d, 1, 65_536);
    let queue_of = |n: u64| QueueName::new(&format!("{:0200}", n * 7 % 300)).unwrap();
    for n in 1..=300 {
        call(&mut s, single(0, n, queue_of(n))).unwrap();
    }
    call(&mut s, StoreOp::Flush).unwrap();
    let mut s = again(s, &d, 60);
    let index = d.bytes(&index::path(1)).unwrap();
    assert!(!index.windows(8).any(|bytes| bytes == b"ABFILE01"));
    for of in [all(), CountOf::Queue(queue_of(5)), names(None, 7, 1 << 20)] {
        let op = stretch(0, 300, of);
        let page = count(&mut s, &op).unwrap();
        verify(&op, &page, 0, queue_of);
        assert_eq!(page.missing, []);
    }
}

// The names of both kinds of directories are in several parts.
#[test]
fn every_queue_is_found_by_its_name_and_none_that_is_not_there() {
    let d = Memory::default();
    let mut s = begin(&d, 1, 65_536);
    let name = |n: u64| QueueName::new(&format!("{n:060}")).unwrap();
    // Those with an odd number are not there.
    let queue_of = |n: u64| name(n * 7 % 40 * 2);
    for n in 1..=40 {
        call(&mut s, single(0, n, queue_of(n))).unwrap();
    }
    call(&mut s, StoreOp::Flush).unwrap();
    index_all(&mut s);
    for closed in [false, true] {
        let index = d.bytes(&index::path(1)).unwrap();
        assert_eq!(index.windows(8).any(|bytes| bytes == b"ABFILE01"), closed);
        for n in 0..81 {
            let op = stretch(0, 40, CountOf::Queue(name(n)));
            verify(&op, &count(&mut s, &op).unwrap(), 0, queue_of);
            let page = ReadOp {
                select: Select::Queue(name(n)),
                ..read(40)
            };
            let Ok(StoreReply::Page(page)) = call(&mut s, StoreOp::Read(page)) else {
                panic!("{n}")
            };
            let ReadItems::Records(found) = page.items else {
                panic!("{n}")
            };
            let found: Vec<_> = found.iter().map(|r| r.position().offset().get()).collect();
            let there: Vec<_> = (1..=40).filter(|at| queue_of(*at) == name(n)).collect();
            assert_eq!((found, page.scanned_through), (there, off(40)), "{n}");
        }
        s = again(s, &d, 60 + u64::from(closed));
    }
}

#[test]
fn a_gap_between_two_blocks_of_a_segment_is_named() {
    let (d, mut s) = blocks_of(9, 3, 65_536);
    index_all(&mut s);
    let block = &damage::written(&d)[1];
    d.corrupt(&block.path, block.at, 0x80).unwrap();
    let ops = [all(), CountOf::Queue(record(4).queue().clone())].map(|of| stretch(0, 9, of));
    // The index has the number of what went bad since.
    assert_eq!(ops.each_ref().map(|op| lacks(&mut s, op)), [[], []]);
    let mut s = again(s, &d, 60);
    for op in &ops {
        assert_eq!(lacks(&mut s, op), [range(4, 6)]);
    }
}

// The index of a file that is still written to is there after a while.
fn index_all(s: &mut Store) {
    s.advance(MonoTime::from_millis(11_000), 0);
    drive(s);
}

// Asks until all of a stretch is answered for. Returns what is missing.
fn lacks(s: &mut Store, op: &CountOp) -> Vec<OffsetRange> {
    let mut op = op.clone();
    let mut missing = Vec::new();
    while op.after < op.through {
        let page = count(s, &op).unwrap();
        verify(&op, &page, 0, |n| record(n).queue().clone());
        missing.extend(page.missing);
        op.after = page.scanned_through;
    }
    union(missing)
}

fn check(s: &mut Store, op: &CountOp, missing: &[OffsetRange]) -> CountPage {
    let page = count(s, op).unwrap();
    verify(op, &page, 0, |n| record(n).queue().clone());
    assert_eq!(page.missing, missing);
    page
}

#[test]
fn a_block_that_a_copy_or_the_stretch_cuts_is_counted_in_part() {
    let (d, mut s) = blocks_of(12, 6, 65_536);
    call(&mut s, fence()).unwrap();
    call(&mut s, seal()).unwrap();
    // The first record of queue `a` in the second block goes bad, and what
    // another member has of it takes its place.
    let block = &damage::written(&d)[1];
    d.corrupt(&block.path, block.chunks[0].0 + 6, 0x80).unwrap();
    call(&mut s, install::copy(1, 12)).unwrap();
    let install = install::page(8, 10, Some(member()));
    call(&mut s, StoreOp::Install(install)).unwrap();
    for indexed in [false, true] {
        for (after, through) in [(0, 12), (1, 12), (0, 11), (8, 9), (2, 3)] {
            for of in [all(), CountOf::Queue(record(1).queue().clone())] {
                let op = stretch(after, through, of);
                // Queue `a` has the odd offsets.
                let bad = [7, 11].into_iter();
                let bad = bad.filter(|n| (after + 1..=through).contains(n));
                let bad: Vec<_> = bad.map(|n| range(n, n)).collect();
                assert_eq!(lacks(&mut s, &op), bad, "{op:?}, {indexed}");
            }
        }
        index_all(&mut s);
    }
}

#[test]
fn damage_is_named_from_the_next_start_on_and_as_soon_as_a_count_meets_it() {
    let (d, mut s) = blocks_of(12, 6, 65_536);
    index_all(&mut s);
    call(&mut s, fence()).unwrap();
    let Ok(StoreReply::Sealed(report)) = call(&mut s, seal()) else {
        panic!()
    };
    assert!(report.clean);
    let block = &damage::written(&d)[1];
    d.corrupt(&block.path, block.chunks[0].0 + 6, 0x80).unwrap();
    // The index has the number, and nobody has looked at the records.
    let op = stretch(0, 12, all());
    check(&mut s, &op, &[]);
    assert_eq!(call(&mut s, seal()), Ok(StoreReply::Sealed(report)));
    // This one has to go through the records of the second block.
    let bad = [range(7, 7), range(9, 9)];
    check(&mut s, &stretch(0, 10, all()), &bad);
    assert!(matches!(call(&mut s, seal()), Err(StoreError::Corrupt(_))));
    let mut s = again(s, &d, 60);
    let bad = [range(7, 7), range(9, 9), range(11, 11)];
    check(&mut s, &op, &bad);
    check(
        &mut s,
        &stretch(6, 12, CountOf::Queue(record(2).queue().clone())),
        &bad,
    );
    // Nothing is left of the second block now.
    d.corrupt(&block.path, block.at, 0x80).unwrap();
    let mut s = again(s, &d, 61);
    check(&mut s, &op, &[range(7, 12)]);
    check(&mut s, &stretch(0, 20, all()), &[range(7, 20)]);
}

#[test]
fn a_count_of_an_epoch_that_is_not_here_names_all_of_it() {
    let (_, mut s) = blocks_of(2, 2, 4_096);
    let op = CountOp {
        key: member_of(4, 0).key,
        ..stretch(3, 9, all())
    };
    let page = count(&mut s, &op).unwrap();
    assert_eq!(page.missing, [range(4, 9)]);
    assert_eq!((page.queues.len(), page.scanned_through), (0, off(9)));
    let nothing = count(&mut s, &stretch(2, 2, all())).unwrap();
    assert_eq!((nothing.trimmed, nothing.scanned_through), (None, off(2)));
    assert_eq!(nothing.missing, []);
}

#[test]
fn an_answer_stops_where_it_would_name_too_many_ranges() {
    let end = 2 * CountPage::MAX_MISSING as u64 + 9;
    let (d, s) = blocks_of(end, end, 1 << 20);
    let block = &damage::written(&d)[0];
    d.corrupt(&block.path, block.chunks[0].0 + 6, 0x80).unwrap();
    let mut s = again(s, &d, 60);
    let op = stretch(0, end, all());
    let page = count(&mut s, &op).unwrap();
    verify(&op, &page, 0, |n| record(n).queue().clone());
    assert_eq!(page.missing.len(), CountPage::MAX_MISSING);
    assert_eq!(page.scanned_through, off(end - 9));
    let op = stretch(end - 9, end, all());
    let rest = check(
        &mut s,
        &op,
        &[1, 3, 5, 7, 9].map(|n| range(end - 9 + n, end - 9 + n)),
    );
    assert_eq!(rest.scanned_through, off(end));
}

#[test]
fn what_cannot_be_read_just_now_ends_an_answer_and_is_not_called_missing() {
    let (d, mut s) = blocks_of(6, 2, 4_096 * 8);
    let op = stretch(0, 6, all());
    d.inject(Fault::ReadRefused(0));
    assert_eq!(count(&mut s, &op), Err(StoreError::Io));
    d.inject(Fault::ReadRefused(4_096));
    let page = check(&mut s, &op, &[]);
    assert_eq!(page.scanned_through, off(2));
    // A sector that is gone is damage.
    d.inject(Fault::ReadError(4_096));
    let page = check(&mut s, &op, &[range(3, 4)]);
    assert_eq!(page.scanned_through, off(6));
}

#[test]
fn a_store_runs_one_count_and_refuses_what_makes_no_sense() {
    let (_, mut s) = blocks_of(6, 2, 4_096);
    let op = stretch(0, 6, all());
    let submit = |s: &mut Store, op: &CountOp| s.submit(StoreOp::Count(op.clone()), NOW);
    let Ok(Started::Pending(ticket)) = submit(&mut s, &op) else {
        panic!()
    };
    assert_eq!(submit(&mut s, &op), Err(StoreError::Busy));
    assert_eq!(s.submit(StoreOp::Shutdown, NOW), Err(StoreError::Busy));
    // The other slot is left to those who read.
    let page = s.submit(StoreOp::Read(read(6)), NOW).unwrap();
    assert!(matches!(page, Started::Pending(_)));
    let done = drive(&mut s);
    let done = |ticket| {
        let of = |event: &StoreEvent| matches!(event, StoreEvent::Complete { ticket: of, .. } if *of == ticket);
        done.iter().filter(|event| of(event)).count()
    };
    assert_eq!(done(ticket), 1);

    let required = QueueCount::MAX_BYTES as u64;
    for (of, error) in [
        (names(None, 0, u64::MAX), StoreError::Invalid),
        (
            names(None, 1, required - 1),
            StoreError::TooLarge { required },
        ),
    ] {
        assert_eq!(submit(&mut s, &stretch(0, 6, of)), Err(error));
    }
    assert_eq!(
        submit(&mut s, &stretch(5, 4, all())),
        Err(StoreError::Invalid)
    );
    let longest = names(None, 1, required);
    assert!(count(&mut s, &stretch(0, 6, longest)).unwrap().more);

    let Ok(Started::Pending(ticket)) = submit(&mut s, &op) else {
        panic!()
    };
    let late = MonoTime::from_millis(60_001);
    s.advance(late, 0);
    let results: Vec<_> = drive(&mut s)
        .into_iter()
        .filter_map(|event| match event {
            StoreEvent::Complete { ticket: of, result } if of == ticket => Some(result),
            _ => None,
        })
        .collect();
    assert_eq!(results, [Err(StoreError::Busy)]);
    assert_eq!(s.submit(StoreOp::Count(op), late), Err(StoreError::Busy));
}
