use super::damage::Dice;
use super::schedules::SHARDS;
use super::*;
use crate::recent::Recent;
use autobus_core::hash::shard_of;

// Nothing stays in memory, little does, and everything.
const KEPT: [usize; 3] = [0, 2_000, 1 << 30];

struct Rig {
    stores: Vec<Store>,
    records: BTreeMap<EpochKey, Vec<Record>>,
    floors: BTreeMap<EpochKey, u64>,
    dice: Dice,
}

fn member_of(shard: u32) -> Member {
    Member {
        key: blocks::key_of(shard, 1),
        ..member()
    }
}

// One queue has one record in `apart`, the other one the rest.
pub(super) fn queue_of(shard: u32, rare: bool) -> QueueName {
    let names = (0..).map(|n| QueueName::new(&format!("q{n}")).unwrap());
    let mut names = names.filter(|name| shard_of(name, SHARDS).0 == shard);
    names.nth(rare as usize).unwrap()
}

fn record_of(shard: u32, n: u64, apart: u64) -> Record {
    Record::new(RecordFields {
        position: Position::new(member().key.generation, Epoch::FIRST, off(n)).unwrap(),
        queue: queue_of(shard, n.is_multiple_of(apart)),
        timestamp_ms: n,
        headers: Bytes::new(),
        payload: Bytes::from(vec![n as u8; 40 + n as usize % 90]),
        msg_id: n.is_multiple_of(3).then(|| Bytes::from(format!("id-{n}"))),
    })
}

fn plain(op: &ReadOp, records: &[Record]) -> Result<ReadPage, StoreError> {
    let mut page = crate::read::empty(op);
    let mut left = op.max_bytes;
    for r in &records[op.after.get() as usize..op.through.get() as usize] {
        let at = r.position().offset();
        let size = match &op.select {
            Select::Queue(queue) if queue == r.queue() => r.encoded_len() as u64,
            Select::Ids if r.msg_id().is_some() => IdHit {
                offset: at,
                queue: r.queue().clone(),
                msg_id: r.msg_id().unwrap().clone(),
            }
            .encoded_len() as u64,
            _ => {
                page.scanned_through = at;
                continue;
            }
        };
        if size > left {
            if left == op.max_bytes {
                return Err(StoreError::TooLarge { required: size });
            }
            page.scanned_through = off(at.get() - 1);
            break;
        }
        left -= size;
        page.scanned_through = at;
        let count = match &mut page.items {
            ReadItems::Records(items) => {
                items.push(r.clone());
                items.len()
            }
            ReadItems::Ids(items) => {
                items.push(IdHit {
                    offset: at,
                    queue: r.queue().clone(),
                    msg_id: r.msg_id().unwrap().clone(),
                });
                items.len()
            }
        };
        if count == op.max_items as usize {
            break;
        }
    }
    Ok(page)
}

// Without a step of the flusher, so that a flush can be under way.
fn page(s: &mut Store, op: ReadOp) -> Result<ReadPage, StoreError> {
    let ticket = match s.submit(StoreOp::Read(op), NOW)? {
        Started::Ready(StoreReply::Page(page)) => return Ok(page),
        Started::Pending(ticket) => ticket,
        other => panic!("{other:?}"),
    };
    loop {
        s.step(Worker::Cold(0));
        while let Some(event) = s.poll() {
            match event {
                StoreEvent::Complete { ticket: of, result } if of == ticket => {
                    return result.map(|reply| match reply {
                        StoreReply::Page(page) => page,
                        other => panic!("{other:?}"),
                    });
                }
                _ => {}
            }
        }
    }
}

impl Rig {
    fn new(seed: u64) -> Self {
        let open = |tail_bytes| {
            let cfg = Config {
                shards: SHARDS,
                tail_bytes,
                partition_bytes: 40_960,
                index_bytes: 1 << 20,
                ..config()
            };
            let mut s = Memory::default().open(cfg).unwrap();
            call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
            s
        };
        Self {
            stores: KEPT.into_iter().map(open).collect(),
            records: BTreeMap::new(),
            floors: BTreeMap::new(),
            dice: Dice(seed),
        }
    }

    fn append(&mut self, apart: u64) {
        let member = member_of(self.dice.roll(2) as u32);
        let known = self.records.entry(member.key).or_default();
        let first = known.len() as u64 + 1;
        let last = first + self.dice.roll(4);
        let records = (first..=last).map(|n| record_of(member.key.shard.0, n, apart));
        let append = Append {
            member,
            required_slot: Slot(12),
            committed: off(0),
            records: records.collect(),
        };
        known.extend(append.records.iter().cloned());
        for s in &mut self.stores {
            if call(s, StoreOp::Append(append.clone())).is_err() {
                // No room before the flush is through.
                drive(s);
                call(s, StoreOp::Append(append.clone())).unwrap();
            }
            if self.dice.roll(2) == 0 {
                s.submit(StoreOp::Flush, NOW).unwrap();
            }
            for _ in 0..self.dice.roll(12) {
                s.step(Worker::Flusher);
            }
            while s.poll().is_some() {}
        }
    }

    fn trim(&mut self) {
        let key = member_of(self.dice.roll(2) as u32).key;
        let end = self.records.get(&key).map_or(0, Vec::len) as u64;
        let floor = self.floors.entry(key).or_default();
        *floor += self.dice.roll(1 + (end - *floor) / 3);
        let trimmed = Trimmed::Through(off(*floor));
        for s in &mut self.stores {
            let floors = vec![Floor { key, trimmed }];
            let applied = Slot(100);
            call(s, StoreOp::SetFloors { applied, floors }).unwrap();
        }
    }

    // Returns how many records the page has passed over.
    fn read(&mut self) -> u64 {
        let shard = self.dice.roll(2) as u32;
        let key = member_of(shard).key;
        let Some(records) = self.records.get(&key) else {
            return 0;
        };
        let after = self.dice.roll(records.len() as u64);
        let through = match self.dice.roll(2) {
            0 => records.len() as u64,
            _ => after + 1 + self.dice.roll(records.len() as u64 - after),
        };
        let op = ReadOp {
            key,
            after: off(after),
            through: off(through),
            select: match self.dice.roll(4) {
                0 => Select::Ids,
                1 => Select::Queue(queue_of(shard, false)),
                _ => Select::Queue(queue_of(shard, true)),
            },
            start_ms: None,
            max_items: 1 + self.dice.roll(6) as u32,
            max_bytes: [100, 400, 1 << 20][self.dice.roll(3) as usize],
            deadline: MonoTime::from_millis(60_000),
        };
        let floor = off(self.floors.get(&key).copied().unwrap_or(0));
        let wanted = match off(after) < floor {
            true => Err(StoreError::Trimmed { floor }),
            false => plain(&op, records),
        };
        for (s, kept) in self.stores.iter_mut().zip(KEPT) {
            assert_eq!(page(s, op.clone()), wanted, "{kept} kept: {op:?}");
        }
        wanted.map_or(0, |page| page.scanned_through.get() - after)
    }
}

#[test]
fn a_page_is_the_same_wherever_its_records_are() {
    let mut furthest = 0;
    for seed in 0..60 {
        let mut rig = Rig::new(seed);
        let apart = 2 + rig.dice.roll(60);
        for _ in 0..80 {
            rig.append(apart);
            if rig.dice.roll(6) == 0 {
                rig.trim();
            }
            furthest = furthest.max(rig.read());
        }
    }
    assert!(furthest > 60, "{furthest}");
}

// Ten blocks with two records each. The queue has one in every second one.
fn ten_blocks() -> (Memory, Store, Vec<Record>, ReadOp) {
    let d = Memory::default();
    let cfg = Config {
        shards: SHARDS,
        ..config()
    };
    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let records: Vec<_> = (1..=20).map(|n| record_of(0, n, 4)).collect();
    for two in records.chunks(2) {
        let append = Append {
            member: member_of(0),
            required_slot: Slot(12),
            committed: off(0),
            records: two.to_vec(),
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert_eq!(s.listed(), (1, 10));
    let op = ReadOp {
        key: member_of(0).key,
        select: Select::Queue(queue_of(0, true)),
        ..read(20)
    };
    (d, s, records, op)
}

// What a page came to if `meanwhile` happens after some steps of its reads.
fn interrupted(
    steps: usize,
    meanwhile: impl Fn(&Memory, &mut Store),
) -> (Result<ReadPage, StoreError>, Vec<Record>) {
    let (d, mut s, records, op) = ten_blocks();
    let Started::Pending(ticket) = s.submit(StoreOp::Read(op), NOW).unwrap() else {
        panic!()
    };
    let mut done = Vec::new();
    for _ in 0..steps {
        s.step(Worker::Cold(0));
        done.extend(std::iter::from_fn(|| s.poll()));
    }
    meanwhile(&d, &mut s);
    done.extend(drive(&mut s));
    let mut results = done.into_iter().filter_map(|event| match event {
        StoreEvent::Complete { ticket: of, result } if of == ticket => Some(result),
        _ => None,
    });
    let result = results.next().unwrap().map(|reply| match reply {
        StoreReply::Page(page) => page,
        other => panic!("{other:?}"),
    });
    assert_eq!(results.next(), None);
    (result, records)
}

// It ends in front of what is missing, with all that it has until there.
fn ends_early(page: &ReadPage, records: &[Record]) -> bool {
    let through = page.scanned_through.get();
    let found = records[..through as usize].iter();
    let found = found.filter(|r| r.position().offset().get().is_multiple_of(4));
    assert_eq!(page.items, ReadItems::Records(found.cloned().collect()));
    through < 20
}

#[test]
fn a_page_that_goes_on_ends_where_records_are_trimmed_meanwhile() {
    let mut early = 0;
    for steps in 0..30 {
        let (page, records) = interrupted(steps, |_, s| {
            let floors = vec![Floor {
                key: member_of(0).key,
                trimmed: Trimmed::Through(off(14)),
            }];
            let applied = Slot(100);
            call(s, StoreOp::SetFloors { applied, floors }).unwrap();
        });
        early += ends_early(&page.unwrap(), &records) as u32;
    }
    assert!(early > 3, "{early}");
}

#[test]
fn a_page_that_goes_on_ends_in_front_of_what_does_not_read() {
    // The index says of the others that nothing of the queue is in there.
    for block in (1..10u64).step_by(2) {
        // Two of them are in a file.
        let (page, records) = interrupted(0, |d, _| {
            let path = partition::data_path(1 + block / 2);
            let is_it =
                |of: &damage::Written| (&of.path, of.at) == (&path, (block % 2) as usize * 4_096);
            damage::ruin(d, damage::written(d).iter().find(|of| is_it(of)).unwrap());
        });
        let page = page.unwrap();
        assert!(ends_early(&page, &records));
        assert_eq!(page.scanned_through, off(block * 2));
    }
}

// The damage is in another epoch, so the page goes on past it.
#[test]
fn what_an_early_part_of_a_page_finds_broken_is_not_forgotten() {
    let d = Memory::default();
    let cfg = Config {
        shards: SHARDS,
        ..config()
    };
    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for n in 1..=10 {
        for shard in 0..2 {
            let append = Append {
                member: member_of(shard),
                required_slot: Slot(12),
                committed: off(0),
                records: vec![record_of(shard, n, 4)],
            };
            call(&mut s, StoreOp::Append(append)).unwrap();
        }
        call(&mut s, StoreOp::Flush).unwrap();
    }
    let block = damage::written(&d).swap_remove(0);
    let of_other = |key: &EpochKey| *key == member_of(1).key;
    let chunk = block.keys.iter().position(of_other).unwrap();
    d.corrupt(&block.path, block.chunks[chunk].0 + 8, 0x80)
        .unwrap();
    // The page has to look at the whole block for that.
    d.inject(Fault::ReadGlitch(0));
    let page = StoreOp::Read(ReadOp {
        key: member_of(0).key,
        select: Select::Copy,
        ..read(10)
    });
    let StoreReply::Page(page) = call(&mut s, page).unwrap() else {
        panic!()
    };
    assert_eq!(page.scanned_through, off(10));
    let more = |shard| {
        StoreOp::Append(Append {
            member: member_of(shard),
            required_slot: Slot(12),
            committed: off(0),
            records: vec![record_of(shard, 11, 4)],
        })
    };
    for (shard, lost) in [(0, vec![]), (1, vec![range(1, 1)])] {
        // It goes on all the same, and says so at the end.
        call(&mut s, more(shard)).unwrap();
        let (member, applied) = (member_of(shard), Slot(30));
        call(&mut s, StoreOp::Fence { member, applied }).unwrap();
        let Ok(StoreReply::Sealed(said)) = call(&mut s, StoreOp::Seal { member }) else {
            panic!()
        };
        assert_eq!((said.clean, said.unavailable), (lost.is_empty(), lost));
    }
}

#[test]
fn a_page_that_goes_on_is_given_up_when_its_time_is_over() {
    let mut late = 0;
    for steps in 0..30 {
        let (page, records) = interrupted(steps, |_, s| {
            s.advance(MonoTime::from_millis(60_001), 0);
        });
        match page {
            Ok(page) => assert!(!ends_early(&page, &records)),
            Err(error) => {
                assert_eq!(error, StoreError::Busy);
                late += 1;
            }
        }
    }
    assert!((4..30).contains(&late), "{late}");

    // Nor is it read to its end first.
    let steps = |now| {
        let (_d, mut s, _, op) = ten_blocks();
        s.submit(StoreOp::Read(op), NOW).unwrap();
        s.advance(now, 0);
        let mut steps = 0;
        while s.poll().is_none() {
            assert!(s.step(Worker::Cold(0)));
            steps += 1;
        }
        steps
    };
    let (all, few) = (steps(NOW), steps(MonoTime::from_millis(60_001)));
    assert!(few * 3 < all, "{few} of {all}");
}

// The pages of a copy up to `last`, by where each ends, if every block has
// `each` records.
fn copy_of(last: u64, each: usize, after: u64, max_items: u32) -> Vec<u64> {
    let cfg = Config {
        shards: SHARDS,
        partition_bytes: 1 << 20,
        ..config()
    };
    let mut s = Memory::default().open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let records: Vec<_> = (1..=last).map(|n| record_of(0, n, 4)).collect();
    for block in records.chunks(each) {
        let append = Append {
            member: member_of(0),
            required_slot: Slot(12),
            committed: off(0),
            records: block.to_vec(),
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    assert_eq!(s.listed(), (1, last.div_ceil(each as u64) as usize));
    let whole = ReadOp {
        key: member_of(0).key,
        select: Select::Queue(queue_of(0, false)),
        max_items: 1_000,
        ..read(last)
    };
    let own = page(&mut s, whole.clone()).unwrap();
    assert_eq!(own.scanned_through, off(last), "of a queue");
    let mut ends = vec![after];
    while ends[ends.len() - 1] < last {
        let from = ends[ends.len() - 1];
        let copy = ReadOp {
            select: Select::Copy,
            after: off(from),
            max_items,
            ..whole.clone()
        };
        let page = page(&mut s, copy).unwrap();
        let to = page.scanned_through.get();
        assert!(from < to, "a page without records after {from}");
        let found = records[from as usize..to as usize].to_vec();
        assert_eq!(page.items, ReadItems::Records(found));
        ends.push(to);
    }
    ends.split_off(1)
}

#[test]
fn a_page_of_a_copy_ends_after_so_many_blocks_and_the_next_goes_on_there() {
    const BLOCKS: u64 = crate::read::COPY_BLOCKS as u64;
    // The last page ends with the epoch, also if that is after just as many.
    let thin = copy_of(3 * BLOCKS - 5, 1, 0, 100);
    assert_eq!(thin, [BLOCKS, 2 * BLOCKS, 3 * BLOCKS - 5]);
    assert_eq!(copy_of(2 * BLOCKS, 1, 0, 100), [BLOCKS, 2 * BLOCKS]);
    // One that begins within a block takes the rest of that for one.
    let from_within = copy_of(4 * BLOCKS, 2, 1, 100);
    assert_eq!(from_within, [2 * BLOCKS, 4 * BLOCKS]);
    // With more in each block the items come first.
    assert_eq!(copy_of(200, 10, 0, 100), [100, 200]);
    assert_eq!(copy_of(20, 1, 0, 7), [7, 14, 20]);
}

#[test]
fn a_store_knows_of_no_block_that_is_trimmed() {
    let (_d, mut s, _, _) = ten_blocks();
    let raise = |s: &mut Store, trimmed| {
        let floors = vec![Floor {
            key: member_of(0).key,
            trimmed,
        }];
        let applied = Slot(100);
        call(s, StoreOp::SetFloors { applied, floors }).unwrap();
        while !drive(s).is_empty() || s.step(Worker::Remover) {}
    };
    let write = |s: &mut Store, first| {
        let append = Append {
            member: member_of(0),
            required_slot: Slot(12),
            committed: off(0),
            records: vec![record_of(0, first, 4), record_of(0, first + 1, 4)],
        };
        call(s, StoreOp::Append(append)).unwrap();
        s.submit(StoreOp::Flush, NOW).unwrap();
    };
    // A block that is trimmed in part stays, and so does what is behind it.
    write(&mut s, 21);
    raise(&mut s, Trimmed::Through(off(13)));
    assert_eq!(s.listed(), (1, 5));
    raise(&mut s, Trimmed::Through(off(14)));
    assert_eq!(s.listed(), (1, 4));

    // The floor overtakes two records that are on their way.
    let (_d, mut s, _, _) = ten_blocks();
    write(&mut s, 21);
    raise(&mut s, Trimmed::Through(off(22)));
    assert_eq!(s.listed(), (0, 0));

    // A start finds the last block that is trimmed, for the next one is in
    // the same file.
    let (d, mut s, _, _) = ten_blocks();
    raise(&mut s, Trimmed::Through(off(14)));
    drop(s);
    d.crash();
    assert_eq!(removal::parts(&d), [4, 5]);
    let cfg = Config {
        shards: SHARDS,
        ..config()
    };
    assert_eq!(d.open(cfg).unwrap().listed(), (1, 3));
}

#[test]
fn what_stays_of_a_batch_keeps_its_places_and_its_room() {
    let mut batch = partition::Batch::new(1 << 20).unwrap();
    let room = batch.records.capacity();
    for n in 1..=6 {
        for shard in 0..2 {
            batch.extend(member_of(shard).key, [record_of(shard, n, 4)]);
        }
    }
    let bytes = batch.bytes;
    let (gone, kept) = (member_of(0).key, member_of(1).key);
    batch.retain(|key| key == kept);
    assert_eq!(batch.records.capacity(), room);
    assert_eq!(batch.bytes, bytes / 2);
    assert!(!batch.has(gone));
    let of = batch.of(kept, off(3)).cloned();
    let wanted: Vec<_> = (3..=6).map(|n| record_of(1, n, 4)).collect();
    assert_eq!(of.collect::<Vec<_>>(), wanted);
}

#[test]
fn no_more_stays_in_memory_than_the_limit() {
    let mut recent = Recent::default();
    // That is what the last three of them have.
    let last = [(0, 7), (1, 7), (0, 8), (1, 8), (0, 9)];
    let last = last.map(|(shard, n)| block::charge(&record_of(shard, n, 4)));
    let limit = last.into_iter().sum();
    for n in 1..=9 {
        let records = (0..2).map(|shard| (member_of(shard).key, record_of(shard, n, 4)));
        let held = [0, 1].map(|shard| (member_of(shard).key, range(n, n)));
        // The third block and every third after it has nothing of the other.
        let some = if n % 3 == 0 { 1 } else { 2 };
        recent.add(&held[..some], records.take(some));
        recent.shrink(limit);
    }
    let of = |shard: u32| {
        let records = recent.of(member_of(shard).key, off(1));
        let offsets = records.map(|r| r.position().offset().get());
        offsets.collect::<Vec<_>>()
    };
    assert_eq!((of(0), of(1)), (vec![7, 8, 9], vec![7, 8]));
    recent.shrink(0);
    assert_eq!(recent.size(), 0);
}
