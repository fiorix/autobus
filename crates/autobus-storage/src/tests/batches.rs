use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::task::Waker;
use std::thread;

use super::damage::Dice;
use super::pages::{KEPT, member_of, plain, record_of};
use super::schedules::SHARDS;
use super::*;
use crate::batch::{BYTES, Batch, Chunk, RECORDS};
use crate::block::Keyed;
use crate::recent::Recent;
use crate::worker::Driver;

// What these have of an epoch from `first` on.
fn part<'a>(
    records: impl IntoIterator<Item = &'a Keyed>,
    key: EpochKey,
    first: u64,
) -> Vec<&'a Record> {
    let records = records.into_iter().filter(|(of, _)| *of == key);
    let records = records.map(|(_, record)| record);
    let from = records.filter(|record| record.position().offset() >= off(first));
    from.collect()
}

fn charge<'a>(records: impl IntoIterator<Item = &'a Keyed>) -> usize {
    let records = records.into_iter();
    records.map(|(_, record)| block::charge(record)).sum()
}

#[test]
fn what_stays_of_a_batch_keeps_its_places() {
    let mut batch = Batch::default();
    for n in 1..=6 {
        for shard in 0..2 {
            batch.extend(member_of(shard).key, [record_of(shard, n, 4)]);
        }
    }
    let bytes = batch.bytes;
    let (gone, kept) = (member_of(0).key, member_of(1).key);
    batch.retain(|key| key == kept);
    assert_eq!(batch.bytes, bytes / 2);
    assert!(!batch.has(gone));
    let of = batch.of(kept, off(3)).cloned();
    let wanted: Vec<_> = (3..=6).map(|n| record_of(1, n, 4)).collect();
    assert_eq!(of.collect::<Vec<_>>(), wanted);
}

// Beside plain lists of what came and of the blocks that were made of it.
#[test]
fn the_newest_blocks_stay_as_wholes_and_the_rest_is_let_go() {
    let (mut shared, mut empty) = (0, 0);
    for seed in 0..40 {
        let mut dice = Dice(seed);
        let mut recent = Recent::default();
        let mut blocks: Vec<Vec<Keyed>> = Vec::new();
        let (mut last, mut left) = ([0; 3], [0; 3]);
        for _ in 0..30 {
            let mut batch = Batch::default();
            let mut came: Vec<Keyed> = Vec::new();
            for _ in 0..=dice.roll(6) {
                let shard = dice.roll(3) as u32;
                let end = &mut last[shard as usize];
                let next = *end + 1..=*end + 1 + dice.roll(5);
                *end = *next.end();
                let records = next.map(|n| record_of(shard, n, 4));
                let records: Vec<_> = records.collect();
                let key = member_of(shard).key;
                batch.extend(key, records.clone());
                came.extend(records.into_iter().map(|record| (key, record)));
            }
            assert!(batch.iter().eq(&came));
            assert_eq!(batch.bytes, charge(&came));
            for chunk in &batch.chunks {
                assert!(chunk.records.len() <= RECORDS);
                assert!(chunk.bytes <= BYTES || chunk.records.len() == 1);
                assert_eq!(chunk.bytes, charge(&chunk.records));
            }
            for (key, through, size) in batch.ends() {
                let of = part(&came, key, 1);
                assert_eq!(through, of.last().unwrap().position().offset());
                let sizes = of.iter().map(|record| record.encoded_len() as u64);
                assert_eq!(size, sizes.sum());
                let first = 1 + dice.roll(through.get() + 1);
                let found: Vec<_> = batch.of(key, off(first)).collect();
                assert_eq!(found, part(&came, key, first));
            }

            let before = recent.bytes() + batch.bytes;
            let mut ends = Vec::new();
            while !came.is_empty() {
                let count = 1 + dice.roll(came.len() as u64) as usize;
                let block: Vec<_> = came.drain(..count).collect();
                let keys: BTreeSet<_> = block.iter().map(|(key, _)| *key).collect();
                ends.push((count, keys.into_iter().collect()));
                blocks.push(block);
            }
            recent.add(batch, ends);
            let limit = [0, 700, 5_000, 20_000][dice.roll(4) as usize];
            let gone = recent.shrink(limit);
            let gone_bytes = gone.iter().map(|chunk| chunk.bytes).sum::<usize>();
            assert_eq!(recent.bytes() + gone_bytes, before);
            assert!(recent.bytes() <= limit);
            for (key, record) in gone.iter().flat_map(|chunk| &chunk.records) {
                let left = &mut left[key.shard.0 as usize];
                *left += 1;
                assert_eq!(record.position().offset().get(), *left, "once, in order");
            }

            let keys = [0, 1, 2].map(|shard| member_of(shard).key);
            let all = keys.map(|key| recent.of(key, off(1)).count());
            let mut stay = all.iter().sum::<usize>();
            let mut at = blocks.len();
            while stay > 0 {
                at -= 1;
                stay = stay.checked_sub(blocks[at].len()).expect("whole blocks");
            }
            let here = || blocks[at..].iter().flatten();
            for key in keys {
                for first in [1, 1 + dice.roll(last[key.shard.0 as usize] + 1)] {
                    let found: Vec<_> = recent.of(key, off(first)).collect();
                    assert_eq!(found, part(here(), key, first), "seed {seed}");
                }
            }
            // A chunk with something of a block that stays is all there.
            let more = recent.bytes() - charge(here());
            assert!(more < BYTES, "{more}");
            shared += usize::from(more > 0);
            empty += usize::from(recent.size() == 0);
            // The block before them had to go.
            if let Some(next) = at.checked_sub(1).filter(|_| !gone.is_empty()) {
                assert!(limit < recent.bytes() + BYTES + charge(&blocks[next]));
            }
            assert!(limit > 0 || recent.size() == 0, "nothing else is kept");
        }
    }
    assert!(shared > 100 && empty > 100, "{shared} {empty}");
}

// Reads a page. What else happens goes to `events`, and the writer does nothing
// meanwhile.
fn read_all(s: &mut Store, op: &ReadOp, events: &mut Vec<StoreEvent>) -> ReadPage {
    let ticket = match s.submit(StoreOp::Read(op.clone()), NOW).unwrap() {
        Started::Ready(StoreReply::Page(page)) => return page,
        Started::Pending(ticket) => ticket,
        other => panic!("{other:?}"),
    };
    loop {
        s.step(Worker::Cold(0));
        while let Some(event) = s.poll() {
            match event {
                StoreEvent::Complete { ticket: of, result } if of == ticket => {
                    let Ok(StoreReply::Page(page)) = result else {
                        panic!("{result:?}")
                    };
                    return page;
                }
                other => events.push(other),
            }
        }
    }
}

#[test]
fn every_record_is_read_at_every_step_of_a_flush_a_fence_and_a_shutdown() {
    for tail_bytes in KEPT {
        let cfg = Config {
            shards: SHARDS,
            tail_bytes,
            partition_bytes: 1 << 20,
            index_bytes: 1 << 20,
            ..config()
        };
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let mut known: [Vec<Record>; 2] = Default::default();
        let mut events = Vec::new();
        let write = |s: &mut Store, known: &mut [Vec<Record>; 2], shard: u32| {
            let known = &mut known[shard as usize];
            let first = known.len() as u64 + 1;
            let records = (first..first + 5).map(|n| record_of(shard, n, 3));
            let records: Vec<_> = records.collect();
            known.extend(records.iter().cloned());
            let append = StoreOp::Append(Append {
                member: member_of(shard),
                required_slot: Slot(8),
                committed: off(0),
                records,
            });
            s.submit(append, NOW).unwrap();
        };
        let look = |s: &mut Store, known: &[Vec<Record>; 2], events: &mut Vec<_>| {
            for (shard, known) in known.iter().enumerate() {
                let last = known.len() as u64;
                for (after, select) in [
                    (0, Select::Ids),
                    (0, Select::Queue(pages::queue_of(shard as u32, false))),
                    (
                        last - 7,
                        Select::Queue(pages::queue_of(shard as u32, false)),
                    ),
                ] {
                    let op = ReadOp {
                        key: member_of(shard as u32).key,
                        after: off(after),
                        through: off(last),
                        select,
                        start_ms: None,
                        max_items: 1_000,
                        max_bytes: 1 << 20,
                        deadline: NOW,
                    };
                    let page = read_all(s, &op, events);
                    assert_eq!(page, plain(&op, known).unwrap());
                }
            }
        };
        for _ in 0..2 {
            write(&mut s, &mut known, 0);
            write(&mut s, &mut known, 1);
            drive(&mut s);
        }
        let fence = StoreOp::Fence {
            member: member_of(0),
            applied: Slot(30),
        };
        let seal = StoreOp::Seal {
            member: member_of(0),
        };
        // More records come while a flush is under way, and what ends the
        // epoch or the store comes then too.
        for (step, op) in [
            (1, StoreOp::Flush),
            (2, fence),
            (3, seal),
            (2, StoreOp::Shutdown),
        ] {
            let ends = op == StoreOp::Shutdown;
            s.submit(StoreOp::Flush, NOW).unwrap();
            for _ in 0..step {
                look(&mut s, &known, &mut events);
                s.step(Worker::Flusher);
            }
            write(&mut s, &mut known, 1);
            let Ok(Started::Pending(ticket)) = s.submit(op, NOW) else {
                panic!("it takes a while")
            };
            let is_done = |events: &[StoreEvent]| {
                let mut events = events.iter();
                events.any(|of| matches!(of, StoreEvent::Complete { ticket: of, result: Ok(_) } if *of == ticket))
            };
            while !is_done(&events) {
                if !ends {
                    look(&mut s, &known, &mut events);
                }
                s.step(Worker::Flusher);
                events.extend(std::iter::from_fn(|| s.poll()));
            }
        }
        drop(s);
        d.crash();
        let s = d.open(cfg).unwrap();
        let ends = s.startup().epochs.iter().map(|epoch| epoch.durable.get());
        let known = known.iter().map(|known| known.len() as u64);
        assert!(ends.eq(known));
    }
}

#[test]
fn records_count_until_their_memory_is_free() {
    for tail_bytes in [0, 2_000] {
        let cfg = Config {
            tail_bytes,
            partition_bytes: 1 << 20,
            index_bytes: 1 << 20,
            ..config()
        };
        let mut s = Memory::default().open(cfg).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        let recent = |s: &Store| numbers::shown(s, "memory_bytes{pool=\"recent\"}") as usize;
        let mut above = 0;
        for first in (1..40).step_by(6) {
            let before = recent(&s);
            assert!(before <= tail_bytes);
            call(&mut s, append(first, first + 5)).unwrap();
            // The first waits for the journal, and nothing else does.
            drive(&mut s);
            let Ok(Started::Pending(ticket)) = s.submit(StoreOp::Flush, NOW) else {
                panic!("it takes a while")
            };
            let done = StoreEvent::Complete {
                ticket,
                result: Ok(StoreReply::Done),
            };
            let mut events = Vec::new();
            while !events.contains(&done) {
                assert_eq!(recent(&s), before);
                s.step(Worker::Flusher);
                events.extend(std::iter::from_fn(|| s.poll()));
            }
            let new: usize = (first..first + 6).map(|n| block::charge(&record(n))).sum();
            assert_eq!(recent(&s), before + new);
            above += usize::from(before + new > tail_bytes);
            s.step(Worker::Flusher);
        }
        assert!(above > 3);
    }
}

// Something that cannot be freed until it is told to, and tells when it is.
struct Stuck(Receiver<()>, Sender<Option<String>>);

impl AsRef<[u8]> for Stuck {
    fn as_ref(&self) -> &[u8] {
        b"stuck"
    }
}

impl Drop for Stuck {
    fn drop(&mut self) {
        let _ = self.0.recv();
        let name = thread::current().name().map(str::to_owned);
        let _ = self.1.send(name);
    }
}

#[test]
fn whoever_appends_frees_records_only_if_too_many_wait_for_it() {
    let d = Memory::default();
    drop(d.open(config()).unwrap());
    let (freed, names) = mpsc::channel();
    // One that is charged for so much, and what lets it go.
    let chunk = |bytes| {
        let (go, waits) = mpsc::channel();
        let fields = RecordFields {
            position: record(1).position(),
            queue: record(1).queue().clone(),
            timestamp_ms: 1,
            headers: Bytes::new(),
            payload: Bytes::from_owner(Stuck(waits, freed.clone())),
            msg_id: None,
        };
        let records = vec![(member().key, Record::new(fields))];
        (go, vec![Chunk { records, bytes }])
    };
    let next = || names.recv_timeout(Duration::from_secs(5)).unwrap();
    let theirs = Some("autobus-free".to_owned());
    let mine = thread::current().name().map(str::to_owned);
    let most = config().buffer_bytes;
    let device = crate::io::Device(Arc::new(d));
    let store = Store::open(device, config(), None, |writer| {
        let waker = Waker::noop().clone();
        let mut driver = crate::threaded::Threaded::new(writer, waker)?;
        // One flush may let go of more than that if nothing else waits.
        let (first, chunks) = chunk(most + 1);
        driver.free(chunks);
        assert_eq!(driver.unfreed(), most + 1);
        let (go, chunks) = chunk(1);
        drop(go);
        driver.free(chunks);
        assert_eq!((next(), driver.unfreed()), (mine, most + 1));
        drop(first);
        assert_eq!(next(), theirs);
        let begun = std::time::Instant::now();
        while driver.unfreed() > 0 {
            assert!(begun.elapsed() < Duration::from_secs(5), "it still counts");
        }

        // Together they are as much as may wait.
        let (first, chunks) = chunk(most - 1);
        driver.free(chunks);
        let (second, chunks) = chunk(1);
        driver.free(chunks);
        assert_eq!(driver.unfreed(), most);
        assert!(names.try_recv().is_err());
        // The end of the store waits for both.
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            drop((first, second));
        });
        Ok(Box::new(driver))
    });
    drop(store.unwrap());
    let rest: Vec<_> = names.try_iter().collect();
    assert_eq!(rest, [theirs.clone(), theirs]);
}

// Something that panics when it is freed. The last one does so once more, where
// nobody is prepared for it.
struct Broken {
    is_last: bool,
}

struct Last;

impl AsRef<[u8]> for Broken {
    fn as_ref(&self) -> &[u8] {
        b"broken"
    }
}

impl Drop for Broken {
    fn drop(&mut self) {
        match self.is_last {
            true => std::panic::panic_any(Last),
            false => panic!("not freed"),
        }
    }
}

impl Drop for Last {
    fn drop(&mut self) {
        panic!("nobody frees after this");
    }
}

#[test]
fn a_store_goes_on_if_the_thread_that_frees_panics_or_is_gone() {
    let d = Memory::default();
    drop(d.open(config()).unwrap());
    let (freed, names) = mpsc::channel();
    let chunk = |payload| {
        let fields = RecordFields {
            position: record(1).position(),
            queue: record(1).queue().clone(),
            timestamp_ms: 1,
            headers: Bytes::new(),
            payload,
            msg_id: None,
        };
        let records = vec![(member().key, Record::new(fields))];
        Chunk { records, bytes: 9 }
    };
    // Tells who frees it.
    let sound = || chunk(Bytes::from_owner(Stuck(mpsc::channel().1, freed.clone())));
    let broken = |is_last| chunk(Bytes::from_owner(Broken { is_last }));
    let next = || names.recv_timeout(Duration::from_secs(5)).unwrap();
    let theirs = Some("autobus-free".to_owned());
    let device = crate::io::Device(Arc::new(d));
    let mut s = Store::open(device, config(), None, |writer| {
        let waker = Waker::noop().clone();
        let mut driver = crate::threaded::Threaded::new(writer, waker)?;
        driver.free(vec![broken(false), sound()]);
        assert_eq!(next(), theirs, "it goes on with the next one");
        driver.free(vec![sound()]);
        assert_eq!(next(), theirs);
        let begun = std::time::Instant::now();
        while driver.unfreed() > 0 {
            assert!(begun.elapsed() < Duration::from_secs(5), "it still counts");
        }

        driver.free(vec![broken(true), sound()]);
        assert_eq!(next(), theirs, "it goes with the thread");
        loop {
            driver.free(vec![sound()]);
            if next() != theirs {
                break;
            }
            let waited = begun.elapsed();
            assert!(waited < Duration::from_secs(5), "it is still there");
        }
        assert_eq!(driver.unfreed(), 0);
        Ok(Box::new(driver))
    })
    .unwrap();
    let begun = std::time::Instant::now();
    for op in [
        StoreOp::BeginBoot(boot(1)),
        append(1, 2),
        StoreOp::Flush,
        append(3, 4),
        StoreOp::Flush,
    ] {
        let Started::Pending(ticket) = s.submit(op, NOW).unwrap() else {
            continue;
        };
        let is_done = |event| match event {
            StoreEvent::Complete { ticket: of, result } if of == ticket => {
                result.unwrap();
                true
            }
            _ => false,
        };
        while !std::iter::from_fn(|| s.poll()).any(is_done) {
            assert!(begun.elapsed() < Duration::from_secs(5), "it never came");
        }
    }
    let recent = numbers::shown(&s, "memory_bytes{pool=\"recent\"}");
    assert_eq!(recent, 0.0);
}
