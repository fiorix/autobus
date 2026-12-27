//! What a read takes from a block, and what it says where a part of that is
//! not as it should be.
use super::damage::{Dice, written};
use super::numbers::shown;
use super::pages::queue_of;
use super::*;
use crate::block::{Address, Listed, Stamp, decode, encode};
use crate::index::{Index, Lookup, Told};
use crate::io::{AlignedBuf, Backend, Device, ReadSlot, finish};
use crate::memory::trace::{Operation, Trace};
use crate::partition::Block;
use crate::read::{self, By, Hot, Purpose, Scan};
use std::collections::BTreeSet;
use std::sync::Arc;

const END: u64 = 24;

fn member_of(shard: u32) -> Member {
    Member {
        key: blocks::key_of(shard, 1),
        ..member()
    }
}

fn record_of(shard: u32, n: u64, payload: usize) -> Record {
    Record::new(RecordFields {
        position: Position::new(member().key.generation, Epoch::FIRST, off(n)).unwrap(),
        queue: queue_of(shard, n.is_multiple_of(3)),
        timestamp_ms: n * 10,
        headers: Bytes::new(),
        payload: Bytes::from(vec![n as u8; payload]),
        msg_id: n.is_multiple_of(4).then(|| Bytes::from(format!("id-{n}"))),
    })
}

// One block with the records of three epochs, and the index of it.
fn one_block(payload: usize, is_indexed: bool) -> (Memory, Store, Trace) {
    let (d, trace) = (Memory::default(), Trace::default());
    let cfg = Config {
        shards: 3,
        max_payload: 4_096,
        buffer_bytes: 1 << 19,
        segment_bytes: 1 << 18,
        partition_bytes: 1 << 19,
        index_bytes: 1 << 20,
        ..config()
    };
    let mut s = d.open_traced(cfg, &trace).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for shard in 0..3 {
        let append = Append {
            member: member_of(shard),
            required_slot: Slot(12),
            committed: off(0),
            records: (1..=END).map(|n| record_of(shard, n, payload)).collect(),
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
    }
    call(&mut s, StoreOp::Flush).unwrap();
    call(
        &mut s,
        StoreOp::Fence {
            member: member_of(1),
            applied: Slot(30),
        },
    )
    .unwrap();
    s.advance(MonoTime::from_millis(1_000), 0);
    if is_indexed {
        s.advance(MonoTime::from_millis(12_000), 0);
    }
    drive(&mut s);
    assert_eq!(written(&d).len(), 1);
    assert_eq!(d.bytes(&index::path(1)).is_some(), is_indexed);
    trace.take();
    (d, s, trace)
}

fn page_of(select: Select) -> StoreOp {
    StoreOp::Read(ReadOp {
        key: member_of(1).key,
        select,
        ..read(END)
    })
}

fn check_of(first: u64) -> StoreOp {
    StoreOp::Verify {
        key: member_of(1).key,
        decided_at: Slot(35),
        range: range(first, END),
    }
}

// The four kinds of read, all of the middle one of the three epochs.
fn kinds() -> [(&'static str, StoreOp); 4] {
    [
        ("queue", page_of(Select::Queue(queue_of(1, true)))),
        ("copy", page_of(Select::Copy)),
        ("ids", page_of(Select::Ids)),
        ("verify", check_of(1)),
    ]
}

// The pages of the file that were read, and how much at once at most.
fn read_of(trace: &Trace, path: &str) -> (BTreeSet<u64>, usize) {
    let mut pages = BTreeSet::new();
    let mut most = 0;
    for event in trace.take() {
        if let Operation::Read(at) = event.io.operation
            && event.io.path == path
        {
            let len = event.result.unwrap();
            pages.extend((at / 4_096)..(at + len as u64) / 4_096);
            most = most.max(len);
        }
    }
    (pages, most)
}

#[test]
fn a_read_takes_the_part_of_a_block_that_it_asks_for() {
    // Records with a chunk of their own, and many in one.
    for payload in [3_000, 50] {
        for is_indexed in [false, true] {
            let (d, mut s, trace) = one_block(payload, is_indexed);
            let block = &written(&d)[0];
            let places = damage::chunks(&d.bytes(FILE).unwrap());
            let pages = |is_it: &dyn Fn(u64) -> bool| -> BTreeSet<u64> {
                let own = places.iter().filter(|(key, ..)| *key == member_of(1).key);
                let own = own.filter(|(_, _, of)| is_it(of.offsets[0].first().get()));
                let pages = own.map(|(_, at, of)| {
                    let end = at + of.len as usize;
                    *at as u64 / 4_096..(end as u64).div_ceil(4_096)
                });
                pages.flatten().collect()
            };
            for (kind, op) in kinds() {
                call(&mut s, op).unwrap();
                let (read, most) = read_of(&trace, FILE);
                let is_queue = kind == "queue" && is_indexed;
                let mut wanted = pages(&|n| !is_queue || n.is_multiple_of(3));
                // Only the index has the queues. Whoever vouches for a record
                // has to see the head, since a start cannot do without it.
                if !is_indexed || kind == "verify" {
                    wanted.insert(0);
                }
                assert_eq!(read, wanted, "{kind} of {payload}, {is_indexed}");
                assert!(most <= 3 * 4_096, "{most}");
            }
            let all = block.len as u64 / 4_096;
            assert!(payload == 50 || pages(&|_| true).len() as u64 <= all / 3 + 2);
            // A page that is full has read nothing for the next one.
            let StoreOp::Read(op) = page_of(Select::Copy) else {
                unreachable!()
            };
            let op = ReadOp { max_items: 1, ..op };
            call(&mut s, StoreOp::Read(op)).unwrap();
            let (read, _) = read_of(&trace, FILE);
            let first = places.iter().find(|(key, ..)| *key == member_of(1).key);
            let (_, at, _) = first.unwrap();
            assert!(read.contains(&(*at as u64 / 4_096)));
            assert!(read.len() <= 2 + usize::from(!is_indexed), "{read:?}");
            assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
        }
    }
}

// A disk page has more than one request may take here, so what a request leaves
// out does not show in what was read.
#[test]
fn what_is_read_at_once_has_a_limit() {
    let place = |at, len| block::Place {
        at,
        len,
        span: range(1, 2),
        records: 2,
        last_ms: 0,
    };
    let row = |gap: u32| [0, 1, 2, 3].map(|n| place(50 + n * (300 + gap), 300));
    let all = u64::MAX;
    assert_eq!(read::together(&row(0), all, all), 4);
    // Up to a gap of 200 bytes, and up to 1,600 with what lies in between.
    assert_eq!(read::together(&row(100), all, all), 4);
    assert_eq!(read::together(&row(134), all, all), 3);
    assert_eq!(read::together(&row(200), all, all), 3);
    assert_eq!(read::together(&row(201), all, all), 1);
    assert_eq!(
        read::together(&[place(0, 5_000), place(5_000, 1)], all, all),
        1
    );
    // No more than it takes for so many records or bytes.
    for (records, count) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 3)] {
        assert_eq!(read::together(&row(0), records, all), count);
    }
    for (bytes, count) in [(1, 1), (300, 1), (301, 2), (601, 3)] {
        assert_eq!(read::together(&row(0), all, bytes), count);
    }
    // One in front of the other, or in it.
    assert_eq!(
        read::together(&[place(400, 300), place(0, 300)], all, all),
        1
    );
    assert_eq!(
        read::together(&[place(0, 300), place(100, 300)], all, all),
        1
    );
}

// Two of these would go into one request, and some of them end a disk page.
#[test]
fn a_page_that_has_room_for_one_record_reads_one() {
    let (d, mut s, trace) = one_block(700, true);
    let places = damage::chunks(&d.bytes(FILE).unwrap());
    let mut wider = 0;
    for (key, at, of) in places.iter().filter(|of| of.0 == member_of(1).key) {
        assert_eq!(of.offsets.iter().map(OffsetRange::len).sum::<u64>(), 1);
        let first = of.offsets[0].first().get();
        let pages = |len: usize| *at as u64 / 4_096..((at + len) as u64).div_ceil(4_096);
        let op = ReadOp {
            key: *key,
            after: off(first - 1),
            select: Select::Copy,
            max_items: 1,
            ..read(END)
        };
        call(&mut s, StoreOp::Read(op)).unwrap();
        let (read, _) = read_of(&trace, FILE);
        assert!(read.into_iter().eq(pages(of.len as usize)), "{first}");
        wider += u32::from(pages(2 * of.len as usize) != pages(of.len as usize));
    }
    assert!(wider > 2);
}

// The index tells which parts are too old, and they are not read.
#[test]
fn a_page_from_a_time_on_has_all_that_is_as_young() {
    for is_indexed in [false, true] {
        let (d, mut s, trace) = one_block(50, is_indexed);
        let mut least = BTreeSet::new();
        for ms in (0..=310).step_by(5) {
            let StoreOp::Read(op) = page_of(Select::Queue(queue_of(1, true))) else {
                unreachable!()
            };
            let start_ms = Some(ms);
            let page = call(&mut s, StoreOp::Read(ReadOp { start_ms, ..op }));
            let own = (1..=END).filter(|n| n.is_multiple_of(3));
            let own = own.map(|n| record_of(1, n, 50));
            let own = own.filter(|record| record.timestamp_ms() >= ms);
            let StoreReply::Page(page) = page.unwrap() else {
                unreachable!()
            };
            assert_eq!(page.items, ReadItems::Records(own.collect()), "{ms}");
            assert_eq!(page.scanned_through, off(END));
            least.insert(read_of(&trace, FILE).0.len());
        }
        assert_eq!(least.contains(&0), is_indexed, "{least:?}");
        assert_eq!(written(&d).len(), 1);
    }
}

// What each kind says after some harm: the first offset that it misses, if
// there is one.
fn misses(s: &mut Store) -> Vec<(&'static str, Option<u64>)> {
    let missed = |(kind, op)| {
        let answer = match (kind, call(s, op)) {
            ("verify", Ok(StoreReply::Verified(_))) => None,
            (_, Ok(StoreReply::Page(page))) => {
                let through = page.scanned_through.get();
                let own = (1..=through).filter(|n| match kind {
                    "queue" => n.is_multiple_of(3),
                    "ids" => n.is_multiple_of(4),
                    _ => true,
                });
                match page.items {
                    ReadItems::Records(records) => {
                        assert!(records.into_iter().eq(own.map(|n| record_of(1, n, 50))));
                    }
                    ReadItems::Ids(ids) => {
                        assert!(ids.iter().map(|of| of.offset.get()).eq(own));
                    }
                }
                (through < END).then_some(through + 1)
            }
            (_, Err(StoreError::Corrupt(lost))) => Some(lost.first().get()),
            other => panic!("{other:?}"),
        };
        (kind, answer)
    };
    // Whoever reads first can find it for the others, which have to say the
    // same by themselves.
    kinds().map(missed).to_vec()
}

// Where the disk brings a wrong byte, and which offset each kind misses first
// then, without an index and with one.
struct Harm {
    what: &'static str,
    places: Vec<usize>,
    expected: [[Option<u64>; 4]; 2],
}

#[test]
fn whoever_reads_what_is_damaged_says_so_and_nobody_else() {
    let (d, ..) = one_block(50, true);
    let bytes = d.bytes(FILE).unwrap();
    let header = block::header(home(), &bytes).unwrap();
    let chunks = damage::chunks(&bytes);
    let own = chunks.iter().filter(|(key, ..)| *key == member_of(1).key);
    let own = own.map(|(_, at, of)| (at + 20, of.offsets[0].first().get()));
    let mut own = own.filter(|(_, first)| *first > 6);
    let asked = own.clone().find(|(_, n)| n.is_multiple_of(3)).unwrap();
    let beside = own.find(|(_, n)| !n.is_multiple_of(3)).unwrap();
    let lists = header.stretches(block::header_len(&bytes).unwrap());
    let lists: Vec<_> = lists.map(|(_, at, _)| at + 1).collect();
    let (_, last, _) = chunks.last().unwrap();
    assert!(damage::end(&bytes) + 9 < bytes.len());
    let harms = [
        Harm {
            what: "the queue",
            places: vec![asked.0],
            expected: [[Some(asked.1); 4]; 2],
        },
        // Without the index a read goes through all of the epoch.
        Harm {
            what: "the other queue",
            places: vec![beside.0],
            expected: [Some(beside.1), None]
                .map(|of_queue| [of_queue, Some(beside.1), Some(beside.1), Some(beside.1)]),
        },
        Harm {
            what: "the other epochs",
            places: vec![lists[0], chunks[0].1 + 20, lists[2], last + 20],
            expected: [[None; 4]; 2],
        },
        // With the index only whoever vouches for them needs these two.
        Harm {
            what: "the list",
            places: vec![lists[1]],
            expected: [[Some(1); 4], [None, None, None, Some(1)]],
        },
        Harm {
            what: "the head",
            places: vec![20],
            expected: [[Some(1); 4], [None, None, None, Some(1)]],
        },
        Harm {
            what: "the filling",
            places: vec![damage::end(&bytes) + 9],
            expected: [[None; 4]; 2],
        },
    ];
    for harm in harms {
        for (is_indexed, expected) in [false, true].into_iter().zip(harm.expected) {
            let harmed = || {
                let (d, s, _) = one_block(50, is_indexed);
                for at in &harm.places {
                    d.corrupt(FILE, *at, 0x40).unwrap();
                }
                s
            };
            for ((kind, op), first) in kinds().into_iter().zip(expected) {
                let mut s = harmed();
                let _ = call(&mut s, op);
                let found = shown(&s, "damaged_blocks_total") == 1.0;
                assert_eq!(
                    found,
                    first.is_some(),
                    "{}: {kind}, {is_indexed}",
                    harm.what
                );
            }
            let said = misses(&mut harmed());
            let said: Vec<_> = said.into_iter().map(|(_, first)| first).collect();
            assert_eq!(said, expected, "{}, {is_indexed}", harm.what);
        }
    }
}

#[test]
fn an_index_that_is_damaged_or_gone_costs_nothing_but_time() {
    let len = {
        let (d, ..) = one_block(50, true);
        d.bytes(&index::path(1)).unwrap().len()
    };
    for at in (0..len).step_by(7).map(Some).chain([None]) {
        let (d, mut s, _) = one_block(50, true);
        match at {
            Some(at) => d.corrupt(&index::path(1), at, 0x11).unwrap(),
            None => d.truncate(&index::path(1), 0).unwrap(),
        }
        assert!(misses(&mut s).iter().all(|(_, at)| at.is_none()), "{at:?}");
        assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
    }
}

type Entry = (EpochKey, Option<QueueName>, block::Place);

// A block and its index as a test wants them.
struct Laid {
    d: Memory,
    device: Device,
    block: Arc<Block>,
    key: EpochKey,
}

fn address() -> Address {
    Address {
        part: 1,
        seq: 7,
        offset: 4_096,
        len: 0,
    }
}

fn encoded(address: Address, stamp: Option<Stamp>) -> block::Encoded {
    let shards = if stamp.is_some() { 1..2 } else { 0..3 };
    let records: Vec<_> = shards
        .flat_map(|shard| (1..=END).map(move |n| (shard, n)))
        .map(|(shard, n)| (member_of(shard).key, record_of(shard, n, 50)))
        .collect();
    let commits = records.iter().map(|(key, _)| (*key, off(0))).collect();
    encode(home(), address, 0, &records, &commits, stamp, 4_096)
}

#[test]
fn a_block_that_is_longer_than_it_says_is_not_cut_off() {
    let records = (1..=END).map(|n| (member_of(1).key, record_of(1, n, 300)));
    let records: Vec<_> = records.collect();
    let commits = [(member_of(1).key, off(0))].into();
    let mut block = block::lay_out(home(), address(), 0, &records, &commits, None, 4_096);
    // There is room for all of it, so nothing has to move.
    let mut buf = AlignedBuf::new(16 * 4_096, 4_096).unwrap();
    let len = block.len();
    assert!(len > 4_096);
    let write = |buf: &mut AlignedBuf, block: &block::Layout<'_>| {
        buf.refill(block.len(), 4_096, |out| block.write(out))
    };
    write(&mut buf, &block).unwrap();
    assert_eq!(buf.len(), len);
    block.header.address.len = 4_096;
    assert!(write(&mut buf, &block).is_err());
    assert!(buf.is_empty());
}

impl Laid {
    fn new(stamp: Option<Stamp>, change: impl FnOnce(&mut Listed)) -> Self {
        let d = Memory::default();
        let device = Device(Arc::new(d.clone()));
        let mut new = encoded(address(), stamp);
        let block = Arc::new(Block::new(&new.header, stamp));
        change(&mut new.listed);
        let mut index = Index::default();
        finish(index.add(&device, &config(), NOW, block.clone(), new.listed)).unwrap();
        let later = MonoTime::from_millis(60_000);
        finish(index.tick(&device, later)).unwrap();
        assert!(block.index.get().is_some());
        let laid = Self {
            d,
            device,
            block,
            key: member_of(1).key,
        };
        laid.write(&new.bytes);
        laid
    }

    fn write(&self, bytes: &[u8]) {
        let mut buf = AlignedBuf::new(bytes.len(), 4_096).unwrap();
        buf.copy_from_slice(bytes);
        self.d.write_at(FILE, address().offset, buf).1.unwrap();
    }

    // What the four kinds of read say, and how many damaged blocks each of
    // them names. The last one is what counts one by one.
    fn answers(&self) -> Vec<(Result<Option<ReadPage>, StoreError>, usize)> {
        let all = range(1, END);
        let answer = |(kind, op): (_, StoreOp)| {
            let purpose = match op {
                StoreOp::Read(op) => Purpose::Page(op),
                _ => Purpose::Verify,
            };
            let scan = Scan {
                key: self.key,
                range: all,
                blocks: vec![(self.block.clone(), all)],
                more: false,
                hot: Hot::default(),
                purpose,
                begun: None,
            };
            let _: &str = kind;
            let outcome = finish(scan.run_on(&self.device, &mut ReadSlot::default()));
            (outcome.result, outcome.broken.len())
        };
        let mut answers: Vec<_> = kinds().into_iter().map(answer).collect();
        let (mut slot, mut lookup) = (ReadSlot::default(), Default::default());
        let by = By::Index(&mut lookup);
        let work = read::stretch(&self.device, &mut slot, &self.block, self.key, all, by);
        let found = finish(work).unwrap();
        let page = ReadPage {
            items: ReadItems::Records(found.records),
            scanned_through: off(END),
        };
        answers.push((Ok(Some(page)), found.broken.len()));
        answers
    }
}

#[test]
fn an_index_that_points_to_the_wrong_place_is_no_damage() {
    let good = Laid::new(None, |_| {}).answers();
    assert!(
        good.iter()
            .all(|(result, broken)| result.is_ok() && *broken == 0)
    );
    let own = |of: &Entry| of.0 == member_of(1).key;
    let len = encoded(address(), None).bytes.len() as u32;
    type Change<'a> = &'a dyn Fn(&mut block::Place);
    let changes: [(&str, Change); 11] = [
        ("a little behind it", &|of| of.at += 8),
        ("in front of it", &|of| of.at -= 8),
        ("at the end of the block", &|of| of.at = len - 1),
        ("behind the block", &|of| of.at = len + 9_000),
        ("as far as it goes", &|of| of.at = u32::MAX),
        ("in the head", &|of| of.at = 0),
        ("nothing", &|of| of.len = 0),
        ("more than there is", &|of| of.len += 9),
        ("too much", &|of| of.len = u32::MAX),
        ("more records", &|of| of.records += 1),
        ("other offsets", &|of| {
            of.span = OffsetRange::new(of.span.first(), of.span.last().next().unwrap()).unwrap();
        }),
    ];
    for (what, change) in changes {
        // All of them, or one.
        for at in [None, Some(0), Some(1), Some(4)] {
            let laid = Laid::new(None, |listed| {
                let own = listed.iter_mut().filter(|of| own(of)).enumerate();
                for (_, (_, _, place)) in own.filter(|(n, _)| at.is_none_or(|at| at == *n)) {
                    change(place);
                }
            });
            assert_eq!(laid.answers(), good, "{what}: {at:?}");
        }
    }
    // Chunks and runs that are whole, and others than those that were meant.
    let turned = |by: usize, is_it: &dyn Fn(&Entry) -> bool| {
        Laid::new(None, |listed| {
            let places: Vec<_> = listed
                .iter()
                .filter(|of| is_it(of))
                .map(|of| of.2)
                .collect();
            let others = places.iter().cycle().skip(by);
            let own = listed.iter_mut().filter(|of| is_it(of));
            for ((_, _, place), other) in own.zip(others) {
                (place.at, place.len) = (other.at, other.len);
            }
        })
    };
    for by in 1..5 {
        assert_eq!(turned(by, &own).answers(), good, "turned by {by}");
        assert_eq!(turned(by * 9, &|_| true).answers(), good, "by {by} times 9");
    }
    let queue = queue_of(1, true);
    let is_it = |of: &Entry| own(of) && of.1.as_ref() == Some(&queue);
    assert_eq!(turned(1, &is_it).answers(), good);
    // Those of one queue as if they were of the other.
    let laid = Laid::new(None, |listed| {
        for (_, name, _) in listed.iter_mut().filter(|of| own(of)) {
            if let Some(name) = name {
                *name = queue_of(1, *name != queue_of(1, true));
            }
        }
    });
    assert_eq!(laid.answers(), good);
    // One of the runs in the place of another that has as many records.
    let runs = encoded(address(), None).listed;
    let runs: Vec<_> = runs.iter().enumerate().collect();
    let runs = runs.into_iter().filter(|(_, of)| own(of) && of.1.is_none());
    let runs: Vec<_> = runs.map(|(at, of)| (at, of.2)).collect();
    let mut like = 0;
    for ((at, one), (_, other)) in runs
        .iter()
        .flat_map(|one| runs.iter().map(move |of| (one, of)))
    {
        if one != other && one.records == other.records {
            like += 1;
            let laid = Laid::new(None, |listed| listed[*at].2 = *other);
            assert_eq!(laid.answers(), good);
        }
    }
    assert!(like > 0);
    // Without one of the runs, or all of them.
    let runs = |of: &Entry| own(of) && of.1.is_none();
    let count = encoded(address(), None).listed;
    let count = count.iter().filter(|of| runs(of)).count();
    assert!(count > 2);
    for lost in (0..count).map(Some).chain([None]) {
        let laid = Laid::new(None, |listed| {
            let mut at = 0..;
            listed.retain(|of| !runs(of) || lost.is_some_and(|lost| at.next() != Some(lost)));
        });
        // A queue is known by the epoch in front of it, so that has to be there.
        let from = usize::from(lost.is_none());
        assert_eq!(laid.answers()[from..], good[from..], "{lost:?}");
    }
}

// Whoever goes by the index does not look at the head of a block.
#[test]
fn another_block_in_the_place_of_the_one_that_was_meant_is_none() {
    let stamp = |slot| {
        Some(Stamp {
            decided_at: Slot(slot),
            required_slot: Slot(40),
        })
    };
    let lost = Err(StoreError::Corrupt(range(1, END)));
    for own in [None, stamp(20)] {
        let laid = Laid::new(own, |_| {});
        let good = laid.answers();
        assert!(
            good.iter()
                .all(|(result, broken)| result.is_ok() && *broken == 0)
        );
        let later = Address {
            seq: 8,
            ..address()
        };
        let elsewhere = Address {
            part: 2,
            ..address()
        };
        let mut others = vec![(later, own), (elsewhere, own)];
        // That is of one epoch, and so is a copy.
        others.extend(own.map(|_| (address(), stamp(21))));
        for (address, other) in others {
            laid.write(&encoded(address, other).bytes);
            for (result, broken) in laid.answers().into_iter().take(4) {
                assert_eq!((result, broken), (lost.clone(), 1), "{address:?} {other:?}");
            }
        }
        // Only the head is another one, so whoever goes by the index gets what
        // was meant. A start would not, and a check has to say so.
        for (address, other) in [(later, own), (address(), stamp(21))] {
            if other.is_some() != own.is_some() {
                continue;
            }
            let mut mixed = encoded(self::address(), own).bytes;
            let head = block::header_len(&mixed).unwrap();
            mixed[..head].copy_from_slice(&encoded(address, other).bytes[..head]);
            laid.write(&mixed);
            let mut answers = laid.answers();
            assert_eq!(
                answers.remove(3),
                (lost.clone(), 1),
                "{address:?} {other:?}"
            );
            assert_eq!(answers, [&good[..3], &good[4..]].concat());
        }
        laid.write(&encoded(address(), own).bytes);
        assert_eq!(laid.answers(), good);
    }
}

#[test]
fn a_block_is_cut_into_runs_and_chunks_of_a_limited_size() {
    let mut dice = Dice(11);
    let mut large = 0;
    for _ in 0..60 {
        let mut records = Vec::new();
        for shard in 0..1 + dice.roll(3) as u32 {
            let first = 1 + dice.roll(1 << 40);
            for n in first..=first + dice.roll(40) {
                let payload = match dice.roll(8) {
                    0 => 2_000,
                    _ => dice.roll(120),
                };
                let own = record_of(shard, n, payload as usize);
                records.push((member_of(shard).key, own));
            }
        }
        let commits = records.iter().map(|(key, _)| (*key, off(5))).collect();
        let new = encode(home(), address(), 9, &records, &commits, None, 4_096);
        let found = decode(home(), &new.bytes, new.header.address).unwrap();
        assert_eq!(found.records, records);
        assert_eq!(found.listed, new.listed);
        assert!(found.bad.is_empty());
        let head = block::header_len(&new.bytes).unwrap();
        for (key, own) in &found.header.epochs {
            let of = |is_run: bool| {
                let own = new.listed.iter().filter(move |of| of.0 == *key);
                own.filter(move |of| of.1.is_none() == is_run)
            };
            // The head says the same as the index, but for the times.
            let mut stretches = found.header.stretches(head);
            let (_, at, _) = stretches.find(|(of, ..)| of == key).unwrap();
            let runs = own
                .places(&own.runs(&new.bytes[at..]).unwrap(), at)
                .unwrap();
            let listed = of(true).map(|(_, _, place)| block::Place {
                last_ms: u64::MAX,
                ..*place
            });
            assert!(listed.eq(runs.iter().copied()));
            let spans = runs.iter().map(|run| run.span);
            assert_eq!(spans.clone().reduce(index::extend), Some(own.span));
            assert_eq!(spans.map(|span| span.len()).sum::<u64>(), own.span.len());
            for (is_run, limit) in [(true, 600), (false, 300)] {
                for (_, _, place) in of(is_run) {
                    let frames = 50 * (1 + usize::from(is_run) * place.records as usize);
                    let fits = place.len as usize <= limit + frames;
                    assert!(fits || place.records == 1, "{place:?}");
                    large += u32::from(!fits);
                }
            }
        }
    }
    assert!(large > 20, "{large}");
}

// The block with another head, which has the right CRC.
fn with_head(whole: &block::Encoded, change: impl FnOnce(&mut block::Header)) -> Vec<u8> {
    use autobus_core::codec::Encode;
    let head = block::header_len(&whole.bytes).unwrap();
    let mut header = whole.header.clone();
    change(&mut header);
    let body = header.to_bytes();
    let mut bytes = whole.bytes[..8].to_vec();
    (body.len() as u32).encode(&mut bytes);
    crc32c::crc32c(&[&[0; 16], &bytes[..], &body].concat()).encode(&mut bytes);
    bytes.extend(body);
    bytes.extend_from_slice(&whole.bytes[head..]);
    bytes.resize(whole.bytes.len(), 0);
    bytes
}

// Whoever has a head goes by it before anything else is read, so it cannot say
// that there is more than fits into the block.
#[test]
fn a_head_that_does_not_fit_its_block_is_none() {
    let whole = encoded(address(), None);
    let left = |header: &block::Header| {
        let parts = header.epochs.values().map(|own| own.len).sum::<u32>();
        let head = block::header_len(&whole.bytes).unwrap() as u32;
        header.address.len - head - parts
    };
    type Change<'a> = &'a dyn Fn(&mut block::Header);
    let last =
        |header: &mut block::Header, len| header.epochs.values_mut().last().unwrap().len += len;
    let changes: [(&str, Change, bool); 5] = [
        ("nothing", &|_| {}, true),
        ("an epoch to the end", &|head| last(head, left(head)), true),
        (
            "an epoch and a byte",
            &|head| last(head, left(head) + 1),
            false,
        ),
        (
            "a huge epoch",
            &|head| last(head, u32::MAX - 100_000),
            false,
        ),
        ("no epoch", &|head| head.epochs.clear(), false),
    ];
    for (what, change, fits) in changes {
        let bytes = with_head(&whole, change);
        assert_eq!(
            block::parse_header(home(), &bytes).is_some(),
            fits,
            "{what}"
        );
        assert_eq!(
            decode(home(), &bytes, whole.header.address).is_ok(),
            fits,
            "{what}"
        );
        let laid = Laid::new(None, |_| {});
        laid.write(&bytes);
        // The search goes by the head as well, and says the same.
        let found = checks::look(&laid.d, &laid.block, 4_096);
        let all = found.is_some_and(|of| of.bad.is_none());
        assert_eq!(all, !fits, "{what}");
    }
    // Nobody reads on where the length alone is too much.
    let mut bytes = whole.bytes.clone();
    for (len, is_one) in [
        ((4 << 20) - 16, true),
        ((4 << 20) - 15, false),
        (u32::MAX, false),
    ] {
        bytes[8..12].copy_from_slice(&len.to_le_bytes());
        assert_eq!(block::header_len(&bytes).is_some(), is_one);
    }
}

// What fills a block up to the steps of the disk is the only part of it that no
// CRC covers.
#[test]
fn a_changed_byte_is_found_wherever_a_block_says_something() {
    let stamp = Stamp {
        decided_at: Slot(20),
        required_slot: Slot(40),
    };
    for stamp in [None, Some(stamp)] {
        let whole = encoded(address(), stamp);
        let address = whole.header.address;
        let good = decode(home(), &whole.bytes, address).unwrap();
        let end = damage::end(&whole.bytes);
        assert!(whole.bytes.len() - end < 4_096);
        assert!(whole.bytes[end..].iter().all(|byte| *byte == 0));
        let mut bytes = whole.bytes.clone();
        for at in 0..bytes.len() {
            let mask = 1 << (at % 8);
            bytes[at] ^= mask;
            let found = decode(home(), &bytes, address);
            bytes[at] ^= mask;
            if at < end {
                assert!(
                    found.is_err() || found.is_ok_and(|of| !of.bad.is_empty()),
                    "{at}"
                );
                continue;
            }
            let found = found.unwrap();
            assert!(found.bad.is_empty());
            assert_eq!(
                (found.records, found.listed),
                (good.records.clone(), good.listed.clone())
            );
        }
    }
}

// The runs are read one after the other, and by their places alone.
#[test]
fn a_list_has_its_runs_in_order_and_nothing_empty() {
    let whole = encoded(address(), None);
    let head = block::header_len(&whole.bytes).unwrap();
    let (_, start, own) = whole.header.stretches(head).nth(1).unwrap();
    let runs = own.runs(&whole.bytes[start..]).unwrap();
    assert!(runs.len() > 2 && runs[0].len() > 1);
    let nothing = block::Chunk {
        len: block::FRAME as u32,
        offsets: Vec::new(),
    };
    type Change<'a> = &'a dyn Fn(&mut block::Runs);
    let changes: [(&str, Change); 11] = [
        ("nothing", &|_| {}),
        ("no run", &|runs| runs.clear()),
        ("an empty run", &|runs| runs.push(Vec::new())),
        ("an empty run first", &|runs| runs.insert(0, Vec::new())),
        ("an empty chunk", &|runs| {
            runs[0][0].len -= nothing.len;
            runs[0].push(nothing.clone());
        }),
        ("a chunk with no room", &|runs| {
            runs[0][1].len += runs[0][0].len - 7;
            runs[0][0].len = 7;
        }),
        ("runs in another order", &|runs| runs.swap(0, 1)),
        ("a chunk in the next run", &|runs| {
            let chunk = runs[0].remove(0);
            runs[1].push(chunk);
        }),
        ("a run twice", &|runs| runs[1] = runs[0].clone()),
        ("less than the head has", &|runs| runs[0][0].len -= 1),
        ("more than the head has", &|runs| runs[0][0].len += 1),
    ];
    for (at, (what, change)) in changes.into_iter().enumerate() {
        let mut runs = runs.clone();
        change(&mut runs);
        let mut list = Vec::new();
        block::put_runs(&runs, own.span.first(), &mut list);
        let own = block::Own {
            len: own.len - own.list + list.len() as u32,
            list: list.len() as u32,
            crc: crc32c::crc32c(&list),
            ..own.clone()
        };
        assert_eq!(own.runs(&list).is_some(), at == 0, "{what}");
    }
}

// A damaged list costs all offsets that the head has for it, so that cannot be
// more than there is room for.
#[test]
fn a_head_claims_no_more_records_than_there_is_room_for() {
    use autobus_core::codec::{Decode, Encode};
    let head = |len: fn(u64) -> u64| {
        let mut header = encoded(address(), None).header;
        let own = header.epochs.values_mut().next().unwrap();
        let first = own.span.first();
        let most = u64::from((own.len - own.list) / 9);
        own.span = OffsetRange::new(first, off(first.get() + len(most) - 1)).unwrap();
        block::Header::from_slice(&header.to_bytes())
    };
    assert!(head(|most| most).is_ok());
    assert!(head(|most| most + 1).is_err());
    assert!(head(|_| 1 << 39).is_err());
}

// Some blocks of a file can be missing in the index. The others are found, and
// it takes no other segment for that unless they are very far apart.
#[test]
fn blocks_are_found_where_others_are_missing_between_them() {
    const FAR: u64 = 1 << 16;
    for (seqs, segments) in [
        ([5, 6, 7], 1),
        ([5, 9, 60], 1),
        ([5, 7, 5 + FAR - 1], 1),
        ([5, 7, 5 + FAR], 2),
        ([5, 6, 6 + (1 << 32)], 2),
        ([5, 5 + (1 << 40), u64::MAX - 1], 3),
    ] {
        let device = Device(Arc::new(Memory::default()));
        let mut index = Index::default();
        let mut blocks = Vec::new();
        let cfg = Config {
            segment_bytes: 1 << 20,
            ..config()
        };
        for (n, seq) in (0..).zip(seqs) {
            let address = Address {
                seq,
                offset: n << 16,
                ..address()
            };
            let new = encoded(address, None);
            let block = Arc::new(Block::new(&new.header, None));
            finish(index.add(&device, &cfg, NOW, block.clone(), new.listed.clone())).unwrap();
            blocks.push((block, new.listed));
        }
        finish(index.tick(&device, MonoTime::from_millis(60_000))).unwrap();
        let found = blocks.chunk_by(|(one, _), (next, _)| one.index.get() == next.index.get());
        assert_eq!(found.count(), segments, "{seqs:?}");
        for (block, listed) in &blocks {
            let key = member_of(1).key;
            let queue = queue_of(1, false);
            let mut places = Vec::new();
            for (of, name, place) in listed {
                if *of == key && name.as_ref() == Some(&queue) {
                    places.push(*place);
                }
            }
            assert!(!places.is_empty());
            let (mut slot, mut lookup) = (ReadSlot::default(), Lookup::default());
            let told = finish(lookup.find(&device, &mut slot, key, Some(&queue), block));
            let Told::Has(found) = told else {
                panic!("{seqs:?}")
            };
            assert_eq!(found, places);
        }
    }
}

// Behind a place that nobody can make out the next block can have a higher
// number, by as many as there was room for.
#[test]
fn a_block_that_is_too_far_ahead_is_none() {
    let key = member().key;
    let record = |n: u64, queue: &str| {
        let fields = RecordFields {
            position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
            queue: QueueName::new(queue).unwrap(),
            timestamp_ms: n * 10,
            headers: Bytes::new(),
            payload: Bytes::from(vec![n as u8; 16]),
            msg_id: None,
        };
        (key, Record::new(fields))
    };
    let far = [1 << 32, u64::from(u32::MAX), u64::MAX - 1, 5, 1, 0];
    let ahead = [(2, true), (3, true), (4, true)];
    for (seq, is_one) in ahead.into_iter().chain(far.map(|seq| (seq, false))) {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 1)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        drop(s);
        d.crash();
        let write = |offset, seq, record| {
            let address = Address {
                part: 1,
                seq,
                offset,
                len: 0,
            };
            let commits = BTreeMap::from([(key, off(0))]);
            let new = encode(home(), address, 0, &[record], &commits, None, 4_096);
            let mut buf = AlignedBuf::new(new.bytes.len(), 4_096).unwrap();
            buf.copy_from_slice(&new.bytes);
            d.write_at(FILE, offset, buf).1.unwrap();
        };
        write(0, 0, record(1, "b"));
        write(4_096, 1, record(2, "a"));
        // Two pages that are nothing.
        write(16_384, seq, record(3, "a"));
        write(20_480, seq.wrapping_add(1), record(4, "b"));
        d.sync_data(FILE).unwrap();

        let mut s = d.open(config()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        let durable = s.startup().epochs[0].durable;
        assert_eq!(durable, off(if is_one { 4 } else { 2 }), "{seq}");
        let select = Select::Queue(QueueName::new("a").unwrap());
        let read = ReadOp {
            select,
            ..read(durable.get())
        };
        let StoreReply::Page(page) = call(&mut s, StoreOp::Read(read)).unwrap() else {
            unreachable!()
        };
        let ReadItems::Records(found) = page.items else {
            unreachable!()
        };
        let found = found.iter().map(|record| record.position().offset().get());
        let wanted: &[u64] = if is_one { &[2, 3] } else { &[2] };
        assert!(found.eq(wanted.iter().copied()), "{seq}");
        assert_eq!(page.scanned_through, durable);
        // One answer can stop before the end.
        let mut after = off(0);
        let mut counted = 0;
        while after < durable {
            let count = StoreOp::Count(CountOp {
                key,
                after,
                through: durable,
                of: counts::all(),
                deadline: MonoTime::from_millis(60_000),
            });
            let StoreReply::Counted(count) = call(&mut s, count).unwrap() else {
                unreachable!()
            };
            assert!(count.missing.is_empty() && count.scanned_through > after);
            counted += count.queues.iter().map(|of| of.records).sum::<u64>();
            after = count.scanned_through;
        }
        assert_eq!(counted, durable.get(), "{seq}");
    }
}

// However wrong a list is, it costs only what the block has of that epoch, and
// each record of that is either there or named as damaged.
#[test]
fn a_list_that_says_anything_loses_nothing_without_a_word() {
    let whole = encoded(address(), None);
    let expected = Address {
        len: whole.bytes.len() as u32,
        ..address()
    };
    let head = block::header_len(&whole.bytes).unwrap();
    let mut stretches = whole.header.stretches(head);
    let (key, start, own) = stretches.nth(1).unwrap();
    let end = start + own.list as usize;
    let runs = own.runs(&whole.bytes[start..]).unwrap();
    let old = crc32c::crc32c(&whole.bytes[start..end]).to_le_bytes();
    // The lists of the three epochs are the same, and so are their CRCs.
    let crcs = whole.bytes[..head].windows(4).enumerate();
    let crcs: Vec<_> = crcs.filter(|(_, of)| *of == old).collect();
    assert_eq!(crcs.len(), 3);
    let crc_at = crcs[1].0;
    let mut dice = Dice(8);
    let (mut some, mut none) = (0, 0);
    for turn in 0..8_000 {
        let mut bytes = whole.bytes.clone();
        let is_turned = turn % 2 == 0;
        if is_turned {
            // Chunks that have the offsets of each other. All of it adds up.
            let mut runs = runs.clone();
            let run = dice.roll(runs.len() as u64) as usize;
            let run = &mut runs[run];
            if run.len() < 2 {
                continue;
            }
            let (one, others) = run.split_first_mut().unwrap();
            std::mem::swap(&mut one.offsets, &mut others[0].offsets);
            let mut list = Vec::new();
            block::put_runs(&runs, own.span.first(), &mut list);
            bytes[start..end].copy_from_slice(&list);
        } else {
            for _ in 0..1 + dice.roll(3) {
                let at = start + dice.roll((end - start) as u64) as usize;
                bytes[at] = dice.roll(256) as u8;
            }
        }
        let is_same = bytes == whole.bytes;
        let is_sealed = turn % 8 < 6;
        if is_sealed {
            let crc = crc32c::crc32c(&bytes[start..end]).to_le_bytes();
            format::reseal([0; 16], &mut bytes, |head| {
                head[crc_at..crc_at + 4].copy_from_slice(&crc);
            });
        }
        if dice.roll(2) == 0 {
            let at = end + dice.roll((own.len - own.list) as u64) as usize;
            bytes[at] ^= 1 << dice.roll(8);
        }
        let found = decode(home(), &bytes, expected).unwrap();
        // The index has all of a block or nothing.
        assert_eq!(found.listed.is_empty(), !found.bad.is_empty(), "{turn}");
        let here = found.records.iter();
        let here = here.map(|(key, record)| (*key, record.position().offset().get()));
        let here: Vec<_> = here.collect();
        let bad = found.bad.iter().flat_map(|(key, bad)| {
            let each = block::each(bad).map(|at| (*key, at.get()));
            each.collect::<Vec<_>>()
        });
        let mut all: Vec<_> = here.iter().copied().chain(bad).collect();
        all.sort_unstable();
        let keys = whole.header.epochs.keys();
        let expected = keys.flat_map(|key| (1..=END).map(move |n| (*key, n)));
        let expected: Vec<_> = expected.collect();
        assert_eq!(all, expected, "{turn} {is_turned}");
        assert!(found.bad.keys().all(|of| *of == key), "{turn}");
        let count = here.iter().filter(|(of, _)| *of == key).count();
        assert!(is_same || is_sealed || count == 0, "{turn}");
        assert!(count > 0 || found.bad[&key] == [own.span], "{turn}");
        some += u32::from(count > 0);
        none += u32::from(count == 0);
    }
    assert!(some > 500 && none > 500, "{some} {none}");
}

// None of it may run past the end, or make room for what is not there.
#[test]
fn a_head_that_says_anything_is_read_or_refused() {
    let whole = encoded(address(), None);
    let len = block::header_len(&whole.bytes).unwrap();
    let mut dice = Dice(5);
    let (mut read, mut refused) = (0, 0);
    for turn in 0..60_000 {
        let mut bytes = whole.bytes.clone();
        for _ in 0..1 + dice.roll(4) {
            let at = 16 + dice.roll(len as u64 - 16) as usize;
            bytes[at] = match dice.roll(3) {
                0 => 0xff,
                _ => dice.roll(256) as u8,
            };
        }
        if turn % 3 == 0 {
            // As good as nothing that was ever written.
            let from = 60 + dice.roll(len as u64 - 60) as usize;
            bytes[from..len].fill_with(|| dice.roll(256) as u8);
        }
        let crc = crc32c::crc32c(&[&[0; 16], &bytes[..12], &bytes[16..len]].concat());
        bytes[12..16].copy_from_slice(&crc.to_le_bytes());
        match block::parse_header(home(), &bytes) {
            Some((header, _)) => {
                read += 1;
                for (_, at, own) in header.stretches(len) {
                    let runs = bytes.get(at..).and_then(|bytes| own.runs(bytes));
                    let _ = runs.and_then(|runs| own.places(&runs, at));
                }
                // What the ranges say has to be what the chunks have.
                let mut expected = header.address;
                expected.len = bytes.len() as u32;
                if let Ok(found) = decode(home(), &bytes, expected) {
                    for (key, own) in &found.header.epochs {
                        let here = found.records.iter().filter(|(of, _)| of == key).count();
                        let bad = found.bad.get(key).into_iter().flatten();
                        let bad: u64 = bad.map(OffsetRange::len).sum();
                        assert_eq!(here as u64 + bad, own.span.len());
                    }
                }
            }
            None => refused += 1,
        }
    }
    assert!(read > 1_000 && refused > 1_000, "{read} {refused}");
}

// A record in a chunk has a CRC of its own over what was accepted. So whatever
// opens is what was put there, also if the chunk itself says that it is whole.
#[test]
fn a_chunk_that_says_anything_has_its_records_or_none() {
    let whole = encoded(address(), None);
    let (key, at, chunk) = damage::chunks(&whole.bytes).swap_remove(1);
    let seed = block::seed(home(), whole.header.address, None, key);
    let bytes = &whole.bytes[at..at + chunk.len as usize];
    // With the length and the CRC that belong to it.
    let open = |bytes: &[u8]| {
        let mut bytes = bytes.to_vec();
        let len = bytes.len() as u32;
        bytes[..4].copy_from_slice(&len.to_le_bytes());
        let crc = crc32c::crc32c_append(seed, &bytes[..4]);
        let crc = crc32c::crc32c_append(crc, &bytes[block::FRAME..]);
        bytes[4..block::FRAME].copy_from_slice(&crc.to_le_bytes());
        block::open_chunk(seed, key, &bytes)
    };
    let (queue, records) = open(bytes).unwrap();
    assert!(records.len() > 1);
    let start = block::FRAME + 4 + queue.as_str().len();
    // Two that have nothing but an offset. Both cannot have the same.
    let made = |offsets: [u64; 2]| {
        use autobus_core::codec::Encode;
        let mut bytes = bytes[..start].to_vec();
        let mut before = 0;
        for n in offsets {
            let record = Record::new(RecordFields {
                position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
                queue: queue.clone(),
                timestamp_ms: 0,
                headers: Bytes::new(),
                payload: Bytes::new(),
                msg_id: None,
            });
            crate::packed::put(&mut bytes, n - before);
            bytes.extend([0; 4]);
            record.crc().encode(&mut bytes);
            before = n;
        }
        open(&bytes).map(|(_, records)| records.len())
    };
    assert_eq!([made([3, 5]), made([3, 3])], [Some(2), None]);
    let mut dice = Dice(6);
    let (mut same, mut fewer, mut refused) = (0, 0, 0);
    for turn in 0..60_000 {
        let mut bytes = bytes.to_vec();
        match turn % 4 {
            0 => bytes.truncate(start + dice.roll((bytes.len() - start) as u64) as usize),
            1 => bytes[start..].fill_with(|| dice.roll(256) as u8),
            _ => {
                for _ in 0..1 + dice.roll(3) {
                    let at = start + dice.roll((bytes.len() - start) as u64) as usize;
                    // Also a length that is as large as they get.
                    let to = (at + 1 + dice.roll(10) as usize).min(bytes.len());
                    match dice.roll(2) {
                        0 => bytes[at..to].fill(0xff),
                        _ => bytes[at] = dice.roll(256) as u8,
                    }
                }
            }
        }
        match open(&bytes) {
            Some((of, found)) => {
                assert_eq!(of, queue);
                assert_eq!(found, records[..found.len()]);
                same += u32::from(found.len() == records.len());
                fewer += u32::from(found.len() < records.len());
            }
            None => refused += 1,
        }
    }
    assert!(
        same > 10 && fewer > 100 && refused > 40_000,
        "{same} {fewer} {refused}"
    );
}

#[test]
fn numbers_are_packed_and_nothing_else_is_taken_for_one() {
    use crate::packed::{len, put, put_step, range as offsets, step, take, take_step, take_u32};
    use autobus_core::codec::Reader;
    let numbers = [
        0,
        1,
        127,
        128,
        300,
        u64::from(u32::MAX),
        1 << 62,
        u64::MAX - 1,
        u64::MAX,
    ];
    for value in numbers {
        let mut bytes = Vec::new();
        put(&mut bytes, value);
        assert_eq!(bytes.len(), len(value));
        assert_eq!(take(&mut Reader::new(&bytes)), Ok(value));
        assert!(take(&mut Reader::new(&bytes[..bytes.len() - 1])).is_err());
        assert_eq!(
            take_u32(&mut Reader::new(&bytes)).ok(),
            u32::try_from(value).ok()
        );
        for from in numbers {
            let mut bytes = Vec::new();
            put_step(&mut bytes, from, value);
            assert_eq!(bytes.len(), len(step(from, value)));
            assert_eq!(take_step(&mut Reader::new(&bytes), from), Ok(value));
        }
    }
    let mut near = Vec::new();
    put_step(&mut near, 1 << 40, (1 << 40) + 63);
    put_step(&mut near, 1 << 40, (1 << 40) - 64);
    assert_eq!(near.len(), 2);
    assert!(take(&mut Reader::new(&[0xff; 9])).is_err());
    let beyond = [&[0xff; 9][..], &[2]].concat();
    assert!(take(&mut Reader::new(&beyond)).is_err());
    assert!(take(&mut Reader::new(&[0x80; 40])).is_err());
    // The same number again, in more bytes than it needs.
    for longer in [
        &[0x80, 0][..],
        &[0x81, 0],
        &[0xff, 0x80, 0],
        &[0x80, 0x80, 0],
    ] {
        assert!(take(&mut Reader::new(longer)).is_err());
    }
    assert_eq!(offsets(3, 4), Ok(range(3, 6)));
    assert!(offsets(3, 0).is_err());
    assert!(offsets(3, u64::MAX).is_err());
    assert!(offsets(u64::MAX, 1).is_err());
}
