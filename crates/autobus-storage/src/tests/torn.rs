//! What a start makes of blocks that were not written to their end, wherever
//! they are, and that every later start makes the same of them.

use super::damage::Written;
use super::format::large_steps;
use super::numbers::shown;
use super::removal::{append_to, remove};
use super::schedules::small;
use super::unreadable::on_record;
use super::*;
use crate::io::{AlignedBuf, Backend};
use crate::partition;
use autobus_core::range::union;

const BLOCKS: u64 = 5;

// The first block is one that the journal vouches for, and the others are
// there without it. Each has one record of both epochs.
fn unconfirmed() -> (Memory, Config, Vec<Written>) {
    let cfg = Config {
        shards: small().shards,
        segment_bytes: 1 << 16,
        partition_bytes: 1 << 16,
        index_bytes: 1 << 20,
        ..config()
    };
    let image = Memory::default();
    let mut s = image.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let mut block = |last| {
        for member in members() {
            call(&mut s, StoreOp::Append(append_to(member, last))).unwrap();
        }
        call(&mut s, StoreOp::Flush).unwrap();
    };
    block(1);
    let d = image.after_process_loss();
    (2..=BLOCKS).for_each(block);
    drop(s);
    write_rest(&d, &image);
    let blocks = damage::written(&d);
    assert_eq!(blocks.len() as u64, BLOCKS);
    (d, cfg, blocks)
}

// What the disk took of the file before it went down, and nobody was told of.
fn write_rest(d: &Memory, image: &Memory) {
    let from = d.bytes(FILE).unwrap().len();
    let bytes = image.bytes(FILE).unwrap();
    if bytes.len() > from {
        let mut more = AlignedBuf::new(bytes.len() - from, 4096).unwrap();
        more.copy_from_slice(&bytes[from..]);
        d.write_at(FILE, from as u64, more).1.unwrap();
    }
}

// Blocks of so many pages with one record in each. The journal vouches for the
// first ones.
pub(super) fn blocks_of(pages: &[usize], confirmed: u64) -> (Memory, Vec<Written>) {
    let payloads: Vec<_> = pages.iter().map(|n| n * 4096 - 3000).collect();
    let (d, blocks) = blocks_with(&payloads, confirmed);
    let lens = blocks.iter().map(|of| of.len);
    assert!(lens.eq(pages.iter().map(|n| n * 4096)));
    (d, blocks)
}

// The same by the length of the payload in each.
fn blocks_with(payloads: &[usize], confirmed: u64) -> (Memory, Vec<Written>) {
    let image = Memory::default();
    let mut s = image.open(large_steps()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let mut d = Memory::default();
    for (n, payload) in (1..).zip(payloads) {
        let records = vec![Record::new(RecordFields {
            position: record(n).position(),
            queue: QueueName::new("a").unwrap(),
            timestamp_ms: n,
            headers: Bytes::new(),
            payload: vec![n as u8; *payload].into(),
            msg_id: Some(vec![n as u8].into()),
        })];
        let append = Append {
            records,
            ..append_to(member(), 0)
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
        if n == confirmed {
            d = image.after_process_loss();
        }
    }
    drop(s);
    write_rest(&d, &image);
    let blocks = damage::written(&d);
    assert_eq!(blocks.len(), payloads.len());
    (d, blocks)
}

fn members() -> [Member; 2] {
    let mut other = member();
    other.key.shard = ShardId(1);
    [member(), other]
}

// Where a bit is wrong in a block that is torn, one for each part of it.
fn places(d: &Memory, block: &Written) -> [usize; 5] {
    let bytes = &d.bytes(FILE).unwrap()[block.at..];
    let head = block::header_len(bytes).unwrap();
    [
        8,
        head - 1,
        head,
        block.chunks[1].0 - block.at + 8,
        damage::end(bytes) - 1,
    ]
}

// What a reader sees of an epoch, page by page.
fn pages(s: &mut Store, member: Member) -> Vec<Result<StoreReply, StoreError>> {
    let page = |after| ReadOp {
        key: member.key,
        after: off(after),
        ..read(BLOCKS)
    };
    let mut pages = (0..BLOCKS).map(|after| call(s, StoreOp::Read(page(after))));
    pages.by_ref().collect()
}

// What is left out is so for good, so one bad read is not enough, wherever in
// the block it is.
#[test]
fn a_block_that_is_read_wrongly_once_is_not_left_out() {
    for fault in [Fault::ReadFlip, Fault::ReadGlitch] {
        for part in 0..5 {
            let (d, blocks) = blocks_of(&[1, 2, 2], 1);
            let bytes = d.bytes(FILE).unwrap();
            let at = blocks[1].at;
            let last = damage::end(&bytes[at..]) - 1;
            assert!(last > 4096);
            // Three in the page that begins with the head, and two behind it.
            let at = at + [8, 40, 4000, 5000, last][part];
            d.inject(fault(at as u64));
            let s = d.open(large_steps()).unwrap();
            assert!(!d.is_armed());
            let of = &s.startup().epochs[0];
            assert_eq!(
                (of.durable, of.beyond.len()),
                (off(3), 0),
                "{fault:?} at {at}",
                fault = fault(0)
            );
        }
    }
}

#[test]
fn a_torn_block_counts_for_nothing_at_any_start() {
    for torn in 1..1_u32 << (BLOCKS - 1) {
        let is_torn = |n: u64| n > 1 && torn >> (n - 2) & 1 == 1;
        for part in 0..5 {
            let (d, cfg, blocks) = unconfirmed();
            for (n, block) in (1..).zip(&blocks) {
                if is_torn(n) {
                    let at = block.at + places(&d, block)[part];
                    d.corrupt(FILE, at, 0x80).unwrap();
                }
            }
            let there: Vec<_> = (1..=BLOCKS).filter(|n| !is_torn(*n)).collect();
            let last = there[there.len() - 1] as usize;
            let there = union(there.iter().map(|n| range(*n, *n)).collect());
            let (through, beyond) = (there[0].last(), &there[1..]);
            let mut before = None;
            for start in 1..=3 {
                inspect::foretells(&d, cfg.clone());
                let mut s = d.open(cfg.clone()).unwrap();
                for of in &s.startup().epochs {
                    assert_eq!((of.durable, &of.beyond[..]), (through, beyond));
                    assert!(of.unavailable.is_empty());
                }
                assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
                assert_eq!(s.pin_usage().unreadable_bytes, 0);
                call(&mut s, StoreOp::BeginBoot(boot(20 * start))).unwrap();
                let seen = members().map(|member| pages(&mut s, member));
                for page in seen.iter().flatten() {
                    assert!(!matches!(page, Err(StoreError::Corrupt(_))), "{page:?}");
                }
                assert!(before.replace(seen.clone()).is_none_or(|old| old == seen));
                drop(s);
                d.crash();
                // What is behind the last whole one is gone, and the rest is
                // as it was.
                let end = blocks[last - 1].at + blocks[last - 1].len;
                assert_eq!(d.bytes(FILE).unwrap().len(), end);
            }
            // One goes bad that the first start vouched for, right behind a
            // torn one, or where there is none.
            let at = blocks[last - 1].at;
            d.corrupt(FILE, at + 8, 0x80).unwrap();
            let s = d.open(cfg.clone()).unwrap();
            assert!(s.pin_usage().unreadable_bytes > 0);
            let is_missed = last as u64 <= through.get();
            assert_eq!(s.startup().epochs[0].unavailable.is_empty(), !is_missed);
            assert_eq!(shown(&s, "damaged_blocks_total") > 0.0, is_missed);
        }
    }
}

// A disk writes sectors, in any order. One that is missing has what was there
// before: zeros, or something else.
#[test]
fn a_block_without_one_of_its_sectors_is_torn_if_anything_was_in_it() {
    const SECTOR: usize = 512;
    let short = {
        let (d, blocks) = blocks_with(&[1_000, 5_000, 1_000], 1);
        let second = &d.bytes(FILE).unwrap()[blocks[1].at..][..blocks[1].len];
        2 * 4096 - damage::end(second)
    };
    // Up to the end of the block, only just into its last sector, and up to the
    // one before that.
    for left in [0, SECTOR - 1, SECTOR] {
        let payload = 5_000 + short - left;
        for (payloads, confirmed, hit) in [
            // Confirmed in the middle, not confirmed there, and at the end.
            ([1_000, payload, 1_000], 3, 1),
            ([1_000, payload, 1_000], 1, 1),
            ([1_000, 1_000, payload], 1, 2),
        ] {
            let (d, blocks) = blocks_with(&payloads, confirmed);
            let block = &blocks[hit];
            let bytes = d.bytes(FILE).unwrap()[block.at..][..block.len].to_vec();
            assert_eq!((bytes.len(), damage::end(&bytes)), (8192, 8192 - left));
            for from in (0..bytes.len()).step_by(SECTOR) {
                for is_zero in [true, false] {
                    let d = d.copy();
                    for (at, byte) in bytes.iter().enumerate().skip(from).take(SECTOR) {
                        let mask = if is_zero { *byte } else { 0xa5 };
                        d.corrupt(FILE, block.at + at, mask).unwrap();
                    }
                    let s = d.open(large_steps()).unwrap();
                    let of = &s.startup().epochs[0];
                    let is_whole = from >= 8192 - left;
                    let is_damaged = !is_whole && confirmed == 3;
                    let (durable, beyond, end) = match (is_whole, confirmed, hit) {
                        (true, ..) => (3, vec![], 3),
                        (false, 3, _) => (1, vec![range(3, 3)], 3),
                        (false, _, 1) => (1, vec![range(3, 3)], 3),
                        (false, ..) => (2, vec![], 2),
                    };
                    let what = format!("{left} {confirmed} {hit} {from} {is_zero}");
                    assert_eq!((of.durable, &of.beyond), (off(durable), &beyond), "{what}");
                    let lost = if is_damaged {
                        vec![range(2, 2)]
                    } else {
                        vec![]
                    };
                    assert_eq!(of.unavailable, lost, "{what}");
                    let named = shown(&s, "damaged_blocks_total");
                    assert_eq!(named, f64::from(u8::from(is_damaged)), "{what}");
                    drop(s);
                    let last = &blocks[end - 1];
                    let len = d.bytes(FILE).unwrap().len();
                    assert_eq!(len, last.at + last.len, "{what}");
                }
            }
        }
    }
}

// The disk does not give one of them back.
#[test]
fn an_unreadable_block_that_nobody_had_confirmed_is_left_out_in_front_of_a_whole_one() {
    for n in 2..=BLOCKS as usize {
        for from in [0, 4096] {
            let (d, cfg, blocks) = unconfirmed();
            let at = blocks[n - 1].at;
            let len = d.bytes(FILE).unwrap().len();
            if from >= blocks[n - 1].len {
                continue;
            }
            d.inject(Fault::ReadError((at + from) as u64));
            let s = d.open(cfg.clone()).unwrap();
            assert!(!d.is_armed());
            let is_last = n as u64 == BLOCKS;
            let through = off(n as u64 - 1);
            assert_eq!(s.startup().epochs[0].durable, through);
            assert_eq!(s.startup().epochs[0].beyond.is_empty(), is_last);
            assert_eq!(shown(&s, "damaged_blocks_total"), 0.0);
            assert_eq!(s.pin_usage().unreadable_bytes > 0, is_last);
            drop(s);
            assert_eq!(d.bytes(FILE).unwrap().len(), len);
            // The last one can be whole as well, and counts once it reads.
            let s = d.open(cfg).unwrap();
            let now = if is_last { off(BLOCKS) } else { through };
            assert_eq!(s.startup().epochs[0].durable, now);
            assert_eq!(s.pin_usage().unreadable_bytes, 0);
        }
    }
}

// Only what does not read behind the last whole block can be one, and keeps the
// end of the file.
#[test]
fn a_torn_end_goes_also_if_a_confirmed_block_does_not_read() {
    let (d, blocks) = blocks_of(&[1, 1, 1], 2);
    d.corrupt(FILE, blocks[2].at + 8, 0x80).unwrap();
    d.inject(Fault::ReadError(0));
    let s = d.open(large_steps()).unwrap();
    assert!(!d.is_armed());
    assert_eq!(s.startup().epochs[0].unavailable, [range(1, 1)]);
    drop(s);
    assert_eq!(d.bytes(FILE).unwrap().len(), blocks[2].at);
    // It was there all the time.
    let s = d.open(large_steps()).unwrap();
    assert_eq!(s.startup().epochs[0].durable, off(2));
}

#[test]
fn a_block_that_nobody_had_confirmed_is_not_damaged_if_it_does_not_read() {
    let (d, blocks) = blocks_of(&[1, 1, 1], 2);
    d.corrupt(FILE, blocks[0].chunks[0].0 + 8, 0x80).unwrap();
    d.inject(Fault::ReadError(blocks[2].at as u64));
    let s = d.open(large_steps()).unwrap();
    assert!(!d.is_armed());
    assert_eq!(s.startup().epochs[0].unavailable, [range(1, 1)]);
    assert_eq!(shown(&s, "damaged_blocks_total"), 1.0);
}

// Its head can still say what was in it.
#[test]
fn no_file_is_kept_for_what_was_in_a_torn_block() {
    for is_torn in [true, false] {
        let (d, blocks) = blocks_of(&[1, 1], 1);
        if is_torn {
            d.corrupt(FILE, blocks[1].chunks[0].0 + 8, 0x80).unwrap();
        }
        let mut s = d.open(large_steps()).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
        let trim = StoreOp::SetFloors {
            applied: Slot(10_000),
            floors: vec![Floor {
                key: member().key,
                trimmed: Trimmed::Through(off(1)),
            }],
        };
        call(&mut s, trim).unwrap();
        remove(&mut s);
        assert_eq!(d.bytes(FILE).is_none(), is_torn);
    }
}

// The places are on record as long as the file is.
#[test]
fn the_journal_forgets_a_torn_block_with_its_file() {
    let (d, cfg, blocks) = unconfirmed();
    for n in [1, 2] {
        d.corrupt(FILE, blocks[n].at + 8, 0x80).unwrap();
    }
    let mut s = d.open(cfg.clone()).unwrap();
    let stretch = (blocks[1].at as u64, blocks[3].at as u64);
    assert_eq!(on_record(&d).torn, [(1, vec![stretch])].into());
    call(&mut s, StoreOp::BeginBoot(boot(21))).unwrap();
    let floors = members().map(|member| Floor {
        key: member.key,
        trimmed: Trimmed::Whole,
    });
    let trim = StoreOp::SetFloors {
        applied: Slot(10_000),
        floors: floors.to_vec(),
    };
    call(&mut s, trim).unwrap();
    remove(&mut s);
    assert!(d.bytes(&partition::data_path(1)).is_none());
    assert!(on_record(&d).torn.is_empty());
}
