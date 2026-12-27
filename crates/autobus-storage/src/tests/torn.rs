//! What a start makes of blocks that were not written to their end, wherever
//! they are, and that every later start makes the same of them.

use super::damage::Written;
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
    let from = d.bytes(FILE).unwrap().len();
    let bytes = image.bytes(FILE).unwrap();
    let mut more = AlignedBuf::new(bytes.len() - from, 4096).unwrap();
    more.copy_from_slice(&bytes[from..]);
    d.write_at(FILE, from as u64, more).1.unwrap();
    let blocks = damage::written(&d);
    assert_eq!(blocks.len() as u64, BLOCKS);
    (d, cfg, blocks)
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
        // The summary of the IDs, which comes last.
        damage::end(bytes) + 1,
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
            assert_eq!(s.pin_usage().unreadable_bytes > 0, true);
            let is_missed = last as u64 <= through.get();
            assert_eq!(s.startup().epochs[0].unavailable.is_empty(), !is_missed);
            assert_eq!(shown(&s, "damaged_blocks_total") > 0.0, is_missed);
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
