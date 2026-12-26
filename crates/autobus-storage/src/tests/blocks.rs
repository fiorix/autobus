use std::collections::BTreeSet;
use std::sync::Arc;

use super::damage::Dice;
use super::*;
use crate::block::{Address, Header};
use crate::blocks::Blocks;
use crate::partition::Block;

pub(super) fn key_of(shard: u32, epoch: u32) -> EpochKey {
    EpochKey {
        shard: ShardId(shard),
        epoch: Epoch::new(epoch).unwrap(),
        ..member().key
    }
}

pub(super) fn block_at(n: u64) -> Arc<Block> {
    let header = Header {
        address: Address {
            part: 1 + n / 10,
            seq: n % 10,
            offset: n % 10 * 4_096,
            len: 4_096,
        },
        estimate: 0,
        ranges: BTreeMap::new(),
        chunks: Vec::new(),
        summary_len: 0,
        summary_crc: 0,
    };
    Arc::new(Block::new(&header, None))
}

// Offset by offset the last block counts that has it, above the floor.
#[derive(Default)]
struct Plain {
    owners: BTreeMap<(EpochKey, u64), usize>,
    blocks: Vec<Arc<Block>>,
    floors: BTreeMap<u32, (EpochKey, u64)>,
}

impl Plain {
    fn floor(&self, key: EpochKey) -> u64 {
        match self.floors.get(&key.shard.0) {
            Some((oldest, _)) if key < *oldest => u64::MAX,
            Some((oldest, floor)) if key == *oldest => *floor,
            _ => 0,
        }
    }
}

#[test]
fn the_last_block_that_has_an_offset_counts_for_it() {
    for seed in 0..300 {
        let mut dice = Dice(seed);
        let mut plain = Plain::default();
        let mut blocks = Blocks::default();
        for n in 0..60 {
            let block = block_at(n);
            for _ in 0..1 + dice.roll(3) {
                let key = key_of(dice.roll(2) as u32, 1 + dice.roll(2) as u32);
                // Mostly behind all that is there, as records are written.
                let end = plain.owners.range((key, 0)..=(key, u64::MAX));
                let end = end.last().map_or(0, |((_, at), _)| *at);
                let first = match dice.roll(3) {
                    0 => 1 + dice.roll(end + 3),
                    _ => end + 1 + dice.roll(2),
                };
                let last = first + dice.roll(6);
                if last <= plain.floor(key) {
                    continue;
                }
                blocks.add(key, range(first, last), &block);
                for at in first..=last {
                    plain.owners.insert((key, at), n as usize);
                }
            }
            plain.blocks.push(block);
            if dice.roll(8) == 0 {
                let key = key_of(dice.roll(2) as u32, 1 + dice.roll(2) as u32);
                let floor = match dice.roll(4) {
                    0 => u64::MAX,
                    _ => dice.roll(40),
                };
                if plain.floor(key) < floor {
                    plain.floors.insert(key.shard.0, (key, floor));
                    let through = Offset::new(floor).unwrap_or(Offset::MAX);
                    blocks.trim(key, through);
                }
            }
            look(&plain, &blocks, &mut dice);
        }
    }
}

fn look(plain: &Plain, blocks: &Blocks, dice: &mut Dice) {
    let of = |block: &Arc<Block>| {
        let mut known = plain.blocks.iter();
        known.position(|known| Arc::ptr_eq(known, block)).unwrap()
    };
    for (shard, epoch) in [(0, 1), (0, 2), (1, 1), (1, 2)] {
        let key = key_of(shard, epoch);
        let first = 1 + dice.roll(60);
        let asked = range(first, first + dice.roll(60));
        let mut found = BTreeMap::new();
        let mut before = 0;
        for (block, part) in blocks.parts(key, asked) {
            assert!(before < part.first().get() && asked.covers(&part));
            before = part.last().get();
            for at in part.first().get()..=before {
                found.insert(at, of(&block));
            }
        }
        let wanted = plain.owners.range((key, first)..=(key, asked.last().get()));
        let floor = plain.floor(key);
        let wanted = wanted.map(|((_, at), n)| (*at, *n));
        // A block of which only a part is trimmed is there as a whole.
        let above = |of: &(u64, usize)| of.0 > floor;
        found.retain(|at, _| *at > floor);
        assert_eq!(found, wanted.filter(above).collect());
    }
    // Only the blocks that count for something are kept.
    let mut kept = BTreeSet::new();
    for (shard, epoch) in [(0, 1), (0, 2), (1, 1), (1, 2)] {
        let parts = blocks.parts(key_of(shard, epoch), all());
        kept.extend(parts.map(|(block, _)| of(&block)));
    }
    assert_eq!(blocks.room().0, kept.len());
    // Whoever goes through the files one after the other gets each of them.
    let mut walked = Vec::new();
    for part in 1..=6 {
        let mut from = 0;
        while let Some((number, block)) = blocks.next_in(part, from) {
            assert!(blocks.counts(number) && block.addr.part == part);
            walked.push(of(block));
            from = number + 1;
        }
        assert!(!blocks.counts(from + 60));
    }
    assert_eq!(walked, kept.into_iter().collect::<Vec<_>>());
    let n = dice.roll(plain.blocks.len() as u64) as usize;
    let mut found = Vec::new();
    for (key, parts) in blocks.held_by(&plain.blocks[n]) {
        let parts = parts.iter();
        let all = parts.flat_map(|part| part.first().get()..=part.last().get());
        found.extend(
            all.map(|at| (key, at))
                .filter(|(key, at)| *at > plain.floor(*key)),
        );
    }
    let owners = plain.owners.iter().filter(|(_, owner)| **owner == n);
    let owned = owners.map(|(place, _)| *place);
    let owned: Vec<_> = owned.filter(|(key, at)| *at > plain.floor(*key)).collect();
    assert_eq!(found, owned);
}

fn all() -> OffsetRange {
    OffsetRange::new(off(1), Offset::MAX).unwrap()
}

#[test]
fn parts_of_any_size_come_out_as_they_went_in() {
    for seed in 0..200 {
        let mut dice = Dice(seed);
        let mut blocks = Blocks::default();
        let mut expected = Vec::new();
        let (key, other) = (key_of(0, 1), key_of(1, 1));
        let mut end = 0;
        for n in 0.. {
            let block = block_at(n);
            blocks.add(other, range(n + 1, n + 1), &block);
            if dice.roll(3) == 0 {
                continue;
            }
            // From one offset on to a good part of all that there are.
            let mut size = |bits| {
                let bits = dice.roll(bits);
                dice.roll(1 << bits)
            };
            let first = end + 1 + size(20);
            let last = (first + size(Offset::BITS as u64)).min(Offset::MAX.get());
            blocks.add(key, range(first, last), &block);
            expected.push((n, range(first, last)));
            if last == Offset::MAX.get() || n > 200 {
                break;
            }
            end = last;
        }
        let found = blocks.parts(key, all());
        let number = |block: &Block| (block.addr.part - 1) * 10 + block.addr.seq;
        let found: Vec<_> = found.map(|(block, of)| (number(&block), of)).collect();
        assert_eq!(found, expected, "seed {seed}");
        for (n, part) in expected {
            for at in [part.first(), part.last()] {
                let one = OffsetRange::new(at, at).unwrap();
                let found: Vec<_> = blocks.parts(key, one).collect();
                assert!(matches!(&found[..], [(block, of)] if number(block) == n && *of == one));
            }
        }
    }
}

#[test]
fn room_is_given_back() {
    let (busy, quiet, stuck) = (key_of(0, 1), key_of(1, 1), key_of(2, 1));
    let mut blocks = Blocks::default();
    // A shard whose floor stands still keeps one block, and no more than that.
    let first = block_at(0);
    for key in [busy, quiet, stuck] {
        blocks.add(key, range(1, 1), &first);
    }
    for n in 1..1_040 {
        let block = block_at(n);
        blocks.add(busy, range(n + 1, n + 1), &block);
        blocks.add(quiet, range(n + 1, n + 1), &block);
    }
    assert_eq!(blocks.room().0, 1_040);
    blocks.trim(quiet, off(1_040));
    // As many come as go, for a long time. A ring that doubles would have
    // room for 512 packs.
    for n in 1_040..5_000 {
        blocks.add(busy, range(n + 1, n + 1), &block_at(n));
        blocks.trim(busy, off(n - 1_039));
        let (there, _, packs) = blocks.room();
        assert_eq!((there, blocks.size().1), (1_041, 1_041));
        assert!((260..=330).contains(&packs), "{packs}");
    }
    blocks.trim(busy, off(4_990));
    let (there, _, packs) = blocks.room();
    assert!(there == 11 && packs <= 6, "{there} {packs}");
    blocks.trim(stuck, off(1));
    let (there, list, _) = blocks.room();
    assert!(there == 10 && list <= 12, "{there} {list}");
    // Ten blocks are in at most two files.
    assert!(blocks.files() <= 2);
    blocks.trim(busy, Offset::MAX);
    assert_eq!((blocks.size(), blocks.room()), ((0, 0), (0, 0, 0)));
    assert_eq!(blocks.files(), 0);
}

#[test]
fn what_comes_after_a_copy_is_packed_as_well() {
    let key = key_of(0, 1);
    let three = |n: u64| range(3 * n + 1, 3 * n + 3);
    for at in 270..=309 {
        let mut blocks = Blocks::default();
        for n in 0..103 {
            blocks.add(key, three(n), &block_at(n));
        }
        // What is left of the part goes on before the copy and behind it.
        blocks.add(key, range(at, at), &block_at(103));
        for n in 103..1_003 {
            blocks.add(key, three(n), &block_at(n + 1));
        }
        let parts = 1_003 + 1 + usize::from(at % 3 == 2);
        assert_eq!(blocks.size(), (1, parts));
        let (_, _, packs) = blocks.room();
        assert!(packs >= parts / 4 - 1, "{at}: {packs}");
    }
}

#[test]
fn what_is_trimmed_takes_no_room() {
    let mut blocks = Blocks::default();
    for n in 0..30 {
        for (shard, epoch) in [(0, 1 + n as u32 / 10), (1, 1)] {
            blocks.add(key_of(shard, epoch), range(n + 1, n + 1), &block_at(n));
        }
    }
    assert_eq!(blocks.size(), (4, 60));
    blocks.trim(key_of(0, 2), off(15));
    assert_eq!(blocks.size(), (3, 45));
    blocks.trim(key_of(0, 2), Offset::MAX);
    assert_eq!(blocks.size(), (2, 40));
    blocks.trim(key_of(1, 1), off(30));
    assert_eq!(blocks.size(), (1, 10));
}
