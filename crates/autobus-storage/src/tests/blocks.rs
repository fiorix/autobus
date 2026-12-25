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
