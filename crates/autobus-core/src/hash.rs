//! XXH64 and the scores derived from it.
//!
//! Queue routing and placement must give the same answer on every node and
//! architecture, so the hash is specified here bit for bit instead of being
//! left to a library's default.

use crate::id::{EpochKey, NodeId, ShardId};
use crate::queue::QueueName;

const PRIME_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME_5: u64 = 0x27D4_EB2F_1656_67C5;

fn round(acc: u64, lane: u64) -> u64 {
    acc.wrapping_add(lane.wrapping_mul(PRIME_2))
        .rotate_left(31)
        .wrapping_mul(PRIME_1)
}

fn merge(hash: u64, acc: u64) -> u64 {
    (hash ^ round(0, acc))
        .wrapping_mul(PRIME_1)
        .wrapping_add(PRIME_4)
}

fn lane(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("an 8-byte lane"))
}

/// XXH64 of `input` with `seed`.
pub fn xxh64(input: &[u8], seed: u64) -> u64 {
    let mut stripes = input.chunks_exact(32);
    let mut hash = if input.len() >= 32 {
        let mut acc = [
            seed.wrapping_add(PRIME_1).wrapping_add(PRIME_2),
            seed.wrapping_add(PRIME_2),
            seed,
            seed.wrapping_sub(PRIME_1),
        ];
        for stripe in &mut stripes {
            for (acc, bytes) in acc.iter_mut().zip(stripe.chunks_exact(8)) {
                *acc = round(*acc, lane(bytes));
            }
        }
        let mut hash = acc[0]
            .rotate_left(1)
            .wrapping_add(acc[1].rotate_left(7))
            .wrapping_add(acc[2].rotate_left(12))
            .wrapping_add(acc[3].rotate_left(18));
        for acc in acc {
            hash = merge(hash, acc);
        }
        hash
    } else {
        seed.wrapping_add(PRIME_5)
    };
    hash = hash.wrapping_add(input.len() as u64);

    let mut lanes = stripes.remainder().chunks_exact(8);
    for bytes in &mut lanes {
        hash = (hash ^ round(0, lane(bytes)))
            .rotate_left(27)
            .wrapping_mul(PRIME_1)
            .wrapping_add(PRIME_4);
    }
    let mut tail = lanes.remainder();
    if let Some((word, rest)) = tail.split_first_chunk::<4>() {
        hash = (hash ^ u64::from(u32::from_le_bytes(*word)).wrapping_mul(PRIME_1))
            .rotate_left(23)
            .wrapping_mul(PRIME_2)
            .wrapping_add(PRIME_3);
        tail = rest;
    }
    for byte in tail {
        hash = (hash ^ u64::from(*byte).wrapping_mul(PRIME_5))
            .rotate_left(11)
            .wrapping_mul(PRIME_1);
    }

    hash ^= hash >> 33;
    hash = hash.wrapping_mul(PRIME_2);
    hash ^= hash >> 29;
    hash = hash.wrapping_mul(PRIME_3);
    hash ^ (hash >> 32)
}

/// The shard a queue belongs to: XXH64 of the name with seed 0, modulo the
/// shard count fixed at init.
///
/// # Panics
///
/// Panics if `shard_count` is zero.
pub fn shard_of(queue: &QueueName, shard_count: u32) -> ShardId {
    let hash = xxh64(queue.as_str().as_bytes(), 0);
    // The remainder is below a u32 divisor, so it fits.
    ShardId((hash % u64::from(shard_count)) as u32)
}

/// One rendezvous ticket of `node` for `shard`: XXH64 with seed 0 over the
/// 16 bytes of shard `u32`, node `u64` and ticket `u32`, little-endian with
/// no padding.
pub fn rendezvous_ticket(shard: ShardId, node: NodeId, ticket: u32) -> u64 {
    let mut input = [0; 16];
    input[..4].copy_from_slice(&shard.0.to_le_bytes());
    input[4..12].copy_from_slice(&node.0.to_le_bytes());
    input[12..].copy_from_slice(&ticket.to_le_bytes());
    xxh64(&input, 0)
}

/// The placement score of `node` for `shard`: the highest of its tickets
/// `0..weight`. A node of weight zero holds no ticket and scores `None`.
/// One extra ticket per unit of weight gives proportional placement with
/// integer arithmetic alone.
pub fn rendezvous_score(shard: ShardId, node: NodeId, weight: u32) -> Option<u64> {
    (0..weight)
        .map(|ticket| rendezvous_ticket(shard, node, ticket))
        .max()
}

/// The takeover rank of `node` for the recovery of an epoch: XXH64 with
/// seed 0 over shard `u32`, the 16 generation bytes, epoch `u32` and node
/// `u64`, little-endian. Candidates of one group are tried in descending
/// rank, then ascending node.
pub fn takeover_rank(key: EpochKey, node: NodeId) -> u64 {
    let mut input = [0; 32];
    input[..4].copy_from_slice(&key.shard.0.to_le_bytes());
    input[4..20].copy_from_slice(&key.generation.0);
    input[20..24].copy_from_slice(&key.epoch.get().to_le_bytes());
    input[24..].copy_from_slice(&node.0.to_le_bytes());
    xxh64(&input, 0)
}

#[cfg(test)]
mod tests {
    use xxhash_rust::xxh64::xxh64 as reference;

    use super::*;
    use crate::id::{Epoch, GenerationId};

    #[test]
    fn matches_published_vectors() {
        assert_eq!(xxh64(b"", 0), 0xEF46_DB37_51D8_E999);
        assert_eq!(xxh64(b"a", 0), 0xD24E_C4F1_A98C_6E5B);
        assert_eq!(xxh64(b"abc", 0), 0x44BC_2CF5_AD77_0999);
    }

    #[test]
    fn matches_an_independent_implementation_at_every_length() {
        // Lengths 0 through 200 cross every branch: the short path, whole
        // stripes, and 8-byte, 4-byte and single-byte remainders.
        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        let data: Vec<u8> = (0..200)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        for len in 0..=data.len() {
            for seed in [0, 1, u64::MAX, 0x9E37_79B1_85EB_CA87] {
                assert_eq!(
                    xxh64(&data[..len], seed),
                    reference(&data[..len], seed),
                    "length {len}, seed {seed:#x}"
                );
            }
        }
    }

    #[test]
    fn tickets_match_the_simulator_vectors() {
        let ticket = |shard, node, ticket| rendezvous_ticket(ShardId(shard), NodeId(node), ticket);
        assert_eq!(ticket(0, 0, 0), 0xaf09_f715_1624_7c32);
        assert_eq!(
            ticket(0x89ab_cdef, 0x1234_5678_9abc_def0, 63),
            0xa911_4e63_d3d1_43bf
        );
        assert_eq!(ticket(1, 1, 0), 0x5538_9031_fb11_4dd1);
        assert_eq!(ticket(4, 3, 1), 0x2d0b_b22c_5077_976d);
    }

    #[test]
    fn score_is_the_best_ticket_and_weight_zero_has_none() {
        let (shard, node) = (ShardId(4), NodeId(3));
        assert_eq!(rendezvous_score(shard, node, 0), None);
        assert_eq!(
            rendezvous_score(shard, node, 1),
            Some(rendezvous_ticket(shard, node, 0))
        );
        let best = (0..64)
            .map(|ticket| rendezvous_ticket(shard, node, ticket))
            .max();
        assert_eq!(rendezvous_score(shard, node, 64), best);
        assert!(rendezvous_score(shard, node, 64) >= rendezvous_score(shard, node, 1));
    }

    #[test]
    fn takeover_rank_hashes_the_32_byte_key() {
        let key = EpochKey {
            generation: GenerationId(*b"0123456789abcdef"),
            shard: ShardId(0x0403_0201),
            epoch: Epoch::new(0x00_0605).expect("epoch"),
        };
        let mut input = vec![1, 2, 3, 4];
        input.extend_from_slice(b"0123456789abcdef");
        input.extend_from_slice(&[5, 6, 0, 0]);
        input.extend_from_slice(&[9, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(takeover_rank(key, NodeId(9)), reference(&input, 0));
    }

    #[test]
    fn shard_is_the_hash_of_the_name_modulo_the_count() {
        let queue = QueueName::new("orders").expect("valid");
        assert_eq!(
            shard_of(&queue, 256),
            ShardId((reference(b"orders", 0) % 256) as u32)
        );
        assert_eq!(shard_of(&queue, 1), ShardId(0));
    }
}
