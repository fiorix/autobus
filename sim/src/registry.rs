use std::cmp::Reverse;

pub(crate) const TIMEOUT: u64 = 5_000;
const TICK: u64 = 1_000;
const MAX_DELTA: u64 = 60_000;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Proposal {
    base: u64,
    delta: u64,
}

#[derive(Default)]
pub(crate) struct Clock {
    pub now: u64,
    pub registry: u64,
    base: u64,
    applied_at: u64,
    estimate_at_apply: u64,
    proof: Option<u64>,
}

impl Clock {
    pub fn propose(&self, fallback: bool) -> Option<Proposal> {
        let delta = self.now - self.applied_at;
        (delta >= if fallback { 2 * TICK } else { TICK }).then_some(Proposal {
            base: self.base,
            delta,
        })
    }

    pub fn apply(&mut self, proposal: Proposal) -> bool {
        if proposal.base != self.base || proposal.delta == 0 {
            return false;
        }
        self.registry += proposal.delta.min(MAX_DELTA);
        self.base += 1;
        self.estimate_at_apply = self.estimate().max(self.registry);
        self.applied_at = self.now;
        true
    }

    pub fn estimate(&self) -> u64 {
        self.estimate_at_apply + (self.now - self.applied_at)
    }

    // Completion means the quorum barrier and local application have both finished.
    pub fn complete_barrier(&mut self, started: u64) -> bool {
        if started > self.now || self.now - started >= TIMEOUT {
            return false;
        }
        self.proof = Some(self.proof.map_or(started, |last| last.max(started)));
        true
    }

    pub fn ready(&self) -> bool {
        self.proof.is_some_and(|start| self.now - start < TIMEOUT)
    }

    pub fn reset_proof(&mut self) {
        self.proof = None;
        self.estimate_at_apply = self.estimate();
        self.applied_at = self.now;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum Node {
    A,
    B,
    C,
    D,
}

pub(crate) const NODES: [Node; 4] = [Node::A, Node::B, Node::C, Node::D];

#[derive(Clone, Copy)]
pub(crate) struct Candidate {
    pub node: Node,
    pub zone: u8,
    pub weight: u32,
}

// XXH64 for exactly 16 bytes, seed 0. The two lanes are little-endian
// [shard, low half of NodeId] and [high half of NodeId, ticket].
fn score(shard: u32, id: u64, ticket: u32) -> u64 {
    const P1: u64 = 11400714785074694791;
    const P2: u64 = 14029467366897019727;
    const P3: u64 = 1609587929392839161;
    const P4: u64 = 9650029242287828579;
    const P5: u64 = 2870177450012600261;
    let mut h = P5 + 16;
    for lane in [
        u64::from(shard) | (id << 32),
        (id >> 32) | (u64::from(ticket) << 32),
    ] {
        h ^= lane.wrapping_mul(P2).rotate_left(31).wrapping_mul(P1);
        h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
    }
    h = (h ^ (h >> 33)).wrapping_mul(P2);
    h = (h ^ (h >> 29)).wrapping_mul(P3);
    h ^ (h >> 32)
}

// Recompute a full assignment from eligible candidates, one per NodeId.
pub(crate) fn place(shard: u32, candidates: &[Candidate], r: usize) -> Option<Vec<Node>> {
    let mut chosen: Vec<Candidate> = Vec::new();
    for _ in 0..r {
        let best = candidates
            .iter()
            .filter(|c| (1..=64).contains(&c.weight) && !chosen.iter().any(|p| p.node == c.node))
            .max_by_key(|c| {
                let unused = !chosen.iter().any(|p| p.zone == c.zone);
                let rank = (0..c.weight)
                    .map(|t| score(shard, c.node as u64 + 1, t))
                    .max();
                (unused, rank, Reverse(c.node))
            })?;
        chosen.push(*best);
    }
    Some(chosen.into_iter().map(|c| c.node).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use Node::*;

    #[test]
    fn tickets_match_libxxhash() {
        assert_eq!(score(0, 0, 0), 0xaf09f71516247c32);
        assert_eq!(
            score(0x89abcdef, 0x123456789abcdef0, 63),
            0xa9114e63d3d143bf
        );
        assert_eq!(score(1, 1, 0), 0x55389031fb114dd1);
        assert_eq!(score(4, 3, 1), 0x2d0bb22c5077976d);
    }

    #[test]
    fn map_order_cannot_change_placement() {
        let mut candidates = [
            Candidate {
                node: A,
                zone: 0,
                weight: 64,
            },
            Candidate {
                node: B,
                zone: 0,
                weight: 1,
            },
            Candidate {
                node: C,
                zone: 1,
                weight: 1,
            },
            Candidate {
                node: D,
                zone: 2,
                weight: 0,
            },
        ];
        for s in 0..128 {
            let expected = place(s, &candidates, 3).expect("three eligible stores");
            assert!(expected[..2].contains(&C));
            assert!(!expected.contains(&D));
            for i in 0..4 {
                candidates.rotate_left(1);
                candidates.swap(i, 0);
                assert_eq!(place(s, &candidates, 3).as_ref(), Some(&expected));
            }
        }
        assert!(place(0, &candidates, 4).is_none());
    }

    #[test]
    fn ticks_spend_each_base_once_and_exclude_commit_latency() {
        let mut clock = Clock::default();
        for i in 1..=100 {
            clock.now += 1_000;
            let first = clock.propose(false).expect("timer expired");
            assert!(clock.propose(true).is_none());
            clock.now += 50;
            assert!(clock.apply(first));
            assert!(!clock.apply(first));
            assert_eq!(clock.registry, i * 1000);
        }
        assert_eq!(clock.now, 105_000);
        clock.now += 80_000;
        let later = clock.propose(true).expect("fallback timer expired");
        assert!(clock.apply(later));
        assert_eq!(clock.registry, 160_000);
    }
}
