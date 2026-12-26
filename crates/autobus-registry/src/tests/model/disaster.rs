//! The cluster loses nodes for good, and with them the end of its registry.
//! The others go on in a new generation from what one of them knows.
//!
//! A node that knows of anything later cannot be among them. So the last
//! slots are lost with everybody who acted on them, and what the others have
//! on their disks is as new as ever.

use std::array::from_fn;

use autobus_core::id::TokenId;

use super::super::keys;
use super::super::rewrite::recovered;
use super::*;
use crate::Plan;

impl Truth {
    /// Takes over what the processes did meanwhile and what is on the disks.
    fn take_stores(&mut self, now: &Self) {
        let now = now.clone();
        self.issued = now.issued;
        self.accepted = now.accepted;
        self.stored = now.stored;
        self.durable = now.durable;
        self.damaged = now.damaged;
        self.copied = now.copied;
        self.history = now.history;
        self.learned = now.learned;
        self.fenced = now.fenced;
        self.fenced_at = now.fenced_at;
        self.clean = now.clean;
        self.said = now.said;
        self.committed = now.committed;
        self.stopped = now.stopped;
        self.stamps = now.stamps;
    }
}

impl World {
    /// What readers know by now of epoch `e`.
    fn told(&self, e: usize) -> Told {
        let truth = &self.epochs[e];
        let is_lost = |at: &u64| truth.losses.iter().any(|loss| loss.contains(offset(*at)));
        let lost = (1..=MAX_OFFSET).filter(is_lost);
        let lost = lost.fold(0, |mask, at| mask | 1 << (at - 1));
        let end = truth.end.filter(|_| truth.released);
        let kept = end.map_or(0, |end| through(end) & !lost);
        let shard = self.rig.shard();
        let known = shard.epochs.iter().find(|epoch| epoch.key == truth.key);
        Told {
            read: through(truth.committed) | kept,
            is_ended: end.is_some(),
            passed: end.map_or(0, |_| !kept),
            is_forced: known.is_none_or(|epoch| {
                !epoch.evidence.forced.is_empty() || epoch.evidence.abandoned.is_some()
            }),
        }
    }

    fn count(&mut self, name: &'static str) {
        *self.applied.entry(name).or_default() += 1;
    }

    /// Whether node `n` did anything since `seen` that takes a later slot.
    fn knows_more(&self, n: usize, seen: &Self) -> bool {
        let node = NodeId(n as u64 + 1);
        let applied = seen.rig.applied();
        let fence = |epoch: &Truth| epoch.fenced[n].then_some(epoch.fenced_at[n]);
        let acts = |(e, now): (usize, &Truth)| {
            let is_sequencer = now.sequencer.node == node;
            let Some(was) = seen.epochs.get(e) else {
                return is_sequencer || now.members[n].is_some();
            };
            // It can have been sealed in the very slot that all of them know.
            let is_sealed = fence(now).is_some_and(|at| at > applied);
            let store = |epoch: &Truth| (epoch.floors[n], epoch.copied[n]);
            is_sealed || store(was) != store(now) || is_sequencer && was.stopped != now.stopped
        };
        let was_let_in = seen.out[n] && !self.out[n];
        was_let_in
            || self.incarnation(n) != seen.incarnation(n)
            || self.epochs.iter().enumerate().any(acts)
    }

    /// Ends what can be ended by the word of some, who give it in the slot
    /// that everybody knows.
    fn end_some(&mut self) {
        let open = |world: &Self, e: usize| world.rig.epoch(world.epochs[e].key).phase;
        let waits = |phase| matches!(phase, Phase::Closing | Phase::Fenced);
        let all = self.gone..self.epochs.len();
        let all: Vec<usize> = all.filter(|e| waits(open(self, *e))).collect();
        let answers: Vec<_> = all.iter().map(|e| self.collect(*e, 60)).collect();
        for (e, answers) in all.into_iter().zip(answers) {
            let command = Command::Decided {
                key: self.epochs[e].key,
                answers,
                commits: Vec::new(),
                durable: Vec::new(),
            };
            if self.submit("decided", command) {
                self.stop(e);
                self.recover_from(e, 100);
            }
        }
    }

    /// Loses some nodes and what was decided last, and goes on in
    /// `generation` with the rest, of which nobody has booted yet.
    fn lose_nodes(&mut self, generation: GenerationId) {
        let mut back = self.clone();
        if self.aside.below(2) == 0 {
            self.end_some();
        }
        let later = self.aside.below(2) * self.aside.below(20);
        (0..later).for_each(|_| self.step());
        let mut lost =
            from_fn(|n| n < self.nodes && (self.destroyed[n] || self.knows_more(n, &back)));
        if (0..self.nodes).all(|n| lost[n] || back.out[n]) {
            // Nobody is left who could go on from there.
            *self = back.clone();
            lost = self.destroyed;
        }
        for _ in 0..self.aside.below(4) {
            let n = self.aside.below(self.nodes as u64) as usize;
            if (0..self.nodes).any(|m| m != n && !lost[m] && !back.out[m]) {
                lost[n] = true;
            }
        }

        // What destroys some of them often takes the power of all, while
        // records come in.
        let is_power_cut = self.aside.below(3) == 0;
        if is_power_cut {
            let last = back.epochs.len() - 1;
            for n in (0..self.nodes).flat_map(|n| [n; 3]) {
                self.store(last, n);
            }
        }
        for n in 0..self.nodes {
            if self.alive[n] || self.out[n] {
                let graceful = !is_power_cut && self.aside.below(2) == 0;
                self.close(n, graceful);
            }
        }
        for epoch in &mut self.epochs {
            for n in (0..self.nodes).filter(|n| lost[*n]) {
                (epoch.durable[n], epoch.copied[n]) = (0, 0);
            }
        }
        if self.epochs.len() > back.epochs.len() {
            self.count("an epoch that is lost");
        }
        for (e, (was, now)) in back.epochs.iter_mut().zip(&self.epochs).enumerate() {
            was.told_before.push(self.told(e));
            if was.end.is_none() && now.end.is_some() {
                *self.applied.entry("an end that is lost").or_default() += 1;
            }
            was.take_stores(now);
        }
        let shard = back.rig.shard();
        let open = shard.current().map(|epoch| epoch.key);
        for truth in &mut back.epochs {
            truth.was_open |= Some(truth.key) == open;
        }
        for epoch in &shard.epochs {
            let name = match (epoch.phase, &epoch.evidence.abandoned) {
                (_, Some(_)) => "after an epoch that was given up",
                (Phase::Closing | Phase::Fenced, _) => "after an epoch without an end",
                (Phase::Decided, _) => "after an epoch that is not recovered",
                _ => continue,
            };
            self.count(name);
        }

        let mut voters: Vec<usize> = (0..self.nodes)
            .filter(|n| !lost[*n] && !back.out[*n])
            .collect();
        self.aside.shuffle(&mut voters);
        voters.truncate(1 + self.aside.below(voters.len() as u64) as usize);
        let node = |n: usize| NodeId(n as u64 + 1);
        let plan = Plan {
            generation,
            voters: voters.into_iter().map(node).collect(),
            destroyed: (0..self.nodes).filter(|n| lost[*n]).map(node).collect(),
        };
        back.rig = recovered(&back.rig, &plan).0;
        back.compared.clear();
        back.alive = [false; MOST];
        back.destroyed = lost;
        back.out = from_fn(|n| back.out[n] && !lost[n]);
        // Any shard can have accepted something that nobody knows of.
        (back.loss_pending, back.id_wait_from) = (true, None);
        back.now_ms = self.now_ms;
        back.request = self.request;
        back.applied = std::mem::take(&mut self.applied);
        std::mem::swap(&mut back.random, &mut self.random);
        std::mem::swap(&mut back.aside, &mut self.aside);
        *self = back;
        self.observe();
    }

    /// Has an operator see to it that shards get an epoch again: everybody
    /// takes part, and new nodes join until three run. That many the epochs
    /// need to have all of their copies.
    fn make_room(&mut self) {
        // Whoever is blocked comes back once somebody else runs.
        for _ in 0..2 {
            (0..self.nodes).for_each(|n| self.restart(n));
        }
        for n in 0..self.nodes {
            let node = self.rig.view().nodes[&NodeId(n as u64 + 1)].clone();
            if node.state == NodeState::Draining {
                self.submit("active again", undrain(n as u64 + 1, node.changed));
            }
            if node.full {
                let (incarnation, full) = (self.incarnation(n), false);
                let command = Command::Capacity { incarnation, full };
                self.submit_as("capacity", incarnation, command);
            }
        }
        while self.alive.iter().filter(|is_up| **is_up).count() < 3 {
            let from = self.voter().expect("somebody votes");
            let id = self.nodes as u8 + 1;
            let expires_ms = self.rig.view().time_ms + 60_000;
            let token = TokenId([id; 16]);
            for command in [
                keys::token(ADMIN, token, expires_ms),
                keys::admit(token, expires_ms, id),
            ] {
                assert!(self.submit_as("joined", from, command), "{}", self.last);
            }
            self.nodes += 1;
            self.restart(self.nodes - 1);
        }
        (0..4).for_each(|_| self.tick_after(45_000));
        assert!(self.rig.shard().current.is_some(), "nobody takes records");
    }
}

/// Runs one schedule per seed, with two disasters in each.
fn run_seeds(seeds: std::ops::RangeInclusive<u64>) -> BTreeMap<&'static str, u32> {
    let mut applied = BTreeMap::new();
    for seed in seeds {
        let mut world = World::new(seed);
        for next in [0x22, 0x33] {
            for _ in 0..world.aside.below(200) {
                world.step();
            }
            world.lose_nodes(GenerationId([next; 16]));
            if world.aside.below(2) == 0 {
                (0..world.nodes).for_each(|n| world.restart(n));
                for _ in 0..world.aside.below(100) {
                    world.step();
                }
            }
            world.make_room();
            world.settle();
            world.live_on();
        }
        world.settle();
        world.grow_old();
        world.settle();
        for (name, count) in &world.applied {
            *applied.entry(*name).or_default() += count;
        }
    }
    applied
}

#[test]
fn what_was_committed_outlives_the_cluster() {
    let batches: Vec<_> = (0..6)
        .map(|batch| std::thread::spawn(move || run_seeds(batch * 25 + 1..=batch * 25 + 25)))
        .collect();
    let mut applied: BTreeMap<&str, u32> = BTreeMap::new();
    for batch in batches {
        for (name, count) in batch.join().expect("every schedule passes") {
            *applied.entry(name).or_default() += count;
        }
    }
    println!("{applied:?}");
    // Without these the schedules would prove nothing.
    for name in [
        "a clean end that is refused",
        "abandoned",
        "after an epoch that is not recovered",
        "after an epoch that was given up",
        "after an epoch without an end",
        "all of it is kept",
        "all of it is there",
        "an end that is lost",
        "an epoch that is lost",
        "ended before a disaster",
        "ended without a word",
        "forced",
        "kept as after a crash",
        "kept by all of them together",
        "let in",
        "read before a disaster",
        "seal clean",
        "the last copy",
        "what is proved is kept",
    ] {
        let count = applied.get(name).copied().unwrap_or(0);
        assert!(count >= 5, "{name}: {count} times");
    }
}
