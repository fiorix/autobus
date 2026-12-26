//! Counts of the replicated state, for whoever watches the cluster.
//!
//! A cluster has thousands of shards, and somebody asks for these every few
//! seconds. So they are kept up as slots apply. They follow from the state
//! and are no part of it.

use std::collections::BTreeMap;

use autobus_core::registry::{Moves, NodeState, Phase, STALLED_AFTER_MS};

use crate::apply::Changes;
use crate::state::{Shard, State};

/// What [`Counts::nodes`] counts, in its order.
pub(crate) const NODE_STATES: [&str; 4] = ["active", "draining", "blocked", "removed"];
/// What [`Counts::epochs`] counts, in its order.
pub(crate) const PHASES: [&str; 5] = ["open", "closing", "fenced", "decided", "recovered"];

fn state_index(state: NodeState) -> usize {
    match state {
        NodeState::Active => 0,
        NodeState::Draining => 1,
        NodeState::Blocked => 2,
        NodeState::Removed => 3,
    }
}

fn phase_index(phase: Phase) -> usize {
    match phase {
        Phase::Open => 0,
        Phase::Closing => 1,
        Phase::Fenced => 2,
        Phase::Decided => 3,
        Phase::Recovered => 4,
    }
}

/// How many there are of what a cluster consists of.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Counts {
    /// Nodes by state, as [`NODE_STATES`] names them.
    pub nodes: [u64; NODE_STATES.len()],
    /// Those that take part in the cluster and do not run.
    pub down: u64,
    /// Retained epochs by phase, as [`PHASES`] names them.
    pub epochs: [u64; PHASES.len()],
    /// The same as the view finds when it looks at every shard.
    pub moves: Moves,
    /// How many more moves the settings let start.
    pub may_start: u32,
}

/// [`Counts`] with what it takes to keep them up.
#[derive(Clone, Debug)]
pub(crate) struct Census {
    counts: Counts,
    /// What each shard adds, by its ID.
    shares: Vec<Share>,
    /// The registry times at which the shards that are handed off took their
    /// last step, with how many did.
    steps: BTreeMap<u64, u32>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Share {
    epochs: [u32; PHASES.len()],
    /// The last step in handing it off, while that is not finished.
    step_ms: Option<u64>,
    has_to_move: bool,
}

impl Share {
    fn of(state: &State, shard: &Shard) -> Self {
        let mut epochs = [0; PHASES.len()];
        for epoch in &shard.epochs {
            epochs[phase_index(epoch.phase)] += 1;
        }
        Self {
            epochs,
            step_ms: shard.last_transition_ms(),
            has_to_move: state.has_to_move(shard),
        }
    }
}

impl Census {
    /// Counts all of `state`.
    pub fn build(state: &State) -> Self {
        let mut census = Self {
            counts: Counts::default(),
            shares: vec![Share::default(); state.shards.len()],
            steps: BTreeMap::new(),
        };
        census.count_all(state);
        census.follow_clock(state);
        census
    }

    /// Counts what `changes` names anew.
    pub fn update(&mut self, state: &State, changes: &Changes) {
        // Which shards have to move depends on the nodes and the settings.
        if changes.cluster || !changes.nodes.is_empty() {
            self.count_all(state);
        } else {
            for id in &changes.shards {
                self.count_shard(state, id.0 as usize);
            }
        }
        self.follow_clock(state);
    }

    pub fn counts(&self) -> Counts {
        self.counts
    }

    fn count_all(&mut self, state: &State) {
        self.counts.nodes = Default::default();
        self.counts.down = 0;
        for node in state.nodes.values() {
            self.counts.nodes[state_index(node.state)] += 1;
            self.counts.down += u64::from(node.is_member() && !node.up);
        }
        for index in 0..self.shares.len() {
            self.count_shard(state, index);
        }
    }

    fn count_shard(&mut self, state: &State, index: usize) {
        let new = Share::of(state, &state.shards[index]);
        let old = std::mem::replace(&mut self.shares[index], new);
        let phases = self.counts.epochs.iter_mut();
        for ((count, old), new) in phases.zip(old.epochs).zip(new.epochs) {
            *count = *count - u64::from(old) + u64::from(new);
        }
        let moves = &mut self.counts.moves;
        moves.waiting = moves.waiting - u32::from(old.has_to_move) + u32::from(new.has_to_move);
        moves.unresolved =
            moves.unresolved - u32::from(old.step_ms.is_some()) + u32::from(new.step_ms.is_some());
        if let Some(at) = old.step_ms
            && let Some(count) = self.steps.get_mut(&at)
        {
            *count -= 1;
            if *count == 0 {
                self.steps.remove(&at);
            }
        }
        if let Some(at) = new.step_ms {
            *self.steps.entry(at).or_default() += 1;
        }
    }

    /// Time alone makes a handoff a stalled one, so this follows every slot.
    fn follow_clock(&mut self, state: &State) {
        let limit = state.clock.time_ms.checked_sub(STALLED_AFTER_MS);
        let stalled = limit.map(|limit| self.steps.range(..=limit).map(|(_, count)| count).sum());
        self.counts.moves.blocked = stalled.unwrap_or(0);
        self.counts.may_start = self.counts.moves.may_start(&state.cluster.settings);
    }
}
