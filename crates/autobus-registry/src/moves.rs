//! Deterministic apply: planned moves.
//!
//! Which shards have to move follows from the nodes, the settings and the
//! open epochs, so no move is on record. A tick finds them and starts as
//! many as may start. A move is a handoff like any other from then on, and
//! nothing that ends one asks why it began.
//!
//! Every new epoch keeps the nodes of the one before it. So after a node was
//! away its shards are still where they went, and a new node has none. Two
//! things bring them to where a placement from nothing would put them: a
//! rebalance that an operator asks for goes through all shards, and a second
//! time for those that had failed lately, and a cluster at rest moves one
//! every now and then. That one leaves out nodes that failed lately.

use autobus_core::id::{NodeId, Roles, ShardId, Slot};
use autobus_core::registry::{Moves, STALLED_AFTER_MS};

use crate::apply::Changes;
use crate::placement::{Cause, Seats, can_place};
use crate::state::{GivenUp, Left, Node, Shard, State};

/// How many shards a tick compares with a placement from nothing. That is
/// the costly part, one score for each node and unit of its weight.
const COMPARED_PER_TICK: u32 = 256;

const MINUTE_MS: u64 = 60_000;

/// For how long after a reseat a node that it gave up on is the last choice
/// for a shard. A disk or a link can be too slow for a shard and still answer
/// everybody who asks whether the node runs. Each shard that goes back there
/// takes no writes until the next reseat.
const NOT_BACK_MS: u64 = 60 * MINUTE_MS;

impl State {
    /// Starts the planned moves that may start now. One that has nowhere to
    /// go waits, and its epoch goes on. What has to move comes first, then a
    /// rebalance, and only a cluster that is at rest moves shards by itself.
    ///
    /// While a cold start waits for nodes no shard has an epoch to move. A
    /// rebalance waits as well, or it would be over before they are placed.
    pub(crate) fn start_moves(&mut self, slot: Slot, changes: &mut Changes) {
        if self.placement_is_held() {
            return;
        }
        let settings = &self.cluster.settings;
        let mut free = self.handoffs().may_start(settings);
        if free == 0 || !can_place(&self.nodes, settings.replication) {
            return;
        }
        for id in (0..self.cluster.shard_count).map(ShardId) {
            if free == 0 {
                return;
            }
            if !self.has_to_move(&self.shards[id.0 as usize]) {
                continue;
            }
            let seats = self.seats(id, Cause::Handoff, None);
            if seats.is_some_and(|seats| self.hand_off(slot, id, &seats, changes)) {
                free -= 1;
            }
        }
        if let Some(left) = self.cluster.rebalance.and_then(|last| last.left) {
            self.rebalance(slot, left, free, changes);
        } else {
            self.trickle(slot, changes);
        }
    }

    /// Has the next epoch of an open shard begin with `seats`. Returns
    /// whether it did: there may be no number left for it.
    fn hand_off(&mut self, slot: Slot, id: ShardId, seats: &Seats, changes: &mut Changes) -> bool {
        let Some(successor) = self.successor(slot, id, seats) else {
            return false;
        };
        self.supersede(slot, id);
        self.install(successor);
        changes.shards.insert(id);
        true
    }

    /// Where a placement from nothing would put an open shard for `cause`, if
    /// that is elsewhere. A shard that was reseated lately stays where that
    /// put it: it would go back to the node that caused it.
    fn better_seats(&self, id: ShardId, cause: Cause) -> Option<Seats> {
        let shard = &self.shards[id.0 as usize];
        let open = shard.open().filter(|_| shard.reseats.is_empty())?;
        let members = open.members.iter().map(|member| member.replica.node);
        self.seats(id, cause, None).filter(|seats| {
            seats.sequencer != open.sequencer.node || !members.eq(seats.replicas.iter().copied())
        })
    }

    /// Goes on with a rebalance that has `left` to look at, with `free` moves
    /// to start. It waits for a shard that is handed off, because that one
    /// lies elsewhere for now, but not for one that does not get on.
    ///
    /// A shard that was reseated lately can fail for as long as it likes. It
    /// is passed over, and looked at once more when all the others are done
    /// and the last reseat from before that is forgotten.
    fn rebalance(&mut self, slot: Slot, mut left: Left, mut free: u32, changes: &mut Changes) {
        let now = self.clock.time_ms;
        if left.again_ms.is_some_and(|from| now < from) {
            return;
        }
        let count = self.cluster.shard_count;
        let first = left.next.0;
        let end = count.min(first.saturating_add(COMPARED_PER_TICK));
        let mut at = first;
        while at < end && free > 0 {
            let id = ShardId(at);
            let shard = &self.shards[at as usize];
            let last_ms = shard.last_transition_ms();
            if !shard.reseats.is_empty() {
                if left.again_ms.is_none() {
                    left.passed.get_or_insert(id);
                }
            } else if let Some(last_ms) = last_ms {
                if !self.is_stalled_since(last_ms) {
                    break;
                }
            } else if let Some(seats) = self.better_seats(id, Cause::Rebalance)
                && self.hand_off(slot, id, &seats, changes)
            {
                free -= 1;
            }
            at += 1;
        }
        if at == first {
            return;
        }
        left.next = ShardId(at);
        let cooldown_ms = self.cluster.settings.reseat_cooldown_ms;
        let again = left.passed.map(|passed| Left {
            next: passed,
            passed: None,
            again_ms: Some(now.saturating_add(cooldown_ms)),
        });
        if let Some(rebalance) = &mut self.cluster.rebalance {
            rebalance.left = if at < count { Some(left) } else { again };
            changes.cluster = true;
        }
    }

    /// Moves one shard to where a placement from nothing would put it, if
    /// that is due and nothing else is going on. The failures and joins of
    /// nodes leave shards elsewhere, and nobody has to ask for this. So nobody
    /// watches it either, and a shard whose place is with a node that failed
    /// lately goes to the next best one until that is long ago.
    ///
    /// Once every shard is in its place, nothing is compared until something
    /// changes. A cluster at rest has little else to do in a tick.
    fn trickle(&mut self, slot: Slot, changes: &mut Changes) {
        // What came earlier in this slot counts already.
        self.look_again(changes);
        let now = self.clock.time_ms;
        let rate = u64::from(self.cluster.settings.trickle_rebalance_rate);
        let waited_ms = now.saturating_sub(self.trickled_ms);
        let count = self.cluster.shard_count;
        if self.in_place == count || rate == 0 || waited_ms < MINUTE_MS.div_ceil(rate) {
            return;
        }
        let is_away = |node: &Node| node.kept_roles() != Roles::NONE && (!node.up || node.full);
        let mut shards = self.shards.iter();
        if self.nodes.values().any(is_away) || shards.any(|shard| shard.chain.is_some()) {
            return;
        }
        let end = count.min(self.in_place.saturating_add(COMPARED_PER_TICK));
        for id in (self.in_place..end).map(ShardId) {
            if let Some(seats) = self.better_seats(id, Cause::Trickle)
                && self.hand_off(slot, id, &seats, changes)
            {
                self.trickled_ms = now;
                return;
            }
            self.in_place = id.0 + 1;
        }
    }

    /// Has the trickle compare every shard again if `changes` can have moved
    /// the place of any. What only concerns one shard is not in here: it is
    /// set back for that one where it happens.
    pub(crate) fn look_again(&mut self, changes: &Changes) {
        if changes.cluster || !changes.nodes.is_empty() {
            self.in_place = 0;
        }
    }

    /// Notes that a reseat gave up on the node `id`. It is of the node and
    /// not of the shard: with many shards there would always be one more that
    /// has yet to fail there.
    pub(crate) fn give_up(&mut self, id: NodeId) {
        let now = self.clock.time_ms;
        if let Some(node) = self.nodes.get_mut(&id) {
            let given_up = node.given_up.get_or_insert(GivenUp {
                first_ms: now,
                last_ms: now,
                was_ending: false,
            });
            given_up.last_ms = now;
        }
    }

    /// For how long after a reseat it can turn out that a node that it gave up
    /// on was ending. A write times out before the voters miss the node, and
    /// they take `node_timeout_ms` for that and a little more to agree.
    pub(crate) fn ending_ms(&self) -> u64 {
        self.cluster.settings.node_timeout_ms.saturating_mul(2)
    }

    /// Forgets that a node was given up on, once that is long enough ago.
    pub(crate) fn forgive(&mut self) {
        let now = self.clock.time_ms;
        for node in self.nodes.values_mut() {
            let last_ms = node.given_up.map(|given_up| given_up.last_ms);
            if last_ms.is_some_and(|at| !counts_still(at, now)) {
                node.given_up = None;
                // Any shard can have its place there.
                self.in_place = 0;
            }
        }
    }

    /// The planned moves as [`RegistryView::moves`] counts them, but for the
    /// ones that wait.
    ///
    /// [`RegistryView::moves`]: autobus_core::registry::RegistryView::moves
    pub(crate) fn handoffs(&self) -> Moves {
        let mut moves = Moves::default();
        for last_ms in self.shards.iter().filter_map(Shard::last_transition_ms) {
            moves.unresolved += 1;
            moves.blocked += u32::from(self.is_stalled_since(last_ms));
        }
        moves
    }

    /// Whether a handoff does not get on if its last step was at `last_ms`.
    fn is_stalled_since(&self, last_ms: u64) -> bool {
        self.clock.time_ms.saturating_sub(last_ms) >= STALLED_AFTER_MS
    }

    /// Whether the open epoch of `shard` has a seat that has to move, or
    /// another number of members than new epochs have. A shard that is
    /// handed off already has to finish that first.
    pub(crate) fn has_to_move(&self, shard: &Shard) -> bool {
        let keeps = |id: NodeId, role| {
            let node = self.nodes.get(&id);
            node.is_some_and(|node| node.keeps_seat(role))
        };
        let open = shard.open().filter(|_| shard.chain.is_none());
        open.is_some_and(|epoch| {
            let mut members = epoch.members.iter();
            epoch.members.len() != usize::from(self.cluster.settings.replication)
                || !keeps(epoch.sequencer.node, Roles::SEQUENCER)
                || !members.all(|member| keeps(member.replica.node, Roles::STORAGE))
        })
    }
}

impl Node {
    /// Notes at `now` whether it is up. `ending_ms` is that of
    /// [`State::ending_ms`].
    ///
    /// One that is up again with the same boot was not ending: its link can
    /// come and go. And the first reseat counts, not the last. The others go on
    /// while a disk hangs, until the process gives up on that itself.
    pub(crate) fn set_up(&mut self, up: bool, now: u64, ending_ms: u64) {
        if self.up != up
            && let Some(given_up) = &mut self.given_up
        {
            let ago = now.saturating_sub(given_up.first_ms);
            given_up.was_ending = !up && ago <= ending_ms;
        }
        self.up = up;
    }
}

/// Whether a reseat at `at` still keeps shards away from a node that it gave
/// up on.
pub(crate) fn counts_still(at: u64, now: u64) -> bool {
    now.checked_sub(at).is_some_and(|ago| ago < NOT_BACK_MS)
}

impl Shard {
    /// The registry time of the latest step in handing the shard off, while
    /// that is not finished.
    pub(crate) fn last_transition_ms(&self) -> Option<u64> {
        self.chain?;
        let unresolved = self.epochs.iter().filter(|epoch| epoch.is_unresolved());
        unresolved.map(|epoch| epoch.last_transition_ms).max()
    }
}
