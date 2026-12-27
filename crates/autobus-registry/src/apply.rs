//! Deterministic apply: cluster, clock, node and assignment commands.
//!
//! Every command validates against the current state before it changes
//! anything, so a rejection leaves no trace. Lists in a command describe
//! sets; they are checked in a canonical order, so the order a proposer
//! happened to collect them in cannot change the result.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use autobus_core::id::{
    Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, Roles, ShardId, Slot,
};
use autobus_core::registry::{
    Applied, Bootstrap, Command, DurableReport, MAX_PAYLOAD, MAX_SHARDS, Outcome, Phase, Proposal,
    Rebind, Rejected,
};

use crate::admission::{Candidate, Checked, TokenRequest};
use crate::operator::Order;
use crate::placement::{Cause, Seats, Vacancy, can_place, place};
use crate::record::{Fate, Record, Settled};
use crate::state::{
    Boot, Chain, Clock, Cluster, EpochState, Generation, Key, MAX_WEIGHT, MemberState, Node, Shard,
    State,
};

/// Longest advertised URL, in bytes.
const MAX_URL: usize = 2_048;
/// Longest zone name, in bytes.
const MAX_ZONE: usize = 255;
/// Longest binary version, in bytes.
const MAX_BINARY_VERSION: usize = 128;
/// Longest reason an operator can record, in bytes.
pub(crate) const MAX_REASON: usize = 1_024;
/// Reseats of one shard that apply within the reseat cooldown. The second
/// moves the sequencer, and a third would only repeat what failed twice.
const MAX_RESEATS: usize = 2;

const FIRST_NODE: NodeId = NodeId(1);
const FIRST_REPLICA: ReplicaId = ReplicaId(1);

/// The parts of the view that a slot touched.
#[derive(Debug, Default)]
pub(crate) struct Changes {
    pub cluster: bool,
    pub keys: bool,
    pub tokens: bool,
    pub nodes: BTreeSet<NodeId>,
    pub shards: BTreeSet<ShardId>,
    /// Whether the slot has advanced registry time.
    pub ticked: bool,
}

/// Applies `proposal`, unless that has happened before. Returns `None` if
/// its name can no longer be used, and then it does nothing.
pub(crate) fn settle(
    state: &mut Option<State>,
    slot: Slot,
    proposal: &Proposal,
    changes: &mut Changes,
) -> Option<Settled> {
    // Only the current boot of a node has a record. The proposals of any
    // other are rejected whenever they come.
    let sender = |state: &State| Some(state.booted(proposal.from?)?.record.fate(proposal));
    let fate = state.as_ref().and_then(sender);
    match fate {
        Some(Fate::Settled(settled)) => return Some(settled),
        Some(Fate::Lost) => return None,
        Some(Fate::Open) | None => {}
    }
    let commands = proposal.commands.iter();
    let settled = Settled {
        slot,
        outcomes: commands
            .map(|command| apply(state, slot, proposal, command, changes))
            .collect(),
    };
    if fate.is_some()
        && let (Some(state), Some(from)) = (state, proposal.from)
        && let Some(node) = state.nodes.get_mut(&from.node)
    {
        node.record.settle(proposal, settled.clone());
    }
    Some(settled)
}

/// Applies one command of `proposal`, whether that has happened before or
/// not.
pub(crate) fn apply(
    state: &mut Option<State>,
    slot: Slot,
    proposal: &Proposal,
    command: &Command,
    changes: &mut Changes,
) -> Outcome {
    let from = proposal.from;
    let state = match (state, command) {
        (Some(_), Command::Bootstrap(_)) => return Err(Rejected::AlreadyBootstrapped),
        (empty @ None, Command::Bootstrap(request)) => {
            let created = bootstrap(slot, proposal.version, request)?;
            changes.cluster = true;
            changes.keys = true;
            changes.nodes.extend(created.nodes.keys());
            changes
                .shards
                .extend((0..created.cluster.shard_count).map(ShardId));
            *empty = Some(created);
            return Ok(Applied::Bootstrap {
                node: FIRST_NODE,
                replica: FIRST_REPLICA,
            });
        }
        (None, _) => return Err(Rejected::NotBootstrapped),
        (Some(state), _) => state,
    };
    // Whoever names an incarnation has to be it, whatever they ask for.
    if let Some(from) = from {
        state.require_current(from)?;
    }
    // A booting process has no incarnation yet. Its request is checked
    // against the boot the registry holds instead. It stands alone, because
    // whether the old process still runs is asked for one boot at a time.
    if let Command::Boot {
        generation,
        node,
        expected_prev,
        nonce,
        binary_version,
        max_cluster_version,
    } = command
    {
        if from.is_some() || proposal.commands.len() > 1 {
            return Err(Rejected::NotPermitted);
        }
        if *generation != state.generation() {
            return Err(Rejected::Invalid);
        }
        let boot = Boot {
            slot,
            expected_prev: *expected_prev,
            nonce: *nonce,
            binary_version: binary_version.clone(),
            max_cluster_version: *max_cluster_version,
        };
        return state.boot(slot, *node, boot, changes);
    }
    let from = from.ok_or(Rejected::NotPermitted)?;
    match command {
        Command::Bootstrap(_) | Command::Boot { .. } => unreachable!("handled above"),
        Command::Tick { base_seq, delta_ms } => {
            state.tick(slot, from, *base_seq, *delta_ms, changes)
        }
        Command::Down { incarnation } => state.down(slot, from, *incarnation, changes),
        Command::Capacity { incarnation, full } => {
            state.capacity(from, *incarnation, *full, changes)
        }
        Command::Reseat {
            key,
            sequencer,
            timed_out,
            committed,
            durable,
            unreleased_bytes,
        } => {
            if from != *sequencer {
                return Err(Rejected::NotPermitted);
            }
            let request = Reseat {
                key: *key,
                sequencer: *sequencer,
                timed_out,
                committed: *committed,
                durable,
                unreleased_bytes: *unreleased_bytes,
            };
            state.reseat(slot, &request, changes)
        }
        Command::Fenced { key, answers } => state.fenced(slot, *key, answers, changes),
        Command::SealClean {
            key,
            answers,
            commits,
        } => state.seal_clean(slot, *key, answers, commits, changes),
        Command::Decided {
            key,
            answers,
            commits,
            durable,
        } => state.decided(slot, *key, answers, commits, durable, changes),
        Command::AdvanceProven {
            key,
            commits,
            durable,
        } => state.advance_proven(slot, *key, commits, durable, changes),
        Command::StopSequencer {
            key,
            sequencer,
            evidence,
        } => state.stop_sequencer(slot, *key, *sequencer, evidence, changes),
        Command::Recovered {
            key,
            decided_at,
            version,
            receipts,
        } => state.recovered(slot, *key, *decided_at, *version, receipts, changes),
        Command::Repaired { key, receipts } => state.repaired(slot, *key, receipts, changes),
        Command::Compared {
            holder,
            epochs,
            whole,
        } => state.compared(slot, from, *holder, epochs, *whole, changes),
        Command::Released { commits } => state.released(from, commits, changes),
        Command::ForceEnd { .. } => state.force_end(slot, command, changes),
        Command::AbandonEpoch { .. } => state.abandon_epoch(slot, command, changes),
        Command::TokenCreate {
            by,
            token,
            secret_sha256,
            expires_ms,
            uses,
            roles,
        } => {
            let request = TokenRequest {
                by: *by,
                secret_sha256: *secret_sha256,
                expires_ms: *expires_ms,
                uses: *uses,
                roles: *roles,
            };
            state.token_create(*token, request, changes)
        }
        Command::Admit {
            token,
            secret_sha256,
            expires_ms,
            key,
            url,
            zone,
            roles,
            weight,
        } => {
            state.require_seed(from.node)?;
            let candidate = Candidate {
                key: *key,
                url,
                zone: zone.as_ref(),
                roles: *roles,
                weight: *weight,
            };
            let checked = Checked {
                token: *token,
                secret_sha256: *secret_sha256,
                expires_ms: *expires_ms,
            };
            state.admit(slot, checked, candidate, changes)
        }
        Command::Suspect {
            target,
            seq,
            failed,
        } => state.suspect(slot, from, (*target, *seq), *failed, changes),
        Command::Unsuspect { target, seq } => state.unsuspect(slot, from, (*target, *seq), changes),
        Command::Promote { by, expect, nodes } => state.promote(slot, by, *expect, nodes, changes),
        Command::Drain {
            by,
            node,
            expect,
            force,
        } => {
            let order = Order::new(by, *expect, *force);
            state.drain(slot, order, *node, changes)
        }
        Command::Undrain { by, node, expect } => {
            let order = Order::new(by, *expect, false);
            state.undrain(slot, order, *node, changes)
        }
        Command::Block {
            by,
            node,
            expect,
            force,
        } => {
            let order = Order::new(by, *expect, *force);
            state.block(slot, order, *node, changes)
        }
        Command::Unblock { by, node, expect } => {
            let order = Order::new(by, *expect, false);
            state.unblock(slot, order, *node, changes)
        }
        Command::Remove {
            by,
            node,
            expect,
            force,
        } => {
            let order = Order::new(by, *expect, *force);
            state.remove(slot, order, *node, changes)
        }
        Command::SetConfig {
            by,
            expect,
            change,
            force,
        } => {
            let order = Order::new(by, *expect, *force);
            state.set_config(slot, order, change, changes)
        }
        Command::Demote { by, expect, node } => state.demote(slot, by, *expect, *node, changes),
        Command::CancelVoters { by, requested } => state.cancel_voters(by, *requested, changes),
        Command::AdmitClients { by, generation } => state.admit_clients(by, *generation, changes),
        Command::UpgradeFinalize { by, target } => state.upgrade_finalize(by, *target, changes),
        Command::UpdateNode {
            by,
            node,
            expect,
            change,
            force,
        } => {
            let order = Order::new(by, *expect, *force);
            state.update_node(slot, order, *node, change, changes)
        }
        Command::SetKey {
            by,
            key,
            expect,
            permissions,
            name,
        } => {
            let order = Order::new(by, *expect, false);
            state.set_key(slot, order, *key, *permissions, name.as_ref(), changes)
        }
        Command::RevokeToken { by, token } => state.revoke_token(by, *token, changes),
        Command::Rebalance { by, expect } => {
            let order = Order::new(by, *expect, false);
            state.begin_rebalance(slot, order, changes)
        }
        Command::NodeGrant {
            from: named,
            grant,
            key,
            seen,
        } => {
            if from != *named {
                return Err(Rejected::NotPermitted);
            }
            state.node_grant(slot, from.node, *grant, (*key, *seen), changes)
        }
        Command::Rebind {
            generation,
            node,
            expect,
            operation,
            last_boot,
        } => {
            state.require_seed(from.node)?;
            if *generation != state.generation() {
                return Err(Rejected::Invalid);
            }
            let request = Rebind {
                operation: *operation,
                previous: *expect,
            };
            state.rebind(*node, request, *last_boot, changes)
        }
    }
}

struct Reseat<'a> {
    key: EpochKey,
    sequencer: Incarnation,
    timed_out: &'a [NodeId],
    committed: Offset,
    durable: &'a [DurableReport],
    unreleased_bytes: u64,
}

pub(crate) fn is_text(text: &str, max: usize) -> bool {
    (1..=max).contains(&text.len())
}

pub(crate) fn is_url(url: &str) -> bool {
    is_text(url, MAX_URL)
}

pub(crate) fn is_zone(zone: Option<&String>) -> bool {
    zone.is_none_or(|zone| is_text(zone, MAX_ZONE))
}

/// Whether a node can be entered with these.
///
/// One without a role would take part in nothing but votes, and a weight of
/// zero says the same of a node that has one.
pub(crate) fn describes_node(url: &str, zone: Option<&String>, roles: Roles, weight: u32) -> bool {
    is_url(url) && is_zone(zone) && roles != Roles::NONE && (1..=MAX_WEIGHT).contains(&weight)
}

fn bootstrap(slot: Slot, version: u32, request: &Bootstrap) -> Result<State, Rejected> {
    let valid = request.cluster_version > 0
        && request.cluster_version == version
        && (1..=MAX_SHARDS).contains(&request.shard_count)
        && (1..=MAX_PAYLOAD).contains(&request.max_payload)
        && request.settings.check(request.max_dedup_window_ms).is_ok()
        && describes_node(
            &request.url,
            request.zone.as_ref(),
            request.roles,
            request.weight,
        );
    if !valid {
        return Err(Rejected::Invalid);
    }
    let node = Node::new(
        FIRST_REPLICA,
        request.node_key,
        request.url.clone(),
        request.zone.clone(),
        request.roles,
        request.weight,
        slot,
    );
    Ok(State {
        cluster: Cluster {
            id: request.cluster_id,
            version: request.cluster_version,
            generations: vec![Generation {
                id: request.generation,
                begins: slot,
                destroyed: BTreeSet::new(),
            }],
            shard_count: request.shard_count,
            max_payload: request.max_payload,
            max_dedup_window_ms: request.max_dedup_window_ms,
            settings: request.settings.clone(),
            configured: slot,
            voters: vec![FIRST_REPLICA],
            elected: slot,
            change: None,
            rebalance: None,
            admins_only: false,
        },
        clock: Clock::default(),
        nodes: BTreeMap::from([(FIRST_NODE, node)]),
        next_node: NodeId(FIRST_NODE.0 + 1),
        next_replica: ReplicaId(FIRST_REPLICA.0 + 1),
        keys: BTreeMap::from([(request.admin_key, Key::first(slot))]),
        tokens: BTreeMap::new(),
        cold_since_ms: None,
        trickled_ms: 0,
        in_place: 0,
        admin_results: Vec::new(),
        shards: (0..request.shard_count).map(|_| Shard::default()).collect(),
    })
}

impl State {
    /// Requires `incarnation` to be the current boot of a node that takes
    /// part in the cluster, and not banned.
    pub(crate) fn require_current(&self, incarnation: Incarnation) -> Result<(), Rejected> {
        let node = self.require_last_boot(incarnation)?;
        if !self.is_current(incarnation) {
            Err(Rejected::StaleIncarnation {
                current: node.boot_slot(),
            })
        } else if node.is_member() && !node.is_banned() {
            Ok(())
        } else {
            Err(Rejected::NotPermitted)
        }
    }

    /// Requires that the word of `speaker`, which somebody else passes on,
    /// counts: it is not banned, and its node not shut out. What it said
    /// before that and is on record stays.
    pub(crate) fn require_heard(&self, speaker: Incarnation) -> Result<(), Rejected> {
        if self.is_shut_out(speaker) {
            Err(Rejected::NotPermitted)
        } else {
            Ok(())
        }
    }

    /// Requires `incarnation` to be the last boot of its node, which can
    /// have been banned, blocked or removed since. It can also be over, if
    /// the cluster was recovered and the node has not run since.
    pub(crate) fn require_last_boot(&self, incarnation: Incarnation) -> Result<&Node, Rejected> {
        let node = self
            .nodes
            .get(&incarnation.node)
            .ok_or(Rejected::UnknownNode)?;
        if self.incarnation(incarnation.node) == Some(incarnation) {
            Ok(node)
        } else {
            Err(Rejected::StaleIncarnation {
                current: node.boot_slot(),
            })
        }
    }

    /// Requires `node` to run and to stay, because another one comes in on
    /// its word. Its refusal must not be taken for one of the other.
    fn require_seed(&self, node: NodeId) -> Result<(), Rejected> {
        if self.nodes.get(&node).is_some_and(Node::is_ready) {
            Ok(())
        } else {
            Err(Rejected::NotReady { node })
        }
    }

    pub(crate) fn is_voter(&self, node: NodeId) -> bool {
        let replica = self.nodes.get(&node).map(|n| n.replica);
        replica.is_some_and(|replica| self.cluster.voters.contains(&replica))
    }

    fn tick(
        &mut self,
        slot: Slot,
        from: Incarnation,
        base_seq: u64,
        delta_ms: u64,
        changes: &mut Changes,
    ) -> Outcome {
        if !self.is_voter(from.node) {
            return Err(Rejected::NotPermitted);
        }
        // Nobody can have measured time from a tick of this very slot, so a
        // second one would count the same time twice.
        if changes.ticked || base_seq != self.clock.seq {
            return Err(Rejected::StaleTick {
                seq: self.clock.seq,
            });
        }
        if delta_ms == 0 {
            return Err(Rejected::Invalid);
        }
        let delta_ms = delta_ms.min(self.cluster.settings.max_tick_delta_ms);
        let (Some(time_ms), Some(seq)) = (
            self.clock.time_ms.checked_add(delta_ms),
            self.clock.seq.checked_add(1),
        ) else {
            return Err(Rejected::Exhausted);
        };
        self.clock = Clock { time_ms, seq };
        changes.ticked = true;
        self.expire_tokens(changes);
        let settings = &self.cluster.settings;
        let cooldown_ms = settings.reseat_cooldown_ms;
        let trim_after_ms = settings.trim_after_ms(self.cluster.max_dedup_window_ms);
        for (shard, id) in self.shards.iter_mut().zip(0..) {
            let was_reseated = !shard.reseats.is_empty();
            let waited = shard.elapse(time_ms, cooldown_ms);
            if was_reseated && shard.reseats.is_empty() {
                // Nothing keeps it where it is any longer.
                self.in_place = self.in_place.min(id);
            }
            let aged = shard.age(time_ms, trim_after_ms);
            if waited || aged {
                changes.shards.insert(ShardId(id));
            }
        }
        self.forgive();
        self.fill_unassigned(slot, changes);
        self.start_moves(slot, changes);
        Ok(Applied::Tick { time_ms, seq })
    }

    fn boot(&mut self, slot: Slot, id: NodeId, boot: Boot, changes: &mut Changes) -> Outcome {
        let active = self.cluster.active();
        let (generation, begins) = (active.id, active.begins);
        let need = self.cluster.version;
        let (now, ending_ms) = (self.clock.time_ms, self.ending_ms());
        let node = self.nodes.get_mut(&id).ok_or(Rejected::UnknownNode)?;
        if !node.is_member() {
            return Err(Rejected::NotPermitted);
        }
        let accepted = |boot_slot| {
            Ok(Applied::Boot {
                incarnation: Incarnation {
                    generation,
                    node: id,
                    boot_slot,
                },
            })
        };
        if let Some(current) = node.boot.as_ref().filter(|b| b.nonce == boot.nonce) {
            let replay = Boot {
                slot: current.slot,
                ..boot
            };
            return if node.is_banned() {
                // The process must not begin what it can never take part in.
                Err(Rejected::NotPermitted)
            } else if *current == replay && current.slot >= begins {
                accepted(current.slot)
            } else {
                Err(Rejected::NonceConflict)
            };
        }
        if !is_text(&boot.binary_version, MAX_BINARY_VERSION) {
            return Err(Rejected::Invalid);
        }
        if boot.max_cluster_version < need {
            return Err(Rejected::VersionTooOld { need });
        }
        // Two boots in one slot would share an incarnation. No process can
        // have seen the slot being applied, so the later one is stale.
        let current = node.boot_slot();
        if boot.expected_prev != current || current >= Some(slot) {
            return Err(node.stale_boot());
        }
        if node.used_nonces.contains(&boot.nonce) {
            return Err(Rejected::NonceConflict);
        }

        let replaced = node.boot.replace(boot);
        node.used_nonces.extend(replaced.map(|boot| boot.nonce));
        node.to_compare = Some(slot);
        node.record = Record::default();
        node.stopped = false;
        node.full = false;
        node.reports.clear();
        // The boot before ends here, if it had not ended yet. A later end tells
        // nothing: this one comes with the same disk.
        node.set_up(false, now, ending_ms);
        node.given_up = node.given_up.filter(|given_up| !given_up.was_ending);
        node.set_up(true, now, ending_ms);
        changes.nodes.insert(id);
        self.start_cold();
        self.supersede_node(slot, id, changes);
        self.fill_unassigned(slot, changes);
        accepted(slot)
    }

    fn down(
        &mut self,
        slot: Slot,
        from: Incarnation,
        incarnation: Incarnation,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_current(incarnation)?;
        if from != incarnation {
            return Err(Rejected::NotPermitted);
        }
        let (now, ending_ms) = (self.clock.time_ms, self.ending_ms());
        let node = self
            .nodes
            .get_mut(&incarnation.node)
            .ok_or(Rejected::UnknownNode)?;
        if !node.stopped {
            node.stopped = true;
            node.set_up(false, now, ending_ms);
            changes.nodes.insert(incarnation.node);
        }
        let superseded = self.supersede_node(slot, incarnation.node, changes);
        Ok(Applied::Down { superseded })
    }

    /// Notes whether the store of a node has room. A full one loses nothing
    /// by that, and the next tick fills one that has room again.
    fn capacity(
        &mut self,
        from: Incarnation,
        incarnation: Incarnation,
        full: bool,
        changes: &mut Changes,
    ) -> Outcome {
        if from != incarnation {
            return Err(Rejected::NotPermitted);
        }
        let node = self.nodes.get_mut(&incarnation.node);
        let node = node.ok_or(Rejected::UnknownNode)?;
        if node.full != full {
            node.full = full;
            changes.nodes.insert(incarnation.node);
        }
        Ok(Applied::Capacity)
    }

    fn reseat(&mut self, slot: Slot, request: &Reseat<'_>, changes: &mut Changes) -> Outcome {
        let at = self.locate(request.key)?;
        let mut epoch = self.epoch(at).clone();
        if epoch.phase != Phase::Open {
            return Err(epoch.wrong_state());
        }
        if epoch.sequencer != request.sequencer {
            return Err(Rejected::NotPermitted);
        }
        let mut timed_out = request.timed_out.to_vec();
        timed_out.sort_unstable();
        if timed_out.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Rejected::Invalid);
        }
        if let Some(node) = timed_out.iter().find(|id| epoch.member(**id).is_none()) {
            return Err(Rejected::NotMember { node: *node });
        }
        epoch.merge_durable(request.durable)?;
        epoch.committed = epoch.committed.max(request.committed);
        epoch.reported_bytes = Some(request.unreleased_bytes);

        let now = self.clock.time_ms;
        let cooldown_ms = self.cluster.settings.reseat_cooldown_ms;
        let shard = &mut self.shards[at.shard];
        if shard.reseats.len() >= MAX_RESEATS {
            let cooled = shard.reseats[0].checked_add(cooldown_ms);
            let next = now.checked_add(1);
            return Err(match cooled.zip(next) {
                Some((cooled, next)) => Rejected::RetryAfter {
                    registry_ms: cooled.max(next),
                },
                None => Rejected::Exhausted,
            });
        }
        if shard.high_water.is_some_and(|epoch| epoch.next().is_none()) {
            return Err(Rejected::Exhausted);
        }

        // Losing several replicas at once, or again right after a reseat,
        // points at the sequencer's own connectivity.
        let leave =
            (timed_out.len() >= 2 || !shard.reseats.is_empty()).then_some(request.sequencer.node);
        shard.reseats.push(now);
        shard
            .exclusions
            .extend(timed_out.iter().map(|id| (*id, now)));
        shard.epochs[at.epoch] = Arc::new(epoch);
        // Whose fault it was is a guess, so it counts for all of them.
        for id in timed_out.into_iter().chain(leave) {
            self.give_up(id);
        }
        self.supersede(slot, request.key.shard);
        let successor = self.assign(slot, request.key.shard, leave);
        changes.shards.insert(request.key.shard);
        Ok(Applied::Reseat { successor })
    }

    /// Supersedes every assignment that names `id` and replaces each where
    /// placement allows. Returns how many there were.
    pub(crate) fn supersede_node(&mut self, slot: Slot, id: NodeId, changes: &mut Changes) -> u32 {
        let mut superseded = 0;
        for shard in (0..self.cluster.shard_count).map(ShardId) {
            let named = self.shards[shard.0 as usize]
                .open()
                .is_some_and(|epoch| epoch.names(id));
            if named {
                self.supersede(slot, shard);
                self.assign(slot, shard, None);
                changes.shards.insert(shard);
                superseded += 1;
            }
        }
        superseded
    }

    /// Closes the open epoch of `shard`. It says nothing about what the old
    /// sequencer and replicas still do.
    pub(crate) fn supersede(&mut self, slot: Slot, shard: ShardId) {
        let now = self.clock.time_ms;
        let shard = &mut self.shards[shard.0 as usize];
        let Some(epoch) = shard.epochs.last_mut().filter(|e| e.phase == Phase::Open) else {
            return;
        };
        let first = epoch.key;
        let closing = Arc::make_mut(epoch);
        closing.phase = Phase::Closing;
        closing.superseded = Some(slot);
        closing.last_transition_ms = now;
        shard.chain.get_or_insert(Chain {
            first,
            since_ms: now,
        });
    }

    /// Creates the next epoch of a shard that has no open one, if placement
    /// and the epoch space allow.
    fn assign(&mut self, slot: Slot, id: ShardId, leave: Option<NodeId>) -> Option<EpochKey> {
        if self.placement_is_held() {
            if !self.has_its_seats_back(id) {
                return None;
            }
            self.forget_who_is_gone(id);
        }
        let seats = self.seats(id, Cause::Handoff, leave)?;
        let epoch = self.successor(slot, id, &seats)?;
        let key = epoch.key;
        self.install(epoch);
        Some(key)
    }

    /// Opens `epoch`, which was made for its shard as that is now.
    pub(crate) fn install(&mut self, epoch: EpochState) {
        let shard = &mut self.shards[epoch.key.shard.0 as usize];
        shard.high_water = Some(epoch.key.epoch);
        self.in_place = self.in_place.min(epoch.key.shard.0);
        shard.epochs.push(Arc::new(epoch));
    }

    pub(crate) fn last_epoch(&self, id: ShardId) -> Option<&EpochState> {
        self.shards[id.0 as usize].epochs.last().map(Arc::as_ref)
    }

    /// Who would hold and sequence a shard in an epoch that begins now.
    pub(crate) fn seats(&self, id: ShardId, cause: Cause, leave: Option<NodeId>) -> Option<Seats> {
        let vacancy = Vacancy {
            shard: id,
            replication: self.cluster.settings.replication,
            cause,
            last: self.last_epoch(id),
            exclusions: &self.shards[id.0 as usize].exclusions,
            leave,
        };
        place(&self.nodes, &vacancy)
    }

    /// The epoch with `seats` that would follow the last one of a shard now,
    /// if there is a number left for it.
    pub(crate) fn successor(&self, slot: Slot, id: ShardId, seats: &Seats) -> Option<EpochState> {
        let shard = &self.shards[id.0 as usize];
        let number = shard.high_water.map_or(Some(Epoch::FIRST), Epoch::next)?;
        let key = EpochKey {
            generation: self.generation(),
            shard: id,
            epoch: number,
        };
        let sequencer = self.incarnation(seats.sequencer)?;
        let members = seats
            .replicas
            .iter()
            .map(|node| {
                Some(MemberState {
                    replica: self.incarnation(*node)?,
                    fence: None,
                    tail: None,
                    reported_by: None,
                    durable: Offset::ZERO,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(EpochState {
            key,
            sequencer,
            members,
            dedup_window_ms: self.cluster.settings.dedup_window_ms,
            created: slot,
            floor: Offset::ZERO,
            superseded: None,
            phase: Phase::Open,
            last_transition_ms: self.clock.time_ms,
            committed: Offset::ZERO,
            reported_bytes: None,
            decision: None,
            stop: None,
            final_commit: None,
            recovered: None,
            receipts: Vec::new(),
            locations: Vec::new(),
            lacking: Vec::new(),
            forced: Vec::new(),
            abandoned: None,
        })
    }

    /// Places every shard without an assignment. While a cold start waits for
    /// more nodes, that goes only for those that have their seats back.
    pub(crate) fn fill_unassigned(&mut self, slot: Slot, changes: &mut Changes) {
        // Eligibility does not depend on the shard, so one check spares a
        // cluster that is short of nodes from scoring every shard per tick.
        if can_place(&self.nodes, self.cluster.settings.replication) {
            for shard in (0..self.cluster.shard_count).map(ShardId) {
                if self.shards[shard.0 as usize].open().is_none()
                    && self.assign(slot, shard, None).is_some()
                {
                    changes.shards.insert(shard);
                }
            }
        }
        if self.cold_since_ms.is_some() {
            let is_held = self.placement_is_held();
            let mut are_open = self.shards.iter().map(|shard| shard.open().is_some());
            // The next cold start has a wait of its own.
            let is_over = if is_held {
                are_open.all(|is_open| is_open)
            } else {
                are_open.any(|is_open| is_open)
            };
            if is_over {
                self.cold_since_ms = None;
            }
        }
    }

    /// Whether every node that had a seat in the last epoch of a shard can
    /// have it again. It would get it after a wait as well, whoever else is
    /// back by then, so there is nothing to wait for. A node that timed out on
    /// the shard lately would not: it gets a seat only if nobody else is there.
    ///
    /// That only counts against the process that timed out. It is noted by the
    /// reseat of an open epoch, and an epoch closes at the latest when one of
    /// its nodes starts again. So a node that runs as another process than in
    /// the last epoch started after everything that was noted.
    fn has_its_seats_back(&self, id: ShardId) -> bool {
        let exclusions = &self.shards[id.0 as usize].exclusions;
        let is_back = |seat: Incarnation, role: Roles| {
            let known = self.nodes.get(&seat.node);
            let is_slow =
                exclusions.contains_key(&seat.node) && self.incarnation(seat.node) == Some(seat);
            known.is_some_and(|known| known.is_eligible(role)) && !is_slow
        };
        self.last_epoch(id).is_some_and(|last| {
            let mut members = last.members.iter().map(|member| member.replica);
            last.key.generation == self.generation()
                && last.members.len() == usize::from(self.cluster.settings.replication)
                && is_back(last.sequencer, Roles::SEQUENCER)
                && members.all(|seat| is_back(seat, Roles::STORAGE))
        })
    }

    /// Takes the nodes of the last epoch off the list of those that timed out
    /// on the shard, which [has its seats back](Self::has_its_seats_back). They
    /// would lose these to others otherwise, and once the next epoch has begun
    /// nobody can tell any more that another process was meant.
    fn forget_who_is_gone(&mut self, id: ShardId) {
        let shard = &mut self.shards[id.0 as usize];
        let Some(last) = shard.epochs.last() else {
            return;
        };
        let has_seat = |node| last.sequencer.node == node || last.member(node).is_some();
        shard.exclusions.retain(|node, _| !has_seat(*node));
    }

    /// Has placement wait if there is no assignment left. The first nodes
    /// back would take every shard.
    pub(crate) fn start_cold(&mut self) {
        if self.cold_since_ms.is_none() && self.shards.iter().all(|s| s.open().is_none()) {
            self.cold_since_ms = Some(self.clock.time_ms);
        }
    }

    pub(crate) fn placement_is_held(&self) -> bool {
        let holddown_ms = self.cluster.settings.placement_holddown_ms;
        let waiting = self
            .cold_since_ms
            .is_some_and(|since| self.clock.time_ms.saturating_sub(since) < holddown_ms);
        let is_awaited = |node: &Node| node.kept_roles() != Roles::NONE && !node.up;
        waiting && self.nodes.values().any(is_awaited)
    }
}
