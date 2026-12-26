//! Random schedules of what operators do to a cluster while its nodes come
//! and go: who may ask, what a late copy does, what a tick may start, and
//! where every shard lies in the end.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use autobus_core::hash::rendezvous_ticket;
use autobus_core::id::{Permissions, TokenId};
use autobus_core::registry::{
    Concern, KeyAuthor, KeyView, Moves, NodeChange, NodeView, Phase, STALLED_AFTER_MS,
    SettingsChange,
};

use super::canonical::Random;
use super::keys::{set_key, signed};
use super::leaving::demote;
use super::moves::{drain, limits, replicas, set_config, undrain};
use super::nodes::{roles, trickles, update, weight, zone};
use super::rebalance::rebalance;
use super::rewrite::{plan, recovered};
use super::shut_out::{block, remove, unblock};
use super::voters::promote;
use super::*;
use crate::Plan;
use crate::state::Left;

pub(super) mod stores;

const SECOND_MS: u64 = 1_000;
const MINUTE_MS: u64 = 60 * SECOND_MS;
const NODES: u64 = 6;
const KEYS: [ClientKey; 3] = [ADMIN, ClientKey([0xae; 32]), ClientKey([0xaf; 32])];
/// How long a token can be used after it was asked for.
const TOKEN_MS: u64 = 10 * MINUTE_MS;

/// Who sequences a shard and who holds it.
type Seats = (NodeId, Vec<NodeId>);

fn seats(epoch: &EpochView) -> Seats {
    let members = epoch.replicas.iter().map(|member| member.node);
    (epoch.sequencer.node, members.collect())
}

/// Many shards on a few nodes that come and go, drain and fill up, vote or
/// not, change, are blocked, let in again and removed.
/// The reseats that gave up on a node.
#[derive(Clone)]
struct GivenUp {
    first_ms: u64,
    last_ms: u64,
    /// Since when the node is down, if it is.
    down_ms: Option<u64>,
}

#[derive(Clone)]
struct Crowd {
    rig: Rig,
    random: Random,
    /// What operators asked for and what is still on its way.
    late: Vec<Command>,
    tokens: u8,
    /// What nodes brought in from their disks, whose files may still be there.
    grants: BTreeSet<(u64, [u8; 16])>,
    /// How often each node asked for another member ID. The count names the
    /// operation.
    rebinds: BTreeMap<u64, u8>,
    /// When a shard was moved without anybody asking for it.
    trickled_ms: u64,
    given_up: BTreeMap<NodeId, GivenUp>,
    /// What the schedule got to.
    seen: BTreeSet<&'static str>,
}

/// What a command names as the last change that its author saw, and what
/// `view` says that it was.
fn seen_by(view: &RegistryView, command: &Command) -> Option<(Slot, Slot)> {
    let node = |id: &NodeId| view.nodes[id].changed;
    Some(match command {
        Command::Drain {
            node: id, expect, ..
        }
        | Command::Undrain {
            node: id, expect, ..
        }
        | Command::Block {
            node: id, expect, ..
        }
        | Command::Unblock {
            node: id, expect, ..
        }
        | Command::Remove {
            node: id, expect, ..
        }
        | Command::UpdateNode {
            node: id, expect, ..
        } => (*expect, node(id)),
        Command::SetConfig { expect, .. } => (*expect, view.cluster.configured),
        Command::SetKey { key, expect, .. } => {
            let key = view.keys.get(key);
            (*expect, key.map_or(Slot(0), |key| key.changed))
        }
        Command::Rebalance { expect, .. } => {
            let last = view.cluster.rebalance;
            (*expect, last.map_or(Slot(0), |last| last.started))
        }
        _ => return None,
    })
}

/// The same command by somebody who claims to have seen `slot`.
fn naming(mut command: Command, slot: Slot) -> Command {
    if let Command::Drain { expect, .. }
    | Command::Undrain { expect, .. }
    | Command::Block { expect, .. }
    | Command::Unblock { expect, .. }
    | Command::Remove { expect, .. }
    | Command::UpdateNode { expect, .. }
    | Command::SetConfig { expect, .. }
    | Command::SetKey { expect, .. }
    | Command::Rebalance { expect, .. } = &mut command
    {
        *expect = slot;
    }
    command
}

/// Whether the author of `command` insists on it.
fn is_forced(command: &Command) -> bool {
    matches!(
        command,
        Command::Drain { force: true, .. }
            | Command::Block { force: true, .. }
            | Command::Remove { force: true, .. }
            | Command::UpdateNode { force: true, .. }
            | Command::SetConfig { force: true, .. }
    )
}

impl Crowd {
    fn new(seed: u64) -> Self {
        let mut random = Random::new(seed);
        let mut nodes = vec![plain_node(); NODES as usize - 1];
        for node in &mut nodes {
            node.weight = 1 + random.below(3) as u32;
            node.zone = [None, Some("a"), Some("b")][random.below(3) as usize].map(str::to_owned);
            node.roles =
                [Roles::ALL, Roles::ALL, Roles::ALL, Roles::STORAGE][random.below(4) as usize];
        }
        let mut rig = Rig::cold(bootstrap(3, 10), nodes);
        (1..=NODES).for_each(|node| {
            rig.boot(node);
        });
        rig.hand_votes(&[1, 2, 3]);
        Self {
            rig,
            random,
            late: Vec::new(),
            tokens: 0,
            grants: BTreeSet::new(),
            rebinds: BTreeMap::new(),
            trickled_ms: 0,
            given_up: BTreeMap::new(),
            seen: BTreeSet::new(),
        }
    }

    fn node(&self, id: u64) -> NodeView {
        self.rig.view().nodes[&NodeId(id)].clone()
    }

    fn one_of<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.random.below(of.len() as u64) as usize].clone()
    }

    fn step(&mut self) {
        let (before, was_left) = (self.rig.view(), self.left());
        let one_by_one = self.act();
        self.note_ends(&before);
        // An operator who asks for a rebalance gets one to every node.
        if one_by_one && was_left.is_none() {
            self.check_new_seats(&before);
        }
        self.check_keys();
    }

    /// Does one thing. Returns whether it was one command at a time, so that
    /// the nodes still are what they were for each.
    fn act(&mut self) -> bool {
        let id = 1 + self.random.below(NODES);
        let node = self.node(id);
        let Some(from) = self.rig.speaker() else {
            let members = (1..=NODES).find(|id| self.node(*id).state.is_member());
            self.rig.boot(members.expect("most voters are"));
            return true;
        };
        match self.random.below(30) {
            0..=3 => {
                let delta_ms = self.one_of(&[SECOND_MS, 20_000, MINUTE_MS]);
                self.tick(delta_ms);
            }
            4 if node.up => {
                let full = self.random.below(3) == 0;
                self.rig.capacity(id, full).expect("noted");
            }
            5 if node.up => drop(self.rig.down(id).expect("down")),
            6..=8 if !node.up && node.state.is_member() => {
                self.rig.boot(id);
            }
            9 if self.random.below(4) == 0 => self.elect(id),
            10..=14 => {
                // Most know what they may do.
                let mut askers = self.admins();
                if self.random.below(4) == 0 {
                    askers = KEYS.to_vec();
                }
                let by = self.one_of(&askers);
                let command = self.ask(by, id);
                let way = self.random.below(5);
                if way > 2 {
                    self.late.push(command.clone());
                }
                if way != 3 {
                    self.submit(command);
                }
            }
            15 | 16 if !self.late.is_empty() => {
                let at = self.random.below(self.late.len() as u64) as usize;
                let command = self.late[at].clone();
                self.submit(command);
            }
            17 => self.revoke_on_the_way(id),
            22 => self.grant(id),
            23 => self.rebind(id),
            20 | 21 => {
                self.several();
                return false;
            }
            18 | 19 => self.reseat(id),
            _ => {
                let shards = self.rig.unresolved();
                if shards.is_empty() {
                    return true;
                }
                let shard = self.one_of(&shards);
                let view = self.rig.view();
                let shard = view.shard(shard).expect("a shard");
                let epoch = shard.unresolved().next().expect("unresolved");
                let command = self.rig.next_step(epoch.key);
                self.rig.apply(Some(from), command).expect("a true report");
            }
        }
        true
    }

    /// What a rebalance still has to look at.
    fn left(&self) -> Option<Left> {
        let state = self.rig.registry.state().expect("a cluster");
        state.cluster.rebalance.and_then(|last| last.left)
    }

    /// Whether a reseat gave up on `node` in the last hour.
    fn is_given_up(&self, node: NodeId) -> bool {
        let now = self.rig.view().time_ms;
        let given_up = self.given_up.get(&node);
        given_up.is_some_and(|given_up| now - given_up.last_ms < 60 * MINUTE_MS)
    }

    /// Notes who went down or came back since `before`. If the last boot of a
    /// node was over within ten seconds of the first reseat that gave up on it,
    /// the next one is not held to that.
    fn note_ends(&mut self, before: &RegistryView) {
        let view = self.rig.view();
        let now = view.time_ms;
        let seen = &mut self.seen;
        self.given_up.retain(|id, given_up| {
            let (was, is) = (&before.nodes[id], &view.nodes[id]);
            if was.boot != is.boot {
                let ended_ms = given_up.down_ms.take().unwrap_or(now);
                let is_kept = ended_ms - given_up.first_ms > 10 * SECOND_MS;
                seen.insert(match is_kept {
                    true => "back after it was given up on",
                    false => "back after it was ending",
                });
                return is_kept;
            }
            if is.up {
                given_up.down_ms = None;
            } else if was.up {
                given_up.down_ms = Some(now);
            }
            true
        });
    }

    /// Holds every epoch that began since `before` to who gets a seat there:
    /// a node that a reseat gave up on only if there is nobody else.
    fn check_new_seats(&mut self, before: &RegistryView) {
        let view = self.rig.view();
        let state = self.rig.registry.state().expect("a cluster");
        let mut seen = Vec::new();
        for (old, new) in before.shards.iter().zip(&view.shards) {
            let exclusions = &state.shards[new.shard.0 as usize].exclusions;
            let mut was = old.epochs.last();
            for is in new.epochs.iter().filter(|is| old.epoch(is.key).is_none()) {
                let named = |epoch: &EpochView, role| match role {
                    Roles::SEQUENCER => vec![epoch.sequencer.node],
                    _ => seats(epoch).1,
                };
                for role in [Roles::STORAGE, Roles::SEQUENCER] {
                    let held = was.map_or(Vec::new(), |was| named(was, role));
                    let has = named(is, role);
                    let takes = view.nodes.iter().filter(|(_, node)| node.takes_seat(role));
                    let mut left = takes.map(|(id, _)| *id).filter(|id| !has.contains(id));
                    let is_out = |id: &NodeId| !held.contains(id) && self.is_given_up(*id);
                    if has.iter().any(&is_out) {
                        // One that had the seat lost it for a reason.
                        let is_free = |id: &NodeId| {
                            let is_known = held.contains(id) || exclusions.contains_key(id);
                            !is_known && !self.is_given_up(*id)
                        };
                        assert_eq!(left.find(is_free), None, "{is:?}");
                        seen.push("a last resort");
                    } else if has.iter().any(|id| !held.contains(id)) && left.any(|id| is_out(&id))
                    {
                        seen.push("a node that is kept away");
                    }
                }
                was = Some(is);
            }
        }
        self.seen.extend(seen);
    }

    /// The slot of the last change that somebody goes by who has not seen
    /// what came later, or `None` for all who have.
    fn outdated(&mut self) -> Option<Slot> {
        let next = self.rig.registry.next_slot();
        (self.random.below(8) == 0).then(|| Slot(self.random.below(next.0)))
    }

    /// Settings that go by the clock, which need not fit each other.
    fn timing(&mut self) -> SettingsChange {
        let hour_ms = 60 * MINUTE_MS;
        let mut change = SettingsChange::default();
        let which = self.random.below(4);
        if which != 0 {
            change.node_timeout_ms = Some(self.one_of(&[2_000, 5_000, 20_000]));
            change.liveness_interval_ms = Some(self.one_of(&[500, 1_000, 2_000]));
            change.store_timeout_ms = Some(self.one_of(&[1_000, 3_000]));
        }
        if which != 1 {
            change.tick_interval_ms = Some(self.one_of(&[500, 1_000, 10_000]));
            change.retention_ms = Some(self.one_of(&[2 * MINUTE_MS, hour_ms, 72 * hour_ms]));
        }
        change
    }

    /// Something that `by` can ask for, whether it may or not. It goes by
    /// what the cluster is now, or once was.
    fn ask(&mut self, by: ClientKey, id: u64) -> Command {
        let view = self.rig.view();
        let outdated = self.outdated();
        let seen = |last: Slot| outdated.unwrap_or(last);
        let changed = seen(self.node(id).changed);
        let configured = seen(view.cluster.configured);
        let force = self.random.below(2) == 0;
        let command = match self.random.below(24) {
            0 | 1 => drain(id, changed, force),
            2 | 3 => undrain(id, changed),
            4 => set_config(configured, replicas(self.one_of(&[1, 3])), true),
            5 => {
                let limits = limits(self.random.below(4) as u32, self.random.below(3) as u32);
                set_config(configured, limits, false)
            }
            6 => set_config(configured, trickles(self.one_of(&[0, 1, 60])), false),
            7..=10 => {
                let changes = [
                    weight(self.one_of(&[0, 1, 2, 3])),
                    roles(self.one_of(&[Roles::ALL, Roles::ALL, Roles::STORAGE])),
                    roles(self.one_of(&[Roles::ALL, Roles::SEQUENCER])),
                    zone(self.one_of(&[None, Some("a"), Some("b")])),
                ];
                update(id, changed, self.one_of(&changes), force)
            }
            11 => block(id, changed, force),
            12 => unblock(id, changed),
            13 | 22 | 23 => {
                // Seldom one that is ready for it otherwise.
                let mut nodes = (1..=NODES).map(|id| (id, self.node(id)));
                let blocked = nodes.find(|(_, node)| node.state == NodeState::Blocked);
                let blocked = blocked.map(|(id, node)| (id, seen(node.changed)));
                let (id, changed) = blocked.unwrap_or((id, changed));
                remove(id, changed, force)
            }
            14 | 15 => {
                let last = view.cluster.rebalance;
                rebalance(seen(last.map_or(Slot(0), |last| last.started)))
            }
            16 => {
                self.tokens += 1;
                Command::TokenCreate {
                    by,
                    token: TokenId([self.tokens; 16]),
                    secret_sha256: [8; 32],
                    expires_ms: view.time_ms + TOKEN_MS,
                    uses: 1,
                    roles: Roles::ALL,
                }
            }
            17 => Command::RevokeToken {
                by,
                token: TokenId([1 + self.random.below(1 + u64::from(self.tokens)) as u8; 16]),
            },
            18 | 19 => set_config(configured, self.timing(), force),
            _ => {
                let key = self.one_of(&KEYS);
                let known = view.keys.get(&key);
                let expect = seen(known.map_or(Slot(0), |known| known.changed));
                let all = Permissions::ALL;
                let may = self.one_of(&[all, all, Permissions::ADMIN, Permissions::READ]);
                set_key(by, key, expect, may, None)
            }
        };
        signed(by, command)
    }

    /// Has several commands land in one slot, of which some come late, twice,
    /// or name that very slot, which nobody can have seen.
    fn several(&mut self) {
        let (from, view) = (self.rig.speaker(), self.rig.view());
        let slot = self.rig.registry.next_slot();
        let mut commands: Vec<Command> = Vec::new();
        for _ in 0..2 + self.random.below(4) {
            let by = self.admins()[0];
            let id = 1 + self.random.below(NODES);
            let command = match self.random.below(5) {
                0 if !self.late.is_empty() => self.one_of(&self.late.clone()),
                1 if !commands.is_empty() => self.one_of(&commands),
                2 | 3 => naming(self.ask(by, id), slot),
                _ => self.ask(by, id),
            };
            commands.push(command);
        }
        let is_seen = |command: &&Command| {
            let expect = seen_by(&view, command).map(|(expect, _)| expect);
            expect != Some(slot)
        };
        let seen: Vec<_> = commands.iter().filter(is_seen).cloned().collect();
        let mut without = self.rig.clone();
        if !seen.is_empty() {
            without.entry(from, seen);
        }
        let what = format!("{commands:?}");
        let outcomes = self.rig.entry(from, commands).outcomes;
        let same = self.rig.state_bytes() == without.state_bytes();
        assert!(same, "a guess changed something: {what}, {outcomes:?}");
        if outcomes.iter().filter(|outcome| outcome.is_ok()).count() > 1 {
            self.seen.insert("several in a slot");
        }
        if outcomes.contains(&Err(Rejected::Changed { current: slot })) {
            self.seen.insert("a change in the same slot");
        }
    }

    /// Applies `command` and holds the answer to what was so before.
    fn submit(&mut self, command: Command) {
        let from = self.rig.speaker();
        let (before, bytes) = (self.rig.view(), self.rig.state_bytes());
        let of_node = match &command {
            Command::Drain { node, .. }
            | Command::Undrain { node, .. }
            | Command::Block { node, .. }
            | Command::Unblock { node, .. }
            | Command::Remove { node, .. }
            | Command::UpdateNode { node, .. } => Some(node.0),
            _ => None,
        };
        let held = of_node.map_or(Vec::new(), |id| self.rig.held_by(id));
        let outcome = self.rig.apply(from, command.clone());
        let is_changed = self.rig.state_bytes() != bytes;
        let what = format!("{command:?}: {outcome:?}");

        let by = command.admin_key().expect("somebody asked for it");
        let may_ask = before.permissions(&by).contains(Permissions::ADMIN);
        assert_eq!(outcome != Err(Rejected::NotPermitted), may_ask, "{what}");
        let expected = seen_by(&before, &command);
        let is_late = expected.is_some_and(|(expect, current)| expect != current);
        assert!(!is_changed || outcome.is_ok() && !is_late, "{what}");

        let now = self.rig.view();
        let was = of_node.map(|id| before.nodes[&NodeId(id)].clone());
        let is = of_node.map(|id| now.nodes[&NodeId(id)].clone());
        let (was_in, is_in) = (was.as_ref().map(|n| n.state), is.as_ref().map(|n| n.state));
        let is_answer = match (&outcome, &command) {
            (Ok(Applied::Block { .. }), _) => {
                // Whatever the limits are.
                let unresolved = self.rig.unresolved();
                assert!(held.iter().all(|shard| unresolved.contains(shard)));
                // Nobody has to insist on what stops no shard.
                let goes_on = |shard: &ShardId| {
                    let shard = now.shard(*shard).expect("a shard");
                    shard.current.is_some()
                };
                assert!(is_forced(&command) || held.iter().all(goes_on));
                self.seen.insert("blocked");
                is_in == Some(NodeState::Blocked)
            }
            (Ok(Applied::Drain { .. }), _) => is_in == Some(NodeState::Draining),
            (Ok(Applied::Undrain { .. }), _) => is_in == Some(NodeState::Active),
            (Ok(Applied::Unblock { .. }), _) => {
                self.seen.insert("let in");
                is_in == Some(NodeState::Active)
            }
            (Ok(Applied::Remove { .. }), _) => {
                self.seen.insert("removed");
                assert_eq!(held, []);
                is_in == Some(NodeState::Removed)
            }
            (Ok(Applied::UpdateNode { .. }), Command::UpdateNode { change, .. }) => {
                let is = is.as_ref().expect("a node");
                let NodeChange {
                    weight,
                    zone,
                    roles,
                    ..
                } = &**change;
                let took = |role| roles.is_some_and(|roles| !roles.contains(role));
                if is_changed && took(Roles::STORAGE) && !held.is_empty() {
                    self.seen.insert("a store no more");
                }
                weight.is_none_or(|weight| weight == is.weight)
                    && zone.as_ref().is_none_or(|zone| *zone == is.zone)
                    && roles.is_none_or(|roles| roles == is.roles)
                    && is_in == was_in
            }
            (
                Ok(Applied::SetKey { .. }),
                Command::SetKey {
                    key, permissions, ..
                },
            ) => now.permissions(key) == *permissions,
            (Ok(Applied::Rebalance { started }), Command::Rebalance { expect, .. }) => {
                let last = now.cluster.rebalance.expect("begun");
                assert!(!is_changed || last.next == Some(ShardId(0)));
                (last.by, last.expected, last.started) == (by, *expect, *started)
            }
            (Ok(Applied::SetConfig { .. }), Command::SetConfig { change, .. }) => {
                if is_changed && change.retention_ms.is_some() {
                    self.seen.insert("other times");
                }
                now.cluster.settings == before.cluster.settings.with(change)
            }
            (Err(Rejected::Invalid), Command::SetConfig { change, .. }) => {
                self.seen.insert("times that do not fit");
                let settings = before.cluster.settings.with(change);
                settings.liveness_interval_ms * 3 > settings.node_timeout_ms
                    || settings.store_timeout_ms >= settings.node_timeout_ms
                    || settings.retention_ms <= before.cluster.max_dedup_window_ms
            }
            (Ok(Applied::RevokeToken), Command::RevokeToken { token, .. }) => {
                now.tokens[token].uses_left == 0
            }
            (Ok(_), _) => true,
            (Err(Rejected::Changed { current }), _) => {
                self.seen.insert("a late copy");
                is_late && expected.is_some_and(|(_, now)| now == *current)
            }
            (Err(Rejected::NotPermitted), _) => true,
            (Err(Rejected::Unsafe { concerns }), _) => {
                // No operator can insist on voters without a majority.
                let is_fatal = |concern: &Concern| matches!(concern, Concern::NoMajority { .. });
                !is_forced(&command) || concerns.iter().any(is_fatal)
            }
            (Err(Rejected::LastAdmin), Command::SetKey { key, .. }) => {
                self.seen.insert("the last admin");
                self.admins() == [*key]
            }
            (
                Err(Rejected::TokenRefused),
                Command::TokenCreate {
                    token, expires_ms, ..
                },
            ) => {
                let noted = before.tokens.get(token);
                let is_revoked = noted.is_some_and(|token| token.uses_left == 0);
                if is_revoked {
                    self.seen.insert("revoked before it was made");
                }
                *expires_ms <= before.time_ms || is_revoked
            }
            (Err(Rejected::NodeIs { state }), _) => Some(*state) == was_in,
            (Err(Rejected::StillVotes), _) => {
                let voters = &before.cluster.voters;
                was.is_some_and(|node| voters.contains(&node.replica))
            }
            (Err(Rejected::StillAssigned { .. }), _) => {
                let mut epochs = before.shards.iter().flat_map(|shard| &shard.epochs);
                let id = NodeId(of_node.expect("a node"));
                epochs.any(|epoch| {
                    let is_named = epoch.sequencer.node == id || epoch.replica(id).is_some();
                    epoch.phase != Phase::Recovered && is_named
                })
            }
            (Err(_), _) => false,
        };
        assert!(is_answer, "{what}");
        if let Some(id) = of_node.filter(|id| !self.node(*id).state.is_member()) {
            assert!(!self.node(id).up && self.rig.held_by(id).is_empty());
        }
    }

    fn admins(&self) -> Vec<ClientKey> {
        let view = self.rig.view();
        let admins = KEYS.iter().copied();
        let admins = admins.filter(|key| view.permissions(key).contains(Permissions::ADMIN));
        admins.collect()
    }

    /// There is always an admin, and nobody else has tokens.
    fn check_keys(&mut self) {
        let admins = self.admins();
        assert!(!admins.is_empty());
        for token in self.rig.view().tokens.values() {
            assert!(token.uses_left == 0 || admins.contains(&token.by));
        }
    }

    /// Takes the permission away from an admin while a command of that one
    /// is on its way.
    fn revoke_on_the_way(&mut self, id: u64) {
        let mut admins = self.admins();
        self.random.shuffle(&mut admins);
        let [by, revoked, ..] = admins[..] else {
            return;
        };
        let command = self.ask(revoked, id);
        let expect = self.rig.view().keys[&revoked].changed;
        let revoke = set_key(by, revoked, expect, Permissions::READ, None);
        let from = self.rig.speaker();
        let mut other = self.rig.clone();
        other.apply(from, revoke.clone()).expect("not the last one");
        let outcomes = self.rig.entry(from, vec![revoke, command]).outcomes;
        assert_eq!(outcomes[1], Err(Rejected::NotPermitted));
        assert_eq!(self.rig.state_bytes(), other.state_bytes());
        self.seen.insert("revoked on the way");
    }

    /// Has node `id` bring in a key from its disk, or one again that it brought
    /// in before.
    fn grant(&mut self, id: u64) {
        let key = self.one_of(&KEYS);
        let own = self.grants.iter().filter(|(node, _)| *node == id);
        let own: Vec<_> = own.map(|(_, grant)| *grant).collect();
        let is_used = !own.is_empty() && self.random.below(2) == 0;
        // Two nodes can draw the same.
        let grant = match is_used {
            true => self.one_of(&own),
            false => [own.len() as u8; 16],
        };
        let node = self.node(id);
        let from = self.rig.incarnation(id);
        let (before, bytes) = (self.rig.view(), self.rig.state_bytes());
        // Some were left a while ago.
        let applied = before.applied.0;
        let ago = [0, self.random.below(applied)][self.random.below(2) as usize];
        let seen = Slot(applied - ago);
        let command = Command::NodeGrant {
            from,
            grant,
            key,
            seen,
        };
        let outcome = self.rig.apply(Some(from), command);
        let votes = before.cluster.voters.contains(&node.replica);
        let known = before.keys.get(&key).cloned();
        let was_admin = before.permissions(&key).contains(Permissions::ADMIN);
        let refusal = match node.state {
            // It has not run since the cluster was recovered.
            _ if before.active_generation() != Some(from.generation) => {
                Some(Rejected::StaleIncarnation { current: node.boot })
            }
            state if !state.is_member() => Some(Rejected::NotPermitted),
            _ if before.is_banned(from) => Some(Rejected::NotPermitted),
            _ if is_used => Some(Rejected::GrantUsed),
            state if state != NodeState::Active => Some(Rejected::NodeIs { state }),
            _ if !votes => Some(Rejected::NotVoter),
            _ => known.as_ref().and_then(|key| {
                let current = key.changed;
                (current > seen).then_some(Rejected::Changed { current })
            }),
        };
        if let Some(refusal) = refusal {
            self.seen.insert(match refusal {
                Rejected::GrantUsed => "a grant again",
                Rejected::Changed { .. } => "a grant from before",
                _ => "a grant that waits",
            });
            assert_eq!(outcome, Err(refusal));
            assert_eq!(self.rig.state_bytes(), bytes);
            return;
        }
        let now = self.rig.view().keys[&key].clone();
        let changed = now.changed;
        assert_eq!(outcome, Ok(Applied::NodeGrant { changed }));
        self.grants.insert((id, grant));
        if was_admin {
            assert_eq!(Some(now), known);
            return;
        }
        self.seen.insert("a grant");
        let node = NodeId(id);
        let had = before.permissions(&key);
        let expected = KeyView {
            permissions: had.union(Permissions::ADMIN),
            name: known.and_then(|known| known.name),
            by: Some(KeyAuthor::Node { node, grant }),
            changed: self.rig.applied(),
        };
        assert_eq!(now, expected);
    }

    /// Has somebody ask for another member ID for node `id`, which may name
    /// what was so before, run by now, or vote.
    fn rebind(&mut self, id: u64) {
        let Some(from) = self.rig.speaker() else {
            return;
        };
        let (before, bytes) = (self.rig.view(), self.rig.state_bytes());
        // Seldom one that is ready for it otherwise, or has asked before.
        let ready = before.nodes.iter().filter(|(_, node)| {
            let votes = before.cluster.voters.contains(&node.replica);
            node.state.is_member() && !votes && !node.up || node.rebind.is_some()
        });
        let ready: Vec<_> = ready.map(|(id, _)| id.0).collect();
        let id = match self.random.below(3) {
            0 => id,
            _ if ready.is_empty() => id,
            _ => self.one_of(&ready),
        };
        let (seed, node) = (&before.nodes[&from.node], &before.nodes[&NodeId(id)]);
        let last = node.rebind;
        let count = self.rebinds.get(&id).copied().unwrap_or(0);
        let is_again = count > 0 && self.random.below(3) == 0;
        let operation = [if is_again { count } else { count + 1 }; 16];
        let had = last.map_or(node.replica, |last| last.previous);
        let present = node.replica;
        let expect = match self.random.below(6) {
            0 => had,
            1 => ReplicaId(1),
            _ if is_again => had,
            _ => present,
        };
        let current = self.rig.incarnation(id);
        let last_boot = match self.random.below(6) {
            0 => None,
            1 => Some(Incarnation {
                boot_slot: Slot(current.boot_slot.0.saturating_sub(1)),
                ..current
            }),
            _ => Some(current),
        };
        let generation = before.active_generation().expect("bootstrapped");
        let command = Command::Rebind {
            generation,
            node: NodeId(id),
            expect,
            operation,
            last_boot,
        };
        let expected = if seed.state != NodeState::Active || !seed.up {
            Err(Rejected::NotReady { node: from.node })
        } else if !node.state.is_member() {
            Err(Rejected::NodeIs { state: node.state })
        } else if is_again && last.is_some_and(|last| last.operation == operation) {
            match expect == had {
                true => Ok(present),
                false => Err(Rejected::NonceConflict),
            }
        } else if expect != present {
            let operation = last.map(|last| last.operation);
            Err(Rejected::Rebound {
                replica: present,
                operation,
            })
        } else if before.cluster.voters.contains(&present) {
            Err(Rejected::StillVotes)
        } else if last_boot != Some(current) {
            Err(self.rig.stale_boot(id))
        } else if node.up {
            Err(Rejected::StillRuns)
        } else {
            // One more than anybody ever had.
            let others = before.nodes.values();
            let had = others.flat_map(|node| {
                let last = node.rebind.map(|last| last.previous);
                [Some(node.replica), last]
            });
            let highest = had.flatten().max().expect("somebody");
            self.rebinds.insert(id, count + 1);
            self.seen.insert("another member ID");
            Ok(ReplicaId(highest.0 + 1))
        };
        let outcome = self.rig.apply(Some(from), command.clone());
        let what = format!("{command:?}: {outcome:?}, {node:?}");
        let now = self.rig.view().nodes[&NodeId(id)].replica;
        match expected {
            Ok(replica) => {
                assert_eq!(outcome, Ok(Applied::Rebind { replica }), "{what}");
                assert_eq!(now, replica);
                if replica == present {
                    assert_eq!(self.rig.state_bytes(), bytes, "{what}");
                    self.seen.insert("the same member ID");
                }
            }
            Err(refusal) => {
                assert_eq!(outcome, Err(refusal), "{what}");
                assert_eq!(self.rig.state_bytes(), bytes, "{what}");
            }
        }
    }

    /// Has the sequencer of some shard hand it over, because node `id` timed
    /// out there if it is a member.
    fn reseat(&mut self, id: u64) {
        let view = self.rig.view();
        let shard = ShardId(self.random.below(view.shards.len() as u64) as u32);
        let Some(epoch) = view.shard(shard).expect("a shard").current() else {
            return;
        };
        let timed_out = epoch.replica(NodeId(id)).map(|_| id);
        let state = self.rig.registry.state().expect("a cluster");
        let is_second = !state.shards[shard.0 as usize].reseats.is_empty();
        let outcome = self.rig.reseat_shard(shard, timed_out.as_slice(), 0);
        if outcome.is_ok() {
            let leaves = is_second.then_some(epoch.sequencer.node);
            let now = view.time_ms;
            for node in timed_out.map(NodeId).into_iter().chain(leaves) {
                if !self.is_given_up(node) {
                    self.given_up.remove(&node);
                }
                let given_up = self.given_up.entry(node).or_insert(GivenUp {
                    first_ms: now,
                    last_ms: now,
                    down_ms: None,
                });
                given_up.last_ms = now;
            }
        }
        let is_answer = matches!(
            outcome,
            Ok(Applied::Reseat { .. }) | Err(Rejected::RetryAfter { .. })
        );
        assert!(is_answer, "{outcome:?}");
        self.seen.insert("a reseat");
    }

    /// Has node `id` vote from now on, or no more.
    fn elect(&mut self, id: u64) {
        let by = self.admins()[0];
        let cluster = self.rig.view().cluster.clone();
        let votes = cluster.voters.contains(&self.node(id).replica);
        let expect = self.outdated().unwrap_or(cluster.elected);
        let command = if votes {
            demote(expect.0, id)
        } else {
            promote(expect.0, &[id])
        };
        let from = self.rig.speaker();
        let voters = match self.rig.apply(from, signed(by, command)) {
            Ok(Applied::Promote { voters } | Applied::Demote { voters }) => voters,
            Err(Rejected::NotReady { .. } | Rejected::Unsafe { .. } | Rejected::Invalid) => return,
            Err(Rejected::Changed { current }) => {
                assert!(expect != current && current == cluster.elected);
                self.seen.insert("a late request for voters");
                return;
            }
            other => panic!("{other:?}"),
        };
        assert_eq!(expect, cluster.elected);
        let blocked = block(1, self.node(1).changed, true);
        let blocked = self.rig.apply(from, signed(by, blocked));
        let is_refused = matches!(
            blocked,
            Err(Rejected::ChangePending | Rejected::NodeIs { .. })
        );
        assert!(is_refused || self.node(1).state == NodeState::Blocked);
        let voters: Vec<u32> = voters.iter().map(|voter| voter.0).collect();
        self.rig.decide(&voters);
        self.seen.insert(if votes {
            "a voter less"
        } else {
            "a voter more"
        });
    }

    /// Where a placement from nothing would put a shard now, written the
    /// long way. `None` if there are too few nodes for it.
    fn placed_anew(&self, shard: ShardId, is_out: impl Fn(NodeId, Roles) -> bool) -> Option<Seats> {
        let view = self.rig.view();
        let score = |id: NodeId| {
            let tickets = 0..view.nodes[&id].weight;
            Reverse(tickets.map(|at| rendezvous_ticket(shard, id, at)).max())
        };
        let taking = |role| {
            let nodes = view.nodes.iter();
            let taking = nodes.filter(move |(_, node)| node.takes_seat(role));
            taking.map(|(id, _)| *id)
        };
        let mut members: Vec<NodeId> = Vec::new();
        for _ in 0..view.cluster.settings.replication {
            let zone = |id: &NodeId| &view.nodes[id].zone;
            let left = taking(Roles::STORAGE).filter(|id| !members.contains(id));
            let next = left.min_by_key(|id| {
                let is_used = members.iter().any(|taken| zone(taken) == zone(id));
                (is_out(*id, Roles::STORAGE), is_used, score(*id), *id)
            });
            members.push(next?);
        }
        members.sort_unstable();
        let sequencer = taking(Roles::SEQUENCER).min_by_key(|id| {
            let is_out = is_out(*id, Roles::SEQUENCER);
            (is_out, !members.contains(id), score(*id), *id)
        });
        Some((sequencer?, members))
    }

    /// Lets time pass, and holds what a tick starts to what it may start.
    fn tick(&mut self, delta_ms: u64) {
        let before = self.rig.view();
        let was_left = self.left();
        let votes = |id: &u64| {
            let node = &before.nodes[&NodeId(*id)];
            node.up && before.cluster.voters.contains(&node.replica)
        };
        let Some(from) = (1..=NODES).find(votes) else {
            return;
        };
        let base_seq = before.tick_seq;
        let tick = Command::Tick { base_seq, delta_ms };
        self.rig.by(from, tick).expect("tick");
        let after = self.rig.view();

        let settings = &after.cluster.settings;
        // The ones that had to move, and the ones that lie elsewhere now
        // because it is better there.
        let (mut started, mut chosen, mut waited) = (Vec::new(), Vec::new(), Vec::new());
        let (mut stuck, mut elsewhere) = (Vec::new(), Vec::new());
        // Whether one would lie elsewhere if no reseat had given up on a node.
        let mut is_kept_away = false;
        let mut unresolved = 0;
        for (old, new) in before.shards.iter().zip(&after.shards) {
            let shard = new.shard;
            // One without an epoch gets the first in the same tick.
            let is_filled = old.current.is_none() && new.current.is_some();
            let last = |shard: &ShardView| {
                let active = after.active_generation();
                let last = shard.epochs.last();
                let last = last.filter(|epoch| Some(epoch.key.generation) == active);
                last.map_or(0, |epoch| epoch.key.epoch.get())
            };
            let moves = last(new) - last(old) - u32::from(is_filled);
            // Nobody who asks for a rebalance has it leave out a node, and a
            // node that has a seat gets on with it.
            let held = match moves {
                0 => new.current(),
                _ => new.epochs.iter().nth_back(1).map(Arc::as_ref),
            };
            let held = held.map(seats).unwrap_or((NodeId(0), Vec::new()));
            let holds = |node, role| match role {
                Roles::SEQUENCER => held.0 == node,
                _ => held.1.contains(&node),
            };
            let target = self.placed_anew(shard, |node, role| {
                was_left.is_none() && self.is_given_up(node) && !holds(node, role)
            });
            let is_there = new.current().map(seats) == target;
            if moves > 0 {
                assert_eq!(moves, 1);
                if !is_filled && after.has_to_move(old) {
                    started.push(shard);
                    self.check_move(old, new);
                } else {
                    chosen.push(shard);
                    assert!(is_there, "{shard:?}");
                }
                continue;
            }
            let last = new.unresolved().map(|epoch| epoch.last_transition_ms).max();
            if let Some(last_ms) = last {
                unresolved += 1;
                if last_ms + STALLED_AFTER_MS <= after.time_ms {
                    stuck.push(shard);
                }
            } else if after.has_to_move(new) {
                waited.push(shard);
            } else if !is_there {
                elsewhere.push(shard);
            } else {
                is_kept_away |= target != self.placed_anew(shard, |_, _| false);
            }
        }
        let blocked = stuck.len() as u32;
        let running = unresolved - blocked.min(settings.max_stalled_moves);
        let may_start = settings.max_planned_moves.saturating_sub(running);
        let count = (started.len() + chosen.len()) as u32;
        assert!(count <= may_start, "{started:?} {chosen:?}");
        // A cold start may still wait for more nodes.
        let is_cold = after.shards.iter().all(|shard| shard.current.is_none());
        let has_room = after.has_place() && !is_cold && count < may_start;
        if has_room {
            assert_eq!(waited, [], "a slot is free");
        }
        if let (Some(last), Some(first)) = (started.last(), waited.first()) {
            assert!(last < first, "out of turn");
        }
        // Nothing is moved for the better before what has to move.
        assert!(chosen.is_empty() || waited.is_empty());

        let is_left = self.left();
        let state = self.rig.registry.state().expect("a cluster");
        let is_reseated = |shard: &ShardId| !state.shards[shard.0 as usize].reseats.is_empty();
        let is_handed_off = |shard: &ShardId| {
            let shard = after.shard(*shard).expect("a shard");
            shard.unresolved().next().is_some()
        };
        assert!(!chosen.iter().any(is_reseated));
        // It waits for a handoff that gets on, and for nothing that fails.
        let holds_up =
            |shard: &ShardId| is_handed_off(shard) && !is_reseated(shard) && !stuck.contains(shard);
        if let Some(was) = was_left {
            let goes_on = is_left.filter(|is| is.again_ms == was.again_ms);
            let end = goes_on.map_or(after.shards.len() as u32, |is| is.next.0);
            let passed = was.next.0..end;
            let passed: Vec<_> = passed.map(ShardId).collect();
            assert!(chosen.iter().all(|shard| passed.contains(shard)));
            // Whatever it went past is where it belongs, or fails.
            elsewhere.retain(|shard| !is_reseated(shard) && passed.contains(shard));
            assert_eq!(elsewhere, []);
            let mut unchosen = passed.iter().filter(|shard| !chosen.contains(shard));
            assert!(!unchosen.any(holds_up));
            let is_early = was.again_ms.is_some_and(|from| after.time_ms < from);
            assert!(!is_early || passed.is_empty());
            if let Some(is) = goes_on.filter(|_| has_room && !is_early) {
                assert!(holds_up(&is.next));
                self.seen.insert("a rebalance that waits");
            }
            // It keeps in mind where to come back to, and does so once.
            let failed = passed.iter().copied().find(is_reseated);
            let failed = was.passed.or(failed.filter(|_| was.again_ms.is_none()));
            let kept = match is_left {
                Some(is) if goes_on.is_none() => {
                    self.seen.insert("a second look");
                    Some(is.next)
                }
                is => is.and_then(|is| is.passed),
            };
            assert_eq!(kept, failed);
        } else {
            let gives = |node: &&NodeView| {
                let gives = node.state == NodeState::Active && node.weight > 0;
                gives && node.roles != Roles::NONE
            };
            let mut giving = after.nodes.values().filter(gives);
            let is_calm = giving.all(|node| node.up && !node.full) && started.is_empty();
            let rate = u64::from(settings.trickle_rebalance_rate);
            let waited_ms = after.time_ms - self.trickled_ms;
            let is_due = is_calm && unresolved == 0 && rate * waited_ms >= MINUTE_MS;
            if chosen.is_empty() {
                elsewhere.retain(|shard| !is_reseated(shard));
                if is_due && has_room {
                    assert_eq!(elsewhere, []);
                    self.seen.extend(is_kept_away.then_some("no way back"));
                }
            } else {
                assert!(is_due && chosen.len() == 1);
                self.trickled_ms = after.time_ms;
            }
        }

        let mut see = |is_seen: bool, what| {
            if is_seen {
                self.seen.insert(what);
            }
        };
        see(!started.is_empty(), "moves");
        see(started.len() > 1, "several moves at once");
        see(!started.is_empty() && blocked > 0, "a move beside a stall");
        let is_paused = settings.max_planned_moves == 0;
        see(is_paused && !waited.is_empty(), "a pause");
        see(!after.has_place() && !waited.is_empty(), "no place");
        see(
            may_start == 0 && !is_paused && !waited.is_empty(),
            "no slot",
        );
        see(was_left.is_none() && !chosen.is_empty(), "a trickle");
        see(was_left.is_some() && !chosen.is_empty(), "a rebalance");
        see(
            was_left.is_some() && !started.is_empty(),
            "a rebalance beside a drain",
        );
    }

    /// Holds a move to who may take a seat and who keeps one.
    fn check_move(&self, old: &ShardView, new: &ShardView) {
        let view = self.rig.view();
        let (was, is) = (old.current().expect("open"), new.current().expect("moved"));
        assert_eq!(new.epoch(was.key).expect("kept").phase, Phase::Closing);
        assert_eq!(old.unresolved().next().map(|epoch| epoch.key), None);
        let replication = usize::from(view.cluster.settings.replication);
        assert_eq!(is.replicas.len(), replication);
        let takes = |node: NodeId, role| view.nodes[&node].takes_seat(role);
        assert!(takes(is.sequencer.node, Roles::SEQUENCER));
        let mut members = is.replicas.iter();
        assert!(members.all(|member| takes(member.node, Roles::STORAGE)));
        let can_stay = |member: &&Incarnation| takes(member.node, Roles::STORAGE);
        let stay = was.replicas.iter().filter(can_stay);
        let stayed = stay.clone().filter(|member| is.replicas.contains(member));
        assert_eq!(stayed.count(), stay.count().min(replication));
    }

    /// Some nodes never come back, and the rest goes on in `generation`.
    /// Whatever operators sent off before can still arrive.
    fn lose_nodes(&mut self, generation: GenerationId) {
        let mut nodes: Vec<u64> = (1..=NODES).collect();
        self.random.shuffle(&mut nodes);
        let mut destroyed = nodes.split_off(NODES as usize - self.random.below(3) as usize);
        let mut voters = nodes;
        voters.retain(|id| self.node(*id).state.is_member());
        if voters.is_empty() {
            let is_member = |id: &u64| self.node(*id).state.is_member();
            let spared = destroyed.iter().position(is_member);
            voters.push(destroyed.remove(spared.expect("most voters are")));
        }
        voters.truncate(1 + self.random.below(3) as usize);
        let plan = Plan {
            generation,
            ..plan(&voters, &destroyed)
        };
        let before = self.rig.view();
        let (rig, _) = recovered(&self.rig, &plan);
        self.rig = rig;
        self.given_up.clear();
        let view = self.rig.view();
        assert!(view.nodes.values().all(|node| !node.up));
        assert!(view.shards.iter().all(|shard| shard.current.is_none()));
        for id in destroyed {
            assert!(!self.node(id).state.is_member());
            self.seen.insert("a node lost for good");
        }
        let unresolved = |view: &RegistryView| {
            let all = view.shards.iter().flat_map(|shard| shard.unresolved());
            all.count()
        };
        self.seen
            .extend((unresolved(&before) > 0).then_some("a handoff goes on"));
    }

    /// Everybody comes back and every handoff ends, until nothing moves any
    /// more. If there is room for all of it, whoever drains is in no epoch
    /// then, and every shard is where a placement from nothing would put it.
    fn settle(&mut self) {
        let by = self.admins()[0];
        let run = |rig: &mut Rig, command| {
            let from = rig.speaker();
            rig.apply(from, signed(by, command)).expect("may change")
        };
        for id in 1..=NODES {
            let (node, before) = (self.node(id), self.rig.view());
            if node.state.is_member() {
                self.rig.boot(id);
                self.note_ends(&before);
                self.rig.capacity(id, false).expect("noted");
            } else if self.rig.view().cluster.destroyed.contains(&NodeId(id)) {
                let command = signed(by, unblock(id, node.changed));
                let refused = self.rig.apply(self.rig.speaker(), command);
                let state = node.state;
                assert_eq!(refused, Err(Rejected::NodeIs { state }));
            } else if node.state == NodeState::Blocked && self.random.below(2) == 0 {
                run(&mut self.rig, unblock(id, node.changed));
                self.note_ends(&before);
                let before = self.rig.view();
                self.rig.boot(id);
                self.note_ends(&before);
            }
        }
        let is_asked = self.random.below(2) == 0;
        let change = SettingsChange {
            trickle_rebalance_rate: Some(u32::from(!is_asked)),
            ..limits(2, 0)
        };
        let expect = self.rig.view().cluster.configured;
        run(&mut self.rig, set_config(expect, change, false));
        let end = |crowd: &mut Self| {
            for _ in 0..30 {
                crowd.rig.finish_all();
                crowd.tick(MINUTE_MS);
            }
        };
        end(self);
        if is_asked {
            let last = self.rig.view().cluster.rebalance;
            let expect = last.map_or(Slot(0), |last| last.started);
            run(&mut self.rig, rebalance(expect));
        } else {
            // By then no node is left that a reseat gave up on.
            end(self);
        }
        end(self);
        let view = self.rig.view();
        if !view.has_place() {
            return;
        }
        assert_eq!(view.moves(), Moves::default());
        assert_eq!(view.cluster.rebalance.and_then(|last| last.next), None);
        for shard in &view.shards {
            let epoch = shard.current().expect("a writable epoch");
            assert_eq!(
                Some(seats(epoch)),
                self.placed_anew(shard.shard, |_, _| false)
            );
        }
        self.seen.insert(match is_asked {
            true => "all in place as asked",
            false => "all in place by themselves",
        });
        for (id, node) in view.nodes.iter() {
            if node.state == NodeState::Draining {
                assert_eq!(self.rig.held_by(id.0), []);
                self.seen.insert("drained");
            }
        }
    }
}

/// With an unresolved epoch in every shard to begin with, everything still
/// ends in its place.
#[test]
fn every_schedule_goes_on_in_a_new_generation() {
    let batches: Vec<_> = (0..4_u64)
        .map(|batch| {
            std::thread::spawn(move || {
                let mut seen = BTreeMap::new();
                for seed in batch * 12 + 1..=batch * 12 + 12 {
                    let mut crowd = Crowd::new(1_000 + seed);
                    for next in [0x22, 0x33] {
                        let steps = crowd.random.below(150);
                        (0..steps).for_each(|_| crowd.step());
                        crowd.lose_nodes(GenerationId([next; 16]));
                    }
                    (0..100).for_each(|_| crowd.step());
                    crowd.settle();
                    for what in crowd.seen {
                        *seen.entry(what).or_insert(0) += 1;
                    }
                }
                seen
            })
        })
        .collect();
    let mut seen = BTreeMap::<&str, u32>::new();
    for batch in batches {
        for (what, count) in batch.join().expect("every schedule passes") {
            *seen.entry(what).or_insert(0) += count;
        }
    }
    println!("{seen:?}");
    for what in [
        "a handoff goes on",
        "a node lost for good",
        "all in place as asked",
        "all in place by themselves",
        "another member ID",
        "drained",
        "let in",
    ] {
        let count = seen.get(what).copied().unwrap_or(0);
        assert!(count >= 2, "{what}: {count} times");
    }
}

#[test]
fn every_schedule_of_operators_and_failures_ends_in_place() {
    let batches: Vec<_> = (0..4_u64)
        .map(|batch| {
            std::thread::spawn(move || {
                let mut seen = BTreeMap::new();
                for seed in batch * 12 + 1..=batch * 12 + 12 {
                    let mut crowd = Crowd::new(seed);
                    (0..220).for_each(|_| crowd.step());
                    crowd.settle();
                    for what in crowd.seen {
                        *seen.entry(what).or_insert(0) += 1;
                    }
                }
                seen
            })
        })
        .collect();
    let mut seen = BTreeMap::new();
    for batch in batches {
        for (what, count) in batch.join().expect("every schedule passes") {
            *seen.entry(what).or_insert(0) += count;
        }
    }
    let all = [
        "a change in the same slot",
        "a grant",
        "a grant again",
        "a grant from before",
        "a grant that waits",
        "a last resort",
        "a late copy",
        "a late request for voters",
        "a move beside a stall",
        "a node that is kept away",
        "a pause",
        "a rebalance",
        "a rebalance beside a drain",
        "a rebalance that waits",
        "a reseat",
        "a second look",
        "a store no more",
        "a trickle",
        "a voter less",
        "a voter more",
        "all in place as asked",
        "all in place by themselves",
        "another member ID",
        "back after it was ending",
        "back after it was given up on",
        "blocked",
        "drained",
        "let in",
        "moves",
        "no place",
        "no slot",
        "no way back",
        "other times",
        "removed",
        "revoked before it was made",
        "revoked on the way",
        "several in a slot",
        "several moves at once",
        "the last admin",
        "the same member ID",
        "times that do not fit",
    ];
    let known: Vec<_> = seen.keys().copied().collect();
    assert_eq!(known, all);
    // Seldom would say little.
    println!("{seen:?}");
    assert!(seen.values().all(|count| *count >= 2), "{seen:?}");
}
