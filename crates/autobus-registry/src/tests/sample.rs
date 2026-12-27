//! The files of a voter with something of everything in them: a snapshot in
//! which nearly every field of a state says something, and behind it a log
//! with every kind of command and of consensus record.
//!
//! Whoever changes the format writes such files once, with
//! [`write_a_sample`], before anybody has a registry in it. What becomes of
//! them then is described in [`version_1`](super::version_1).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::ops::Deref;
use std::path::Path;

use autobus_core::codec::{Decode, DecodeError};
use autobus_core::id::{Paths, Permissions, TokenId};
use autobus_core::registry::{
    ExpectedState, Genesis, NodeChange, Phase, RegistryEvent, RegistryView, SettingsChange,
};
use autobus_core::time::MonoTime;
use bytes::Bytes;
use quepaxa::{Action, Replica};

use super::canonical::{hex, trace};
use super::cluster::{Cluster, LONG, around};
use super::inspect::open_as_seen;
use super::keys::set_key;
use super::leaving::{cancel, demote};
use super::moves::{drain, set_config, undrain};
use super::nodes::update;
use super::rebalance::rebalance;
use super::retention::{AGE_MS, abandon, release};
use super::rewrite::{plan, recovered};
use super::shut_out::{block, remove, unblock};
use super::voters::{SECOND, has_mark, hold_change, marked, promote};
use super::*;
use crate::apply::MAX_REASON;
use crate::consensus::{Checkpoint, config, timestamp};
use crate::engine::Seat;
use crate::inspect::look;
use crate::log::{Contents, Log};
use crate::testing::disk::{Disk, Memory};
use crate::testing::network::decided_through;
use crate::{Inspection, Network, Rewritten, Snapshot};

/// The voter whose files these are. It leads at first, so that it has on
/// record how far. Later on it follows, so that there can be a slot that all
/// others know and it does not.
pub(super) const VOTER: NodeId = NodeId(2);
/// The key that a slot sets which is decided and cannot be applied yet.
pub(super) const DECIDED: ClientKey = ClientKey([0xb3; 32]);
const ONE: ShardId = ShardId(1);
/// How long a shard that was reseated twice waits for the third time.
const COOLDOWN_MS: u64 = 30_000;

pub(super) struct Sample {
    pub disk: Disk,
    pub genesis: Genesis,
    /// What the others have where these files end.
    pub registry: Registry,
}

/// A cluster of real registries, with what a [`Rig`] reads of it.
struct Live {
    network: Cluster,
    rig: Rig,
}

impl Deref for Live {
    type Target = Rig;

    fn deref(&self) -> &Rig {
        &self.rig
    }
}

impl Live {
    /// Waits until all have the same, and reads that.
    fn level(&mut self) {
        self.network.level();
        self.rig = Rig::of(self.network.state(NodeId(1)).clone());
    }

    fn by(&mut self, node: u64, command: Command) -> Outcome {
        let outcome = self.network.submit(NodeId(node), command);
        self.level();
        outcome
    }

    #[track_caller]
    fn done(&mut self, node: u64, command: Command) {
        let text = format!("{command:?}");
        if let Err(refused) = self.by(node, command) {
            panic!("{refused:?}: {text}");
        }
    }

    fn boot(&mut self, node: u64) {
        self.network.boot(NodeId(node), node);
        self.level();
    }

    fn pass(&mut self, delta_ms: u64) {
        let base_seq = self.view().tick_seq;
        self.done(1, Command::Tick { base_seq, delta_ms });
    }

    /// The slot that decides `command`, without a wait for all to have it.
    fn slot_of(&mut self, command: Command) -> Slot {
        let request = self.network.send(NodeId(1), command);
        match self.network.answer(NodeId(1), request) {
            Some(RegistryEvent::Completed { slot, .. }) => slot,
            other => panic!("{other:?}"),
        }
    }
}

fn current(rig: &Rig) -> EpochKey {
    rig.view().shards[1].current.expect("open")
}

/// Has everything in shard 1 up to `committed` go.
fn trim(rig: &mut Rig, committed: u64) {
    let open = current(rig);
    release(rig, open, committed).expect("told");
    rig.tick(1).expect("ticks");
    rig.elapse(AGE_MS);
}

fn admit(token: TokenId, node: u8) -> Command {
    Command::Admit {
        token,
        secret_sha256: [8; 32],
        expires_ms: 600_000_000,
        key: NodeKey([0x50 + node; 32]),
        url: format!("https://node-{node}.test"),
        zone: Some("z".to_owned()),
        roles: Roles::ALL,
        weight: 1,
    }
}

fn token(token: TokenId) -> Command {
    Command::TokenCreate {
        by: ADMIN,
        token,
        secret_sha256: [8; 32],
        expires_ms: 600_000_000,
        uses: 3,
        roles: Roles::ALL,
    }
}

/// Gives the open epoch of shard 1 up, and with it the processes that had a
/// part in it.
fn give_up(rig: &mut Rig, id: u8) {
    let lost = current(rig);
    rig.reseat_shard(ONE, &[], 0).expect("reseated");
    let command = abandon_as(rig, lost, id);
    rig.run(command).expect("abandoned");
}

fn abandon_as(rig: &Rig, key: EpochKey, id: u8) -> Command {
    let mut command = abandon(rig, key);
    if let Command::AbandonEpoch { request_id, .. } = &mut command {
        *request_id = [id; 16];
    }
    command
}

/// The history of the cluster in its first two generations.
///
/// The last pass of a rebalance and the count of shards that are where they
/// belong stay empty. Both are only there while nothing else goes on.
fn history() -> (Rig, Rewritten) {
    let (mut rig, _) = trace(|_, _| {});
    let change = SettingsChange {
        retention_ms: Some(120_001),
        placement_holddown_ms: Some(3_600_000),
        ..SettingsChange::default()
    };
    rig.configure(change, true).expect("configured");
    rig.finish(ONE);
    trim(&mut rig, 12);

    let (mut rig, made) = recovered(&rig, &plan(&[2, 1, 3], &[5]));
    for node in 1..=4 {
        rig.boot(node);
    }
    rig.tick(1).expect("ticks");
    rig.finish_all();
    trim(&mut rig, 12);
    let id = TokenId([9; 16]);
    rig.run(token(id)).expect("created");
    for node in [7, 8] {
        rig.run(admit(id, node)).expect("admitted");
        rig.boot(node.into());
    }
    rig.reseat_shard(ONE, &[4], 0).expect("reseated");
    rig.down(4).expect("down");

    // One loss is over, so that its IDs are waited for, and another one is
    // not. Meanwhile nothing is left of the assignments, and the shard whose
    // members do not all come back waits for a cold start.
    let come_back = |rig: &mut Rig| {
        for node in [1, 2, 8] {
            rig.boot(node);
        }
    };
    give_up(&mut rig, 8);
    come_back(&mut rig);
    rig.finish(ONE);
    let open = current(&rig);
    release(&mut rig, open, 20).expect("told");
    rig.elapse(COOLDOWN_MS);
    rig.finish_all();
    for node in [7, 8] {
        rig.capacity(node, true).expect("noted");
    }
    let last = *rig.epoch(rig.current()).replicas.last().expect("three");
    rig.reseat(&[last.node.0], 0).expect("reseated");
    rig.capacity(8, false).expect("noted");
    rig.reseat_shard(ONE, &[], 0).expect("reseated");
    let last = rig.view().cluster.rebalance;
    let started = last.map_or(Slot(0), |last| last.started);
    rig.run(rebalance(started)).expect("begun");
    rig.tick(1).expect("ticks");
    give_up(&mut rig, 9);
    rig.down(3).expect("down");
    come_back(&mut rig);
    rig.suspect(1, 7, 1).expect("reported");
    (rig, made)
}

/// Real registries that go on from there, up to the snapshot: a change of the
/// voters came to nothing, and is about to end.
fn founded() -> (Live, Genesis) {
    let (rig, made) = history();
    let through = rig.applied();
    let snapshot = Snapshot {
        through,
        state: rig.registry.snapshot().into(),
        core: decided_through(&made.genesis, through).expect("decided"),
    };
    let network = around(Network::adopted(&made.genesis, &snapshot, 7));
    let mut live = Live { network, rig };
    // Of these there is only what the others know.
    for node in [7, 8] {
        live.network.crash(NodeId(node));
    }
    for node in [1, 2] {
        live.boot(node);
    }
    lose_the_lead(&mut live);
    hold_change(&mut live.network, &[1, 2, 3], SECOND);
    let elected = live.view().cluster.elected;
    live.done(1, demote(elected.0, 3));
    let change = live.view().cluster.change.clone();
    live.done(1, cancel(change.expect("recorded").requested));
    live.network.compact_after(1, 0);
    let is_about_to_end = |network: &mut Cluster| {
        let view = network.view(VOTER);
        let effective = view.cluster.change.as_ref()?.effective?;
        Some(effective.0 <= view.applied.0 + 8)
    };
    let mut ends = |network: &mut Cluster| is_about_to_end(network) == Some(true);
    assert!(live.network.wait(LONG, &mut ends));
    live.network.compact_after(1_000_000, 0);
    live.level();
    (live, made.genesis)
}

/// Has the first node lead from here on: nobody hears the voter for a while.
fn lose_the_lead(live: &mut Live) {
    for node in [1, 3, 4].map(NodeId) {
        live.network.cut(VOTER, node);
        live.network.cut(node, VOTER);
    }
    for _ in 0..20 {
        let tick = live.network.tick(NodeId(1));
        live.network.submit(NodeId(1), tick).expect("ticks");
        live.network.pass(SECOND);
    }
    live.network.heal();
    live.network.pass(SECOND);
    live.level();
}

/// An epoch of shard 0 that loses its tail, and one that ends clean.
fn end_epochs(live: &mut Live) {
    while let Some(epoch) = live.shard().unresolved().next() {
        let command = live.next_step(epoch.key);
        live.done(1, command);
    }

    let key = live.current();
    let epoch = live.epoch(key);
    let members: Vec<u64> = epoch.replicas.iter().map(|member| member.node.0).collect();
    let [a, b, c] = members[..] else {
        panic!("three members");
    };
    let durable = members.iter().map(|node| live.durable(key, *node, 2));
    let command = Command::Reseat {
        key,
        sequencer: epoch.sequencer,
        timed_out: vec![NodeId(b)],
        committed: offset(6),
        durable: durable.collect(),
        unreleased_bytes: 900,
    };
    live.done(epoch.sequencer.node.0, command);
    let mut damaged = tail(false, 5, 6);
    damaged.newest_ms = 1_800_000_000_123;
    damaged.beyond = vec![range(7, 7), range(9, 9)];
    damaged.unavailable = vec![range(6, 6), range(8, 8)];
    let answers = live.answers(key, &[(a, damaged.clone()), (b, tail(false, 4, 5))]);
    live.done(3, Command::Fenced { key, answers });
    let commits = vec![live.commit(key, 6)];
    let durable = vec![live.durable(key, b, 4), live.durable(key, c, 3)];
    let command = Command::AdvanceProven {
        key,
        commits: commits.clone(),
        durable: durable.clone(),
    };
    live.done(1, command);
    let tails = [(a, damaged), (b, tail(false, 4, 5)), (c, tail(false, 5, 0))];
    let command = Command::Decided {
        key,
        answers: live.answers(key, &tails),
        commits,
        durable,
    };
    live.done(1, command);
    let command = live.stop(key, 6);
    live.done(1, command);
    let copies = [range(4, 5), range(7, 7), range(9, 9)];
    let command = live.repaired(key, &[(c, &copies[1..])]);
    live.done(3, command);
    let command = live.recovered(key, &[(a, &copies), (b, &copies), (c, &copies)]);
    live.done(1, command);
    // It is too long to go with the slot. Whoever is not the leader hands it
    // to all voters, and the slot only names it.
    let version = live.epoch(key).decision.map(|decision| decision.version);
    let command = Command::ForceEnd {
        request_id: [15; 16],
        by: ADMIN,
        key,
        expect: ExpectedState {
            phase: Phase::Recovered,
            version,
        },
        range: Some(range(2, 3)),
        reviewed: None,
        gone: members.iter().map(|node| live.incarnation(*node)).collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "x".repeat(MAX_REASON),
    };
    live.done(3, command);

    for _ in 0..2 {
        live.pass(COOLDOWN_MS / 2);
    }
    let next = live.current();
    let epoch = live.epoch(next);
    let command = Command::Reseat {
        key: next,
        sequencer: epoch.sequencer,
        timed_out: Vec::new(),
        committed: offset(3),
        durable: Vec::new(),
        unreleased_bytes: 0,
    };
    live.done(epoch.sequencer.node.0, command);
    let tails = epoch.replicas.iter();
    let tails: Vec<_> = tails.map(|r| (r.node.0, tail(true, 3, 3))).collect();
    let command = live.seal_clean(next, &tails);
    live.done(1, command);
    let command = live.compared(a, &[(key, &[range(4, 4)]), (next, &[])], true);
    live.done(a, command);

    let open = live.current();
    let commits = vec![Release {
        commit: live.commit(open, 8),
        newest_ms: 1_900_000_000_001,
    }];
    let sequencer = live.epoch(open).sequencer.node.0;
    live.done(sequencer, Command::Released { commits });
    // None of the processes that run had a part in it, or they would end.
    let runs = |boot: &Incarnation| boot.node.0 <= 4 && *boot == live.incarnation(boot.node.0);
    let view = live.view();
    let mut unresolved = view.shards[1].unresolved();
    let lost = unresolved.find(|epoch| !epoch.replicas.iter().any(runs));
    let command = abandon_as(live, lost.expect("one of before").key, 16);
    live.done(1, command);
}

/// Nodes, keys and settings, and what the nodes say of each other.
fn administer(live: &mut Live) {
    let by = ADMIN;
    let generation = live.view().active_generation().expect("a cluster");
    live.done(1, Command::AdmitClients { by, generation });
    let id = TokenId([17; 16]);
    live.done(4, token(id));
    live.done(3, admit(id, 9));
    live.done(1, Command::RevokeToken { by, token: id });
    let command = Command::Rebind {
        generation,
        node: NodeId(9),
        expect: live.view().nodes[&NodeId(9)].replica,
        operation: [18; 16],
        last_boot: None,
    };
    live.done(1, command);
    for node in [8, 9] {
        let command = block(node, live.changed(node), true);
        live.done(1, command);
    }
    let command = unblock(8, live.changed(8));
    live.done(1, command);
    let command = remove(9, live.changed(9), true);
    live.done(1, command);
    let command = drain(8, live.changed(8), true);
    live.done(1, command);
    let command = undrain(8, live.changed(8));
    live.done(1, command);
    let change = NodeChange {
        zone: Some(Some("y".to_owned())),
        weight: Some(2),
        ..NodeChange::default()
    };
    let command = update(8, live.changed(8), change, true);
    live.done(1, command);
    let change = SettingsChange {
        max_planned_moves: Some(6),
        ..SettingsChange::default()
    };
    let command = set_config(live.view().cluster.configured, change, true);
    live.done(1, command);
    let name = Some("reader".to_owned());
    let key = ClientKey([0xb1; 32]);
    live.done(1, set_key(ADMIN, key, Slot(0), Permissions::READ, name));
    let command = Command::NodeGrant {
        from: live.incarnation(3),
        grant: [19; 16],
        key: ClientKey([0xb2; 32]),
        seen: live.applied(),
    };
    live.done(3, command);

    let target = live.incarnation(4);
    let suspect = Command::Suspect {
        target,
        seq: 1,
        failed: Paths::PROBE,
    };
    live.done(1, suspect);
    live.done(1, Command::Unsuspect { target, seq: 2 });
    let command = Command::Capacity {
        incarnation: target,
        full: true,
    };
    live.done(4, command);
    let last = live.view().cluster.rebalance.expect("one ran");
    live.done(1, rebalance(last.started));
    // Neither of the two does anything in a cluster that is there and has
    // only one version to be in.
    live.done(1, Command::UpgradeFinalize { by, target: 1 });
    let again = Command::Bootstrap(Box::new(bootstrap(3, 2)));
    live.by(1, again).expect_err("there is one");
}

/// A fourth voter comes, and is to leave again right away.
fn change_voters(live: &mut Live) {
    let elected = live.view().cluster.elected;
    live.done(1, promote(elected.0, &[4]));
    live.network.pass(2 * SECOND);
    live.pass(10);
    let incarnation = live.incarnation(4);
    live.done(4, Command::Down { incarnation });
    hold_change(&mut live.network, &[1, 2, 3, 4], 1_000 * SECOND);
    let elected = live.view().cluster.elected;
    live.done(1, demote(elected.0, 4));
    let change = live.view().cluster.change.clone();
    live.done(1, cancel(change.expect("recorded").requested));
}

impl Sample {
    pub fn make() -> Self {
        let (mut live, genesis) = founded();
        for node in [3, 4] {
            live.boot(node);
        }
        live.pass(10);
        end_epochs(&mut live);
        administer(&mut live);
        change_voters(&mut live);

        // It never gets to see what the first of these slots holds, so it
        // knows the second one and cannot apply it. In the third one it has
        // just given its vote.
        live.network
            .lose_if(|to, _, _, bytes| to == VOTER && has_mark(bytes));
        let set = |key| set_key(ADMIN, key, Slot(0), Permissions::READ, None);
        let missed = live.slot_of(marked(1));
        assert_eq!(missed, live.registry.next_slot());
        assert_eq!(live.slot_of(set(DECIDED)), Slot(missed.0 + 1));
        let open = Slot(missed.0 + 2);
        live.network.send(NodeId(1), set(ClientKey([0xb4; 32])));
        let files = live.network.disk(VOTER);
        let voted = live.network.wait(LONG, |_| {
            let found = slots_in(&records_in(&contents(&files.disk())));
            found[&RECORDER].contains(&open.0)
        });
        assert!(voted, "it was not asked for {open}");
        let disk = files.disk().after_restart();
        Self {
            disk,
            genesis,
            registry: live.registry.clone(),
        }
    }
}

/// The kinds of consensus records, by the number that each has in its first
/// bytes.
const KINDS: [(u8, &str); 7] = [
    (1, "Incarnation"),
    (3, "Reservation"),
    (DECISION, "Decided"),
    (5, "Compacted"),
    (RECORDER, "Recorder"),
    (7, "Data"),
    (8, "Genesis"),
];
const DECISION: u8 = 4;
const RECORDER: u8 = 6;
const KIND_AT: usize = 8;
const SLOT_AT: usize = 13;

pub(super) fn contents(disk: &Disk) -> Contents {
    let log = Log::open(Memory::new(disk.clone()));
    log.expect("opens").1
}

/// What consensus has on record, the part in the snapshot first.
pub(super) fn records_in(contents: &Contents) -> Vec<Bytes> {
    let checkpoint = Checkpoint::from_bytes(&contents.snapshot).expect("decodes");
    let written = contents.records.iter();
    let written = written.flat_map(|batch| Vec::<Bytes>::from_slice(batch).expect("decodes"));
    checkpoint.records.into_iter().chain(written).collect()
}

/// By the kind of record, the slots that there are records of. For the kinds
/// that are of no slot the numbers say nothing.
fn slots_in(records: &[Bytes]) -> BTreeMap<u8, BTreeSet<u64>> {
    let mut slots = BTreeMap::<u8, BTreeSet<u64>>::new();
    for record in records {
        let slot = record[SLOT_AT..].first_chunk();
        let slot = slot.map_or(u64::MAX, |slot| u64::from_le_bytes(*slot));
        slots.entry(record[KIND_AT]).or_default().insert(slot);
    }
    slots
}

/// What was decided in the slots of the log, as consensus tells it when it
/// starts from there.
struct Decisions {
    proposals: Vec<Proposal>,
    /// The voters that it named, and the slot that they begin with.
    voters: Vec<(u64, Vec<u32>)>,
}

fn decisions_in(contents: &Contents, genesis: &Genesis) -> Decisions {
    let config = config(genesis, ReplicaId(VOTER.0 as u32), [1; 32], 1_000);
    let replica = Replica::new(config, records_in(contents), timestamp(MonoTime::ZERO));
    let mut actions = Vec::new();
    replica.expect("its own records").poll_actions(&mut actions);
    let mut found = Decisions {
        proposals: Vec::new(),
        voters: Vec::new(),
    };
    for action in actions {
        match action {
            Action::Commit { entries, .. } => found.proposals.extend(entries.iter().map(|entry| {
                let proposal = Proposal::from_slice(&entry.payload);
                proposal.expect("a proposal of this format")
            })),
            Action::Reconfigured { from, members, .. } => {
                let members = members.iter().map(|member| member.0).collect();
                found.voters.push((from.0, members));
            }
            _ => {}
        }
    }
    found
}

fn name_of(command: &Command) -> String {
    let text = format!("{command:?}");
    let name = text.split(|c: char| !c.is_alphanumeric()).next();
    name.expect("a name").to_owned()
}

/// How often each name is there.
fn count(names: impl Iterator<Item = String>) -> String {
    let mut counts = BTreeMap::<String, usize>::new();
    for name in names {
        *counts.entry(name).or_default() += 1;
    }
    let counts = counts.iter().map(|(name, count)| format!("{name} {count}"));
    counts.collect::<Vec<_>>().join(", ")
}

/// What is in the files, as far as nobody sees it in the state.
pub(super) fn list(disk: &Disk, genesis: &Genesis) -> Vec<String> {
    let contents = contents(disk);
    let decisions = decisions_in(&contents, genesis);
    let records = records_in(&contents);
    let slots = slots_in(&records);
    let view = seen_in(disk, genesis).view;
    let applied = view.expect("a cluster").applied.0;
    let behind = |kind| slots[&kind].iter().copied().filter(|slot| *slot > applied);
    let decided: Vec<u64> = behind(DECISION).collect();
    let voted: Vec<u64> = behind(RECORDER)
        .filter(|slot| !decided.contains(slot))
        .collect();
    let commands = decisions.proposals.iter().flat_map(|p| &p.commands);
    let kinds = records.iter().map(|record| {
        let kind = KINDS.iter().find(|(kind, _)| *kind == record[KIND_AT]);
        kind.expect("a known kind").1.to_owned()
    });
    vec![
        format!("commands: {}", count(commands.map(name_of))),
        format!("records of consensus: {}", count(kinds)),
        format!("changes of the voters: {:?}", decisions.voters),
        format!("decided and not applied: {decided:?}"),
        format!("voted for and not decided: {voted:?}"),
    ]
}

fn seen_in(disk: &Disk, genesis: &Genesis) -> Inspection {
    let replica = ReplicaId(VOTER.0 as u32);
    let memory = Memory::new(disk.clone());
    look(memory, genesis, replica, BTreeSet::new())
}

/// A few fields of the state, one line for each part of it.
pub(super) fn describe(view: &RegistryView) -> Vec<String> {
    let cluster = &view.cluster;
    let voters: Vec<_> = cluster.voters.iter().map(|voter| voter.0).collect();
    let change = cluster.change.as_ref().map(|change| {
        let voters: Vec<_> = change.voters.iter().map(|voter| voter.0).collect();
        (voters, change.requested.0, change.cancelled)
    });
    let mut lines = vec![
        format!("slot {} at {} ms", view.applied.0, view.time_ms),
        format!("voters {voters:?} from slot {}", cluster.elected.0),
        format!("change {change:?}"),
        format!("{} keys, {} tokens", view.keys.len(), view.tokens.len()),
    ];
    for (id, node) in view.nodes.iter() {
        let boot = node.boot.map(|slot| slot.0);
        lines.push(format!(
            "node {}: replica {}, {:?}, up {}, full {}, boot {boot:?}",
            id.0, node.replica.0, node.state, node.up, node.full
        ));
    }
    for shard in view.shards.iter() {
        let mut line = format!("shard {}:", shard.shard.0);
        for epoch in &shard.epochs {
            let generation = epoch.key.generation.0[0];
            let _ = write!(
                line,
                " {generation:x}/{} {:?}",
                epoch.key.epoch, epoch.phase
            );
            if let Some(decision) = &epoch.decision {
                let _ = write!(line, " through {}", decision.end);
            }
            line.push(',');
        }
        lines.push(line);
    }
    lines
}

/// Opens the files as those of a voter whose fellow voters begin with nothing
/// but its state, has them all decide on, and opens them once more.
pub(super) fn goes_on(disk: &Disk, genesis: &Genesis) {
    let export = seen_in(disk, genesis).export().expect("exported");
    let through = export.state.through;
    let snapshot = Snapshot::from_bytes(through, &export.bytes).expect("decodes");
    let mut network = around(Network::adopted(genesis, &snapshot, 3));
    for node in network.up() {
        network.crash(node);
    }
    network.set_disk(VOTER, disk.clone());
    // The others know nothing of the votes that they gave. The fourth voter
    // stays away, so that they decide nothing without the one that does.
    //
    // Consensus knows a process of each of them already. This is another one,
    // or what it proposes would count as what that one did.
    for node in [1, 2, 3] {
        network.restart(NodeId(node)).expect("opens");
    }
    // It learns what the slot in between holds, which is now something else.
    let boot = network.boot(VOTER, 99).boot_slot;
    assert!(boot > through, "{boot} is not new");
    network.level();
    // Only the files had that.
    assert!(network.view(VOTER).keys.contains_key(&DECIDED));

    let before = network.state(VOTER).applied();
    network.crash(VOTER);
    network.restart(VOTER).expect("opens");
    assert!(network.state(VOTER).applied() >= before);
    network.boot(VOTER, 100);
    network.level();
}

/// The fields of `state` that hold nothing wherever they are.
fn empty_fields(state: &State) -> Vec<String> {
    let mut filled = BTreeMap::<String, bool>::new();
    // How far in each line begins, and the struct that it opens if any.
    let mut open: Vec<(usize, Option<&str>)> = Vec::new();
    let text = format!("{state:#?}");
    for line in text.lines() {
        let content = line.trim_start();
        let depth = line.len() - content.len();
        open.retain(|(at, _)| *at < depth);
        let content = content.trim_end_matches(',');
        let is_name = |name: &str| name.chars().all(|c| c.is_ascii_lowercase() || c == '_');
        let field = content.split_once(": ").filter(|(name, _)| is_name(name));
        let value = field.map_or(content, |(_, value)| value);
        let of = open.iter().rev().find_map(|(_, of)| *of);
        if let (Some((name, _)), Some(of)) = (field, of) {
            let is_empty = ["None", "[]", "{}", "0", "false"].contains(&value);
            *filled.entry(format!("{of}.{name}")).or_default() |= !is_empty;
        }
        let of = value.strip_suffix(" {");
        open.push((depth, of.and_then(|of| of.split(' ').next_back())));
    }
    let empty = filled.into_iter().filter(|(_, is_filled)| !is_filled);
    empty.map(|(name, _)| name).collect()
}

#[test]
fn a_sample_has_something_of_everything() {
    let sample = Sample::make();
    let contents = contents(&sample.disk);
    let checkpoint = Checkpoint::from_bytes(&contents.snapshot).expect("decodes");
    let registry = Registry::from_snapshot(&checkpoint.state).expect("decodes");
    // `history` says why these are.
    let state = registry.state().expect("a cluster");
    assert_eq!(empty_fields(state), ["Left.passed", "State.in_place"]);

    let is_known = |tag: &u8| {
        let read = Command::from_slice(&[*tag]);
        !matches!(read, Err(DecodeError::InvalidTag { tag: unknown, .. }) if unknown == *tag)
    };
    let known: BTreeSet<u8> = (0..=u8::MAX).filter(is_known).collect();
    let decisions = decisions_in(&contents, &sample.genesis);
    let commands = decisions.proposals.iter().flat_map(|p| &p.commands);
    let found: BTreeSet<u8> = commands.map(|command| command.to_bytes()[0]).collect();
    assert_eq!(found, known);
    let kinds: BTreeSet<u8> = records_in(&contents).iter().map(|r| r[KIND_AT]).collect();
    assert_eq!(kinds, KINDS.map(|(kind, _)| kind).into());
    assert!(!decisions.voters.is_empty());

    let engine = open_as_seen(&Memory::new(sample.disk.clone()), seat_in(&sample.genesis));
    let engine = engine.expect("opens");
    assert!(engine.registry().snapshot() == sample.registry.snapshot());
    goes_on(&sample.disk, &sample.genesis);
}

pub(super) fn seat_in(genesis: &Genesis) -> Seat {
    let replica = ReplicaId(VOTER.0 as u32);
    Seat::new(genesis.clone(), replica, [2; 32], Box::new(()))
}

/// Where the next sample goes. A format that has one keeps it.
const FOLDER: &str = "src/tests/version-1";

/// Writes the files, and prints what a test of them has to know.
#[test]
#[ignore = "once for each format, before anybody has a registry in it"]
fn write_a_sample() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join(FOLDER);
    std::fs::create_dir(&folder).expect("there is no sample yet");
    let sample = Sample::make();
    for name in ["log", "snapshot", "boundary"] {
        std::fs::write(folder.join(name), sample.disk.file(name)).expect("written");
    }
    std::fs::write(folder.join("messages"), frames::written()).expect("written");
    println!("{:#?}", sample.genesis);
    println!("{}", hex(&sample.registry.digest()));
    println!(
        "{:#?}",
        describe(&sample.registry.view().expect("a cluster"))
    );
    println!("{:#?}", list(&sample.disk, &sample.genesis));
}
