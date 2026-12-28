//! Tests of the state machine through encoded proposals.

mod abandon;
mod admission;
mod canonical;
mod client;
mod cluster;
mod cold;
mod commands;
mod crowd;
mod descent;
mod destroyed;
mod dials;
mod digests;
mod durable;
mod files;
mod format;
mod frames;
mod generations;
mod health;
pub(crate) mod inspect;
mod keys;
mod lacks;
mod leaving;
mod liveness;
mod log;
pub(crate) mod metrics;
mod model;
mod moves;
mod network;
mod nodes;
mod peers;
mod placement;
mod rebalance;
mod rebind;
mod recovery;
mod reports;
mod retention;
mod rewrite;
mod sample;
mod scripted;
mod shut_out;
mod tick;
mod transfer;
mod upgrade;
mod version_1;
mod voters;

use std::sync::Arc;

use autobus_core::codec::Encode;
use autobus_core::id::{
    ClientKey, ClusterId, EpochKey, GenerationId, Incarnation, Member, NodeId, NodeKey, Offset,
    ReplicaId, Roles, ShardId, Slot,
};
use autobus_core::range::{LossRange, OffsetRange};
use autobus_core::registry::{
    Applied, Bootstrap, Command, CommitReport, DurableReport, EpochView, FenceReceipt, NodeState,
    Outcome, Proposal, ProposalId, RegistryView, Rejected, Release, RepairReceipt, ReviewedEnd,
    SealAnswer, Settings, ShardView, StopEvidence, TailReport,
};

use crate::apply::Changes;
use crate::machine::read_proposal;
use crate::placement::can_place;
use crate::record::Record;
use crate::state::{FIRST_VERSION, Generation, SCHEMA_VERSION, State};
use crate::{Entry, Registry, TestNode};

pub(crate) const GENERATION: GenerationId = GenerationId([0x11; 16]);
pub(crate) const ADMIN: ClientKey = ClientKey([0xad; 32]);
const S0: ShardId = ShardId(0);
/// For tests in which a sender proposes once. A second proposal under the
/// same name does nothing.
pub(crate) const ID: ProposalId = ProposalId {
    process: [0x1d; 16],
    seq: 1,
};

pub(crate) fn offset(value: u64) -> Offset {
    Offset::new(value).expect("offset in range")
}

pub(crate) fn range(first: u64, last: u64) -> OffsetRange {
    OffsetRange::new(offset(first), offset(last)).expect("ordered range")
}

pub(crate) fn bootstrap(replication: u8, shard_count: u32) -> Bootstrap {
    Bootstrap {
        cluster_id: ClusterId([0xc1; 16]),
        generation: GENERATION,
        cluster_version: FIRST_VERSION,
        shard_count,
        max_payload: 1 << 20,
        max_dedup_window_ms: 120_000,
        settings: Settings {
            replication,
            ..Settings::default()
        },
        node_key: NodeKey([1; 32]),
        url: "https://node-1.test".to_owned(),
        zone: None,
        roles: Roles::ALL,
        weight: 1,
        admin_key: ADMIN,
    }
}

pub(crate) fn plain_node() -> TestNode {
    TestNode {
        roles: Roles::ALL,
        weight: 1,
        zone: None,
    }
}

/// A tail that ends at `tail`, with a commit the member heard of.
pub(crate) fn tail(clean: bool, tail: u64, committed: u64) -> TailReport {
    TailReport {
        clean,
        floor: Offset::ZERO,
        tail: offset(tail),
        beyond: Vec::new(),
        unavailable: Vec::new(),
        committed: offset(committed),
        retained_bytes: tail * 100,
        newest_ms: 0,
    }
}

/// The state without the record of what was proposed, which rejections go
/// into as well.
pub(crate) fn effects(registry: &Registry) -> Vec<u8> {
    let mut state = registry.state().cloned();
    for node in state.iter_mut().flat_map(|state| state.nodes.values_mut()) {
        node.record = Record::default();
    }
    state.to_bytes()
}

/// Drives a registry through encoded proposals, one per slot, and checks
/// after every slot what has to hold whatever the commands were.
#[derive(Clone)]
pub(crate) struct Rig {
    pub registry: Registry,
    /// Restored from a snapshot after every slot, so each test also proves
    /// that a snapshot carries everything later slots depend on.
    restored: Registry,
    /// Some of the states that it was in, the first one and the present one
    /// among them.
    past: Vec<Registry>,
    /// The slot after which this log parted from that of another rig, and what
    /// the nonces of all later boots bear here. A process draws its nonce at
    /// random, so no two that start on two branches have the same one.
    branch: Option<(Slot, u8)>,
}

/// Every one of so many states is compared with all that follow.
const PAST_INTERVAL: u64 = 50;

/// The nonce of a boot of `node` that is ordered for `slot`.
fn nonce_at(node: u64, slot: Slot) -> [u8; 16] {
    let mut nonce = [0; 16];
    nonce[..8].copy_from_slice(&slot.0.to_le_bytes());
    nonce[8] = node as u8;
    nonce
}

impl Rig {
    /// `nodes` identical nodes, all booted, so every shard is placed.
    pub fn new(replication: u8, shards: u32, nodes: u64) -> Self {
        let mut rig = Self::cold(
            bootstrap(replication, shards),
            (1..nodes).map(|_| plain_node()).collect(),
        );
        for node in 1..=nodes {
            rig.boot(node);
        }
        rig
    }

    pub fn cold(bootstrap: Bootstrap, nodes: Vec<TestNode>) -> Self {
        Self::of(Registry::with_nodes(bootstrap, nodes).expect("valid bootstrap"))
    }

    /// Goes on with `registry` as it is.
    pub fn of(registry: Registry) -> Self {
        Self {
            restored: registry.clone(),
            past: Vec::new(),
            branch: None,
            registry,
        }
    }

    /// The same cluster in a binary that can follow it up to the version
    /// `latest`.
    pub fn in_binary(self, latest: u32) -> Self {
        Self::of(self.registry.in_binary(latest))
    }

    /// The version that the cluster is in, or begins in.
    fn version(&self) -> u32 {
        let view = self.registry.view();
        view.map_or(FIRST_VERSION, |view| view.cluster.cluster_version)
    }

    /// Goes on with `registry`, which a recovery made out of this one.
    pub fn followed_by(&self, registry: Registry) -> Self {
        let mut next = Self::of(registry);
        next.branch = self.branch;
        next.past.clone_from(&self.past);
        next.past.push(self.registry.clone());
        next.compare_past();
        next.past.push(next.registry.clone());
        next
    }

    /// Parts from every clone of this rig that has another `mark`.
    pub fn part(&mut self, mark: u8) {
        self.branch = Some((self.applied(), mark));
    }

    /// The nonce of the boot of `node` in `slot`.
    fn nonce_at(&self, node: u64, slot: Slot) -> [u8; 16] {
        let mut nonce = nonce_at(node, slot);
        if let Some((parted, mark)) = self.branch
            && slot > parted
        {
            nonce[9] = mark;
        }
        nonce
    }

    /// Leaves out what came before a test has changed the state behind the
    /// back of the log.
    fn look_back(&mut self) {
        let (now, slot) = (self.registry.state(), self.registry.applied());
        let is_edited = |last: &Registry| last.applied() == slot && last.state() != now;
        if self.past.last().is_some_and(is_edited) {
            self.past.clear();
        }
        if self.past.is_empty() {
            self.past.extend(now.map(|_| self.registry.clone()));
        }
    }

    /// Every state is known to come from those before it.
    fn compare_past(&self) {
        for past in &self.past {
            if let Err(departure) = self.registry.comes_from(past) {
                panic!("{:?} and {:?}: {departure}", past.applied(), self.applied());
            }
        }
    }

    pub fn state_bytes(&self) -> Vec<u8> {
        effects(&self.registry)
    }

    pub fn entry(&mut self, from: Option<Incarnation>, commands: Vec<Command>) -> Entry {
        let before = self.state_bytes();
        let slot = self.registry.next_slot();
        self.look_back();
        let payload = Proposal {
            version: self.version(),
            id: ProposalId { seq: slot.0, ..ID },
            from,
            commands,
        }
        .to_bytes();
        let latest = self.registry.latest();
        let proposal = read_proposal(slot, &payload, latest).expect("canonical proposal");
        let deaf = lacks::deaf(&self.registry);
        let entry = self.registry.apply(slot, &proposal).expect("next slot");
        if let Some(mut deaf) = deaf {
            let same = deaf.apply(slot, &proposal).expect("next slot");
            lacks::compare_deaf((&self.registry, &entry), (&deaf, &same));
        }
        if entry.outcomes.iter().all(Result::is_err) {
            assert_eq!(self.state_bytes(), before, "a rejection left a trace");
        }
        if let Some(state) = self.registry.state() {
            state.check(slot).expect("invariants hold");
            self.compare_moves(state);
            metrics::compare_counts(&self.registry);
            self.compare_past();
            if self.past.len() > 1 && !slot.0.is_multiple_of(PAST_INTERVAL) {
                self.past.pop();
            }
            self.past.push(self.registry.clone());
        }

        let again = self.restored.apply(slot, &proposal).expect("next slot");
        assert_eq!(again, entry, "a restored registry decides differently");
        let snapshot = self.registry.snapshot();
        assert_eq!(self.restored.snapshot(), snapshot);
        self.restored = Registry::read(&snapshot, latest).expect("own snapshot");
        assert_eq!(self.restored.snapshot(), snapshot);
        metrics::compare_counts(&self.restored);
        // The live view is updated in parts and the restored one is built
        // whole, so a part that was not refreshed shows up here.
        assert_eq!(
            format!("{:?}", self.registry.view()),
            format!("{:?}", self.restored.view()),
        );
        entry
    }

    /// Whoever reads the view finds the same moves in it as the tick, and
    /// the same place for them.
    fn compare_moves(&self, state: &State) {
        let view = self.view();
        let mut moves = state.handoffs();
        let waiting = state.shards.iter().filter(|shard| state.has_to_move(shard));
        moves.waiting = waiting.count() as u32;
        assert_eq!(view.moves(), moves);
        let has_place = can_place(&state.nodes, state.cluster.settings.replication);
        assert_eq!(view.has_place(), has_place);
        for (id, node) in &state.nodes {
            for role in [Roles::STORAGE, Roles::SEQUENCER] {
                let takes = view.nodes[id].takes_seat(role);
                assert_eq!(takes, node.is_eligible(role), "{node:?}");
            }
        }
    }

    pub fn apply(&mut self, from: Option<Incarnation>, command: Command) -> Outcome {
        self.entry(from, vec![command])
            .outcomes
            .pop()
            .expect("one outcome per command")
    }

    /// Applies `command` as the current boot of `node`.
    pub fn by(&mut self, node: u64, command: Command) -> Outcome {
        let from = self.incarnation(node);
        self.apply(Some(from), command)
    }

    /// Applies `command` as node 1.
    pub fn run(&mut self, command: Command) -> Outcome {
        self.by(1, command)
    }

    pub fn boot_command(&self, node: u64) -> Command {
        let nonce = self.nonce_at(node, self.registry.next_slot());
        Command::Boot {
            generation: self.view().active_generation().expect("bootstrapped"),
            node: NodeId(node),
            expected_prev: self.view().nodes[&NodeId(node)].boot,
            nonce,
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
        }
    }

    /// The refusal of whoever takes another boot of `node` for the last one.
    pub fn stale_boot(&self, node: u64) -> Rejected {
        let current = self.view().nodes[&NodeId(node)].boot;
        let nonce = current.map(|slot| self.nonce_at(node, slot));
        Rejected::StaleBoot { current, nonce }
    }

    pub fn boot(&mut self, node: u64) -> Incarnation {
        let command = self.boot_command(node);
        match self.apply(None, command) {
            Ok(Applied::Boot { incarnation }) => incarnation,
            other => panic!("boot of node {node}: {other:?}"),
        }
    }

    pub fn down(&mut self, node: u64) -> Outcome {
        let incarnation = self.incarnation(node);
        self.by(node, Command::Down { incarnation })
    }

    /// Lets `node` take part or not, whatever speaks against it. One that is
    /// shut out has no vote either, and another node has it if nobody else
    /// does.
    pub fn set_state(&mut self, node: u64, state: NodeState) {
        let slot = self.applied();
        self.registry.edit(|all| {
            let changes = &mut Changes::default();
            let changed = all.nodes.get_mut(&NodeId(node)).expect("a node");
            changed.state = state;
            if state == NodeState::Removed {
                changed.forget();
            }
            let mut members = all.nodes.values().filter(|node| node.is_member());
            let known: Vec<_> = members.clone().map(|node| node.replica).collect();
            all.cluster.voters.retain(|voter| known.contains(voter));
            if all.cluster.voters.is_empty() {
                let another = members.next().expect("another node");
                all.cluster.voters.push(another.replica);
            }
            all.drop_reports_of_others(changes);
            let ids: Vec<_> = all.nodes.keys().copied().collect();
            all.count_reports(slot, &ids, changes);
        });
        self.restored = self.registry.clone();
    }

    /// Changes the state behind the back of the log.
    pub fn edit(&mut self, edit: impl FnOnce(&mut State)) {
        self.registry.edit(edit);
        self.restored = self.registry.clone();
    }

    pub fn tick(&mut self, delta_ms: u64) -> Outcome {
        let base_seq = self.view().tick_seq;
        self.run(Command::Tick { base_seq, delta_ms })
    }

    /// Advances registry time by `ms`, in as many ticks as that takes.
    pub fn elapse(&mut self, mut ms: u64) {
        let step = self.view().cluster.settings.max_tick_delta_ms;
        while ms > 0 {
            let delta = ms.min(step);
            self.tick(delta).expect("current base");
            ms -= delta;
        }
    }

    pub fn reseat(&mut self, timed_out: &[u64], committed: u64) -> Outcome {
        self.reseat_shard(S0, timed_out, committed)
    }

    pub fn reseat_shard(&mut self, shard: ShardId, timed_out: &[u64], committed: u64) -> Outcome {
        let view = self.view();
        let epoch = view
            .shard(shard)
            .and_then(ShardView::current)
            .expect("assigned");
        self.apply(
            Some(epoch.sequencer),
            Command::Reseat {
                key: epoch.key,
                sequencer: epoch.sequencer,
                timed_out: timed_out.iter().copied().map(NodeId).collect(),
                committed: offset(committed),
                durable: Vec::new(),
                unreleased_bytes: 0,
            },
        )
    }

    pub fn view(&self) -> Arc<RegistryView> {
        self.registry.view().expect("bootstrapped")
    }

    pub fn shard(&self) -> Arc<ShardView> {
        self.view().shards[0].clone()
    }

    pub fn current(&self) -> EpochKey {
        self.shard().current.expect("assigned")
    }

    pub fn epoch(&self, key: EpochKey) -> EpochView {
        self.view().epoch(key).expect("retained").clone()
    }

    pub fn applied(&self) -> Slot {
        self.registry.applied().expect("applied")
    }

    /// The last boot of `node`.
    pub fn incarnation(&self, node: u64) -> Incarnation {
        self.view().incarnation(NodeId(node)).expect("booted")
    }

    /// What `node` answers to a seal of `key`.
    pub fn answer(&self, key: EpochKey, node: u64, tail: Option<TailReport>) -> SealAnswer {
        SealAnswer {
            fence: FenceReceipt {
                key,
                member: self
                    .epoch(key)
                    .replica(NodeId(node))
                    .unwrap_or_else(|| self.incarnation(node)),
                answered_by: self.incarnation(node),
                applied: self.applied(),
            },
            tail,
        }
    }

    pub fn answers(&self, key: EpochKey, tails: &[(u64, TailReport)]) -> Vec<SealAnswer> {
        tails
            .iter()
            .map(|(node, tail)| self.answer(key, *node, Some(tail.clone())))
            .collect()
    }

    pub fn decided(&self, key: EpochKey, tails: &[(u64, TailReport)]) -> Command {
        Command::Decided {
            key,
            answers: self.answers(key, tails),
            commits: Vec::new(),
            durable: Vec::new(),
        }
    }

    pub fn seal_clean(&self, key: EpochKey, tails: &[(u64, TailReport)]) -> Command {
        Command::SealClean {
            key,
            answers: self.answers(key, tails),
            commits: Vec::new(),
        }
    }

    pub fn commit(&self, key: EpochKey, committed: u64) -> CommitReport {
        CommitReport {
            key,
            sequencer: self.epoch(key).sequencer,
            committed: offset(committed),
        }
    }

    pub fn durable(&self, key: EpochKey, node: u64, through: u64) -> DurableReport {
        DurableReport {
            member: Member {
                key,
                sequencer: self.epoch(key).sequencer,
                replica: self.epoch(key).replica(NodeId(node)).expect("member"),
            },
            through: offset(through),
        }
    }

    /// Recovery of `key` with a receipt for each node and its ranges.
    pub fn recovered(&self, key: EpochKey, receipts: &[(u64, &[OffsetRange])]) -> Command {
        let decision = self.epoch(key).decision.expect("decided");
        Command::Recovered {
            key,
            decided_at: decision.decided_at,
            version: decision.version,
            receipts: receipts
                .iter()
                .map(|(node, ranges)| RepairReceipt {
                    key,
                    decided_at: decision.decided_at,
                    holder: self.incarnation(*node),
                    ranges: ranges.to_vec(),
                })
                .collect(),
        }
    }

    /// What tells of the same receipts and leaves the epoch in its phase.
    pub fn repaired(&self, key: EpochKey, receipts: &[(u64, &[OffsetRange])]) -> Command {
        let Command::Recovered { receipts, .. } = self.recovered(key, receipts) else {
            unreachable!("made above");
        };
        Command::Repaired { key, receipts }
    }

    /// `command`, a forced end, with what an operator would be shown right
    /// now, its own answers included, as the reviewed end and losses.
    pub fn review(&self, mut command: Command) -> Command {
        let Command::ForceEnd {
            key,
            reviewed,
            gone,
            answers,
            ..
        } = &mut command
        else {
            return command;
        };
        let mut registry = self.registry.clone();
        if !answers.is_empty() {
            let view = self.view();
            let mut members = view.nodes.iter().filter(|(_, node)| node.state.is_member());
            let slot = registry.next_slot();
            let fenced = Command::Fenced {
                key: *key,
                answers: answers.clone(),
            };
            let proposal = Proposal {
                version: 1,
                id: ProposalId { seq: slot.0, ..ID },
                from: members.find_map(|(id, _)| {
                    let by = view.incarnation(*id)?;
                    (!view.is_banned(by)).then_some(by)
                }),
                commands: vec![fenced],
            };
            registry.apply(slot, &proposal).expect("next slot");
        }
        let view = registry.view().expect("bootstrapped");
        let gone = gone.iter().map(|boot| boot.node).collect();
        let review = |epoch: &EpochView| view.review(epoch, &gone).ok();
        let found = view.epoch(*key).and_then(review);
        *reviewed = Some(found.unwrap_or(ReviewedEnd {
            end: Offset::MAX,
            losses: Vec::new(),
        }));
        command
    }

    pub fn stop(&self, key: EpochKey, committed: u64) -> Command {
        let sequencer = self.epoch(key).sequencer;
        Command::StopSequencer {
            key,
            sequencer,
            evidence: StopEvidence::Stopped {
                key,
                sequencer,
                committed: offset(committed),
            },
        }
    }
}
