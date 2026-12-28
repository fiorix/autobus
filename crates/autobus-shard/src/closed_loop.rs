//! One node end to end with the real registry: every proposal the state
//! machines make is applied by the registry, and every view they see is
//! one it produced. Each scenario runs twice, on the model store and on
//! the storage engine over its in-memory disk.
//!
//! An oracle keeps its own account of every run. The written scenarios
//! are followed by seeded random schedules of publishes, flushes, reads,
//! time, graceful stops and crashes, which the oracle alone judges.

use std::collections::{BTreeMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClientKey, ClusterId, EpochKey, GenerationId, Incarnation, NodeId, NodeKey, Offset, Roles,
};
use autobus_core::ingress::{
    Publish, PublishAck, PublishError, ReadBatch, ReadItem, ReadRequest, ReadStart,
};
use autobus_core::peer::{Origin, PeerId};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{
    Applied, Bootstrap, Command, CommitReport, ExpectedState, Outcome, Phase, Proposal, ProposalId,
    RegistryView, Release, Settings,
};
use autobus_core::store::{LocalStore, Started, StoreError, StoreEvent, StoreOp, StoreReply};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Reply, Request};
use autobus_registry::{Registry, SCHEMA_VERSION};
use autobus_storage::{Memory, Store, Worker};
use bytes::Bytes;
use std::time::Duration;

use crate::coordinator::{self, Coordinator};
use crate::model::{ModelStore, queue};
use crate::oracle::{Began, Oracle, hold};

use crate::reader::{Reader, Step};
use crate::replica::{self, Replica};
use crate::sequencer::{self, IdReadiness, Limits, Sequencer, Token};

const GENERATION: GenerationId = GenerationId([0x47; 16]);
const NEXT: GenerationId = GenerationId([0x48; 16]);
const NODE: NodeId = NodeId(1);
const WALL: u64 = 1_800_000_000_000;

// Epoch, offset and duplicate flag of an acknowledgement, or the refusal.
type Acked = Result<(u32, u64, bool), PublishError>;

// The store under test. Its contents outlive the process.
enum Disk {
    Model(Box<ModelStore>),
    Engine {
        memory: Memory,
        store: Option<Box<Store>>,
    },
}

fn engine_config(shards: u32) -> autobus_storage::Config {
    // Small limits, so a handful of records crosses blocks and partitions,
    // and no hot tail, so flushed records are read back from the disk.
    autobus_storage::Config {
        shards,
        max_payload: 512,
        buffer_bytes: 8192,
        tail_bytes: 0,
        segment_bytes: 4096,
        partition_bytes: 8192,
        index_bytes: 32768,
        allocation_step: 4096,
        ..autobus_storage::Config::default()
    }
}

impl Disk {
    fn engine(shards: u32) -> Self {
        let memory = Memory::default();
        let store = memory.open(engine_config(shards)).expect("opens");
        Self::Engine {
            memory,
            store: Some(Box::new(store)),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Model(_) => "model",
            Self::Engine { .. } => "engine",
        }
    }

    fn local(&mut self) -> &mut dyn LocalStore {
        match self {
            Self::Model(model) => model.as_mut(),
            Self::Engine { store, .. } => store.as_mut().expect("open").as_mut(),
        }
    }

    // Completes every pending IO and returns what the store reported.
    fn run(&mut self) -> Vec<StoreEvent> {
        let mut events = Vec::new();
        match self {
            Self::Model(model) => {
                model.settle();
                while let Some(event) = model.poll() {
                    events.push(event);
                }
            }
            Self::Engine { store, .. } => {
                let store = store.as_mut().expect("open");
                for _ in 0..10_000 {
                    while let Some(event) = store.poll() {
                        events.push(event);
                    }
                    let stepped = store.step(Worker::Flusher)
                        || store.step(Worker::Cold(0))
                        || store.step(Worker::Cold(1));
                    if !stepped {
                        return events;
                    }
                }
                panic!("the engine never went idle");
            }
        }
        events
    }

    // Reopens the store after the process is gone. An unclean stop loses
    // whatever was not synced.
    fn reopen(&mut self, shards: u32, clean: bool) {
        match self {
            Self::Model(model) if clean => {}
            Self::Model(model) => model.crash(),
            Self::Engine { memory, store } => {
                drop(store.take());
                if !clean {
                    memory.crash();
                }
                *store = Some(Box::new(
                    memory.open(engine_config(shards)).expect("reopens"),
                ));
            }
        }
    }
}

// The machines of one process. They die with it.
struct Process {
    boot: Incarnation,
    replica: Replica,
    // By epoch: after a reseat the same process sequences the successor
    // while the sequencer of the epoch before still owes replies.
    sequencers: BTreeMap<EpochKey, Sequencer>,
    coordinator: Coordinator,
}

struct Rig {
    registry: Registry,
    store: Disk,
    shards: u32,
    // Store events not yet shown to the replica.
    stray: Vec<StoreEvent>,
    process: Option<Process>,
    boots: u8,
    now: MonoTime,
    acks: Vec<(Token, Result<PublishAck, PublishError>)>,
    // Every command proposed and what the registry made of it.
    log: Vec<(Command, Outcome)>,
    work: VecDeque<Work>,
    // What clients and the wire saw. It outlives every process.
    oracle: Oracle,
    // How many losses an operator was asked to declare.
    forced: u64,
}

enum Work {
    Propose(Vec<Command>),
    Request(Request),
    ToSequencer(Reply),
    ToCoordinator(Reply),
}

impl Rig {
    // A new single-node cluster with one replica per epoch, booted once.
    fn init(shard_count: u32, store: Disk) -> Self {
        let mut rig = Self {
            registry: Registry::new(),
            store,
            shards: shard_count,
            stray: Vec::new(),
            process: None,
            boots: 0,
            now: MonoTime::ZERO,
            acks: Vec::new(),
            log: Vec::new(),
            work: VecDeque::new(),
            oracle: Oracle::new(Settings::default().dedup_window_ms),
            forced: 0,
        };
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([0xc1; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings {
                replication: 1,
                ..Settings::default()
            },
            node_key: NodeKey([1; 32]),
            url: "https://node-1.test".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ClientKey([9; 32]),
        };
        let outcomes = rig.apply(None, vec![Command::Bootstrap(Box::new(bootstrap))]);
        assert!(
            matches!(outcomes[..], [Ok(Applied::Bootstrap { .. })]),
            "{outcomes:?}"
        );
        rig.boot();
        rig
    }

    fn view(&self) -> Arc<RegistryView> {
        self.registry.view().expect("bootstrapped")
    }

    // Applies one payload at the next slot and records what came of it.
    fn apply(&mut self, from: Option<Incarnation>, commands: Vec<Command>) -> Vec<Outcome> {
        let proposal = Proposal {
            version: SCHEMA_VERSION,
            id: ProposalId {
                process: [0; 16],
                seq: self.log.len() as u64,
            },
            from,
            commands: commands.clone(),
        };
        let slot = self.registry.next_slot();
        let entry = self.registry.apply(slot, &proposal).expect("in order");
        self.log
            .extend(commands.into_iter().zip(entry.outcomes.iter().cloned()));
        if let Some(view) = self.registry.view() {
            hold(self.oracle.applied(&view, self.now_ms()));
        }
        entry.outcomes
    }

    fn now_ms(&self) -> u64 {
        self.now.saturating_since(MonoTime::ZERO).as_millis() as u64
    }

    // Starts a process: a boot in the registry, a journal generation in the
    // store, and fresh machines.
    fn boot(&mut self) {
        assert!(self.process.is_none(), "one process at a time");
        self.boots += 1;
        let view = self.view();
        let expected_prev = view.nodes[&NODE].boot;
        let outcomes = self.apply(
            None,
            vec![Command::Boot {
                generation: view.active_generation().expect("a cluster"),
                node: NODE,
                expected_prev,
                nonce: [self.boots; 16],
                binary_version: "0.1.0".to_owned(),
                max_cluster_version: 1,
            }],
        );
        let [Ok(Applied::Boot { incarnation })] = outcomes[..] else {
            panic!("boot refused: {outcomes:?}");
        };
        let booted = self.call(StoreOp::BeginBoot(incarnation));
        assert_eq!(booted, Ok(StoreReply::Done), "{}", self.store.name());
        let view = self.view();
        let mut coordinator = Coordinator::new(incarnation, Arc::clone(&view));
        // The only voter leads.
        coordinator.set_leads(true);
        self.process = Some(Process {
            boot: incarnation,
            replica: Replica::new(incarnation, view),
            sequencers: BTreeMap::new(),
            coordinator,
        });
        self.settle();
    }

    // Gives every machine the latest view and runs until nothing moves.
    fn settle(&mut self) {
        self.run_work(usize::MAX);
    }

    // The same for at most `limit` pieces of work: messages delivered,
    // proposals applied, verifications run. What is left stays in flight,
    // where a crash can find it.
    fn run_work(&mut self, limit: usize) {
        for _ in 0..limit {
            self.show_view();
            let Some(work) = self.work.pop_front() else {
                return;
            };
            match work {
                Work::Propose(commands) => {
                    let from = self.process.as_ref().map(|p| p.boot);
                    self.apply(from, commands);
                }
                Work::Request(request) => self.request(request),
                Work::ToSequencer(reply) => {
                    let now = self.now;
                    let Some(process) = &mut self.process else {
                        continue;
                    };
                    let mut out = Vec::new();
                    for sequencer in process.sequencers.values_mut() {
                        sequencer.on_reply(now, reply.clone(), &mut out);
                    }
                    self.route_sequencer(out);
                }
                Work::ToCoordinator(reply) => {
                    let now = self.now;
                    let Some(process) = &mut self.process else {
                        continue;
                    };
                    let mut out = Vec::new();
                    process.coordinator.on_reply(now, reply, &mut out);
                    self.route_coordinator(out);
                }
            }
        }
    }

    // Runs one store operation to its end. Events of other operations are
    // kept for the replica.
    fn call(&mut self, op: StoreOp) -> Result<StoreReply, StoreError> {
        let now = self.now;
        match self.store.local().submit(op, now)? {
            Started::Ready(reply) => Ok(reply),
            Started::Pending(ticket) => {
                let mut result = None;
                for event in self.store.run() {
                    match event {
                        StoreEvent::Complete {
                            ticket: done,
                            result: r,
                        } if done == ticket => {
                            result = Some(r);
                        }
                        other => self.stray.push(other),
                    }
                }
                result.expect("a pending operation completes")
            }
        }
    }

    fn show_view(&mut self) {
        let view = self.view();
        let now = self.now;
        let Some(process) = &mut self.process else {
            return;
        };
        process.replica.on_view(Arc::clone(&view));
        // A sequencer exists for every current epoch this boot sequences.
        for shard in &view.shards {
            let Some(current) = shard.current() else {
                continue;
            };
            if current.sequencer == process.boot && !process.sequencers.contains_key(&current.key) {
                // Only the first boot of the cluster has no history to
                // account for. Later ones wait out a window.
                let ids = if self.boots == 1 {
                    IdReadiness::Ready
                } else {
                    IdReadiness::Incomplete
                };
                let sequencer = Sequencer::new(
                    current,
                    process.boot,
                    Arc::clone(&view),
                    Limits::default(),
                    ids,
                    now,
                );
                process.sequencers.insert(current.key, sequencer);
            }
        }
        let mut out = Vec::new();
        for sequencer in process.sequencers.values_mut() {
            sequencer.on_view(now, Arc::clone(&view), &mut out);
        }
        // A sequencer whose epoch is recovered, or gone from the view, has
        // nothing left to do.
        process.sequencers.retain(|key, _| {
            view.epoch(*key)
                .is_some_and(|epoch| epoch.phase != Phase::Recovered)
        });
        let mut recovery = Vec::new();
        process.coordinator.on_view(now, view, &mut recovery);
        self.route_sequencer(out);
        self.route_coordinator(recovery);
    }

    fn route_sequencer(&mut self, out: Vec<sequencer::Output>) {
        for output in out {
            match output {
                sequencer::Output::Send { request, .. } => {
                    if let Request::Store(store) = &request {
                        let (view, now_ms) = (self.view(), self.now_ms());
                        for record in &store.records {
                            let key = store.member.key;
                            hold(self.oracle.assigned(key, record, &view, now_ms));
                        }
                    }
                    self.work.push_back(Work::Request(request))
                }
                sequencer::Output::Ack { token, result } => {
                    let verdict = self
                        .oracle
                        .outcome(token, &result, &self.view(), self.now_ms());
                    hold(verdict);
                    self.acks.push((token, result));
                }
                sequencer::Output::Propose(command) => {
                    self.work.push_back(Work::Propose(vec![command]))
                }
                sequencer::Output::Reply { reply, .. } => {
                    self.work.push_back(Work::ToCoordinator(reply))
                }
                sequencer::Output::CatchUp { .. } => {}
            }
        }
    }

    fn route_coordinator(&mut self, out: Vec<coordinator::Output>) {
        for output in out {
            self.work.push_back(match output {
                coordinator::Output::Send { request, .. } => Work::Request(request),
                coordinator::Output::Propose(commands) => Work::Propose(commands),
            });
        }
    }

    // Delivers a request to this node, the only one there is.
    fn request(&mut self, request: Request) {
        let now = self.now;
        let Some(process) = &mut self.process else {
            return;
        };
        if let Request::Stop(stop) = &request {
            let mut out = Vec::new();
            let running = process
                .sequencers
                .values_mut()
                .find(|sequencer| sequencer.key() == stop.key);
            match running {
                Some(sequencer) => sequencer.on_stop(NODE, *stop, &mut out),
                None => {
                    if let Some(reply) = coordinator::exited(process.boot, stop) {
                        self.work.push_back(Work::ToCoordinator(reply));
                    }
                }
            }
            self.route_sequencer(out);
            return;
        }
        // The node asks itself, as a link to itself would carry it.
        let origin = Origin {
            peer: PeerId {
                node: NODE,
                boot: Some(process.boot.boot_slot),
            },
            class: request.class(),
            dialed: false,
            link: 0,
        };
        let mut out = Vec::new();
        process
            .replica
            .on_request(self.store.local(), now, origin, request, &mut out);
        self.pump(out);
    }

    // Completes store IO and carries the replica's replies onward.
    fn pump(&mut self, mut out: Vec<replica::Output>) {
        let now = self.now;
        let mut turns = 0..10;
        loop {
            assert!(turns.next().is_some(), "the store does not come to rest");
            let mut events = std::mem::take(&mut self.stray);
            events.extend(self.store.run());
            if events.is_empty() {
                break;
            }
            for event in events {
                if let Some(process) = &mut self.process {
                    process
                        .replica
                        .on_store_event(self.store.local(), now, event, &mut out);
                }
            }
        }
        for output in out {
            if let replica::Output::Reply { reply, .. } | replica::Output::Report { reply, .. } =
                output
            {
                self.work.push_back(match reply {
                    Reply::Store { .. } | Reply::Durable { .. } => Work::ToSequencer(reply),
                    other => Work::ToCoordinator(other),
                });
            }
        }
    }

    fn publish(&mut self, token: Token, queue_name: &str, msg_id: Option<&str>) {
        self.submit(token, queue_name, msg_id);
        self.settle();
    }

    // Hands a publish to its sequencer and delivers nothing of what follows:
    // the stores, their replies and the acknowledgement stay in flight.
    fn submit(&mut self, token: Token, queue_name: &str, msg_id: Option<&str>) {
        let view = self.view();
        let shard = shard_of(&queue(queue_name), view.cluster.shard_count);
        let publish = Publish {
            queue: queue(queue_name),
            msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
            headers: Bytes::new(),
            payload: Bytes::from(format!("payload-{token}")),
            expected_generation: None,
            min_dedup_ms: None,
        };
        self.oracle.invoke(token, shard, &publish);
        let now = self.now;
        let current = view.shard(shard).and_then(|shard| shard.current);
        let process = self.process.as_mut().expect("a running process");
        let mut out = Vec::new();
        match current.and_then(|key| process.sequencers.get_mut(&key)) {
            Some(sequencer) => sequencer.publish(now, WALL, token, publish, &mut out),
            None => out.push(sequencer::Output::Ack {
                token,
                result: Err(PublishError::ShardUnavailable),
            }),
        }
        self.route_sequencer(out);
    }

    // Has the store write what it holds, and tells nobody yet.
    fn flush_quietly(&mut self) {
        let flushed = self.call(StoreOp::Flush);
        assert_eq!(flushed, Ok(StoreReply::Done), "{}", self.store.name());
    }

    fn flush(&mut self) {
        let flushed = self.call(StoreOp::Flush);
        assert_eq!(flushed, Ok(StoreReply::Done), "{}", self.store.name());
        self.pump(Vec::new());
        self.settle();
    }

    // A graceful stop: report it, answer the seals that follow, then flush
    // and mark the store clean.
    fn stop(&mut self) {
        let boot = self.process.as_ref().expect("a running process").boot;
        self.work
            .push_back(Work::Propose(vec![Command::Down { incarnation: boot }]));
        self.settle();
        let stopped = self.call(StoreOp::Shutdown);
        assert_eq!(stopped, Ok(StoreReply::Done), "{}", self.store.name());
        self.process = None;
        self.stray.clear();
        self.store.reopen(self.shards, true);
    }

    // An operator declares one retained offset of a recovered epoch lost
    // for good, naming this node as the holder that is gone. `pick` chooses
    // among the offsets that qualify. Returns whether the registry took
    // it: an epoch that recovered without loss has no proof that its
    // sequencer stopped, and is refused.
    fn force_loss(&mut self, pick: u64) -> bool {
        let Some(holder) = self.process.as_ref().map(|process| process.boot) else {
            return false;
        };
        let view = self.view();
        let mut candidates = Vec::new();
        for epoch in view.shards.iter().flat_map(|shard| shard.epochs.iter()) {
            let Some(decision) = &epoch.decision else {
                continue;
            };
            if epoch.phase != Phase::Recovered || !epoch.stopped {
                continue;
            }
            for at in (1..=decision.end.get()).filter_map(Offset::new) {
                if !decision.losses.iter().any(|loss| loss.contains(at)) {
                    candidates.push((epoch.key, decision.version, at));
                }
            }
        }
        if candidates.is_empty() {
            return false;
        }
        let (key, version, at) = candidates[(pick % candidates.len() as u64) as usize];
        self.forced += 1;
        let mut request_id = [0; 16];
        request_id[..8].copy_from_slice(&self.forced.to_le_bytes());
        let command = Command::ForceEnd {
            request_id,
            by: ClientKey([9; 32]),
            key,
            expect: ExpectedState {
                phase: Phase::Recovered,
                version: Some(version),
            },
            range: OffsetRange::new(at, at),
            reviewed: None,
            gone: vec![holder],
            answers: Vec::new(),
            accept_loss: true,
            reason: "declared lost by the schedule".to_owned(),
        };
        let outcomes = self.apply(Some(holder), vec![command]);
        self.settle();
        matches!(outcomes[..], [Ok(Applied::ForceEnd { .. })])
    }

    // The process dies where it stands.
    fn crash(&mut self) {
        self.process = None;
        self.work.clear();
        self.stray.clear();
        self.store.reopen(self.shards, false);
    }

    fn pass(&mut self, ms: u64) {
        self.now = self.now + Duration::from_millis(ms);
        let now = self.now;
        if let Some(process) = &mut self.process {
            let mut out = Vec::new();
            for sequencer in process.sequencers.values_mut() {
                sequencer.on_timeout(now, &mut out);
            }
            let mut recovery = Vec::new();
            process.coordinator.on_timeout(now, &mut recovery);
            self.route_sequencer(out);
            self.route_coordinator(recovery);
        }
        // The store has timers of its own: it flushes on an interval and
        // marks an idle epoch quiesced.
        let registry_ms = self.view().time_ms;
        self.store.local().advance(now, registry_ms);
        self.pump(Vec::new());
        self.settle();
    }

    fn read(&mut self, queue_name: &str) -> Vec<String> {
        self.read_by(queue_name, 1_000)
    }

    // Reads `queue_name` from its oldest record in batches of at most
    // `step` items, each resuming from the watermark of the one before, as
    // a client does. The oracle judges the batches taken together.
    fn read_by(&mut self, queue_name: &str, step: u32) -> Vec<String> {
        let view = self.view();
        let name = queue(queue_name);
        let shard = view
            .shard(shard_of(&name, view.cluster.shard_count))
            .expect("shard");
        let committed = self
            .process
            .as_ref()
            .zip(shard.current)
            .and_then(|(process, current)| process.sequencers.get(&current))
            .map_or(Offset::ZERO, Sequencer::committed);
        // The store gives up on a read whose deadline has passed.
        let deadline = self.now + Duration::from_secs(5);
        let mut items = Vec::new();
        let mut start = ReadStart::Oldest;
        let (next_after, idle) = loop {
            let request = ReadRequest {
                queue: name.clone(),
                start,
                max_items: step,
                max_bytes: 1 << 20,
                wait_ms: 0,
            };
            let mut reader = Reader::new(request, &view, shard, committed).expect("valid read");
            let (batch, idle): (ReadBatch, bool) = loop {
                match reader.step(shard, committed, deadline) {
                    Step::Read(op) => match self.call(StoreOp::Read(op.clone())) {
                        Ok(StoreReply::Page(page)) => {
                            reader.on_page(shard, committed, &op, page);
                        }
                        Ok(other) => panic!("unexpected {other:?}"),
                        Err(error) => reader.on_error(error),
                    },
                    Step::Idle => break (reader.finish().expect("batch"), true),
                    Step::Done(result) => break (result.expect("batch"), false),
                }
            };
            let moved = !matches!(start, ReadStart::After(from) if from == batch.next_after);
            assert!(
                idle || moved || !batch.items.is_empty(),
                "a batch ended early with nothing and without moving"
            );
            items.extend(batch.items);
            if idle {
                break (batch.next_after, idle);
            }
            start = ReadStart::After(batch.next_after);
        };
        let batch = ReadBatch { items, next_after };
        // With every earlier epoch recovered, this node holds all that is
        // released, so a read that went idle must have delivered it all.
        // Short of that, the only copy of a proven record may be gone.
        let complete = idle && shard.unresolved().next().is_none();
        let began = Began::under(shard, ReadStart::Oldest);
        let verdict = self
            .oracle
            .read(shard, &name, began, committed, &batch, complete);
        hold(verdict);
        batch
            .items
            .iter()
            .map(|item| match item {
                ReadItem::Record(record) => {
                    let position = record.position();
                    format!("{}:{}", position.epoch(), position.offset())
                }
                ReadItem::Gap(gap) => {
                    format!(
                        "gap>{}",
                        &gap.next_after.to_string()[GenerationId::TEXT_LEN + 1..]
                    )
                }
            })
            .collect()
    }

    fn acked(&self) -> Vec<(Token, Acked)> {
        self.acks
            .iter()
            .map(|(token, result)| {
                (
                    *token,
                    result
                        .as_ref()
                        .map(|ack| {
                            (
                                ack.position.epoch().get(),
                                ack.position.offset().get(),
                                ack.duplicate,
                            )
                        })
                        .map_err(|error| *error),
                )
            })
            .collect()
    }

    // The registry accepted everything it was offered.
    fn assert_all_accepted(&self) {
        for (command, outcome) in &self.log {
            assert!(
                outcome.is_ok(),
                "{}: {outcome:?} for {command:?}",
                self.store.name()
            );
        }
    }

    fn phases(&self, queue_name: &str) -> Vec<(u32, Phase)> {
        let view = self.view();
        let shard = shard_of(&queue(queue_name), view.cluster.shard_count);
        view.shard(shard)
            .expect("shard")
            .epochs
            .iter()
            .map(|epoch| (epoch.key.epoch.get(), epoch.phase))
            .collect()
    }
}

fn proposed(rig: &Rig) -> Vec<&'static str> {
    rig.log
        .iter()
        .map(|(command, _)| match command {
            Command::Bootstrap(_) => "Bootstrap",
            Command::Boot { .. } => "Boot",
            Command::Down { .. } => "Down",
            Command::SealClean { .. } => "SealClean",
            Command::Decided { .. } => "Decided",
            Command::StopSequencer { .. } => "StopSequencer",
            Command::Recovered { .. } => "Recovered",
            _ => "other",
        })
        .collect()
}

// Both stores, fresh.
fn disks(shards: u32) -> [Disk; 2] {
    [
        Disk::Model(Box::new(ModelStore::new())),
        Disk::engine(shards),
    ]
}

#[test]
fn a_node_publishes_and_reads_through_the_real_registry() {
    for disk in disks(4) {
        let mut rig = Rig::init(4, disk);
        for token in 1..=3 {
            rig.publish(token, "orders", None);
        }
        rig.publish(4, "orders", Some("m4"));
        rig.publish(5, "orders", Some("m4"));
        assert_eq!(
            rig.acked(),
            [
                (1, Ok((1, 1, false))),
                (2, Ok((1, 2, false))),
                (3, Ok((1, 3, false))),
                (4, Ok((1, 4, false))),
                (5, Ok((1, 4, true))),
            ]
        );
        assert_eq!(rig.read("orders"), ["1:1", "1:2", "1:3", "1:4"]);
        assert_eq!(rig.read("invoices"), Vec::<String>::new());
        assert_eq!(proposed(&rig), ["Bootstrap", "Boot"]);
        rig.assert_all_accepted();
    }
}

#[test]
fn a_graceful_stop_seals_every_shard_clean_before_the_process_exits() {
    for disk in disks(4) {
        let mut rig = Rig::init(4, disk);
        for token in 1..=3 {
            rig.publish(token, "orders", None);
        }
        rig.stop();
        // The stopping process answered its own seals: every shard, the idle
        // ones included, was closed in one step each.
        assert_eq!(
            proposed(&rig),
            [
                "Bootstrap",
                "Boot",
                "Down",
                "SealClean",
                "SealClean",
                "SealClean",
                "SealClean"
            ]
        );
        rig.assert_all_accepted();
        assert_eq!(rig.phases("orders"), [(1, Phase::Recovered)]);

        rig.boot();
        assert_eq!(
            rig.phases("orders"),
            [(1, Phase::Recovered), (2, Phase::Open)]
        );
        rig.publish(4, "orders", None);
        assert_eq!(rig.acked().last(), Some(&(4, Ok((2, 1, false)))));
        assert_eq!(rig.read("orders"), ["1:1", "1:2", "1:3", "2:1"]);
        rig.assert_all_accepted();
    }
}

#[test]
fn an_unclean_restart_ends_in_a_loss_gap_the_registry_accepted() {
    for disk in disks(4) {
        let mut rig = Rig::init(4, disk);
        rig.publish(1, "orders", None);
        rig.publish(2, "orders", None);
        rig.flush();
        // Acknowledged from memory and never flushed.
        rig.publish(3, "orders", None);
        assert_eq!(rig.acked().len(), 3);
        rig.crash();

        rig.boot();
        let since_boot: Vec<&str> = proposed(&rig).into_iter().skip(2).collect();
        // The busy shard needed a decision, proof that the old process is gone
        // and a verified copy. The three idle shards closed clean.
        let count = |name: &str| since_boot.iter().filter(|c| **c == name).count();
        assert_eq!(since_boot[0], "Boot");
        assert_eq!(count("SealClean"), 3, "{since_boot:?}");
        assert_eq!(count("Decided"), 1, "{since_boot:?}");
        assert_eq!(count("StopSequencer"), 1, "{since_boot:?}");
        assert_eq!(count("Recovered"), 1, "{since_boot:?}");
        rig.assert_all_accepted();
        assert_eq!(
            rig.phases("orders"),
            [(1, Phase::Recovered), (2, Phase::Open)]
        );

        // The surviving records, the gap, and nothing invented.
        assert_eq!(rig.read("orders"), ["1:1", "1:2", "gap>1:end"]);
        rig.publish(4, "orders", None);
        assert_eq!(rig.acked().last(), Some(&(4, Ok((2, 1, false)))));
        assert_eq!(rig.read("orders"), ["1:1", "1:2", "gap>1:end", "2:1"]);

        // After a loss, message IDs wait a full window on the local clock.
        rig.publish(5, "orders", Some("m5"));
        assert_eq!(
            rig.acked().last(),
            Some(&(5, Err(PublishError::IdNotReady)))
        );
        rig.pass(119_999);
        rig.publish(6, "orders", Some("m5"));
        assert_eq!(
            rig.acked().last(),
            Some(&(6, Err(PublishError::IdNotReady)))
        );
        rig.pass(1);
        rig.publish(7, "orders", Some("m5"));
        assert_eq!(rig.acked().last(), Some(&(7, Ok((2, 2, false)))));
    }
}

#[test]
fn a_process_that_dies_after_reporting_down_is_recovered_as_dirty() {
    for disk in disks(2) {
        let mut rig = Rig::init(2, disk);
        rig.publish(1, "orders", None);
        rig.flush();
        // The stop is reported, and the process dies before it answers a seal.
        let boot = rig.process.as_ref().expect("running").boot;
        rig.apply(Some(boot), vec![Command::Down { incarnation: boot }]);
        rig.crash();

        rig.boot();
        rig.assert_all_accepted();
        assert_eq!(
            rig.phases("orders"),
            [(1, Phase::Recovered), (2, Phase::Open)]
        );
        // Everything it stored was flushed, but no marker proves that nothing
        // else was accepted: the epoch stayed open, so its tail is uncertain
        // and reported as such.
        assert_eq!(rig.read("orders"), ["1:1", "gap>1:end"]);
    }
}

// What a cluster had not ended when it was lost is ended by the boots of the
// generation that goes on with it.
#[test]
fn an_epoch_of_the_generation_before_is_recovered_in_the_next_one() {
    for disk in disks(2) {
        let mut rig = Rig::init(2, disk);
        rig.publish(1, "orders", None);
        rig.publish(2, "orders", None);
        rig.flush();
        rig.publish(3, "orders", None);
        let first = rig.process.as_ref().expect("running").boot;
        rig.crash();
        let before = rig.log.len();
        rig.registry.begin_generation(NEXT);

        rig.boot();
        let second = rig.process.as_ref().expect("running").boot;
        assert_eq!((first.generation, second.generation), (GENERATION, NEXT));
        rig.assert_all_accepted();
        let count = |name| {
            proposed(&rig)[before..]
                .iter()
                .filter(|c| **c == name)
                .count()
        };
        // No epoch ends in one step, also not the one of the other shard, in
        // which nothing was: there is always something to be declared lost.
        assert_eq!((count("SealClean"), count("Decided")), (0, 2));
        // The recovery of the cluster says that the old sequencers stopped.
        assert_eq!((count("StopSequencer"), count("Recovered")), (0, 2));
        // Each generation counts its epochs from the start.
        assert_eq!(
            rig.phases("orders"),
            [(1, Phase::Recovered), (1, Phase::Open)]
        );
        let view = rig.view();
        let shard = view.shard(shard_of(&queue("orders"), 2)).expect("a shard");
        let ended = &shard.epochs[0];
        assert_eq!(ended.key.generation, GENERATION);
        let decision = ended.decision.as_ref().expect("an end");
        // Two records were flushed, and with them that the first of the two
        // was committed. The only member is there and has both, and nobody
        // can have ended the epoch without it.
        assert_eq!(decision.end, Offset::new(2).expect("offset"));
        let key = shard.current.expect("an open epoch");
        assert_eq!(key.generation, NEXT);

        // The clock is behind where it was, and nothing of the epoch before
        // was marked.
        let release = Release {
            commit: CommitReport {
                key,
                sequencer: second,
                committed: Offset::ZERO,
            },
            newest_ms: 1,
        };
        let commits = vec![release];
        rig.apply(Some(second), vec![Command::Released { commits }]);
        let view = rig.view();
        let marks = &view.shard(key.shard).expect("a shard").marks;
        assert_eq!(
            marks.iter().map(|m| m.newest_ms).collect::<Vec<_>>(),
            [WALL]
        );
    }
}

// A small generator. The same seed replays the same run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len() as u64) as usize]
    }
}

// Says how to replay a run that failed.
struct Witness {
    seed: u64,
    store: &'static str,
    trace: Vec<String>,
}

impl Drop for Witness {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "random schedule failed on the {} store with seed {:#x} after:\n  {}",
                self.store,
                self.seed,
                self.trace.join("\n  ")
            );
        }
    }
}

// What one random run exercised.
#[derive(Debug, Default)]
struct Coverage {
    acked: usize,
    duplicates: usize,
    ids_appended: usize,
    restarts: usize,
    epochs_with_loss: usize,
    epochs_recovered: usize,
    gaps_read: usize,
    // Reads made in several batches, each resumed from a watermark.
    resumed_reads: usize,
    // Messages and proposals that were in flight when a process died.
    dropped_in_flight: usize,
    // Losses an operator declared in a recovered epoch.
    losses_forced: usize,
}

const QUEUES: [&str; 3] = ["orders", "invoices", "audit"];
const IDS: [&str; 4] = ["a", "b", "c", "d"];

// One seeded schedule against one store. The oracle judges every step;
// nothing here knows what the outcome of a step should be.
fn random_run(seed: u64, steps: u32, store: Disk) -> Coverage {
    let mut witness = Witness {
        seed,
        store: store.name(),
        trace: Vec::new(),
    };
    let mut rng = Rng(seed | 1);
    let mut rig = Rig::init(2, store);
    let mut coverage = Coverage::default();
    let mut token = 0;
    for _ in 0..steps {
        match rng.below(100) {
            0..=33 => {
                token += 1;
                let queue_name = rng.pick(&QUEUES);
                witness.trace.push(format!("publish {token} {queue_name}"));
                rig.publish(token, queue_name, None);
            }
            34..=51 => {
                token += 1;
                let (queue_name, id) = (rng.pick(&QUEUES), rng.pick(&IDS));
                witness
                    .trace
                    .push(format!("publish {token} {queue_name} id {id}"));
                rig.publish(token, queue_name, Some(id));
            }
            // A publish whose stores, replies and acknowledgement stay in
            // flight until something else moves them, or a crash drops
            // them.
            52..=54 => {
                token += 1;
                let queue_name = rng.pick(&QUEUES);
                let id = (rng.below(2) == 0).then(|| rng.pick(&IDS));
                let label = id.map_or(String::new(), |id| format!(" id {id}"));
                witness
                    .trace
                    .push(format!("publish {token} {queue_name}{label}, held"));
                rig.submit(token, queue_name, id);
            }
            // The process dies with a publish part of the way through: the
            // record may be nowhere, in memory, or on disk with no reply.
            55..=57 => {
                token += 1;
                let queue_name = rng.pick(&QUEUES);
                let id = (rng.below(2) == 0).then(|| rng.pick(&IDS));
                let label = id.map_or(String::new(), |id| format!(" id {id}"));
                let pieces = rng.below(4) as usize;
                let flushed = rng.below(3) == 0;
                witness.trace.push(format!(
                    "publish {token} {queue_name}{label}, deliver {pieces}, flush {flushed}, crash, boot"
                ));
                rig.submit(token, queue_name, id);
                rig.run_work(pieces);
                if flushed {
                    rig.flush_quietly();
                }
                coverage.dropped_in_flight += rig.work.len();
                rig.crash();
                rig.boot();
                coverage.restarts += 1;
            }
            58..=61 => {
                let pieces = 1 + rng.below(4) as usize;
                witness.trace.push(format!("deliver {pieces}"));
                rig.run_work(pieces);
            }
            62..=69 => {
                witness.trace.push("flush".to_owned());
                rig.flush();
            }
            70..=72 => {
                witness.trace.push("flush, quietly".to_owned());
                rig.flush_quietly();
            }
            73..=78 => {
                let ms = 1 + rng.below(600);
                witness.trace.push(format!("pass {ms} ms"));
                rig.pass(ms);
            }
            // An operator gives up one record of history that survived.
            79..=80 => {
                let pick = rng.next();
                let taken = rig.force_loss(pick);
                witness
                    .trace
                    .push(format!("declare a loss, pick {pick}: taken {taken}"));
                coverage.losses_forced += usize::from(taken);
            }
            // Long enough for a deduplication window to run out.
            81..=84 => {
                witness.trace.push("pass 125 s".to_owned());
                rig.pass(125_000);
            }
            85..=89 => {
                let queue_name = rng.pick(&QUEUES);
                witness.trace.push(format!("read {queue_name}"));
                let read = rig.read(queue_name);
                coverage.gaps_read += read.iter().filter(|item| item.starts_with("gap")).count();
            }
            // The same read as a client with a small batch size makes it.
            90..=92 => {
                let queue_name = rng.pick(&QUEUES);
                let step = 1 + rng.below(3) as u32;
                witness.trace.push(format!("read {queue_name} by {step}"));
                let read = rig.read_by(queue_name, step);
                coverage.gaps_read += read.iter().filter(|item| item.starts_with("gap")).count();
                coverage.resumed_reads += 1;
            }
            93..=95 => {
                witness.trace.push("stop and boot".to_owned());
                rig.stop();
                rig.boot();
                coverage.restarts += 1;
            }
            _ => {
                let ms = rng.below(2_000);
                witness.trace.push(format!("crash, {ms} ms, boot"));
                coverage.dropped_in_flight += rig.work.len();
                rig.crash();
                rig.now = rig.now + Duration::from_millis(ms);
                rig.boot();
                coverage.restarts += 1;
            }
        }
    }
    // Let recovery finish, then read everything that is released.
    witness.trace.push("drain".to_owned());
    for _ in 0..4 {
        rig.pass(1_000);
    }
    for queue_name in QUEUES {
        let read = rig.read(queue_name);
        coverage.gaps_read += read.iter().filter(|item| item.starts_with("gap")).count();
    }
    let view = rig.view();
    for epoch in view.shards.iter().flat_map(|shard| shard.epochs.iter()) {
        let lossy = epoch
            .decision
            .as_ref()
            .is_some_and(|decision| !decision.losses.is_empty());
        coverage.epochs_with_loss += usize::from(lossy);
        coverage.epochs_recovered += usize::from(epoch.phase == Phase::Recovered);
        assert!(
            shard_settled(epoch.phase),
            "an epoch is still {:?} after the drain",
            epoch.phase
        );
    }
    for (_, result) in &rig.acks {
        if let Ok(ack) = result {
            coverage.acked += 1;
            coverage.duplicates += usize::from(ack.duplicate);
        }
    }
    let with_id = |token: &Token| {
        witness.trace.iter().any(|line| {
            line.strip_prefix(&format!("publish {token} "))
                .is_some_and(|rest| rest.contains(" id "))
        })
    };
    coverage.ids_appended = rig
        .acks
        .iter()
        .filter(|(token, result)| matches!(result, Ok(ack) if !ack.duplicate) && with_id(token))
        .count();
    coverage
}

// After the drain every superseded epoch must have been recovered.
fn shard_settled(phase: Phase) -> bool {
    matches!(phase, Phase::Open | Phase::Recovered)
}

// How many of the schedules that failed are named in the end.
const MAX_NAMED: usize = 100;

// Calls `one` for each of these runs, also after one that fails. Returns those
// that did.
fn run_all(runs: impl IntoIterator<Item = u64>, mut one: impl FnMut(u64)) -> Vec<u64> {
    let mut failed = Vec::new();
    for run in runs {
        // What one that fails has counted by then is not judged any more, since
        // the test fails in the end.
        if catch_unwind(AssertUnwindSafe(|| one(run))).is_err() {
            eprintln!("AUTOBUS_RANDOM_FROM={run} AUTOBUS_RANDOM_RUNS=1");
            failed.push(run);
        }
    }
    failed
}

#[test]
fn a_schedule_that_fails_keeps_no_other_from_running() {
    let mut ran = Vec::new();
    let failed = run_all(10..16, |run| {
        ran.push(run);
        assert!(![11, 12, 15].contains(&run), "this one fails");
    });
    assert_eq!(failed, [11, 12, 15]);
    assert_eq!(ran, [10, 11, 12, 13, 14, 15]);
}

// `AUTOBUS_RANDOM_RUNS` asks for a longer soak than the default, which is
// sized to keep the ordinary test run short.
fn random_runs(runs: u64, steps: u32, store: impl Fn() -> Disk) -> Coverage {
    let runs = std::env::var("AUTOBUS_RANDOM_RUNS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(runs);
    // The first of them, so that a soak can go where none has been.
    let first: u64 = std::env::var("AUTOBUS_RANDOM_FROM")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1);
    let mut total = Coverage::default();
    let failed = run_all(first..first + runs, |run| {
        let seed = 0x9e37_79b9_7f4a_7c15_u64.wrapping_mul(run);
        let one = random_run(seed, steps, store());
        total.acked += one.acked;
        total.duplicates += one.duplicates;
        total.ids_appended += one.ids_appended;
        total.restarts += one.restarts;
        total.epochs_with_loss += one.epochs_with_loss;
        total.epochs_recovered += one.epochs_recovered;
        total.gaps_read += one.gaps_read;
        total.resumed_reads += one.resumed_reads;
        total.dropped_in_flight += one.dropped_in_flight;
        total.losses_forced += one.losses_forced;
    });
    let named = &failed[..failed.len().min(MAX_NAMED)];
    assert!(
        failed.is_empty(),
        "{} of {runs} schedules failed. AUTOBUS_RANDOM_RUNS=1 runs one of them again, with \
         AUTOBUS_RANDOM_FROM as one of {named:?}",
        failed.len()
    );
    total
}

// A schedule that exercised nothing would pass any oracle.
fn assert_exercised(coverage: &Coverage) {
    assert!(coverage.acked > 1_000, "{coverage:?}");
    assert!(coverage.duplicates > 20, "{coverage:?}");
    assert!(coverage.ids_appended > 50, "{coverage:?}");
    assert!(coverage.restarts > 100, "{coverage:?}");
    assert!(coverage.epochs_with_loss > 20, "{coverage:?}");
    assert!(coverage.epochs_recovered > 200, "{coverage:?}");
    assert!(coverage.gaps_read > 20, "{coverage:?}");
    assert!(coverage.resumed_reads > 20, "{coverage:?}");
    assert!(coverage.dropped_in_flight > 20, "{coverage:?}");
    assert!(coverage.losses_forced > 20, "{coverage:?}");
}

#[test]
fn random_schedules_hold_on_the_model_store() {
    let coverage = random_runs(120, 120, || Disk::Model(Box::new(ModelStore::new())));
    assert_exercised(&coverage);
}

#[test]
fn random_schedules_hold_on_the_storage_engine() {
    let coverage = random_runs(40, 120, || Disk::engine(2));
    assert_exercised(&coverage);
}
