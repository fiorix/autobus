//! One node end to end with the real registry: every proposal the state
//! machines make is applied by the registry, and every view they see is
//! one it produced. Each scenario runs twice, on the model store and on
//! the storage engine over its in-memory disk.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClientKey, ClusterId, GenerationId, Incarnation, NodeId, NodeKey, Offset, Roles, ShardId,
};
use autobus_core::ingress::{
    Publish, PublishAck, PublishError, ReadBatch, ReadItem, ReadRequest, ReadStart,
};
use autobus_core::registry::{
    Applied, Bootstrap, Command, Outcome, Phase, Proposal, RegistryView, Settings,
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

use crate::reader::{Reader, Step};
use crate::replica::{self, Replica};
use crate::sequencer::{self, IdReadiness, Limits, Sequencer, Token};

const GENERATION: GenerationId = GenerationId([0x47; 16]);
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
    sequencers: BTreeMap<ShardId, Sequencer>,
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
}

enum Work {
    Propose(Vec<Command>),
    Request(Request),
    ToSequencer(Reply),
    ToCoordinator(Reply),
    Verify(
        autobus_core::id::EpochKey,
        autobus_core::id::Slot,
        autobus_core::range::OffsetRange,
    ),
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
            from,
            commands: commands.clone(),
        };
        let slot = self.registry.next_slot();
        let entry = self.registry.apply(slot, &proposal).expect("in order");
        self.log
            .extend(commands.into_iter().zip(entry.outcomes.iter().cloned()));
        entry.outcomes
    }

    // Starts a process: a boot in the registry, a journal generation in the
    // store, and fresh machines.
    fn boot(&mut self) {
        assert!(self.process.is_none(), "one process at a time");
        self.boots += 1;
        let expected_prev = self.view().nodes[&NODE].boot;
        let outcomes = self.apply(
            None,
            vec![Command::Boot {
                generation: GENERATION,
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
        loop {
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
                Work::Verify(key, decided_at, range) => {
                    let now = self.now;
                    let result = self.call(StoreOp::Verify {
                        key,
                        decided_at,
                        range,
                    });
                    let mut out = Vec::new();
                    if let Some(process) = &mut self.process {
                        match result {
                            Ok(StoreReply::Verified(receipt)) => {
                                process.coordinator.on_verified(now, receipt, &mut out);
                            }
                            _ => process.coordinator.on_verify_failed(key, range),
                        }
                    }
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
            if current.sequencer == process.boot && !process.sequencers.contains_key(&shard.shard) {
                // Only the first boot of the cluster has no history to
                // account for. Later ones wait out a window.
                let ids = if self.boots == 1 {
                    IdReadiness::Ready
                } else {
                    IdReadiness::WaitUntil(now + Duration::from_millis(current.dedup_window_ms))
                };
                let sequencer = Sequencer::new(
                    current,
                    process.boot,
                    Arc::clone(&view),
                    Limits::default(),
                    ids,
                    now,
                );
                process.sequencers.insert(shard.shard, sequencer);
            }
        }
        let mut out = Vec::new();
        for sequencer in process.sequencers.values_mut() {
            sequencer.on_view(now, Arc::clone(&view), &mut out);
        }
        let mut recovery = Vec::new();
        process.coordinator.on_view(now, view, &mut recovery);
        self.route_sequencer(out);
        self.route_coordinator(recovery);
    }

    fn route_sequencer(&mut self, out: Vec<sequencer::Output>) {
        for output in out {
            match output {
                sequencer::Output::Send { request, .. } => {
                    self.work.push_back(Work::Request(request))
                }
                sequencer::Output::Ack { token, result } => self.acks.push((token, result)),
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
                coordinator::Output::Verify {
                    key,
                    decided_at,
                    range,
                } => Work::Verify(key, decided_at, range),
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
        let mut out = Vec::new();
        process
            .replica
            .on_request(self.store.local(), now, NODE, request, &mut out);
        self.pump(out);
    }

    // Completes store IO and carries the replica's replies onward.
    fn pump(&mut self, mut out: Vec<replica::Output>) {
        let now = self.now;
        loop {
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
            if let replica::Output::Send { reply, .. } = output {
                self.work.push_back(match reply {
                    Reply::Store { .. } | Reply::Durable { .. } => Work::ToSequencer(reply),
                    other => Work::ToCoordinator(other),
                });
            }
        }
    }

    fn publish(&mut self, token: Token, queue_name: &str, msg_id: Option<&str>) {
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
        let now = self.now;
        let process = self.process.as_mut().expect("a running process");
        let mut out = Vec::new();
        match process.sequencers.get_mut(&shard) {
            Some(sequencer) => sequencer.publish(now, WALL, token, publish, &mut out),
            None => out.push(sequencer::Output::Ack {
                token,
                result: Err(PublishError::ShardUnavailable),
            }),
        }
        self.route_sequencer(out);
        self.settle();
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
        self.settle();
    }

    fn read(&mut self, queue_name: &str) -> Vec<String> {
        let view = self.view();
        let name = queue(queue_name);
        let shard = view
            .shard(shard_of(&name, view.cluster.shard_count))
            .expect("shard");
        let committed = self
            .process
            .as_ref()
            .and_then(|p| p.sequencers.get(&shard.shard))
            .filter(|sequencer| shard.current == Some(sequencer.key()))
            .map_or(Offset::ZERO, Sequencer::committed);
        let request = ReadRequest {
            queue: name,
            start: ReadStart::Oldest,
            max_items: 1_000,
            max_bytes: 1 << 20,
            wait_ms: 0,
        };
        let mut reader = Reader::new(request, &view, shard, committed).expect("valid read");
        let batch: ReadBatch = loop {
            match reader.step(shard, committed, MonoTime::ZERO) {
                Step::Read(op) => match self.call(StoreOp::Read(op.clone())) {
                    Ok(StoreReply::Page(page)) => reader.on_page(&op, page),
                    Ok(other) => panic!("unexpected {other:?}"),
                    Err(error) => reader.on_error(error),
                },
                Step::Idle => break reader.finish().expect("batch"),
                Step::Done(result) => break result.expect("batch"),
            }
        };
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
            Command::Tick { .. } => "Tick",
            Command::Boot { .. } => "Boot",
            Command::Down { .. } => "Down",
            Command::Reseat { .. } => "Reseat",
            Command::Fenced { .. } => "Fenced",
            Command::SealClean { .. } => "SealClean",
            Command::Decided { .. } => "Decided",
            Command::AdvanceProven { .. } => "AdvanceProven",
            Command::StopSequencer { .. } => "StopSequencer",
            Command::Recovered { .. } => "Recovered",
            Command::ForceEnd { .. } => "ForceEnd",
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
