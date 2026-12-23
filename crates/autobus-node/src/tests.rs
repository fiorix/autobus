//! The node on the registry state machine and the storage engine over its
//! in-memory disk.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{
    ClientKey, ClusterId, GenerationId, Incarnation, NodeId, NodeKey, Permissions, Roles,
};
use autobus_core::ingress::{Publish, PublishError, ReadBatch, ReadItem, ReadRequest, ReadStart};
use autobus_core::queue::QueueName;
use autobus_core::registry::{
    Applied, Bootstrap, Command, Outcome, Phase, Proposal, RegistryClient, RegistryEvent,
    RegistryView, RequestId, Settings,
};
use autobus_core::store::{LocalStore, Started, Startup, StoreError, StoreEvent, StoreOp};
use autobus_core::time::MonoTime;
use autobus_registry::{Registry, SCHEMA_VERSION};
use autobus_shard::sequencer::Limits;
use autobus_storage::{Memory, Store, Worker};
use bytes::Bytes;

use crate::{Config, Core, Status};

const GENERATION: GenerationId = GenerationId([0x47; 16]);
const NODE: NodeId = NodeId(1);
const ADMIN: ClientKey = ClientKey([9; 32]);
const SHARDS: u32 = 4;

// What outlives a process: the registry's state and everything it applied.
#[derive(Default)]
struct Durable {
    registry: Registry,
    log: Vec<(Command, Outcome)>,
}

// A registry handle that applies each submission at once, as a single
// voter without a log would.
struct Handle {
    durable: Rc<RefCell<Durable>>,
    events: VecDeque<RegistryEvent>,
    requests: u64,
    boot: Option<Incarnation>,
}

impl RegistryClient for Handle {
    fn view(&self) -> Arc<RegistryView> {
        self.durable.borrow().registry.view().expect("bootstrapped")
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        self.requests += 1;
        let request = RequestId(self.requests);
        let booting = matches!(commands[..], [Command::Boot { .. }]);
        let proposal = Proposal {
            version: SCHEMA_VERSION,
            from: if booting { None } else { self.boot },
            commands: commands.clone(),
        };
        let mut durable = self.durable.borrow_mut();
        let slot = durable.registry.next_slot();
        let entry = durable.registry.apply(slot, &proposal).expect("in order");
        if let [Ok(Applied::Boot { incarnation })] = entry.outcomes[..] {
            self.boot = Some(incarnation);
        }
        durable
            .log
            .extend(commands.into_iter().zip(entry.outcomes.iter().cloned()));
        self.events.push_back(RegistryEvent::Applied {
            view: durable.registry.view().expect("bootstrapped"),
            changed: entry.changed,
        });
        self.events.push_back(RegistryEvent::Completed {
            request,
            slot,
            outcomes: entry.outcomes,
        });
        request
    }

    fn read_barrier(&mut self, _now: MonoTime) -> RequestId {
        self.requests += 1;
        RequestId(self.requests)
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        self.events.pop_front()
    }
}

// The engine with its workers run whenever it has nothing to report, so
// IO completes as soon as it is asked for. The second field is an event a
// test has the store report next.
struct Stepped(Store, Option<StoreEvent>);

impl LocalStore for Stepped {
    fn startup(&self) -> &Startup {
        self.0.startup()
    }

    fn submit(&mut self, op: StoreOp, now: MonoTime) -> Result<Started, StoreError> {
        self.0.submit(op, now)
    }

    fn poll(&mut self) -> Option<StoreEvent> {
        if let Some(event) = self.1.take() {
            return Some(event);
        }
        loop {
            if let Some(event) = self.0.poll() {
                return Some(event);
            }
            let stepped = self.0.step(Worker::Flusher)
                || self.0.step(Worker::Cold(0))
                || self.0.step(Worker::Cold(1));
            if !stepped {
                return None;
            }
        }
    }

    fn advance(&mut self, now: MonoTime, registry_ms: u64) {
        self.0.advance(now, registry_ms);
    }
}

fn storage_config() -> autobus_storage::Config {
    autobus_storage::Config {
        shards: SHARDS,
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

// One machine: a disk, a registry and at most one running process.
struct Machine {
    disk: Memory,
    durable: Rc<RefCell<Durable>>,
    core: Option<Core<Stepped, Handle>>,
    starts: u8,
    now: MonoTime,
}

impl Machine {
    // A new cluster of one node, initialised and started once.
    fn init() -> Self {
        let durable = Rc::new(RefCell::new(Durable::default()));
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([0xc1; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count: SHARDS,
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
            admin_key: ADMIN,
        };
        let proposal = Proposal {
            version: SCHEMA_VERSION,
            from: None,
            commands: vec![Command::Bootstrap(Box::new(bootstrap))],
        };
        let entry = durable
            .borrow_mut()
            .registry
            .apply(autobus_core::id::Slot(0), &proposal)
            .expect("in order");
        assert!(entry.outcomes[0].is_ok(), "{:?}", entry.outcomes);
        let mut machine = Self {
            disk: Memory::default(),
            durable,
            core: None,
            starts: 0,
            now: MonoTime::ZERO,
        };
        machine.start();
        machine
    }

    fn start(&mut self) {
        assert!(self.core.is_none(), "one process at a time");
        self.starts += 1;
        let store = Stepped(self.disk.open(storage_config()).expect("opens"), None);
        let handle = Handle {
            durable: Rc::clone(&self.durable),
            events: VecDeque::new(),
            requests: 0,
            boot: None,
        };
        let config = Config {
            node: NODE,
            nonce: [self.starts; 16],
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
            limits: Limits::default(),
            admission_budget_ms: 100,
        };
        self.core = Some(Core::new(config, store, handle, self.now));
        self.poll();
    }

    fn core(&mut self) -> &mut Core<Stepped, Handle> {
        self.core.as_mut().expect("a running process")
    }

    fn poll(&mut self) {
        let now = self.now;
        self.core().poll(now, 1_800_000_000_000);
    }

    fn pass(&mut self, ms: u64) {
        self.now = self.now + Duration::from_millis(ms);
        self.poll();
    }

    // A graceful stop, to the end.
    fn stop(&mut self) {
        self.core().stop();
        self.poll();
        assert_eq!(self.core().status(), Status::Stopped);
        drop(self.core.take().expect("running").into_store());
    }

    // The process dies and the disk loses what was not synced.
    fn crash(&mut self) {
        drop(self.core.take().expect("running").into_store());
        self.disk.crash();
    }

    fn publish(
        &mut self,
        token: u64,
        queue: &str,
        msg_id: Option<&str>,
    ) -> Result<(u32, u64, bool), PublishError> {
        self.core().publish(
            token,
            Publish {
                queue: QueueName::new(queue).expect("valid"),
                msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
                headers: Bytes::new(),
                payload: Bytes::from(format!("payload-{token}")),
                expected_generation: None,
                min_dedup_ms: None,
            },
        );
        self.poll();
        let acks = self.core().take_acks();
        let [(acked, result)] = &acks[..] else {
            panic!("expected one outcome for {token}, got {acks:?}");
        };
        assert_eq!(*acked, token);
        result
            .as_ref()
            .map(|ack| {
                (
                    ack.position.epoch().get(),
                    ack.position.offset().get(),
                    ack.duplicate,
                )
            })
            .map_err(|error| *error)
    }

    fn flush(&mut self) {
        let now = self.now;
        self.core()
            .store_mut()
            .submit(StoreOp::Flush, now)
            .expect("flush accepted");
        self.poll();
    }

    fn read(&mut self, queue: &str, wait_ms: u64) -> Option<ReadBatch> {
        self.core().read(
            7,
            ReadRequest {
                queue: QueueName::new(queue).expect("valid"),
                start: ReadStart::Oldest,
                max_items: 1_000,
                max_bytes: 1 << 20,
                wait_ms,
            },
        );
        self.poll();
        self.finished()
    }

    fn finished(&mut self) -> Option<ReadBatch> {
        let mut reads = self.core().take_reads();
        assert!(reads.len() <= 1, "{reads:?}");
        reads.pop().map(|(_, result)| result.expect("batch"))
    }

    fn commands(&self) -> Vec<&'static str> {
        self.durable
            .borrow()
            .log
            .iter()
            .map(|(command, outcome)| {
                assert!(outcome.is_ok(), "{outcome:?} for {command:?}");
                match command {
                    Command::Tick { .. } => "Tick",
                    Command::Boot { .. } => "Boot",
                    Command::Down { .. } => "Down",
                    Command::SealClean { .. } => "SealClean",
                    Command::Decided { .. } => "Decided",
                    Command::StopSequencer { .. } => "StopSequencer",
                    Command::Recovered { .. } => "Recovered",
                    _ => "other",
                }
            })
            .collect()
    }
}

fn delivered(batch: &ReadBatch) -> Vec<String> {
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

#[test]
fn a_node_boots_publishes_and_reads() {
    let mut machine = Machine::init();
    assert_eq!(machine.core().status(), Status::Running);
    assert!(machine.core().is_ready());
    assert_eq!(machine.core().permissions(&ADMIN), Permissions::ALL);
    assert_eq!(
        machine.core().permissions(&ClientKey([0; 32])),
        Permissions::NONE
    );

    assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
    assert_eq!(machine.publish(2, "orders", Some("m2")), Ok((1, 2, false)));
    assert_eq!(machine.publish(3, "orders", Some("m2")), Ok((1, 2, true)));
    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "1:2"]);
    assert_eq!(
        delivered(&machine.read("invoices", 0).expect("a batch")),
        Vec::<String>::new()
    );

    let queue = QueueName::new("orders").expect("valid");
    let info = machine.core().publish_info(&queue).expect("info");
    assert_eq!(info.generation, GENERATION);
    assert_eq!(info.epoch.map(|epoch| epoch.get()), Some(1));
    assert!(info.ready && info.id_ready);
    assert_eq!(info.dedup_window_ms, 120_000);
    assert_eq!(machine.commands(), ["Boot"]);
}

#[test]
fn registry_time_follows_the_local_clock_one_tick_per_base() {
    let mut machine = Machine::init();
    assert_eq!(machine.core().view().time_ms, 0);
    machine.pass(999);
    assert_eq!(machine.core().view().time_ms, 0);
    machine.pass(1);
    assert_eq!(machine.core().view().time_ms, 1_000);
    // Polling again without time passing proposes nothing more.
    machine.poll();
    machine.pass(2_500);
    assert_eq!(machine.core().view().time_ms, 3_500);
    assert_eq!(machine.commands(), ["Boot", "Tick", "Tick"]);
    assert_eq!(
        machine.core().next_deadline(),
        Some(MonoTime::from_millis(4_500))
    );
}

#[test]
fn a_graceful_stop_and_restart_loses_nothing() {
    let mut machine = Machine::init();
    for token in 1..=3 {
        machine
            .publish(token, "orders", None)
            .expect("acknowledged");
    }
    machine.stop();
    // One clean handoff per shard, the idle ones included.
    assert_eq!(
        machine.commands(),
        [
            "Boot",
            "Down",
            "SealClean",
            "SealClean",
            "SealClean",
            "SealClean"
        ]
    );

    machine.start();
    assert_eq!(machine.core().status(), Status::Running);
    assert_eq!(machine.publish(4, "orders", None), Ok((2, 1, false)));
    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "1:2", "1:3", "2:1"]);
    assert_eq!(machine.commands().len(), 7, "{:?}", machine.commands());
}

#[test]
fn an_unclean_restart_reports_what_was_lost() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.publish(2, "orders", None).expect("acknowledged");
    machine.flush();
    // Acknowledged from memory, never flushed.
    machine.publish(3, "orders", None).expect("acknowledged");
    machine.crash();

    machine.start();
    assert_eq!(machine.core().status(), Status::Running);
    let commands = machine.commands();
    let count = |name: &str| commands.iter().filter(|c| **c == name).count();
    assert_eq!(count("SealClean"), 3, "{commands:?}");
    assert_eq!(count("Decided"), 1, "{commands:?}");
    assert_eq!(count("StopSequencer"), 1, "{commands:?}");
    assert_eq!(count("Recovered"), 1, "{commands:?}");
    let view = Arc::clone(machine.core().view());
    for shard in &view.shards {
        let phases: Vec<Phase> = shard.epochs.iter().map(|epoch| epoch.phase).collect();
        assert_eq!(phases, [Phase::Recovered, Phase::Open]);
    }

    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "1:2", "gap>1:end"]);
    assert_eq!(machine.publish(4, "orders", None), Ok((2, 1, false)));
    // Message IDs wait a full window after the loss.
    assert_eq!(
        machine.publish(5, "orders", Some("m5")),
        Err(PublishError::IdNotReady)
    );
    let queue = QueueName::new("orders").expect("valid");
    assert!(!machine.core().publish_info(&queue).expect("info").id_ready);
    machine.pass(120_000);
    assert_eq!(machine.publish(6, "orders", Some("m5")), Ok((2, 2, false)));
    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "1:2", "gap>1:end", "2:1", "2:2"]);
}

#[test]
fn a_read_that_waits_returns_on_its_queue_or_at_its_deadline() {
    let mut machine = Machine::init();
    // Nothing to read yet: the read stays.
    assert!(machine.read("orders", 5_000).is_none());
    // Traffic on another queue does not end it.
    machine.publish(1, "invoices", None).expect("acknowledged");
    assert!(machine.finished().is_none());
    // A record of its own queue does.
    machine.publish(2, "orders", None).expect("acknowledged");
    let batch = machine.finished().expect("a batch");
    assert_eq!(batch.items.len(), 1);

    // An idle wait ends at its deadline with an empty batch.
    assert!(machine.read("quiet", 5_000).is_none());
    machine.pass(4_999);
    assert!(machine.finished().is_none());
    machine.pass(1);
    let batch = machine.finished().expect("a batch");
    assert!(batch.items.is_empty());
}

#[test]
fn a_store_that_halts_stops_the_node() {
    let mut machine = Machine::init();
    assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
    machine.core().store_mut().1 = Some(StoreEvent::Halted);
    machine.poll();
    assert_eq!(
        machine.core().status(),
        Status::Halted(autobus_core::registry::HaltReason::Storage)
    );
    assert!(!machine.core().is_ready());
}
