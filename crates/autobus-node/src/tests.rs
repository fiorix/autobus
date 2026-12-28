//! The node on the registry state machine and the storage engine over its
//! in-memory disk.
//!
//! The registry handle and the store here can be held back, refused or
//! failed by a test, because the node's own mistakes hide between an event
//! being submitted and its answer arriving.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;

use autobus_core::disk::{Disk, DiskWork, StoreWork};
use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClientKey, ClusterId, EpochKey, GenerationId, Incarnation, NodeId, NodeKey, Permissions, Roles,
    Slot, TokenId,
};
use autobus_core::ingress::{
    AdminError, NotReady, Publish, PublishAck, PublishError, ReadBatch, ReadError, ReadItem,
    ReadRequest, ReadStart,
};
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::registry::{
    Applied, Bootstrap, Command, HaltReason, KeyView, MAX_TOKEN_LIFE_MS, Outcome, Phase, Proposal,
    ProposalId, Reached, RegistryClient, RegistryEvent, RegistryView, Rejected, RequestId,
    Settings, SettingsChange, SubmitError,
};
use autobus_core::store::{
    IdHit, LocalStore, ReadItems, ReadPage, Select, Started, Startup, StoreError, StoreEvent,
    StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::Digest;
use autobus_registry::{OpenError, Registry, SCHEMA_VERSION};
use autobus_shard::sequencer::Limits;
use autobus_storage::{Memory, Store, Worker};
use bytes::Bytes;

use crate::core::{Errand, Start};
use crate::daemon::not_opened;
use crate::host::admitted;
use crate::{Alert, Clock, Config, Core, ReadId, Status, starts};

mod cluster;
mod metrics;

const GENERATION: GenerationId = GenerationId([0x47; 16]);
const NODE: NodeId = NodeId(1);
const ADMIN: ClientKey = ClientKey([9; 32]);
const SHARDS: u32 = 4;
const WALL: u64 = 1_800_000_000_000;

// The clocks of a test. Time stands still unless a test moves it, or has
// it move by a step on every reading, as it does for a node that spends
// real time on its work. The last is how far the wall clock was set back.
#[derive(Clone, Default)]
struct TestClock(Rc<(Cell<u64>, Cell<u64>, Cell<u64>)>);

impl Clock for TestClock {
    fn now(&self) -> MonoTime {
        let (ms, step, _) = &*self.0;
        let reading = ms.get();
        ms.set(reading + step.get());
        MonoTime::from_millis(reading)
    }

    fn wall_ms(&self) -> u64 {
        WALL + self.0.0.get() - self.0.2.get()
    }
}

// How a test has the registry answer its next submission.
enum Answer {
    Refuse(SubmitError),
    Reject(Rejected),
    Lose,
}

// What outlives a process, and what a test controls of the registry.
#[derive(Default)]
struct Durable {
    registry: Registry,
    log: Vec<(Command, Outcome)>,
    // While set, submissions wait instead of applying.
    hold: bool,
    // While set, only so many still apply, and the others wait.
    let_apply: Option<u32>,
    // While set, barriers wait instead of being proved.
    hold_barriers: bool,
    // How many barriers are proved all the same while they are held.
    let_through: u32,
    // While set, nobody says what becomes of a boot that is submitted.
    lose_boots: bool,
    // How many of the next barriers end without proof.
    lose_barriers: u32,
    // What the handle of the next process shows as the state when it is
    // opened: one from before entries that only the others have seen.
    // The handle catches up when a barrier is proved.
    behind: Option<Arc<RegistryView>>,
    answer_next: Option<Answer>,
    // The registry halts instead of applying anything further.
    halt: bool,
    // The registry says that another node's state differs from this
    // one's, and goes on.
    differs: Option<(NodeId, Digest, Digest)>,
    // What the registry is to say next of how many nodes it reaches.
    dials_few: Option<Option<Reached>>,
    // The same, found only while the handle is being ended.
    differs_at_close: Option<(NodeId, Digest, Digest)>,
    // Proposals of somebody else, which the handle only sees applied.
    foreign: VecDeque<Vec<Command>>,
    // How many barriers were asked for.
    barriers: u32,
    // What the disk with the registry's log has done.
    disk: DiskWork,
}

impl Durable {
    // Whether one more submission applies now.
    fn lets_apply(&mut self) -> bool {
        match &mut self.let_apply {
            _ if self.hold => false,
            None => true,
            Some(0) => false,
            Some(left) => {
                *left -= 1;
                true
            }
        }
    }
}

// A registry handle that applies each submission when it is next polled,
// as a single voter without a log would, unless a test holds it back.
struct Handle {
    durable: Rc<RefCell<Durable>>,
    pending: VecDeque<(RequestId, Vec<Command>)>,
    // Barriers asked for and not yet proved, with when they were asked.
    barriers: VecDeque<(RequestId, MonoTime)>,
    events: VecDeque<RegistryEvent>,
    requests: u64,
    boot: Option<Incarnation>,
}

impl Handle {
    fn apply(&mut self, request: RequestId, commands: Vec<Command>) {
        let booting = matches!(commands[..], [Command::Boot { .. }]);
        let proposal = Proposal {
            version: SCHEMA_VERSION,
            id: ProposalId {
                process: [0; 16],
                seq: request.0,
            },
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
    }
}

impl RegistryClient for Handle {
    fn view(&self) -> Arc<RegistryView> {
        let durable = self.durable.borrow();
        match &durable.behind {
            Some(old) => Arc::clone(old),
            None => durable.registry.view().expect("bootstrapped"),
        }
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        self.requests += 1;
        let request = RequestId(self.requests);
        let mut answer = self.durable.borrow_mut().answer_next.take();
        if self.durable.borrow().lose_boots && matches!(commands[..], [Command::Boot { .. }]) {
            answer = Some(Answer::Lose);
        }
        match answer {
            Some(Answer::Refuse(reason)) => {
                let refused = RegistryEvent::Refused { request, reason };
                self.events.push_back(refused);
            }
            Some(Answer::Reject(reason)) => {
                let outcomes = vec![Err(reason)];
                let slot = self.durable.borrow().registry.next_slot();
                self.events.push_back(RegistryEvent::Completed {
                    request,
                    slot,
                    outcomes,
                });
            }
            Some(Answer::Lose) => self.events.push_back(RegistryEvent::Unknown { request }),
            None => self.pending.push_back((request, commands)),
        }
        request
    }

    // One that can try nothing. The registry of several nodes can.
    fn rehearse(&mut self, _: Command) -> RequestId {
        self.requests += 1;
        let request = RequestId(self.requests);
        let reason = SubmitError::Busy;
        let refused = RegistryEvent::Refused { request, reason };
        self.events.push_back(refused);
        request
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        self.requests += 1;
        let request = RequestId(self.requests);
        self.barriers.push_back((request, now));
        self.durable.borrow_mut().barriers += 1;
        request
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        if self.durable.borrow().halt {
            self.durable.borrow_mut().halt = false;
            self.pending.clear();
            return Some(RegistryEvent::Halted(HaltReason::Storage));
        }
        if let Some((node, own, theirs)) = self.durable.borrow_mut().differs.take() {
            return Some(RegistryEvent::DigestDiffers { node, own, theirs });
        }
        if let Some(reached) = self.durable.borrow_mut().dials_few.take() {
            return Some(RegistryEvent::DialsFew(reached));
        }
        loop {
            let Some(commands) = self.durable.borrow_mut().foreign.pop_front() else {
                break;
            };
            let proposal = Proposal {
                version: SCHEMA_VERSION,
                id: ProposalId {
                    process: [1; 16],
                    seq: 0,
                },
                from: None,
                commands,
            };
            let mut durable = self.durable.borrow_mut();
            let slot = durable.registry.next_slot();
            let entry = durable.registry.apply(slot, &proposal).expect("in order");
            assert!(
                entry.outcomes.iter().all(Result::is_ok),
                "{:?}",
                entry.outcomes
            );
            self.events.push_back(RegistryEvent::Applied {
                view: durable.registry.view().expect("bootstrapped"),
                changed: entry.changed,
            });
        }
        while !self.pending.is_empty() && self.durable.borrow_mut().lets_apply() {
            if let Some((request, commands)) = self.pending.pop_front() {
                self.apply(request, commands);
            }
        }
        let through = {
            let mut durable = self.durable.borrow_mut();
            let through = !durable.hold_barriers || durable.let_through > 0;
            if durable.hold_barriers
                && through
                && self.events.is_empty()
                && !self.barriers.is_empty()
            {
                durable.let_through -= 1;
            }
            through
        };
        if through {
            // One barrier is proved at a time, as each is a round of its
            // own with the other voters. What the handle had not seen is
            // applied before the proof.
            if self.events.is_empty()
                && let Some((request, started)) = self.barriers.pop_front()
            {
                if self.durable.borrow().lose_barriers > 0 {
                    self.durable.borrow_mut().lose_barriers -= 1;
                    return Some(RegistryEvent::Unknown { request });
                }
                if self.durable.borrow_mut().behind.take().is_some() {
                    self.events.push_back(RegistryEvent::Applied {
                        view: self.view(),
                        changed: autobus_core::registry::Changed {
                            all: true,
                            ..Default::default()
                        },
                    });
                }
                let slot = self.view().applied;
                self.events.push_back(RegistryEvent::Barrier {
                    request,
                    started,
                    slot,
                });
            }
        }
        self.events.pop_front()
    }

    fn close(&mut self) {
        let mut durable = self.durable.borrow_mut();
        if let Some(late) = durable.differs_at_close.take() {
            durable.differs = Some(late);
        }
    }

    fn disk(&self) -> DiskWork {
        self.durable.borrow().disk
    }
}

// The engine with its workers run whenever it has nothing to report, so
// IO completes as soon as it is asked for, unless a test holds it.
struct Stepped {
    store: Store,
    // Every record a sequencer had this store append, by its epoch, for
    // a harness that keeps its own account. Copies are not among them.
    appended: Vec<(EpochKey, autobus_core::record::Record)>,
    // What the store was told to keep, and what to cap, each time.
    pins: Vec<(Vec<EpochKey>, Vec<EpochKey>)>,
    // An event the store reports next.
    inject: Option<StoreEvent>,
    // How many more times it has news just when it was thought to have none,
    // and whether it had some when it was asked last.
    restless: u32,
    had_news: bool,
    // While set, no IO completes.
    hold: bool,
    // The shutdown ends in an error instead of a clean close.
    fail_shutdown: bool,
    // IO stops completing from the moment a shutdown is asked for.
    hold_at_shutdown: bool,
    // A shutdown is turned away, as while reads hold the store.
    busy_at_shutdown: bool,
    shutdown: Option<Ticket>,
    // How often a shutdown was accepted.
    shutdowns: u32,
    // How often a read was asked for, and by when the last one had to end.
    reads: u32,
    read_until: MonoTime,
    // A read of message IDs is answered at once, as the store does from
    // what it still holds in memory: one ID a page, for the next offset.
    instant_ids: bool,
    // How many such pages were handed out.
    instant_pages: u32,
    // Another count is under way all the time.
    busy_with_counts: bool,
    // While set, what comes of these operations is kept back.
    keep_back: Option<fn(&StoreOp) -> bool>,
    kept_back: (Vec<Ticket>, Vec<StoreEvent>),
    // What the disks have done.
    disks: StoreWork,
    // How often it was told the time, which is once for each look at what is
    // due.
    looks: Rc<Cell<u64>>,
    // The next look takes this long.
    slow_look: Rc<Cell<std::time::Duration>>,
}

impl Stepped {
    fn new(store: Store) -> Self {
        Self {
            store,
            appended: Vec::new(),
            pins: Vec::new(),
            inject: None,
            restless: 0,
            had_news: false,
            hold: false,
            fail_shutdown: false,
            hold_at_shutdown: false,
            busy_at_shutdown: false,
            shutdown: None,
            shutdowns: 0,
            reads: 0,
            read_until: MonoTime::ZERO,
            instant_ids: false,
            instant_pages: 0,
            busy_with_counts: false,
            keep_back: None,
            kept_back: Default::default(),
            disks: Default::default(),
            looks: Default::default(),
            slow_look: Default::default(),
        }
    }
}

impl LocalStore for Stepped {
    fn startup(&self) -> &Startup {
        self.store.startup()
    }

    fn submit(&mut self, op: StoreOp, now: MonoTime) -> Result<Started, StoreError> {
        let closing = matches!(op, StoreOp::Shutdown);
        if closing && self.busy_at_shutdown {
            return Err(StoreError::Busy);
        }
        if matches!(op, StoreOp::Count(_)) && self.busy_with_counts {
            return Err(StoreError::Busy);
        }
        if let StoreOp::Read(read) = &op {
            self.reads += 1;
            self.read_until = read.deadline;
        }
        if let StoreOp::Read(read) = &op
            && self.instant_ids
            && read.select == Select::Ids
        {
            self.instant_pages += 1;
            let next = autobus_core::id::Offset::new(read.after.get() + 1).expect("an offset");
            let page = ReadPage {
                items: ReadItems::Ids(vec![IdHit {
                    offset: next,
                    queue: queue("orders"),
                    msg_id: Bytes::from(format!("id-{}", next.get())),
                }]),
                scanned_through: next,
            };
            return Ok(Started::Ready(StoreReply::Page(page)));
        }
        if let StoreOp::SetPins {
            unresolved, capped, ..
        } = &op
        {
            self.pins.push((unresolved.clone(), capped.clone()));
        }
        if let StoreOp::Append(append) = &op {
            let key = append.member.key;
            self.appended
                .extend(append.records.iter().map(|record| (key, record.clone())));
        }
        let is_kept = self.keep_back.is_some_and(|keeps| keeps(&op));
        let started = self.store.submit(op, now)?;
        if let Started::Pending(ticket) = &started
            && is_kept
        {
            self.kept_back.0.push(*ticket);
        }
        if closing {
            self.shutdowns += 1;
            self.hold |= self.hold_at_shutdown;
            match &started {
                Started::Pending(ticket) => self.shutdown = Some(*ticket),
                Started::Ready(_) if self.fail_shutdown => return Err(StoreError::Io),
                Started::Ready(_) => {}
            }
        }
        Ok(started)
    }

    fn lacks(&self, key: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        self.store.lacks(key, ranges)
    }

    fn poll(&mut self) -> Option<StoreEvent> {
        if let Some(event) = self.inject.take() {
            return Some(event);
        }
        if self.restless > 0 {
            self.had_news = !self.had_news;
            self.restless -= u32::from(self.had_news);
            return self
                .had_news
                .then_some(StoreEvent::Capacity { full: false });
        }
        if self.keep_back.is_none()
            && let Some(event) = self.kept_back.1.pop()
        {
            return Some(event);
        }
        loop {
            if let Some(event) = self.store.poll() {
                if let StoreEvent::Complete { ticket, .. } = &event
                    && self.kept_back.0.contains(ticket)
                {
                    self.kept_back.1.push(event);
                    continue;
                }
                return Some(match event {
                    StoreEvent::Complete { ticket, .. }
                        if self.fail_shutdown && self.shutdown == Some(ticket) =>
                    {
                        StoreEvent::Complete {
                            ticket,
                            result: Err(StoreError::Io),
                        }
                    }
                    other => other,
                });
            }
            if self.hold {
                return None;
            }
            let stepped = self.store.step(Worker::Flusher)
                || self.store.step(Worker::Cold(0))
                || self.store.step(Worker::Cold(1))
                || self.store.step(Worker::Remover)
                || self.store.step(Worker::Checker);
            if !stepped {
                return None;
            }
        }
    }

    fn advance(&mut self, now: MonoTime, registry_ms: u64) {
        self.looks.set(self.looks.get() + 1);
        std::thread::sleep(self.slow_look.take());
        self.store.advance(now, registry_ms);
    }

    fn disks(&self) -> StoreWork {
        self.disks
    }

    fn metrics(&self, page: &mut autobus_core::metrics::Page) {
        self.store.metrics(page);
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

type Acked = Result<(u32, u64, bool), PublishError>;

fn brief(result: &Result<PublishAck, PublishError>) -> Acked {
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

// What a node keeps beside its store of the starts that the store may not
// know of.
#[derive(Default)]
struct Unsettled(Vec<Start>);

impl Unsettled {
    fn carry_out(&mut self, errand: Errand) {
        match errand {
            Errand::Note(start) => starts::add(&mut self.0, start),
            Errand::TakeBack(start) => self.0.retain(|other| *other != start),
            Errand::Forget => self.0.clear(),
        }
    }
}

// One machine: a disk, a registry and at most one running process.
struct Machine {
    disk: Memory,
    durable: Rc<RefCell<Durable>>,
    core: Option<Core<Stepped, Handle, TestClock>>,
    starts: u32,
    unsettled: Unsettled,
    clock: TestClock,
    // How many message IDs a sequencer of the next start may hold.
    max_ids: usize,
    // Whether the store of the next start answers ID reads at once.
    instant_ids: bool,
    // The highest cluster version that the next start supports.
    max_version: u32,
}

impl Machine {
    // A new cluster of one node, initialised and not started.
    fn created() -> Self {
        Self::created_with(Settings {
            replication: 1,
            ..Settings::default()
        })
    }

    // The same, with the settings the cluster is created with.
    fn created_with(settings: Settings) -> Self {
        let durable = Rc::new(RefCell::new(Durable::default()));
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([0xc1; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count: SHARDS,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings,
            node_key: NodeKey([1; 32]),
            url: "https://node-1.test".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ADMIN,
        };
        let proposal = Proposal {
            version: SCHEMA_VERSION,
            id: ProposalId {
                process: [0; 16],
                seq: 0,
            },
            from: None,
            commands: vec![Command::Bootstrap(Box::new(bootstrap))],
        };
        let entry = durable
            .borrow_mut()
            .registry
            .apply(autobus_core::id::Slot(0), &proposal)
            .expect("in order");
        assert!(entry.outcomes[0].is_ok(), "{:?}", entry.outcomes);
        Self {
            disk: Memory::default(),
            durable,
            core: None,
            starts: 0,
            unsettled: Unsettled::default(),
            clock: TestClock::default(),
            max_ids: Limits::default().max_ids,
            instant_ids: false,
            max_version: 1,
        }
    }

    // The same, started once.
    fn init() -> Self {
        let mut machine = Self::created();
        machine.start();
        machine
    }

    // Makes a process, as a host does before it first calls it.
    fn make(&mut self) {
        assert!(self.core.is_none(), "one process at a time");
        self.starts += 1;
        let mut store = Stepped::new(self.disk.open(storage_config()).expect("opens"));
        store.instant_ids = self.instant_ids;
        let nonce = self.nonce();
        let handle = Handle {
            durable: Rc::clone(&self.durable),
            pending: VecDeque::new(),
            barriers: VecDeque::new(),
            events: VecDeque::new(),
            requests: 0,
            boot: None,
        };
        let config = Config {
            node: NODE,
            nonce,
            unsettled: self.unsettled.0.clone(),
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: self.max_version,
            limits: Limits {
                max_ids: self.max_ids,
                ..Limits::default()
            },
            admission_budget_ms: 100,
            shutdown_seal_grace_ms: 5_000,
        };
        self.core = Some(Core::new(config, store, handle, self.clock.clone()));
    }

    // What the last process that was made named itself.
    fn nonce(&self) -> [u8; 16] {
        u128::from(self.starts).to_be_bytes()
    }

    // Starts a process and lets the host call it once.
    fn start(&mut self) {
        self.make();
        self.poll();
    }

    fn core(&mut self) -> &mut Core<Stepped, Handle, TestClock> {
        self.core.as_mut().expect("a running process")
    }

    fn now(&self) -> MonoTime {
        MonoTime::from_millis(self.clock.0.0.get())
    }

    fn set_ms(&self, ms: u64) {
        self.clock.0.0.set(ms);
    }

    fn store(&mut self) -> &mut Stepped {
        self.core().store_mut()
    }

    fn poll(&mut self) {
        self.core().poll();
        while let Some(errand) = self.core().take_errand() {
            self.unsettled.carry_out(errand);
            self.core().recorded(true);
            self.core().poll();
        }
    }

    fn pass(&mut self, ms: u64) {
        self.set_ms(self.clock.0.0.get() + ms);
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

    // Hands a publish to the node and reports nothing.
    fn submit(&mut self, token: u64, queue: &str, msg_id: Option<&str>) {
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
    }

    // Outcomes since the last call.
    fn acks(&mut self) -> Vec<(u64, Acked)> {
        self.core()
            .take_acks()
            .iter()
            .map(|(token, result)| (*token, brief(result)))
            .collect()
    }

    // Publishes and expects exactly this publish to be answered.
    fn publish(&mut self, token: u64, queue: &str, msg_id: Option<&str>) -> Acked {
        self.submit(token, queue, msg_id);
        self.poll();
        let acks = self.acks();
        let [(acked, result)] = &acks[..] else {
            panic!("expected one outcome for {token}, got {acks:?}");
        };
        assert_eq!(*acked, token);
        *result
    }

    fn flush(&mut self) {
        let now = self.now();
        self.store()
            .submit(StoreOp::Flush, now)
            .expect("flush accepted");
        self.poll();
    }

    // Starts a read under `id` and returns what has finished.
    fn read_as(
        &mut self,
        id: ReadId,
        queue: &str,
        wait_ms: u64,
    ) -> Vec<(ReadId, Result<ReadBatch, ReadError>)> {
        self.core().read(
            id,
            ReadRequest {
                queue: QueueName::new(queue).expect("valid"),
                start: ReadStart::Oldest,
                max_items: 1_000,
                max_bytes: 1 << 20,
                wait_ms,
            },
        );
        self.poll();
        self.core().take_reads()
    }

    fn read(&mut self, queue: &str, wait_ms: u64) -> Option<ReadBatch> {
        let mut reads = self.read_as(7, queue, wait_ms);
        assert!(reads.len() <= 1, "{reads:?}");
        reads.pop().map(|(id, result)| {
            assert_eq!(id, 7);
            result.expect("batch")
        })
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
            // How far a sequencer is committed is told by the clock, whatever
            // else goes on.
            .filter(|(command, _)| !matches!(command, Command::Released { .. }))
            .map(|(command, outcome)| {
                assert!(outcome.is_ok(), "{outcome:?} for {command:?}");
                match command {
                    Command::Tick { .. } => "Tick",
                    Command::Boot { .. } => "Boot",
                    Command::Compared { .. } => "Compared",
                    Command::Down { .. } => "Down",
                    Command::Reseat { .. } => "Reseat",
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

fn queue(name: &str) -> QueueName {
    QueueName::new(name).expect("valid")
}

#[test]
fn a_registry_state_that_differs_from_another_nodes_is_an_alert_and_no_stop() {
    let mut machine = Machine::init();
    assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
    let digest = |sha256| Digest {
        generation: GENERATION,
        through: Slot(7),
        schema: SCHEMA_VERSION,
        sha256,
    };
    let (own, theirs) = (digest([1; 32]), digest([2; 32]));
    machine.durable.borrow_mut().differs = Some((NodeId(2), own, theirs));
    machine.poll();
    // Whoever runs the node is told, once, with both digests.
    let expected = Alert::DigestDiffers {
        node: NodeId(2),
        own,
        theirs,
    };
    assert_eq!(machine.core().take_alerts(), [expected]);
    assert!(machine.core().take_alerts().is_empty());
    // The node goes on: too few voters are against it.
    assert_eq!(machine.core().status(), Status::Running);
    assert_eq!(machine.publish(2, "orders", None), Ok((1, 2, false)));
}

#[test]
fn dials_that_reach_few_are_told_and_the_node_serves_on() {
    let mut machine = Machine::init();
    for reached in [Some(Reached { nodes: 1, of: 4 }), None] {
        machine.durable.borrow_mut().dials_few = Some(reached);
        machine.poll();
        assert_eq!(machine.core().take_alerts(), [Alert::DialsFew(reached)]);
        assert!(machine.core().take_alerts().is_empty());
        assert_eq!(machine.core().status(), Status::Running);
    }
    assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
}

#[test]
fn a_difference_the_registry_had_still_to_say_is_told_after_the_node_is_over() {
    let mut machine = Machine::init();
    let digest = |sha256| Digest {
        generation: GENERATION,
        through: Slot(7),
        schema: SCHEMA_VERSION,
        sha256,
    };
    let (own, theirs) = (digest([1; 32]), digest([2; 32]));
    // The registry halts, and has right behind that a state that
    // differs. The node is over with the first, and takes nothing
    // further from the registry.
    machine.durable.borrow_mut().halt = true;
    machine.durable.borrow_mut().differs = Some((NodeId(2), own, theirs));
    machine.poll();
    assert!(matches!(machine.core().status(), Status::Halted(_)));
    // The difference is said once and never again: it is told all the
    // same.
    let expected = Alert::DigestDiffers {
        node: NodeId(2),
        own,
        theirs,
    };
    assert_eq!(machine.core().take_alerts(), [expected]);
    assert!(machine.core().take_alerts().is_empty());
}

#[test]
fn a_difference_the_registry_finds_while_it_is_ended_is_the_last_thing_told() {
    let mut machine = Machine::init();
    let digest = |sha256| Digest {
        generation: GENERATION,
        through: Slot(7),
        schema: SCHEMA_VERSION,
        sha256,
    };
    let (own, theirs) = (digest([1; 32]), digest([2; 32]));
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Stopped);
    assert!(machine.core().take_alerts().is_empty());
    // What works behind the handle goes on until it is ended, and finds
    // a difference after the last look anybody took.
    machine.durable.borrow_mut().differs_at_close = Some((NodeId(2), own, theirs));
    assert!(machine.core().take_alerts().is_empty());
    let expected = Alert::DigestDiffers {
        node: NodeId(2),
        own,
        theirs,
    };
    assert_eq!(machine.core().last_alerts(), [expected]);
    assert!(machine.core().last_alerts().is_empty());
}

#[test]
fn after_a_recovery_only_admins_are_let_in() {
    let mut machine = Machine::init();
    let mut view = RegistryView::clone(machine.core().view());
    let [admin, client, revoked, unknown] = [1, 2, 3, 4].map(|n| ClientKey([n; 32]));
    let known = |permissions| KeyView {
        permissions,
        name: None,
        by: None,
        changed: Slot(1),
    };
    view.keys = Arc::new(BTreeMap::from([
        (admin, known(Permissions::ADMIN)),
        (client, known(Permissions::PUBLISH)),
        (revoked, known(Permissions::NONE)),
    ]));
    for admins_only in [false, true] {
        Arc::make_mut(&mut view.cluster).admins_only = admins_only;
        let unless = |may| if admins_only { Err(NotReady) } else { Ok(may) };
        assert_eq!(admitted(&view, &admin), Ok(Permissions::ADMIN));
        assert_eq!(admitted(&view, &client), unless(Permissions::PUBLISH));
        for none in [&revoked, &unknown] {
            assert_eq!(admitted(&view, none), unless(Permissions::NONE));
        }
    }
}

#[test]
fn contact_is_proved_at_the_interval_the_cluster_sets() {
    // The shortest node timeout there is. Proofs asked for once a second
    // would leave the node without one now and then.
    let mut machine = Machine::created_with(Settings {
        replication: 1,
        liveness_interval_ms: 100,
        node_timeout_ms: 1_000,
        store_timeout_ms: 200,
        ..Settings::default()
    });
    machine.start();
    assert!(machine.core().is_ready());
    let asked = |machine: &Machine| machine.durable.borrow().barriers;
    // From one proof to the next it is one interval, to the millisecond.
    let before = asked(&machine);
    let mut turns = 0..200;
    while asked(&machine) == before {
        assert!(turns.next().is_some(), "it asks for no proof");
        machine.pass(1);
    }
    let first = asked(&machine);
    machine.pass(99);
    assert_eq!(asked(&machine), first);
    machine.pass(1);
    assert_eq!(asked(&machine), first + 1);
    // Answered each time, the node stays ready.
    for _ in 0..20 {
        machine.pass(100);
        assert!(machine.core().is_ready());
    }
    // The answers stop. The last proof holds for the node timeout from
    // when it was asked for, and no longer.
    machine.durable.borrow_mut().hold_barriers = true;
    machine.pass(899);
    assert!(machine.core().is_ready());
    machine.pass(101);
    assert!(!machine.core().is_ready());
    machine.durable.borrow_mut().hold_barriers = false;
    machine.pass(1);
    assert!(machine.core().is_ready());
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

    let info = machine.core().publish_info(&queue("orders")).expect("info");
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
    assert_eq!(machine.commands(), ["Boot", "Compared", "Tick", "Tick"]);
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
    assert!(machine.store().startup().clean_shutdown);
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
    // Message IDs wait a full window after the loss, and a publisher that
    // asks first is told so.
    let info = machine.core().publish_info(&queue("orders"));
    assert!(!info.expect("info").id_ready);
    assert_eq!(
        machine.publish(5, "orders", Some("m5")),
        Err(PublishError::IdNotReady)
    );
    machine.pass(120_000);
    let info = machine.core().publish_info(&queue("orders"));
    assert!(info.expect("info").id_ready);
    assert_eq!(machine.publish(6, "orders", Some("m5")), Ok((2, 2, false)));
    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "1:2", "gap>1:end", "2:1", "2:2"]);
}

#[test]
fn message_ids_are_known_again_after_a_clean_restart() {
    let mut machine = Machine::init();
    assert_eq!(machine.publish(1, "orders", Some("m")), Ok((1, 1, false)));
    machine.stop();
    // A clean restart: nothing is unrecovered and no loss is on record.
    // The new sequencer reads the message IDs of the epoch before from
    // the node's own store, and takes publishes with IDs at once.
    machine.start();
    let info = machine.core().publish_info(&queue("orders")).expect("info");
    assert!(info.ready && info.id_ready);
    // A retry from before the restart finds the record it made.
    assert_eq!(machine.publish(2, "orders", Some("m")), Ok((1, 1, true)));
    assert_eq!(machine.publish(3, "orders", Some("n")), Ok((2, 1, false)));
    // And across a second restart, both epochs are read.
    machine.stop();
    machine.start();
    assert_eq!(machine.publish(4, "orders", Some("m")), Ok((1, 1, true)));
    assert_eq!(machine.publish(5, "orders", Some("n")), Ok((2, 1, true)));
    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "2:1"]);
}

#[test]
fn pages_of_ids_that_come_at_once_leave_the_node_its_turn() {
    let mut machine = Machine::init();
    for n in 1..=33 {
        let id = format!("id-{n}");
        machine
            .publish(n, "orders", Some(&id))
            .expect("acknowledged");
    }
    machine.stop();
    // The store of the next start has every ID at hand and answers each
    // read at once with the next one: 33 pages for 33 offsets.
    machine.instant_ids = true;
    machine.make();
    let mut turns = 0..10;
    while machine.core().status() == Status::Booting {
        assert!(turns.next().is_some(), "it never boots");
        machine.core().poll();
        if let Some(errand) = machine.core().take_errand() {
            machine.unsettled.carry_out(errand);
            machine.core().recorded(true);
        }
    }
    // One call of the host takes 16 of them and comes back.
    assert_eq!(machine.store().instant_pages, 16);
    let info = machine.core().publish_info(&queue("orders")).expect("info");
    assert!(info.ready && !info.id_ready);
    // The scan goes on with every further call, and ends.
    machine.poll();
    assert_eq!(machine.store().instant_pages, 32);
    machine.poll();
    assert_eq!(machine.store().instant_pages, 33);
    let info = machine.core().publish_info(&queue("orders")).expect("info");
    assert!(info.id_ready);
    // What it read is what a retry finds.
    assert_eq!(
        machine.publish(40, "orders", Some("id-5")),
        Ok((1, 5, true))
    );
}

fn token(by: ClientKey) -> Command {
    Command::TokenCreate {
        by,
        token: TokenId([7; 16]),
        secret_sha256: [3; 32],
        expires_ms: MAX_TOKEN_LIFE_MS,
        uses: 1,
        roles: Roles::STORAGE,
    }
}

// The answers so far, in a form a test can compare.
fn answers(machine: &mut Machine) -> Vec<(u64, String)> {
    machine
        .core()
        .take_answers()
        .into_iter()
        .map(|(ask, answer)| {
            let said = match answer {
                crate::Answer::View(Ok(view)) => format!("view at {}", view.applied.0),
                crate::Answer::View(Err(_)) => "no view".to_owned(),
                crate::Answer::Outcome(outcome) => format!("{outcome:?}"),
            };
            (ask, said)
        })
        .collect()
}

#[test]
fn an_admin_command_is_proposed_for_its_author_and_nobody_else() {
    let mut machine = Machine::init();
    let before = machine.durable.borrow().log.len();
    // Another key than the one the command names, and a command that
    // names nobody: neither is proposed.
    let other = ClientKey([8; 32]);
    machine.core().admin(1, other, token(ADMIN));
    let down = Command::Down {
        incarnation: machine.core().boot().expect("booted"),
    };
    machine.core().admin(2, ADMIN, down);
    machine.poll();
    let refused = format!("{:?}", Err::<Outcome, _>(AdminError::NotAdmin));
    assert_eq!(answers(&mut machine), [(1, refused.clone()), (2, refused)]);
    assert_eq!(machine.durable.borrow().log.len(), before);
    // The author's own command is, and its outcome comes back.
    machine.core().admin(3, ADMIN, token(ADMIN));
    machine.poll();
    let created = format!("{:?}", Ok::<Outcome, AdminError>(Ok(Applied::TokenCreate)));
    assert_eq!(answers(&mut machine), [(3, created)]);
    assert!(machine.core().view().tokens.contains_key(&TokenId([7; 16])));
}

#[test]
fn a_proposal_that_was_lost_or_refused_says_which() {
    let mut machine = Machine::init();
    machine.durable.borrow_mut().answer_next = Some(Answer::Lose);
    machine.core().propose(1, token(ADMIN));
    machine.durable.borrow_mut().answer_next = Some(Answer::Refuse(SubmitError::Busy));
    machine.core().propose(2, token(ADMIN));
    machine.poll();
    assert_eq!(
        answers(&mut machine),
        [
            (
                1,
                format!("{:?}", Err::<Outcome, _>(AdminError::UnknownOutcome))
            ),
            (2, format!("{:?}", Err::<Outcome, _>(AdminError::NotReady))),
        ]
    );
}

#[test]
fn a_view_is_fresh_only_by_a_barrier_asked_for_after_the_question() {
    let mut machine = Machine::init();
    // The node's own proof of contact is asked for and given first, so
    // that the barriers counted below are the ones the questions cost.
    machine.poll();
    let asked = machine.durable.borrow().barriers;
    // The registry does not answer for now, and a command is on its way
    // through it.
    machine.durable.borrow_mut().hold = true;
    machine.durable.borrow_mut().hold_barriers = true;
    machine.core().propose(9, token(ADMIN));
    machine.core().fresh_view(1);
    machine.poll();
    assert!(answers(&mut machine).is_empty());
    // A second question comes while the first barrier is on its way.
    // That barrier began before the question and proves nothing for it.
    machine.core().fresh_view(2);
    machine.poll();
    assert_eq!(machine.durable.borrow().barriers, asked + 1);
    machine.durable.borrow_mut().hold = false;
    machine.durable.borrow_mut().hold_barriers = false;
    machine.poll();
    // Each question got its answer, the second from a barrier of its
    // own, and both views hold what was decided before they were asked.
    let applied = machine.core().view().applied.0;
    let created = format!("{:?}", Ok::<Outcome, AdminError>(Ok(Applied::TokenCreate)));
    assert_eq!(
        answers(&mut machine),
        [
            (9, created),
            (1, format!("view at {applied}")),
            (2, format!("view at {applied}"))
        ]
    );
    assert_eq!(machine.durable.borrow().barriers, asked + 2);
    assert!(machine.core().view().tokens.contains_key(&TokenId([7; 16])));
}

#[test]
fn a_barrier_without_proof_fails_only_the_questions_it_covered() {
    let mut machine = Machine::init();
    // The node's own proof of contact is asked for and given first, so
    // that the barriers lost below are the ones the questions ask for.
    machine.poll();
    // Two barriers in a row prove nothing. Each question is told so, and
    // none is left waiting.
    machine.durable.borrow_mut().lose_barriers = 2;
    machine.core().fresh_view(1);
    machine.poll();
    assert_eq!(answers(&mut machine), [(1, "no view".to_owned())]);
    machine.core().fresh_view(2);
    machine.poll();
    assert_eq!(answers(&mut machine), [(2, "no view".to_owned())]);
    // A question that was put while a barrier was out is not lost with
    // it: the barrier that fails covers the first, and the next one,
    // asked for at once, answers the second.
    let asked = machine.durable.borrow().barriers;
    machine.durable.borrow_mut().hold_barriers = true;
    machine.durable.borrow_mut().lose_barriers = 1;
    machine.core().fresh_view(5);
    machine.core().fresh_view(6);
    machine.durable.borrow_mut().hold_barriers = false;
    machine.poll();
    let applied = machine.core().view().applied.0;
    assert_eq!(
        answers(&mut machine),
        [(5, "no view".to_owned()), (6, format!("view at {applied}"))]
    );
    assert_eq!(machine.durable.borrow().barriers, asked + 2);
    // A command is decided, and the next question gets a view that
    // holds it.
    machine.core().propose(3, token(ADMIN));
    machine.poll();
    let created = format!("{:?}", Ok::<Outcome, AdminError>(Ok(Applied::TokenCreate)));
    assert_eq!(answers(&mut machine), [(3, created)]);
    machine.core().fresh_view(4);
    machine.poll();
    let applied = machine.core().view().applied.0;
    assert_eq!(answers(&mut machine), [(4, format!("view at {applied}"))]);
    assert!(machine.core().view().tokens.contains_key(&TokenId([7; 16])));
}

#[test]
fn a_node_that_halts_answers_what_was_still_asked() {
    let mut machine = Machine::init();
    machine.durable.borrow_mut().hold = true;
    machine.durable.borrow_mut().hold_barriers = true;
    machine.core().fresh_view(1);
    machine.core().propose(2, token(ADMIN));
    machine.poll();
    assert!(answers(&mut machine).is_empty());
    machine.durable.borrow_mut().halt = true;
    machine.poll();
    assert!(matches!(machine.core().status(), Status::Halted(_)));
    // No view is to be had, and the command may have applied.
    assert_eq!(
        answers(&mut machine),
        [
            (1, "no view".to_owned()),
            (
                2,
                format!("{:?}", Err::<Outcome, _>(AdminError::UnknownOutcome))
            ),
        ]
    );
    // A question put to a node that is over is answered at once.
    machine.core().fresh_view(3);
    machine.core().propose(4, token(ADMIN));
    assert_eq!(
        answers(&mut machine),
        [
            (3, "no view".to_owned()),
            (4, format!("{:?}", Err::<Outcome, _>(AdminError::NotReady))),
        ]
    );
}

#[test]
fn a_node_that_cannot_prove_contact_turns_clients_away() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    // The registry stops answering barriers, as for a node that is cut
    // off from the other voters. The last proof was asked for at zero
    // and holds for the node timeout.
    machine.durable.borrow_mut().hold_barriers = true;
    let timeout = machine.core().view().cluster.settings.node_timeout_ms;
    machine.pass(timeout - 1);
    assert!(machine.core().is_ready());
    machine
        .publish(2, "orders", None)
        .expect("still in contact");
    // The proof runs out. The node may be the only one that thinks its
    // view is current: it takes no publish and serves no read from a
    // client, and says it is not ready.
    machine.pass(1);
    assert!(!machine.core().is_ready());
    assert_eq!(machine.core().status(), Status::Running);
    assert_eq!(
        machine.publish(3, "orders", None),
        Err(PublishError::ShardUnavailable)
    );
    let refused = machine.read_as(7, "orders", 0);
    assert!(
        matches!(refused[..], [(7, Err(ReadError::Unavailable))]),
        "{refused:?}"
    );
    // Something is due, so a host comes back to look, and it is due
    // later: a host does not spin while the node is cut off.
    let now = machine.now();
    let due = machine.core().next_deadline().expect("something is due");
    assert!(due > now, "{due:?} is due at {now:?}");
    // The barrier that was asked for before the proof ran out is
    // answered at last, a whole timeout later. It proves contact as of
    // the moment it was asked for, which is too long ago by now: the
    // node stays as it is and asks afresh.
    machine.pass(timeout);
    machine.durable.borrow_mut().let_through = 1;
    machine.poll();
    assert!(!machine.core().is_ready());
    // The fresh one is answered, and the node serves again.
    machine.durable.borrow_mut().hold_barriers = false;
    machine.poll();
    assert!(machine.core().is_ready());
    machine
        .publish(4, "orders", None)
        .expect("in contact again");
    let batch = machine.read("orders", 0).expect("a batch");
    assert_eq!(delivered(&batch).len(), 3);
}

#[test]
fn a_shorter_timeout_holds_for_contact_that_was_proved_before() {
    let mut machine = Machine::init();
    machine.durable.borrow_mut().hold_barriers = true;
    let view = Arc::clone(machine.core().view());
    let timeout = view.cluster.settings.node_timeout_ms;
    let change = SettingsChange {
        node_timeout_ms: Some(timeout / 2),
        store_timeout_ms: Some(timeout / 4),
        liveness_interval_ms: Some(timeout / 10),
        ..SettingsChange::default()
    };
    let command = Command::SetConfig {
        by: ADMIN,
        expect: view.cluster.configured,
        change: Box::new(change),
        force: false,
    };
    machine.core().admin(1, ADMIN, command);
    machine.poll();
    let settings = &machine.core().view().cluster.settings;
    assert_eq!(settings.node_timeout_ms, timeout / 2);
    machine.pass(timeout / 2 - 1);
    assert!(machine.core().is_ready());
    machine.pass(1);
    assert!(!machine.core().is_ready());
}

#[test]
fn a_scan_that_came_to_nothing_is_not_read_again() {
    let mut machine = Machine::init();
    for (token, id) in [(1, "a"), (2, "b"), (3, "c")] {
        machine
            .publish(token, "orders", Some(id))
            .expect("acknowledged");
    }
    machine.stop();
    // The next sequencer may hold two IDs, and history holds three: the
    // scan cannot be loaded, and the sequencer waits out its window.
    machine.max_ids = 2;
    machine.start();
    let info = machine.core().publish_info(&queue("orders")).expect("info");
    assert!(info.ready && !info.id_ready);
    let reads = machine.store().reads;
    assert!(reads > 0, "the history was read once");
    // Registry time moves on, tick after tick. Each is a new view, and
    // none of them changes the history the scan failed on.
    for _ in 0..5 {
        machine.pass(1_000);
    }
    assert_eq!(machine.store().reads, reads);
}

#[test]
fn what_a_publisher_is_told_about_message_ids_is_what_admission_does() {
    let mut machine = Machine::init();
    machine
        .publish(1, "orders", Some("m"))
        .expect("acknowledged");
    // The process dies with the record unsynced. The epoch ends with a
    // loss, and after a loss message IDs wait: what was lost may have
    // carried one. The node says so instead of guessing from what the
    // scan of its store found.
    machine.crash();
    machine.start();
    let info = machine.core().publish_info(&queue("orders")).expect("info");
    assert!(info.ready && !info.id_ready);
    assert_eq!(
        machine.publish(2, "orders", Some("m")),
        Err(PublishError::IdNotReady)
    );
}

#[test]
fn a_message_id_window_runs_from_the_time_its_commit_was_given() {
    let mut machine = Machine::init();
    // The node was last run at time zero and the publish arrives 40 ms
    // later, as it does when a host has slept in between. The commit is
    // dated by the time given with the publish, not by the last run.
    machine.set_ms(40);
    assert_eq!(machine.publish(1, "orders", Some("m")), Ok((1, 1, false)));
    // 119,970 ms after the commit, and 120,010 ms after the node was last
    // run before it: still inside the window.
    machine.set_ms(120_010);
    machine.poll();
    assert_eq!(machine.publish(2, "orders", Some("m")), Ok((1, 1, true)));
    machine.set_ms(120_040);
    machine.poll();
    assert_eq!(machine.publish(3, "orders", Some("m")), Ok((1, 2, false)));
}

#[test]
fn a_read_that_waits_returns_on_its_queue_or_at_its_deadline() {
    let mut machine = Machine::init();
    // The two queues share a shard, so the traffic of one wakes a read of
    // the other.
    let shard = |name: &str| shard_of(&queue(name), SHARDS);
    assert_eq!(shard("orders"), shard("abc"));
    // Nothing to read yet: the read stays.
    assert!(machine.read_as(21, "orders", 5_000).is_empty());
    // Traffic on the other queue does not end it.
    machine.publish(1, "abc", None).expect("acknowledged");
    assert!(machine.core().take_reads().is_empty());
    // A record of its own queue does, and it is that record under the id
    // of that read.
    assert_eq!(machine.publish(2, "orders", None), Ok((1, 2, false)));
    let reads = machine.core().take_reads();
    let [(id, Ok(batch))] = &reads[..] else {
        panic!("expected one batch, got {reads:?}");
    };
    assert_eq!(*id, 21);
    let [ReadItem::Record(record)] = &batch.items[..] else {
        panic!("expected one record, got {batch:?}");
    };
    assert_eq!(record.queue(), &queue("orders"));
    assert_eq!(record.payload(), &Bytes::from_static(b"payload-2"));
    assert_eq!(record.position().offset().get(), 2);

    // An idle wait ends at its deadline with an empty batch.
    assert!(machine.read("quiet", 5_000).is_none());
    machine.pass(4_999);
    assert!(machine.finished().is_none());
    machine.pass(1);
    let batch = machine.finished().expect("a batch");
    assert!(batch.items.is_empty());
}

#[test]
fn a_read_that_waits_is_not_ended_by_others_appending() {
    let mut machine = Machine::init();
    assert!(machine.read_as(21, "orders", 30_000).is_empty());
    // More appends on the shard than one batch may take pages. Each one
    // wakes the read, which finds nothing of its own.
    for token in 1..=70 {
        machine.publish(token, "abc", None).expect("acknowledged");
        assert!(
            machine.core().take_reads().is_empty(),
            "ended after {token} unrelated records"
        );
    }
    assert_eq!(machine.publish(71, "orders", None), Ok((1, 71, false)));
    let reads = machine.core().take_reads();
    let [(21, Ok(batch))] = &reads[..] else {
        panic!("expected one batch, got {reads:?}");
    };
    assert_eq!(delivered(batch), ["1:71"]);
}

#[test]
fn a_reseat_onto_the_same_process_leaves_the_shard_writable() {
    let mut machine = Machine::init();
    // The store is slow: the first store of the epoch does not complete.
    machine.store().hold = true;
    machine.submit(1, "orders", None);
    machine.poll();
    assert!(machine.acks().is_empty());
    // Past the store timeout the sequencer asks for a new epoch. While the
    // registry has not applied that, the epoch is still the current one
    // and its sequencer issues nothing more: the node does not call the
    // shard ready.
    machine.durable.borrow_mut().hold = true;
    machine.pass(3_001);
    let info = machine.core().publish_info(&queue("orders")).expect("info");
    assert!(!info.ready && !info.id_ready);
    // With one node the registry places the new epoch on the same process.
    machine.durable.borrow_mut().hold = false;
    machine.poll();
    assert!(
        machine.commands().contains(&"Reseat"),
        "{:?}",
        machine.commands()
    );
    // The disk catches up.
    machine.store().hold = false;
    machine.pass(1_000);
    machine.pass(1_000);
    // The publish that was outstanding is answered exactly once.
    let acks = machine.acks();
    assert_eq!(acks.len(), 1, "{acks:?}");
    assert_eq!(acks[0].0, 1);
    // And the successor epoch has a sequencer here: a new publish commits
    // in it without a restart.
    let view = Arc::clone(machine.core().view());
    let shard = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .expect("shard");
    assert_eq!(shard.epochs.len(), 2);
    assert_eq!(machine.publish(2, "orders", None), Ok((2, 1, false)));
}

#[test]
fn a_stop_during_boot_is_carried_out_once_the_boot_is_through() {
    let mut machine = Machine::created();
    // The registry is slow to apply the boot.
    machine.durable.borrow_mut().hold = true;
    machine.start();
    assert_eq!(machine.core().status(), Status::Booting);
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Booting);
    assert!(!machine.core().is_ready());
    // The boot applies. The node takes it back in order and never serves.
    machine.durable.borrow_mut().hold = false;
    for _ in 0..4 {
        machine.poll();
        assert!(!machine.core().is_ready());
    }
    assert_eq!(machine.core().status(), Status::Stopped);
    assert_eq!(machine.commands()[..2], ["Boot", "Down"]);
    assert!(machine.acks().is_empty());
}

#[test]
fn nothing_is_asked_of_the_registry_until_the_host_calls() {
    let mut machine = Machine::created();
    machine.make();
    // Whoever starts a node can still give up here, with a port it could
    // not bind for instance, and leave no boot on record.
    assert_eq!(machine.durable.borrow().barriers, 0);
    assert!(machine.commands().is_empty());
    // The first call asks for proof that the view is current, and the
    // boot follows the proof.
    machine.durable.borrow_mut().hold_barriers = true;
    machine.poll();
    assert_eq!(machine.durable.borrow().barriers, 1);
    assert!(machine.commands().is_empty());
    // A stop that comes now finds nothing requested and ends at once.
    machine.core().stop();
    assert_eq!(machine.core().status(), Status::Stopped);
    machine.durable.borrow_mut().hold_barriers = false;
    machine.poll();
    assert!(machine.commands().is_empty());
}

#[test]
fn a_boot_names_the_predecessor_that_the_barrier_proves() {
    let mut machine = Machine::created();
    let before = machine.durable.borrow().registry.view().expect("a view");
    machine.start();
    let first = machine.core().boot().expect("booted");
    // The process dies. Its boot is on record, and the registry it opens
    // next has not caught up with that: it shows the node as never
    // booted.
    machine.crash();
    machine.durable.borrow_mut().behind = Some(before);
    machine.start();
    // A boot built from what the handle showed at first would name no
    // predecessor and be turned away as stale. The barrier brings the
    // view up to date first.
    assert_eq!(machine.core().status(), Status::Running);
    let second = machine.core().boot().expect("booted again");
    assert!(second.boot_slot > first.boot_slot);
}

#[test]
fn a_stop_does_not_wait_for_ever_for_a_boot_nobody_accounts_for() {
    let mut machine = Machine::created();
    machine.durable.borrow_mut().lose_boots = true;
    machine.start();
    assert_eq!(machine.core().status(), Status::Booting);
    machine.core().stop();
    // The boot is asked again and again, and may be on record: the stop
    // waits for it, for as long as a handoff is given.
    for _ in 0..4 {
        machine.pass(1_000);
        assert_eq!(machine.core().status(), Status::Booting);
    }
    assert!(machine.core().next_deadline().is_some());
    machine.pass(1_000);
    // Then it ends, and not as a clean stop.
    assert_eq!(machine.core().status(), Status::BootUnresolved);
    assert!(machine.core().status().is_over());
    assert!(!machine.core().is_ready());
    // Nothing further is asked of the registry.
    let asked = machine.durable.borrow().barriers;
    machine.pass(5_000);
    assert_eq!(machine.durable.borrow().barriers, asked);
    assert!(machine.commands().is_empty());
}

#[test]
fn a_stop_does_not_wait_for_ever_for_the_journal_of_a_boot() {
    // The stop comes after the registry applied the boot, while the
    // store has not yet synced its journal for it.
    let mut machine = Machine::created();
    machine.make();
    machine.store().hold = true;
    machine.poll();
    assert_eq!(machine.core().status(), Status::Booting);
    assert_eq!(machine.commands(), ["Boot"]);
    machine.core().stop();
    for _ in 0..4 {
        machine.pass(1_000);
        assert_eq!(machine.core().status(), Status::Booting);
        assert!(!machine.core().is_ready());
    }
    // The registry has decided. What keeps the node is its store, and it
    // ends as for a store that does not answer.
    machine.pass(1_000);
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
    assert_eq!(machine.core().next_deadline(), None);

    // The stop comes before the boot is answered, and the journal is
    // held all the same: the deadline set by the stop is still there.
    let mut machine = Machine::created();
    machine.make();
    machine.store().hold = true;
    machine.durable.borrow_mut().hold = true;
    machine.poll();
    machine.core().stop();
    machine.durable.borrow_mut().hold = false;
    machine.poll();
    assert_eq!(machine.commands(), ["Boot"]);
    assert_eq!(machine.core().status(), Status::Booting);
    machine.pass(5_000);
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));

    // A journal that is synced within the time is a boot like any other
    // under a stop: taken back in order, and nothing is left due.
    let mut machine = Machine::created();
    machine.make();
    machine.store().hold = true;
    machine.poll();
    machine.core().stop();
    machine.pass(2_000);
    machine.store().hold = false;
    for _ in 0..4 {
        machine.poll();
        assert!(!machine.core().is_ready());
    }
    assert_eq!(machine.core().status(), Status::Stopped);
    assert_eq!(machine.commands()[..2], ["Boot", "Down"]);
    assert_eq!(machine.core().next_deadline(), None);
}

#[test]
fn a_boot_that_is_refused_or_lost_is_asked_again() {
    for answer in [Answer::Refuse(SubmitError::Busy), Answer::Lose] {
        let mut machine = Machine::created();
        machine.durable.borrow_mut().answer_next = Some(answer);
        machine.start();
        assert_eq!(machine.core().status(), Status::Booting);
        // Something is due, so a host comes back.
        assert_eq!(
            machine.core().next_deadline(),
            Some(MonoTime::from_millis(1_000))
        );
        machine.pass(999);
        assert_eq!(machine.core().status(), Status::Booting);
        machine.pass(1);
        assert_eq!(machine.core().status(), Status::Running);
        let commands = machine.commands();
        let boots = commands.iter().filter(|command| **command == "Boot");
        assert_eq!(boots.count(), 1, "{commands:?}");
    }
    // With a stop already asked for there is nothing to retry for.
    let mut machine = Machine::created();
    machine.durable.borrow_mut().answer_next = Some(Answer::Refuse(SubmitError::Busy));
    machine.durable.borrow_mut().hold = true;
    machine.start();
    machine.core().stop();
    assert_eq!(machine.core().status(), Status::Stopped);
}

#[test]
fn the_store_stays_open_until_the_stop_is_applied_and_its_seals_answered() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    // The registry is slow to apply the stop.
    machine.durable.borrow_mut().hold = true;
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Stopping);
    assert!(!machine.core().is_ready());
    assert_eq!(
        machine.store().shutdowns,
        0,
        "closed before the stop applied"
    );
    machine.pass(10_000);
    assert_eq!(machine.store().shutdowns, 0);
    // It applies: the epochs are sealed while the store is still open,
    // and only then does it close.
    machine.durable.borrow_mut().hold = false;
    machine.poll();
    assert_eq!(machine.core().status(), Status::Stopped);
    assert_eq!(machine.store().shutdowns, 1);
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
    drop(machine.core.take().expect("running").into_store());
    machine.start();
    assert!(machine.store().startup().clean_shutdown);
}

#[test]
fn a_stop_whose_report_is_refused_still_closes_the_store() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.durable.borrow_mut().answer_next = Some(Answer::Refuse(SubmitError::Busy));
    machine.core().stop();
    machine.poll();
    // Nothing is unresolved, since the stop never applied: no wait.
    assert_eq!(machine.core().status(), Status::Stopped);
    assert_eq!(machine.commands(), ["Boot"]);
}

#[test]
fn a_shutdown_that_fails_is_not_a_clean_stop() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.store().fail_shutdown = true;
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
}

#[test]
fn nothing_is_committed_or_acknowledged_after_a_halt() {
    let mut machine = Machine::init();
    // The two queues are on different shards.
    let shard = |name: &str| shard_of(&queue(name), SHARDS);
    assert_ne!(shard("orders"), shard("invoices"));
    machine.publish(1, "invoices", None).expect("acknowledged");
    machine.flush();
    // The first publish of another shard, whose store waits for its open
    // marker, and a read whose page is still out.
    machine.store().hold = true;
    machine.submit(2, "orders", None);
    assert!(machine.read_as(31, "invoices", 0).is_empty());
    machine.poll();
    assert!(machine.acks().is_empty());
    // The store halts, and then its pending work completes all the same.
    machine.store().inject = Some(StoreEvent::Halted);
    machine.store().hold = false;
    machine.poll();
    machine.pass(1_000);
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
    assert!(!machine.core().is_ready());
    // The publish gets no outcome from the node, least of all a success.
    assert!(machine.acks().is_empty());
    // The read is answered, as unavailable.
    let reads = machine.core().take_reads();
    assert!(
        matches!(&reads[..], [(31, Err(ReadError::Unavailable))]),
        "{reads:?}"
    );
    assert_eq!(machine.core().next_deadline(), None);
    // What arrives later is refused.
    machine.submit(3, "orders", None);
    assert_eq!(machine.acks(), [(3, Err(PublishError::ShardUnavailable))]);
}

// A disk that was asked once and does not answer.
const HANGS: DiskWork = DiskWork {
    started: 8,
    finished: 7,
};

#[test]
fn a_node_ends_when_one_of_its_disks_hangs() {
    let hanging = [
        (Disk::Records, "writes"),
        (Disk::Records, "reads"),
        (Disk::Journal, "journal"),
        (Disk::Registry, "registry"),
    ];
    for (disk, calls) in hanging {
        let mut machine = Machine::init();
        machine.publish(1, "orders", None).expect("acknowledged");
        match calls {
            "writes" => machine.store().disks.writes = HANGS,
            "reads" => machine.store().disks.reads = HANGS,
            "journal" => machine.store().disks.journal = HANGS,
            _ => machine.durable.borrow_mut().disk = HANGS,
        }
        let mut seconds = 0;
        while machine.core().status() == Status::Running && seconds < 100 {
            // Whatever else the node asks of its disks is answered.
            for work in {
                let disks = &mut machine.store().disks;
                [&mut disks.writes, &mut disks.reads, &mut disks.journal]
            } {
                if !work.owes() {
                    work.started += 1;
                    work.finished += 1;
                }
            }
            machine.pass(1_000);
            seconds += 1;
        }
        let reason = HaltReason::DiskStuck { disk };
        assert_eq!(machine.core().status(), Status::Halted(reason));
        assert!((60..=61).contains(&seconds), "after {seconds} s");
        assert!(!machine.core().is_ready());
        machine.submit(2, "orders", None);
        assert_eq!(machine.acks(), [(2, Err(PublishError::ShardUnavailable))]);
    }
}

#[test]
fn a_stop_does_not_wait_for_ever_for_a_disk_that_hangs() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.store().hold_at_shutdown = true;
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.store().shutdowns, 1);
    machine.store().disks.writes = HANGS;
    (0..59).for_each(|_| machine.pass(1_000));
    assert_eq!(machine.core().status(), Status::Stopping);
    (0..3).for_each(|_| machine.pass(1_000));
    let reason = HaltReason::DiskStuck {
        disk: Disk::Records,
    };
    assert_eq!(machine.core().status(), Status::Halted(reason));
}

#[test]
fn a_halt_is_not_turned_into_a_clean_stop() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    // The stop runs up to the shutdown of the store, which is slow.
    machine.store().hold_at_shutdown = true;
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Stopping);
    assert_eq!(machine.store().shutdowns, 1);
    // The registry halts, and then the shutdown completes cleanly.
    machine.durable.borrow_mut().halt = true;
    machine.store().hold = false;
    machine.poll();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
}

#[test]
fn a_failed_flush_stops_the_node() {
    let mut machine = Machine::init();
    assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
    let view = Arc::clone(machine.core().view());
    let key = view.shards[0].current.expect("an epoch");
    machine.store().inject = Some(StoreEvent::Fault {
        key,
        last_durable: autobus_core::id::Offset::ZERO,
        error: StoreError::Io,
    });
    machine.poll();
    // With one member nobody can take the epoch over. Left open it would
    // keep a committed tail that can never be read.
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
}

#[test]
fn a_read_waiting_for_its_page_does_not_keep_the_host_awake() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.flush();
    machine.pass(10);
    // A read that does not wait, whose page comes from disk and is slow.
    machine.store().hold = true;
    assert!(machine.read_as(41, "orders", 0).is_empty());
    let now = machine.now();
    let next = machine.core().next_deadline();
    assert!(next.is_none_or(|due| due > now), "{next:?} at {now:?}");
    machine.store().hold = false;
    machine.poll();
    let reads = machine.core().take_reads();
    assert!(matches!(&reads[..], [(41, Ok(_))]), "{reads:?}");
}

#[test]
fn a_stop_answers_unfinished_reads_as_unavailable() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.flush();
    // One read with a page still out and one waiting for more.
    machine.store().hold = true;
    assert!(machine.read_as(51, "orders", 0).is_empty());
    assert!(machine.read_as(52, "quiet", 30_000).is_empty());
    machine.core().stop();
    let mut reads = machine.core().take_reads();
    reads.sort_by_key(|(id, _)| *id);
    assert!(
        matches!(
            &reads[..],
            [
                (51, Err(ReadError::Unavailable)),
                (52, Err(ReadError::Unavailable))
            ]
        ),
        "{reads:?}"
    );
}

#[test]
fn a_copy_does_not_wait_for_the_original_to_go() {
    let mut machine = Machine::created();
    let boot = Slot(7);
    let refusal = Answer::Refuse(SubmitError::Running { boot });
    machine.durable.borrow_mut().answer_next = Some(refusal);
    machine.start();
    let ended = Status::Halted(HaltReason::RunsElsewhere { boot });
    assert_eq!(machine.core().status(), ended);
    // Not even once nobody answers there any more.
    machine.pass(60_000);
    assert_eq!(machine.core().status(), ended);
    assert!(machine.commands().is_empty());
}

// Another voter may not have found the original, and then the boot of the copy
// is applied after all.
#[test]
fn a_copy_never_goes_on_from_a_boot_of_its_own() {
    let mut machine = Machine::init();
    let boot = machine.core().boot().expect("booted").boot_slot;
    machine.stop();
    machine.make();
    let refusal = Answer::Refuse(SubmitError::Running { boot });
    machine.durable.borrow_mut().answer_next = Some(refusal);
    machine.core().poll();
    let start = Start {
        after: Some(boot),
        nonce: machine.nonce(),
    };
    assert_eq!(machine.core().take_errand(), Some(Errand::Note(start)));
    machine.unsettled.carry_out(Errand::Note(start));
    machine.core().recorded(true);
    machine.core().poll();
    // It does not end before the start is forgotten, also not if it is told to.
    machine.core().stop();
    assert_eq!(machine.core().status(), Status::Booting);
    assert_eq!(machine.core().take_errand(), Some(Errand::Forget));
    machine.unsettled.carry_out(Errand::Forget);
    machine.core().recorded(true);
    let ended = Status::Halted(HaltReason::RunsElsewhere { boot });
    assert_eq!(machine.core().status(), ended);
    machine.kill();
    let late = Command::Boot {
        generation: GENERATION,
        node: NODE,
        expected_prev: Some(boot),
        nonce: start.nonce,
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    machine.durable.borrow_mut().foreign.push_back(vec![late]);
    machine.start();
    let status = machine.core().status();
    let is_known = matches!(status, Status::Halted(HaltReason::Superseded { .. }));
    assert!(is_known, "{status:?}");
}

#[test]
fn a_start_is_taken_back_only_if_its_boot_can_never_be_on_record() {
    // The boot of somebody else is on record.
    let (mut machine, by) = left_behind();
    let ended = Status::Halted(HaltReason::Superseded { by });
    machine.start();
    assert_eq!(machine.core().status(), ended);
    assert!(machine.unsettled.0.is_empty());
    machine.kill();
    // Nobody knows what became of the first request.
    machine.durable.borrow_mut().answer_next = Some(Answer::Lose);
    machine.start();
    assert_eq!(machine.core().status(), Status::Booting);
    machine.pass(60_000);
    assert_eq!(machine.core().status(), ended);
    assert_eq!(machine.unsettled.0.len(), 1);

    // The disk does not answer: that holds up the end for as long as a stop
    // may take, and no longer.
    let (mut machine, by) = left_behind();
    machine.make();
    machine.core().poll();
    assert!(matches!(
        machine.core().take_errand(),
        Some(Errand::Note(_))
    ));
    machine.core().recorded(true);
    machine.core().poll();
    let errand = machine.core().take_errand();
    assert!(matches!(errand, Some(Errand::TakeBack(_))), "{errand:?}");
    machine.core().stop();
    assert_eq!(machine.core().status(), Status::Booting);
    machine.set_ms(60_000);
    machine.core().poll();
    let ended = Status::Halted(HaltReason::Superseded { by });
    assert_eq!(machine.core().status(), ended);
}

#[test]
fn another_boot_of_the_node_halts_this_process() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    let mine = machine.core().boot().expect("booted");
    // Another process boots as this node, as it would after taking the
    // store over. This one only sees the result applied.
    let boot = Command::Boot {
        generation: GENERATION,
        node: NODE,
        expected_prev: Some(mine.boot_slot),
        nonce: [0xee; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    machine.durable.borrow_mut().foreign.push_back(vec![boot]);
    machine.poll();
    let status = machine.core().status();
    assert!(
        matches!(status, Status::Halted(HaltReason::Superseded { by }) if by > mine.boot_slot),
        "{status:?}"
    );
    machine.submit(2, "orders", None);
    assert_eq!(machine.acks(), [(2, Err(PublishError::ShardUnavailable))]);
}

// A node that was stopped, and at which slot another process with the nonce
// 0xee has booted as it since.
fn left_behind() -> (Machine, Slot) {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    let mine = machine.core().boot().expect("booted");
    machine.stop();
    let boot = Command::Boot {
        generation: GENERATION,
        node: NODE,
        expected_prev: Some(mine.boot_slot),
        nonce: [0xee; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    let proposal = Proposal {
        version: SCHEMA_VERSION,
        id: ProposalId {
            process: [0xee; 16],
            seq: 1,
        },
        from: None,
        commands: vec![boot],
    };
    let mut durable = machine.durable.borrow_mut();
    let slot = durable.registry.next_slot();
    let entry = durable.registry.apply(slot, &proposal).expect("in order");
    assert!(matches!(entry.outcomes[..], [Ok(Applied::Boot { .. })]));
    drop(durable);
    (machine, slot)
}

// The last boot that the store on `disk` knows of.
fn last_boot(disk: &Memory) -> Option<Slot> {
    let store = disk.copy().open(storage_config()).expect("opens");
    store.startup().last_boot.map(|boot| boot.boot_slot)
}

#[test]
fn a_store_from_before_the_last_boot_of_its_node_is_not_started() {
    let (mut machine, by) = left_behind();
    machine.start();
    let ended = Status::Halted(HaltReason::Superseded { by });
    assert_eq!(machine.core().status(), ended);
    machine.pass(60_000);
    assert_eq!(machine.core().status(), ended);
    // It is no better the second time.
    machine.crash();
    machine.start();
    assert_eq!(machine.core().status(), ended);
    let durable = machine.durable.borrow();
    let boots = durable
        .log
        .iter()
        .filter(|entry| matches!(entry, (Command::Boot { .. }, Ok(_))));
    assert_eq!(boots.count(), 1);
}

#[test]
fn a_binary_that_is_too_old_for_the_cluster_says_so_and_ends() {
    let mut machine = Machine::created();
    machine.max_version = 0;
    machine.make();
    machine.core().poll();
    let ended = Status::Halted(HaltReason::UnsupportedVersion { needed: 1 });
    assert_eq!(machine.core().status(), ended);
    // It is started over and over like that. So it leaves nothing, and does
    // not count on an answer to know that it has to take something back: voters
    // other than itself end it without one.
    assert_eq!(machine.core().take_errand(), None);
    assert!(machine.durable.borrow().log.is_empty());
    machine.kill();

    // The cluster is upgraded right before the boot is asked for.
    machine.max_version = 1;
    let refusal = Answer::Reject(Rejected::VersionTooOld { need: 2 });
    machine.durable.borrow_mut().answer_next = Some(refusal);
    machine.start();
    let ended = Status::Halted(HaltReason::UnsupportedVersion { needed: 2 });
    assert_eq!(machine.core().status(), ended);
    assert!(machine.unsettled.0.is_empty());
}

#[test]
fn a_binary_that_is_too_old_for_its_directory_says_which_version_it_needs() {
    let says = |error| not_opened(Path::new("/data/registry"), &error).to_string();
    let newer = says(OpenError::Unsupported { needed: 7 });
    let expected = "open the registry in /data/registry: the cluster runs with version 7, and";
    assert!(newer.starts_with(expected), "{newer}");
    assert!(
        newer.ends_with("start the node with a newer one"),
        "{newer}"
    );
    assert!(says(OpenError::Missing).contains("rebind-registry"));
}

// An errand is all that a node waits for while it boots, so nothing but its own
// deadlines wakes it.
#[test]
fn a_node_whose_errand_never_returns_ends_after_a_minute() {
    let is_note = |errand: &Errand| matches!(errand, Errand::Note(_));
    let is_last = |errand: &Errand| *errand == Errand::Forget;
    for hangs in [is_note as fn(&Errand) -> bool, is_last] {
        let mut machine = Machine::created();
        machine.make();
        let mut turns = 0..10;
        loop {
            assert!(turns.next().is_some(), "it goes on without that errand");
            machine.core().poll();
            if hangs(&machine.core().take_errand().expect("an errand")) {
                break;
            }
            machine.core().recorded(true);
        }
        let began = machine.clock.0.0.get();
        while machine.core().status() == Status::Booting {
            // The registry's log is on the same disk and has its answers.
            {
                let disk = &mut machine.durable.borrow_mut().disk;
                disk.started += 1;
                disk.finished += 1;
            }
            let next = machine.core().next_deadline().expect("it looks again");
            machine.clock.0.0.set(next.as_millis());
            machine.core().poll();
            assert!(machine.clock.0.0.get() < began + 100_000);
        }
        let disk = Disk::Registry;
        let ended = Status::Halted(HaltReason::DiskStuck { disk });
        assert_eq!(machine.core().status(), ended);
        let took_ms = machine.clock.0.0.get() - began;
        assert!((60_000..=61_000).contains(&took_ms), "after {took_ms} ms");
    }
}

#[test]
fn a_node_that_was_cut_off_before_its_store_knew_of_its_boot_starts_again() {
    let (mut machine, by) = left_behind();
    let after = last_boot(&machine.disk);
    assert!(after.is_some());
    let nonce = [0xee; 16];
    machine.unsettled = Unsettled(vec![Start { after, nonce }]);
    machine.start();
    assert_eq!(machine.core().status(), Status::Running);
    assert!(machine.core().boot().expect("booted").boot_slot > by);
    let acked = machine.publish(2, "orders", None);
    assert!(matches!(acked, Ok((_, _, false))), "{acked:?}");
    // The store knows of a later boot now, so none of them counts any more.
    assert!(machine.unsettled.0.is_empty());
}

#[test]
fn a_start_on_record_excuses_no_older_store_that_is_put_in_the_place_of_its_own() {
    let stopped = || {
        let mut machine = Machine::init();
        assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
        machine.stop();
        machine
    };
    // The same steps leave the same disk: that is the backup.
    let backup = stopped().disk;
    let mut machine = stopped();
    machine.start();
    let (epoch, offset, _) = machine.publish(2, "orders", None).expect("acknowledged");
    machine.stop();
    // Twice the boot is applied and the disk does nothing more.
    for left in 1..=2 {
        machine.make();
        machine.store().hold = true;
        machine.poll();
        assert_eq!(machine.core().status(), Status::Booting);
        machine.crash();
        assert_eq!(machine.unsettled.0.len(), left);
    }
    // The backup lacks a record that was acknowledged. What the starts left
    // is still beside it, as a backup has nothing in its place.
    let disk = std::mem::replace(&mut machine.disk, backup);
    machine.start();
    let status = machine.core().status();
    let is_known = matches!(status, Status::Halted(HaltReason::Superseded { .. }));
    assert!(is_known, "{status:?}");
    machine.crash();
    // That took nothing from the store which they are of.
    machine.disk = disk;
    machine.start();
    assert_eq!(machine.core().status(), Status::Running);
    let batch = machine.read("orders", 1_000).expect("a batch");
    let served = delivered(&batch);
    assert!(served.contains(&"1:1".to_owned()), "{served:?}");
    assert!(served.contains(&format!("{epoch}:{offset}")), "{served:?}");
    assert!(machine.unsettled.0.is_empty());
}

// What an earlier start asked for can be decided long after it was cut off, and
// between two requests of a later one as well.
#[test]
fn a_start_goes_on_from_each_earlier_one_of_its_store() {
    let (mut machine, first) = left_behind();
    let after = last_boot(&machine.disk);
    let starts = [[0xee; 16], [0xdd; 16]].map(|nonce| Start { after, nonce });
    machine.unsettled = Unsettled(starts.to_vec());
    machine.durable.borrow_mut().hold = true;
    machine.start();
    {
        // It hears of the first one, and cannot ask again at once.
        let mut durable = machine.durable.borrow_mut();
        durable.answer_next = Some(Answer::Refuse(SubmitError::Busy));
        durable.hold = false;
    }
    machine.poll();
    assert_eq!(machine.core().status(), Status::Booting);
    // The second one had heard of the first as well.
    let late = Command::Boot {
        generation: GENERATION,
        node: NODE,
        expected_prev: Some(first),
        nonce: [0xdd; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    machine.durable.borrow_mut().foreign.push_back(vec![late]);
    machine.pass(60_000);
    assert_eq!(machine.core().status(), Status::Running);
    assert!(machine.unsettled.0.is_empty());
}

// How far a start gets that is cut off.
#[derive(Clone, Copy, Debug)]
enum Stage {
    // Its nonce is on record.
    Note,
    // Its boot is applied.
    Boot,
    // Its store has begun the boot, and the nonce is still there.
    Store,
}

impl Machine {
    // Starts a process that dies on the way. With `power` the disk loses what
    // was not synced as well.
    fn cut_off(&mut self, stage: Stage, power: bool) {
        self.make();
        self.store().hold = !matches!(stage, Stage::Store);
        self.core().poll();
        while let Some(errand) = self.core().take_errand() {
            if errand == Errand::Forget {
                break;
            }
            self.unsettled.carry_out(errand);
            if matches!(stage, Stage::Note) {
                break;
            }
            self.core().recorded(true);
            self.core().poll();
        }
        assert_eq!(self.core().status(), Status::Booting);
        self.kill();
        if power {
            self.disk.crash();
        }
    }

    // The process dies, and the disk has all that it was given.
    fn kill(&mut self) {
        drop(self.core.take().expect("running").into_store());
    }
}

#[test]
fn whatever_cuts_starts_off_the_store_goes_on_and_no_older_one_does() {
    let (mut ran, mut refused, mut cut_off) = (0, 0, [0; 3]);
    for seed in 1..=100_u64 {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut roll = move |sides: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as usize % sides
        };
        let mut machine = Machine::init();
        // The last boot in which the node took part.
        let mut took_part = last_boot(&machine.disk);
        let mut backups: Vec<Memory> = Vec::new();
        for step in 0..40 {
            if machine.core.is_some() {
                match roll(5) {
                    0 | 1 => {
                        let acked = machine.publish(step, "orders", None);
                        acked.expect("acknowledged");
                    }
                    2 => machine.stop(),
                    3 => machine.crash(),
                    _ => machine.kill(),
                }
                continue;
            }
            match roll(6) {
                0 => {
                    machine.start();
                    assert_eq!(machine.core().status(), Status::Running, "seed {seed}");
                    assert!(machine.unsettled.0.is_empty(), "seed {seed}");
                    took_part = last_boot(&machine.disk);
                    ran += 1;
                }
                1 => backups.push(machine.disk.copy()),
                2 if !backups.is_empty() => {
                    // One of the last boot in which the node took part cannot
                    // be told from the store, and one from after that lacks
                    // nothing.
                    let backup = &backups[roll(backups.len())];
                    if last_boot(backup) >= took_part {
                        continue;
                    }
                    let disk = std::mem::replace(&mut machine.disk, backup.copy());
                    machine.start();
                    let status = machine.core().status();
                    let is_known = matches!(status, Status::Halted(HaltReason::Superseded { .. }));
                    assert!(is_known, "seed {seed}: {status:?}");
                    machine.kill();
                    machine.disk = disk;
                    refused += 1;
                }
                _ => {
                    let all = [Stage::Note, Stage::Boot, Stage::Store];
                    let at = roll(all.len());
                    machine.cut_off(all[at], roll(2) == 0);
                    cut_off[at] += 1;
                }
            }
        }
    }
    let often = [&[ran, refused][..], &cut_off].concat();
    assert!(often.iter().all(|times| *times > 100), "{often:?}");
}

// Whoever restarts a node by itself does that within minutes.
#[test]
fn starts_that_are_refused_over_and_over_never_keep_the_right_store_out() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.stop();
    let older = machine.disk.copy();
    machine.start();
    let (epoch, offset, _) = machine.publish(2, "orders", None).expect("acknowledged");
    machine.stop();
    machine.cut_off(Stage::Boot, true);
    let left = machine.unsettled.0.clone();
    assert_eq!(left.len(), 1);

    // An older store in the place of the right one, by mistake.
    let disk = std::mem::replace(&mut machine.disk, older);
    for _ in 0..=starts::KEPT {
        machine.start();
        let status = machine.core().status();
        let is_known = matches!(status, Status::Halted(HaltReason::Superseded { .. }));
        assert!(is_known, "{status:?}");
        machine.kill();
    }
    assert_eq!(machine.unsettled.0, left);
    machine.disk = disk;
    // The right one, with a binary from before an upgrade of the cluster.
    machine.max_version = 0;
    for _ in 0..=starts::KEPT {
        machine.start();
        let ended = Status::Halted(HaltReason::UnsupportedVersion { needed: 1 });
        assert_eq!(machine.core().status(), ended);
        machine.kill();
    }
    assert_eq!(machine.unsettled.0, left);

    machine.max_version = 1;
    machine.start();
    assert_eq!(machine.core().status(), Status::Running);
    let served = delivered(&machine.read("orders", 1_000).expect("a batch"));
    assert!(served.contains(&format!("{epoch}:{offset}")), "{served:?}");
}

#[test]
fn a_start_is_on_record_from_before_its_boot_until_its_store_has_begun_it() {
    let mut machine = Machine::created();
    machine.make();
    let boots = |machine: &Machine| {
        let durable = machine.durable.borrow();
        let decided = durable.log.iter();
        decided
            .filter(|(command, _)| matches!(command, Command::Boot { .. }))
            .count()
    };
    let start = Start {
        after: None,
        nonce: machine.nonce(),
    };
    machine.core().poll();
    assert_eq!(machine.core().take_errand(), Some(Errand::Note(start)));
    // It asks for nothing until that is done, however long it takes.
    machine.set_ms(60_000);
    machine.core().poll();
    assert_eq!(machine.core().take_errand(), None);
    assert_eq!(boots(&machine), 0);
    machine.core().recorded(true);
    machine.core().poll();
    assert_eq!(boots(&machine), 1);
    // The store has begun the boot, and the node takes no part yet.
    assert_eq!(machine.core().take_errand(), Some(Errand::Forget));
    assert_eq!(machine.core().status(), Status::Booting);
    machine.submit(1, "orders", None);
    assert_eq!(machine.acks(), [(1, Err(PublishError::ShardUnavailable))]);
    machine.core().recorded(true);
    machine.core().poll();
    assert_eq!(machine.core().status(), Status::Running);
    assert_eq!(machine.core().take_errand(), None);
}

#[test]
fn a_node_that_cannot_put_its_start_on_record_ends_without_a_boot() {
    let mut machine = Machine::created();
    machine.make();
    machine.core().poll();
    assert!(machine.core().take_errand().is_some());
    machine.core().recorded(false);
    machine.core().poll();
    let ended = Status::Halted(HaltReason::Storage);
    assert_eq!(machine.core().status(), ended);
    assert!(machine.durable.borrow().log.is_empty());
}

#[test]
fn a_commit_is_dated_when_it_happens_not_when_the_poll_began() {
    let mut machine = Machine::init();
    // The first store of the epoch waits for its open marker.
    machine.store().hold = true;
    machine.submit(1, "orders", Some("m"));
    machine.poll();
    assert!(machine.acks().is_empty());
    // The node now spends real time on its work: every reading of the
    // clock is 40 ms after the one before. The poll begins at zero, and
    // the store's answer is handled some readings later.
    machine.clock.0.1.set(40);
    machine.store().hold = false;
    machine.poll();
    machine.clock.0.1.set(0);
    assert_eq!(machine.acks(), [(1, Ok((1, 1, false)))]);
    // 120,039 ms after that poll began, and less than a window after the
    // commit: a retry is still a duplicate.
    machine.set_ms(120_039);
    // The host calls, as it does all the time, and the node proves that
    // it is still in contact before it takes a client's publish.
    machine.poll();
    assert_eq!(machine.publish(2, "orders", Some("m")), Ok((1, 1, true)));
}

/// With many shards it takes long to go on from a new view, and the next one is
/// there by then. There would be no end to that.
#[test]
fn views_that_take_long_do_not_keep_a_node_from_everything_else() {
    let mut machine = Machine::init();
    machine.poll();
    let before = machine.core().view().applied.0;
    let decided = |machine: &mut Machine| {
        for ask in 0..10 {
            machine.core().propose(ask, token(ADMIN));
        }
    };
    // Ten views in no time are one turn.
    decided(&mut machine);
    machine.core().turn();
    assert_eq!(machine.core().view().applied.0, before + 10);
    assert!(!machine.core().is_behind());
    // Every reading of the clock is 40 ms after the one before.
    decided(&mut machine);
    machine.clock.0.1.set(40);
    machine.core().turn();
    machine.clock.0.1.set(0);
    let taken = machine.core().view().applied.0 - before - 10;
    assert!((1..5).contains(&taken), "{taken} in one turn");
    // The rest does not wait for anything else to happen.
    assert!(machine.core().is_behind());
    machine.core().turn();
    assert_eq!(machine.core().view().applied.0, before + 20);
    assert!(!machine.core().is_behind());
}

/// A node that ran before reads the message IDs of its shards back as soon as the
/// epochs before are recovered. That is part of the time which a view takes.
#[test]
fn views_with_message_ids_to_read_back_take_long_as_well() {
    // How often one view alone is as much as a turn takes in, where every
    // reading of the clock is 40 ms after the one before.
    let long = |machine: &mut Machine| {
        machine.clock.0.1.set(40);
        let mut long = 0;
        for _ in 0..40 {
            machine.durable.borrow_mut().let_apply = Some(1);
            let before = machine.core().view().applied.0;
            machine.poll();
            let taken = machine.core().view().applied.0 - before;
            assert!(taken <= 1, "{taken}");
            long += u64::from(taken == 1 && machine.core().is_behind());
        }
        machine.clock.0.1.set(0);
        machine.durable.borrow_mut().let_apply = None;
        machine.poll();
        long
    };
    let mut machine = Machine::created();
    machine.make();
    assert_eq!(long(&mut machine), 0);
    machine
        .publish(1, "orders", Some("m"))
        .expect("acknowledged");
    machine.flush();
    machine.crash();
    machine.make();
    assert!(long(&mut machine) >= 1);
}

/// What a node asks itself takes turns like what it asks others, and its answers
/// make room.
#[test]
fn a_node_asks_itself_one_thing_after_the_other() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.flush();
    machine.crash();
    machine.make();
    machine.core().narrow();
    machine.poll();
    // One had its answer at once. The next leaves with what goes to others.
    let left = SHARDS as usize - 1;
    assert_eq!(machine.core().asked(), (left, 0));
    for _ in 0..10 {
        assert_eq!(machine.core().take_outbound(), []);
        machine.poll();
    }
    assert_eq!(machine.core().asked(), (0, 0));
    // No time has passed.
    let view = Arc::clone(machine.core().view());
    let left = view.shards.iter().flat_map(|shard| shard.unresolved());
    assert_eq!(left.count(), 0);
}

/// A registry that is slow to answer gets no more to do for that.
#[test]
fn what_ends_an_epoch_is_proposed_once_however_long_the_answer_takes() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.flush();
    let before = machine.durable.borrow().log.len();
    machine.crash();
    // The process is let in, and after that nothing is answered for a while.
    machine.durable.borrow_mut().let_apply = Some(1);
    machine.start();
    for _ in 0..30 {
        machine.pass(1_000);
    }
    assert_eq!(machine.durable.borrow().log.len(), before + 1);
    machine.durable.borrow_mut().let_apply = None;
    machine.poll();
    let ended = ended_since(&machine, before);
    assert_eq!(ended.len(), SHARDS as usize);
    assert!(ended.values().all(|times| *times == 1), "{ended:?}");
}

// How often each epoch ended by what the registry applied after the first
// `before` commands.
fn ended_since(machine: &Machine, before: usize) -> BTreeMap<EpochKey, u32> {
    let mut ended = BTreeMap::new();
    for (command, _) in &machine.durable.borrow().log[before..] {
        if let Command::Decided { key, .. } | Command::SealClean { key, .. } = command {
            *ended.entry(*key).or_insert(0) += 1;
        }
    }
    ended
}

/// There will be no other answer to it, so nothing may wait for one.
#[test]
fn what_ends_an_epoch_is_proposed_again_after_the_registry_refused_it() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.flush();
    let before = machine.durable.borrow().log.len();
    machine.crash();
    // The first thing after the process is let in.
    machine.durable.borrow_mut().hold = true;
    machine.start();
    machine.durable.borrow_mut().answer_next = Some(Answer::Refuse(SubmitError::Busy));
    machine.durable.borrow_mut().hold = false;
    machine.poll();
    assert!(machine.durable.borrow().answer_next.is_none());
    assert_eq!(ended_since(&machine, before).len(), 0);
    for _ in 0..5 {
        machine.pass(1_000);
    }
    assert_eq!(ended_since(&machine, before).len(), SHARDS as usize);
}

#[test]
fn a_success_nobody_took_is_not_handed_over_after_a_halt() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    // Acknowledged from memory, and the host has not come for the answer
    // yet.
    machine.submit(2, "orders", None);
    // The store halts: what it held in memory is gone.
    machine.store().inject = Some(StoreEvent::Halted);
    machine.poll();
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
    // The publisher is told nothing, and counts the outcome as unknown.
    assert!(machine.acks().is_empty());
}

#[test]
fn a_refusal_made_before_a_halt_is_still_delivered() {
    let mut machine = Machine::init();
    // Refused for a reason that stays true whatever happens next: the
    // publisher asks for a longer window than the cluster has.
    machine.core().publish(
        1,
        Publish {
            queue: queue("orders"),
            msg_id: Some(Bytes::from_static(b"m")),
            headers: Bytes::new(),
            payload: Bytes::from_static(b"payload"),
            expected_generation: None,
            min_dedup_ms: Some(u64::MAX),
        },
    );
    machine.store().inject = Some(StoreEvent::Halted);
    machine.poll();
    assert_eq!(
        machine.acks(),
        [(
            1,
            Err(PublishError::DedupWindowTooShort {
                effective_ms: 120_000
            })
        )]
    );
}

#[test]
fn a_store_fault_saves_what_the_store_still_holds_and_never_ends_clean() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    machine.publish(2, "invoices", None).expect("acknowledged");
    machine.flush();
    // Acknowledged from memory on another shard than the one that fails.
    machine.publish(3, "invoices", None).expect("acknowledged");
    let view = Arc::clone(machine.core().view());
    let failed = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    machine.store().inject = Some(StoreEvent::Fault {
        key: failed,
        last_durable: autobus_core::id::Offset::ZERO,
        error: StoreError::Io,
    });
    machine.poll();
    // The node stops serving at once and ends as failed, not as stopped.
    assert!(!machine.core().is_ready());
    machine.poll();
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
    assert_eq!(machine.store().shutdowns, 1, "the store was not closed");
    // Only what reached the disk survives the process. The record on the
    // other shard did: the store was closed in order before the node
    // ended.
    machine.crash();
    machine.start();
    let batch = machine.read("invoices", 0).expect("a batch");
    assert_eq!(delivered(&batch), ["1:1", "1:2"]);
}

#[test]
fn an_unknown_boot_under_a_stop_does_not_end_as_a_clean_stop() {
    let mut machine = Machine::created();
    // Nobody knows what became of the boot, and a stop is asked for.
    machine.durable.borrow_mut().answer_next = Some(Answer::Lose);
    machine.start();
    machine.core().stop();
    machine.poll();
    assert_eq!(machine.core().status(), Status::Booting);
    // What made the outcome unknown shows itself: the registry halts. The
    // node ends with that, not as stopped.
    machine.durable.borrow_mut().halt = true;
    machine.poll();
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));

    // Without a halt the boot is asked again, applies, and is then taken
    // back in order.
    let mut machine = Machine::created();
    machine.durable.borrow_mut().answer_next = Some(Answer::Lose);
    machine.start();
    machine.core().stop();
    machine.pass(1_000);
    machine.poll();
    assert_eq!(machine.core().status(), Status::Stopped);
    assert_eq!(machine.commands()[..2], ["Boot", "Down"]);
}

fn fault(machine: &mut Machine) {
    let view = Arc::clone(machine.core().view());
    let key = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    machine.store().inject = Some(StoreEvent::Fault {
        key,
        last_durable: autobus_core::id::Offset::ZERO,
        error: StoreError::Io,
    });
    machine.poll();
}

#[test]
fn a_failed_node_asks_nothing_of_its_store_once_the_grace_ran_out() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    // The store cannot close while something holds it.
    machine.store().busy_at_shutdown = true;
    fault(&mut machine);
    machine.pass(4_999);
    assert_eq!(machine.core().status(), Status::Stopping);
    // It lets go exactly when the grace ends. The node does not start a
    // close now that it could no longer wait for.
    machine.store().busy_at_shutdown = false;
    machine.pass(1);
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
    assert_eq!(machine.store().shutdowns, 0);
}

#[test]
fn a_failed_node_waits_for_its_store_no_longer_than_the_grace() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    // The close is accepted and then never completes.
    machine.store().hold_at_shutdown = true;
    fault(&mut machine);
    machine.pass(4_999);
    assert_eq!(machine.core().status(), Status::Stopping);
    machine.pass(1);
    assert_eq!(machine.core().status(), Status::Halted(HaltReason::Storage));
    assert_eq!(machine.store().shutdowns, 1);
}
