//! The machines of one process and the plumbing between them.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClientKey, EpochKey, Incarnation, NodeId, Offset, Permissions, ShardId, Slot,
};
use autobus_core::ingress::{
    Publish, PublishAck, PublishError, PublishInfo, ReadBatch, ReadError, ReadRequest,
};
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::registry::{
    Applied, Command, HaltReason, RegistryClient, RegistryEvent, RegistryView, RequestId,
};
use autobus_core::store::{
    LocalStore, ReadOp, Started, StoreError, StoreEvent, StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Reply, Request};
use autobus_shard::coordinator::{self, Coordinator};
use autobus_shard::reader::{Reader, Step};
use autobus_shard::replica::{self, Replica};
use autobus_shard::sequencer::{self, IdReadiness, Limits, Sequencer, Token};

/// What a node needs to know about itself.
#[derive(Clone, Debug)]
pub struct Config {
    /// The identity the registry gave this node at admission.
    pub node: NodeId,
    /// A value fresh for this process start. A retry of the same start
    /// repeats it.
    pub nonce: [u8; 16],
    /// The version of this binary.
    pub binary_version: String,
    /// The highest cluster version this binary supports.
    pub max_cluster_version: u32,
    /// Bounds of each sequencer.
    pub limits: Limits,
    /// How long a publish may wait for admission.
    pub admission_budget_ms: u64,
}

/// How long the store may take to fetch one stretch of a read from disk.
const STORE_READ_BUDGET: Duration = Duration::from_secs(5);

/// Identifies one read to its caller.
pub type ReadId = u64;

/// Where the node stands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    /// The boot is requested and not yet applied, or the store is opening
    /// its journal for it.
    Booting,
    /// The node serves.
    Running,
    /// The node reported its stop and is closing what it can.
    Stopping,
    /// The store is closed. Nothing further happens.
    Stopped,
    /// The node stopped for good and says why.
    Halted(HaltReason),
}

// The machines of one boot.
struct Process {
    boot: Incarnation,
    replica: Replica,
    sequencers: BTreeMap<ShardId, Sequencer>,
    coordinator: Coordinator,
}

// Messages and proposals waiting to be carried out.
enum Work {
    Propose(Vec<Command>),
    Request(Request),
    ToSequencer(Reply),
    ToCoordinator(Reply),
    Verify(EpochKey, Slot, OffsetRange),
}

struct Read {
    reader: Reader,
    shard: ShardId,
    // The store read in flight, if any.
    waiting: Option<(Ticket, ReadOp)>,
    deadline: MonoTime,
}

/// One node: its registry handle, its store and the shard machines of the
/// current process.
pub struct Core<S, R> {
    config: Config,
    store: S,
    registry: R,
    view: Arc<RegistryView>,
    status: Status,
    boot_request: Option<RequestId>,
    opening: Option<(Ticket, Incarnation)>,
    process: Option<Process>,
    work: VecDeque<Work>,
    verifying: BTreeMap<Ticket, (EpochKey, OffsetRange)>,
    reads: BTreeMap<ReadId, Read>,
    acks: Vec<(Token, Result<PublishAck, PublishError>)>,
    finished: Vec<(ReadId, Result<ReadBatch, ReadError>)>,
    // The tick sequence last seen, when it was first seen here, and whether
    // a tick on that base is already proposed.
    tick: (u64, MonoTime, bool),
    shutdown: Option<Ticket>,
    full: bool,
    // Whether this start is the first the store has seen.
    first_boot: bool,
    // For each epoch the store found dirty when it opened, the commit it
    // had saved: the most this node serves of it before it is recovered.
    saved_commits: BTreeMap<EpochKey, Offset>,
    now: MonoTime,
    wall_ms: u64,
}

impl<S: LocalStore, R: RegistryClient> Core<S, R> {
    /// Starts a node on an opened store and registry handle by requesting
    /// its boot. Nothing is served until the registry applies it.
    pub fn new(config: Config, store: S, mut registry: R, now: MonoTime) -> Self {
        let view = registry.view();
        let startup = store.startup();
        let first_boot = startup.last_boot.is_none();
        let full = startup.full;
        let saved_commits = startup
            .epochs
            .iter()
            .filter(|survivor| !survivor.clean)
            .map(|survivor| (survivor.key, survivor.saved_commit.min(survivor.durable)))
            .collect();
        let expected_prev = view.nodes.get(&config.node).and_then(|node| node.boot);
        let boot_request = view.active_generation().map(|generation| {
            registry.submit(vec![Command::Boot {
                generation,
                node: config.node,
                expected_prev,
                nonce: config.nonce,
                binary_version: config.binary_version.clone(),
                max_cluster_version: config.max_cluster_version,
            }])
        });
        let tick = (view.tick_seq, now, false);
        Self {
            config,
            store,
            registry,
            view,
            status: Status::Booting,
            boot_request,
            opening: None,
            process: None,
            work: VecDeque::new(),
            verifying: BTreeMap::new(),
            reads: BTreeMap::new(),
            acks: Vec::new(),
            finished: Vec::new(),
            tick,
            shutdown: None,
            full,
            first_boot,
            saved_commits,
            now,
            wall_ms: 0,
        }
    }

    /// Where the node stands.
    pub fn status(&self) -> Status {
        self.status
    }

    /// Whether the node admits clients: it is running and its store has
    /// room.
    pub fn is_ready(&self) -> bool {
        self.status == Status::Running && !self.full
    }

    /// The latest applied registry state.
    pub fn view(&self) -> &Arc<RegistryView> {
        &self.view
    }

    /// What `key` may do.
    pub fn permissions(&self, key: &ClientKey) -> Permissions {
        self.view.permissions(key)
    }

    /// The incarnation of this process, once its boot is applied.
    pub fn boot(&self) -> Option<Incarnation> {
        self.process.as_ref().map(|process| process.boot)
    }

    /// The store, for a host that owns its lifetime.
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Gives the store back, for a host that closes or reopens it.
    pub fn into_store(self) -> S {
        self.store
    }

    /// Moves everything the registry and the store have reported and runs
    /// what is due. `wall_ms` is the wall clock in milliseconds since the
    /// Unix epoch.
    pub fn poll(&mut self, now: MonoTime, wall_ms: u64) {
        self.now = now;
        self.wall_ms = wall_ms;
        self.settle();
        self.timers();
        self.settle();
    }

    /// When [`poll`](Self::poll) next has something to do without news from
    /// the registry or the store.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        let tick_interval = Duration::from_millis(self.view.cluster.settings.tick_interval_ms);
        let tick =
            (self.status == Status::Running && !self.tick.2).then(|| self.tick.1 + tick_interval);
        let machines = self.process.iter().flat_map(|process| {
            process
                .sequencers
                .values()
                .map(Sequencer::next_deadline)
                .chain([process.coordinator.next_deadline()])
        });
        let reads = self.reads.values().map(|read| Some(read.deadline));
        machines.chain(reads).chain([tick]).flatten().min()
    }

    /// Admits one publish. Its outcome is collected with
    /// [`take_acks`](Self::take_acks).
    pub fn publish(&mut self, token: Token, publish: Publish) {
        let shard = shard_of(&publish.queue, self.view.cluster.shard_count);
        let (now, wall_ms) = (self.now, self.wall_ms);
        let mut out = Vec::new();
        let sequencer = self
            .process
            .as_mut()
            .filter(|_| self.status == Status::Running && !self.full)
            .and_then(|process| process.sequencers.get_mut(&shard));
        match sequencer {
            Some(sequencer) => sequencer.publish(now, wall_ms, token, publish, &mut out),
            // No sequencer for the shard runs here. With one node there is
            // nowhere to forward to.
            None => self.acks.push((token, Err(PublishError::ShardUnavailable))),
        }
        self.route_sequencer(out);
        self.settle();
    }

    /// Outcomes of publishes since the last call.
    pub fn take_acks(&mut self) -> Vec<(Token, Result<PublishAck, PublishError>)> {
        std::mem::take(&mut self.acks)
    }

    /// What a publisher to `queue` may learn before it publishes.
    pub fn publish_info(&self, queue: &QueueName) -> Result<PublishInfo, PublishError> {
        let generation = self
            .view
            .active_generation()
            .ok_or(PublishError::ShardUnavailable)?;
        let shard_id = shard_of(queue, self.view.cluster.shard_count);
        let shard = self
            .view
            .shard(shard_id)
            .ok_or(PublishError::ShardUnavailable)?;
        let current = shard.current();
        let ready = self.is_ready() && current.is_some() && shard.store_gate.is_some();
        Ok(PublishInfo {
            generation,
            shard: shard_id,
            epoch: current.map(|epoch| epoch.key.epoch),
            dedup_window_ms: current.map_or(self.view.cluster.settings.dedup_window_ms, |epoch| {
                epoch.dedup_window_ms
            }),
            ready,
            id_ready: ready && shard.unresolved().next().is_none() && shard.id_hold.is_none(),
            max_payload: self.view.cluster.max_payload,
            admission_budget_ms: self.config.admission_budget_ms,
        })
    }

    /// Starts one read. Its batch is collected with
    /// [`take_reads`](Self::take_reads).
    pub fn read(&mut self, id: ReadId, request: ReadRequest) {
        if self.status != Status::Running {
            self.finished.push((id, Err(ReadError::Unavailable)));
            return;
        }
        let shard_id = shard_of(&request.queue, self.view.cluster.shard_count);
        let Some(shard) = self.view.shard(shard_id) else {
            self.finished.push((id, Err(ReadError::Unavailable)));
            return;
        };
        let deadline = self.now + Duration::from_millis(request.wait_ms);
        match Reader::new(request, &self.view, shard, self.committed(shard_id)) {
            Ok(reader) => {
                let reader = reader.limit_local(self.saved_commits.clone());
                self.reads.insert(
                    id,
                    Read {
                        reader,
                        shard: shard_id,
                        waiting: None,
                        deadline,
                    },
                );
                self.step_read(id);
            }
            Err(error) => self.finished.push((id, Err(error))),
        }
    }

    /// Batches of reads that finished since the last call.
    pub fn take_reads(&mut self) -> Vec<(ReadId, Result<ReadBatch, ReadError>)> {
        std::mem::take(&mut self.finished)
    }

    /// Begins a graceful stop: the node reports it, answers the seals that
    /// follow, then flushes and closes its store. Keep calling
    /// [`poll`](Self::poll) until the status is [`Status::Stopped`].
    pub fn stop(&mut self) {
        if self.status != Status::Running {
            return;
        }
        self.status = Status::Stopping;
        if let Some(process) = &self.process {
            self.work.push_back(Work::Propose(vec![Command::Down {
                incarnation: process.boot,
            }]));
        }
        for (id, read) in std::mem::take(&mut self.reads) {
            self.finished.push((id, read.reader.finish()));
        }
        self.settle();
    }

    // The commit this node knows for the current epoch of `shard`.
    fn committed(&self, shard: ShardId) -> Offset {
        let current = self.view.shard(shard).and_then(|s| s.current);
        self.process
            .as_ref()
            .and_then(|process| process.sequencers.get(&shard))
            .filter(|sequencer| current == Some(sequencer.key()))
            .map_or(Offset::ZERO, Sequencer::committed)
    }

    // Runs until neither the registry, the store nor the machines have
    // anything further to say.
    fn settle(&mut self) {
        loop {
            let mut moved = false;
            while let Some(event) = self.registry.poll() {
                moved = true;
                self.on_registry(event);
            }
            while let Some(event) = self.store.poll() {
                moved = true;
                self.on_store(event);
            }
            if let Some(work) = self.work.pop_front() {
                moved = true;
                self.carry_out(work);
            }
            if !moved {
                break;
            }
        }
        self.finish_stop();
    }

    fn on_registry(&mut self, event: RegistryEvent) {
        match event {
            RegistryEvent::Applied { view, .. } => {
                if view.tick_seq != self.tick.0 {
                    self.tick = (view.tick_seq, self.now, false);
                }
                self.view = view;
                self.show_view();
            }
            RegistryEvent::Completed {
                request, outcomes, ..
            } if Some(request) == self.boot_request => {
                self.boot_request = None;
                match outcomes.first() {
                    Some(Ok(Applied::Boot { incarnation })) => self.open(*incarnation),
                    // The registry holds a boot this process did not make,
                    // or refuses this binary: there is nothing to run as.
                    _ => {
                        self.status = Status::Halted(HaltReason::Superseded {
                            by: self.view.applied,
                        })
                    }
                }
            }
            RegistryEvent::Halted(reason) => {
                self.status = Status::Halted(reason);
                self.process = None;
            }
            // A proposal is conditional at the registry. Its outcome shows
            // in the next view, and the machines make it again if not.
            RegistryEvent::Completed { .. }
            | RegistryEvent::Barrier { .. }
            | RegistryEvent::Unknown { .. }
            | RegistryEvent::Refused { .. } => {}
        }
    }

    // Starts the journal generation of this boot. The machines come to
    // life once it is synced.
    fn open(&mut self, boot: Incarnation) {
        match self.store.submit(StoreOp::BeginBoot(boot), self.now) {
            Ok(Started::Ready(_)) => self.start(boot),
            Ok(Started::Pending(ticket)) => self.opening = Some((ticket, boot)),
            Err(_) => self.status = Status::Halted(HaltReason::Storage),
        }
    }

    fn start(&mut self, boot: Incarnation) {
        let mut coordinator = Coordinator::new(boot, Arc::clone(&self.view));
        // Every voter may act for a shard with no current epoch. With one
        // voter that is this node.
        coordinator.set_leads(true);
        self.process = Some(Process {
            boot,
            replica: Replica::new(boot, Arc::clone(&self.view)),
            sequencers: BTreeMap::new(),
            coordinator,
        });
        self.status = Status::Running;
        self.show_view();
    }

    fn on_store(&mut self, event: StoreEvent) {
        let now = self.now;
        match event {
            StoreEvent::Complete { ticket, result } => {
                if self.opening.is_some_and(|(opening, _)| opening == ticket) {
                    let (_, boot) = self.opening.take().expect("checked");
                    match result {
                        Ok(_) => self.start(boot),
                        Err(_) => self.status = Status::Halted(HaltReason::Storage),
                    }
                } else if self.shutdown == Some(ticket) {
                    self.shutdown = None;
                    self.status = Status::Stopped;
                } else if let Some((key, range)) = self.verifying.remove(&ticket) {
                    let mut out = Vec::new();
                    if let Some(process) = &mut self.process {
                        match result {
                            Ok(StoreReply::Verified(receipt)) => {
                                process.coordinator.on_verified(now, receipt, &mut out);
                            }
                            _ => process.coordinator.on_verify_failed(now, key, range),
                        }
                    }
                    self.route_coordinator(out);
                } else if let Some(id) = self
                    .reads
                    .iter()
                    .find(|(_, read)| read.waiting.as_ref().is_some_and(|(t, _)| *t == ticket))
                    .map(|(id, _)| *id)
                {
                    self.on_read(id, result);
                } else {
                    self.replica_event(StoreEvent::Complete { ticket, result });
                }
            }
            StoreEvent::Capacity { full } => {
                self.full = full;
                self.replica_event(StoreEvent::Capacity { full });
            }
            // The store takes no further work, so neither does the node.
            // Whatever was in flight ends as its caller's unknown outcome.
            StoreEvent::Halted => self.status = Status::Halted(HaltReason::Storage),
            other => self.replica_event(other),
        }
    }

    fn replica_event(&mut self, event: StoreEvent) {
        let now = self.now;
        let mut out = Vec::new();
        if let Some(process) = &mut self.process {
            process
                .replica
                .on_store_event(&mut self.store, now, event, &mut out);
        }
        self.route_replica(out);
    }

    fn carry_out(&mut self, work: Work) {
        let now = self.now;
        match work {
            Work::Propose(commands) => {
                self.registry.submit(commands);
            }
            Work::Request(request) => self.request(request),
            Work::ToSequencer(reply) => {
                let mut out = Vec::new();
                if let Some(process) = &mut self.process {
                    for sequencer in process.sequencers.values_mut() {
                        sequencer.on_reply(now, reply.clone(), &mut out);
                    }
                }
                self.route_sequencer(out);
                self.wake_reads();
            }
            Work::ToCoordinator(reply) => {
                let mut out = Vec::new();
                if let Some(process) = &mut self.process {
                    process.coordinator.on_reply(now, reply, &mut out);
                }
                self.route_coordinator(out);
            }
            Work::Verify(key, decided_at, range) => {
                let op = StoreOp::Verify {
                    key,
                    decided_at,
                    range,
                };
                let mut out = Vec::new();
                match self.store.submit(op, now) {
                    Ok(Started::Pending(ticket)) => {
                        self.verifying.insert(ticket, (key, range));
                    }
                    Ok(Started::Ready(StoreReply::Verified(receipt))) => {
                        if let Some(process) = &mut self.process {
                            process.coordinator.on_verified(now, receipt, &mut out);
                        }
                    }
                    _ => {
                        if let Some(process) = &mut self.process {
                            process.coordinator.on_verify_failed(now, key, range);
                        }
                    }
                }
                self.route_coordinator(out);
            }
        }
    }

    // Delivers a request addressed to this node.
    fn request(&mut self, request: Request) {
        let now = self.now;
        let node = self.config.node;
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
                Some(sequencer) => sequencer.on_stop(node, *stop, &mut out),
                // The sequencer ran in an earlier boot of this node. This
                // process holds the store that boot held until it died.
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
            .on_request(&mut self.store, now, node, request, &mut out);
        self.route_replica(out);
    }

    // Shows the latest view to every machine and starts a sequencer for
    // each current epoch this boot sequences.
    fn show_view(&mut self) {
        let now = self.now;
        let view = Arc::clone(&self.view);
        let first_boot = self.first_boot;
        let limits = self.config.limits;
        let stopping = self.status != Status::Running;
        let Some(process) = &mut self.process else {
            return;
        };
        process.replica.on_view(Arc::clone(&view));
        for shard in &view.shards {
            let Some(current) = shard.current() else {
                continue;
            };
            if stopping
                || current.sequencer != process.boot
                || process.sequencers.contains_key(&shard.shard)
            {
                continue;
            }
            // A store that has seen an earlier boot may hold message IDs
            // still inside their window. Until they are loaded, wait one
            // out.
            let ids = if first_boot {
                IdReadiness::Ready
            } else {
                IdReadiness::Incomplete
            };
            let sequencer =
                Sequencer::new(current, process.boot, Arc::clone(&view), limits, ids, now);
            process.sequencers.insert(shard.shard, sequencer);
        }
        let mut out = Vec::new();
        for sequencer in process.sequencers.values_mut() {
            sequencer.on_view(now, Arc::clone(&view), &mut out);
        }
        let mut recovery = Vec::new();
        process.coordinator.on_view(now, view, &mut recovery);
        self.route_sequencer(out);
        self.route_coordinator(recovery);
        self.wake_reads();
    }

    fn route_sequencer(&mut self, out: Vec<sequencer::Output>) {
        for output in out {
            match output {
                sequencer::Output::Send { to, request } if to == self.config.node => {
                    self.work.push_back(Work::Request(request));
                }
                // Another node: there is no link to carry it yet.
                sequencer::Output::Send { .. } => {}
                sequencer::Output::Ack { token, result } => self.acks.push((token, result)),
                sequencer::Output::Propose(command) => {
                    self.work.push_back(Work::Propose(vec![command]));
                }
                sequencer::Output::Reply { reply, .. } => {
                    self.work.push_back(Work::ToCoordinator(reply));
                }
                sequencer::Output::CatchUp { .. } => {}
            }
        }
    }

    fn route_coordinator(&mut self, out: Vec<coordinator::Output>) {
        for output in out {
            match output {
                coordinator::Output::Send { to, request } if to == self.config.node => {
                    self.work.push_back(Work::Request(request));
                }
                coordinator::Output::Send { .. } => {}
                coordinator::Output::Propose(commands) => {
                    self.work.push_back(Work::Propose(commands));
                }
                coordinator::Output::Verify {
                    key,
                    decided_at,
                    range,
                } => self.work.push_back(Work::Verify(key, decided_at, range)),
            }
        }
    }

    fn route_replica(&mut self, out: Vec<replica::Output>) {
        for output in out {
            match output {
                replica::Output::Send { to, reply } if to == self.config.node => {
                    self.work.push_back(match reply {
                        Reply::Store { .. } | Reply::Durable { .. } => Work::ToSequencer(reply),
                        other => Work::ToCoordinator(other),
                    });
                }
                replica::Output::Send { .. } | replica::Output::CatchUp { .. } => {}
            }
        }
    }

    fn timers(&mut self) {
        let now = self.now;
        self.store.advance(now, self.view.time_ms);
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
        // Registry time advances by what passed here since the last tick
        // applied. One tick per base: the registry accepts no more.
        let (seq, since, proposed) = self.tick;
        let elapsed = now.saturating_since(since);
        let interval = Duration::from_millis(self.view.cluster.settings.tick_interval_ms);
        if self.status == Status::Running && !proposed && elapsed >= interval {
            self.tick.2 = true;
            self.work.push_back(Work::Propose(vec![Command::Tick {
                base_seq: seq,
                delta_ms: elapsed.as_millis() as u64,
            }]));
        }
        let due: Vec<ReadId> = self
            .reads
            .iter()
            .filter(|(_, read)| read.waiting.is_none() && now >= read.deadline)
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            if let Some(read) = self.reads.remove(&id) {
                self.finished.push((id, read.reader.finish()));
            }
        }
    }

    // Lets every parked read look again: the commit or the view moved.
    fn wake_reads(&mut self) {
        let parked: Vec<ReadId> = self
            .reads
            .iter()
            .filter(|(_, read)| read.waiting.is_none())
            .map(|(id, _)| *id)
            .collect();
        for id in parked {
            self.step_read(id);
        }
    }

    fn step_read(&mut self, id: ReadId) {
        loop {
            let Some(read) = self.reads.get(&id) else {
                return;
            };
            let shard_id = read.shard;
            let committed = self.committed(shard_id);
            let view = Arc::clone(&self.view);
            let Some(shard) = view.shard(shard_id) else {
                return;
            };
            let now = self.now;
            let Some(read) = self.reads.get_mut(&id) else {
                return;
            };
            // The store gets its own time to fetch a stretch from disk.
            // How long the batch may wait for new records is another matter.
            match read.reader.step(shard, committed, now + STORE_READ_BUDGET) {
                Step::Read(op) => match self.store.submit(StoreOp::Read(op.clone()), now) {
                    Ok(Started::Ready(StoreReply::Page(page))) => {
                        read.reader.on_page(shard, committed, &op, page);
                    }
                    Ok(Started::Pending(ticket)) => {
                        read.waiting = Some((ticket, op));
                        return;
                    }
                    Ok(Started::Ready(_)) => read.reader.on_error(StoreError::Invalid),
                    Err(error) => read.reader.on_error(error),
                },
                // A read that may wait stays until it has something to
                // deliver or its time is up.
                Step::Idle if !read.reader.has_items() && now < read.deadline => return,
                Step::Idle => {
                    if let Some(read) = self.reads.remove(&id) {
                        self.finished.push((id, read.reader.finish()));
                    }
                    return;
                }
                Step::Done(result) => {
                    self.reads.remove(&id);
                    self.finished.push((id, result));
                    return;
                }
            }
        }
    }

    fn on_read(&mut self, id: ReadId, result: Result<StoreReply, StoreError>) {
        let Some(shard_id) = self.reads.get(&id).map(|read| read.shard) else {
            return;
        };
        // The page is judged against the state as it is now: the registry
        // may have moved while the store worked.
        let committed = self.committed(shard_id);
        let view = Arc::clone(&self.view);
        if let Some(read) = self.reads.get_mut(&id)
            && let Some((_, op)) = read.waiting.take()
        {
            match (result, view.shard(shard_id)) {
                (Ok(StoreReply::Page(page)), Some(shard)) => {
                    read.reader.on_page(shard, committed, &op, page);
                }
                (Ok(_), _) => read.reader.on_error(StoreError::Invalid),
                (Err(error), _) => read.reader.on_error(error),
            }
        }
        self.step_read(id);
    }

    // Once a stopping node has nothing left in flight, it closes its store.
    fn finish_stop(&mut self) {
        if self.status != Status::Stopping || self.shutdown.is_some() || !self.work.is_empty() {
            return;
        }
        let _ = self.store.submit(StoreOp::Drain, self.now);
        match self.store.submit(StoreOp::Shutdown, self.now) {
            Ok(Started::Pending(ticket)) => self.shutdown = Some(ticket),
            Ok(Started::Ready(_)) => self.status = Status::Stopped,
            // Reads still hold the store. Try again on the next call.
            Err(StoreError::Busy) => {}
            Err(_) => self.status = Status::Halted(HaltReason::Storage),
        }
    }
}
