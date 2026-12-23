//! Joins consensus, the log and the state machine, on whatever thread may
//! block on a sync.

use std::collections::{BTreeMap, VecDeque};
use std::io;

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{NodeId, ReplicaId, Slot};
use autobus_core::peer::Origin;
use autobus_core::registry::{
    Bootstrap, Genesis, HaltReason, ProposalId, RegistryEvent, Rejected, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::RegistryMessage;
use bytes::Bytes;
use quepaxa::{Action, Entry, Error, Frame, Input, Outbound, PersistId, Replica, Timestamp};

use crate::consensus::{Checkpoint, config, link_class, max_payload, member, mono_time, timestamp};
use crate::files::Files;
use crate::log::{Log, MAX_RECORD, OpenError};
use crate::machine::{Registry, SnapshotError, decode_proposal, founding};
use crate::peer::Outbox;

/// How much is applied and written from one snapshot to the next.
const INTERVAL: Written = Written {
    slots: 10_000,
    bytes: 64 << 20,
};
/// How much a snapshot waits for before it replaces the log. A replica that
/// is behind by less than this goes on from the log. If a snapshot counted
/// at once, everyone would need it who had not applied its last slot.
const LAG: Written = Written {
    slots: INTERVAL.slots / 10,
    bytes: INTERVAL.bytes / 10,
};

/// What a client asks of the engine.
#[derive(Debug)]
pub(crate) enum Request {
    Submit {
        id: RequestId,
        /// The name that `payload` carries.
        proposal: ProposalId,
        payload: Bytes,
    },
    Barrier {
        id: RequestId,
        started: MonoTime,
    },
}

impl Request {
    pub fn id(&self) -> RequestId {
        match self {
            Self::Submit { id, .. } | Self::Barrier { id, .. } => *id,
        }
    }
}

/// Which replica an engine runs, and how it reaches the others.
pub(crate) struct Seat {
    pub genesis: Genesis,
    pub replica: ReplicaId,
    /// Fresh and unpredictable at every start.
    pub seed: [u8; 32],
    pub outbox: Box<dyn Outbox>,
}

/// Why an engine cannot go on.
enum Failure {
    Io(io::Error),
    Halt(HaltReason),
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<HaltReason> for Failure {
    fn from(reason: HaltReason) -> Self {
        Self::Halt(reason)
    }
}

impl Failure {
    fn halts(self) -> HaltReason {
        match self {
            Self::Io(_) => HaltReason::Storage,
            Self::Halt(reason) => reason,
        }
    }

    /// Why a registry that would halt at once does not open.
    fn refuses(self) -> OpenError {
        match self {
            Self::Io(error) => OpenError::Io(error),
            Self::Halt(HaltReason::UnsupportedVersion { needed }) => {
                OpenError::Unsupported { needed }
            }
            Self::Halt(_) => OpenError::Corrupt("a log entry does not decode"),
        }
    }
}

/// What has to be durable before anything that waits for it.
#[derive(Default)]
struct Writes {
    /// What to replace the log with. The records then stand for everything
    /// written before that the snapshot does not cover.
    replace: Option<Snapshot>,
    records: Vec<Bytes>,
    then: Vec<Outbound>,
    /// Reported when all of it is durable.
    last: Option<PersistId>,
}

/// The state after one slot.
struct Snapshot {
    through: Slot,
    state: Bytes,
    /// The state of the replica after that slot.
    core: Bytes,
}

/// What was applied and written since the last snapshot.
#[derive(Clone, Copy, Default)]
struct Written {
    slots: u64,
    bytes: u64,
}

impl Written {
    fn reaches(&self, limit: Self) -> bool {
        self.slots >= limit.slots || self.bytes >= limit.bytes
    }
}

pub(crate) struct Engine<F> {
    now: MonoTime,
    replica: Replica,
    outbox: Box<dyn Outbox>,
    log: Log<F>,
    registry: Registry,
    max_payload: u32,
    /// What the replica asked for and nobody carried out yet, in its order.
    actions: VecDeque<Action>,
    writes: Writes,
    /// The newest snapshot, until it replaces the log.
    snapshot: Option<Snapshot>,
    /// Goes with the replacement that the replica was just told to make.
    replacement: Option<Snapshot>,
    written: Written,
    interval: Written,
    lag: Written,
    /// Not handed to the replica yet, so that they can share a slot.
    submitted: Vec<(RequestId, ProposalId, Bytes)>,
    /// Handed to the replica and not found in the log.
    open: BTreeMap<ProposalId, RequestId>,
    /// When each open barrier was requested.
    barriers: BTreeMap<quepaxa::ProposalId, (RequestId, MonoTime)>,
}

impl<F: Files> Engine<F> {
    /// Creates a registry that has applied `bootstrap` at slot 0. The group
    /// has to begin with the voter that this makes.
    pub fn create(files: F, seat: Seat, bootstrap: Bootstrap) -> Result<Self, OpenError> {
        let proposal = founding(bootstrap);
        let mut trial = Registry::new();
        let entry = trial
            .apply(Slot(0), &proposal)
            .map_err(|error| Failure::Halt(error.halts(Slot(0))).refuses())?;
        if let Some(Err(rejected)) = entry.outcomes.into_iter().next() {
            return Err(OpenError::Rejected(rejected));
        }
        let fits = trial.view().is_some_and(|view| {
            view.active_generation() == Some(seat.genesis.generation)
                && view.cluster.voters == seat.genesis.voters
                && seat.genesis.voters == [seat.replica]
        });
        if !fits {
            return Err(OpenError::Rejected(Rejected::Invalid));
        }
        let log = Log::create(files)?;
        let mut engine = Self::start(seat, Registry::new(), log)?;
        engine
            .found(proposal.to_bytes().into())
            .map_err(Failure::refuses)?;
        Ok(engine)
    }

    /// Decides slot 0 in memory and writes the outcome. Nothing leaves this
    /// process before, so until then every write can count as done.
    fn found(&mut self, payload: Bytes) -> Result<(), Failure> {
        self.call(|replica, now| replica.propose(now, payload))
            .map_err(refused)?;
        while let Some(action) = self.actions.pop_front() {
            match action {
                Action::Persist { id, .. } => self.persisted(id)?,
                Action::Commit { slot, entries } => {
                    self.commit(Slot(slot.0), &entries, &mut Vec::new())?;
                }
                _ => {}
            }
        }
        self.capture();
        self.compact()?;
        self.advance(&mut Vec::new())
    }

    /// Creates a registry from the snapshot of another replica, with the
    /// core state after the same slot.
    #[cfg(any(test, feature = "testing"))]
    pub fn adopt(files: F, seat: Seat, state: Bytes, core: Bytes) -> Result<Self, OpenError> {
        let registry = restore(&state)?;
        let applied = registry
            .applied()
            .ok_or(OpenError::Corrupt("the snapshot is empty"))?;
        let log = Log::create(files)?;
        let mut engine = Self::start(seat, registry, log)?;
        engine.replacement = Some(Snapshot {
            through: applied,
            state,
            core: core.clone(),
        });
        engine
            .call(|replica, now| replica.install_snapshot(now, quepaxa::Slot(applied.0), core))
            .map_err(|_| {
                OpenError::Corrupt("the snapshot belongs to another cluster or generation")
            })?;
        engine.advance(&mut Vec::new()).map_err(Failure::refuses)?;
        Ok(engine)
    }

    /// Opens a registry and applies what its log holds. A voter that needs
    /// no other also applies whatever else was decided. Any other registry
    /// can be behind what it showed before it stopped, until its first
    /// barrier completes.
    pub fn open(files: F, seat: Seat) -> Result<Self, OpenError> {
        let garbled = |_| OpenError::Corrupt("the log does not decode");
        let (log, contents) = Log::open(files)?;
        let checkpoint = Checkpoint::from_slice(&contents.snapshot).map_err(garbled)?;
        let mut records = checkpoint.records;
        for batch in &contents.records {
            records.extend(Vec::<Bytes>::from_slice(batch).map_err(garbled)?);
        }
        let registry = restore(&checkpoint.state)?;
        let through = registry
            .applied()
            .ok_or(OpenError::Corrupt("the snapshot is empty"))?;
        let config = config(&seat.genesis, seat.replica, seat.seed);
        let start = timestamp(MonoTime::ZERO);
        let replica = Replica::new(config, records.iter().cloned(), start).map_err(group)?;

        let mut engine = Self::new(seat, replica, registry, log);
        engine.written.bytes = records.iter().map(|record| record.len() as u64).sum();
        // The replica's first write takes this along, so what was read is
        // durable before anybody acts on it.
        engine.writes.replace = Some(Snapshot {
            through,
            state: checkpoint.state,
            core: checkpoint.core,
        });
        engine.writes.records = records;
        engine
            .replay()
            .map_err(|reason| Failure::Halt(reason).refuses())?;
        if engine.replica.emitted_index() != engine.registry.next_slot().0 {
            return Err(OpenError::Corrupt("the log does not continue the snapshot"));
        }
        let settled = if engine.is_alone() {
            engine.settle()
        } else {
            engine.advance(&mut Vec::new())
        };
        settled.map_err(Failure::refuses)?;
        Ok(engine)
    }

    /// An engine whose replica has never run before.
    fn start(seat: Seat, registry: Registry, log: Log<F>) -> Result<Self, OpenError> {
        let config = config(&seat.genesis, seat.replica, seat.seed);
        let replica = Replica::bootstrap(config, timestamp(MonoTime::ZERO)).map_err(group)?;
        Ok(Self::new(seat, replica, registry, log))
    }

    fn new(seat: Seat, mut replica: Replica, registry: Registry, log: Log<F>) -> Self {
        let mut actions = Vec::new();
        replica.poll_actions(&mut actions);
        Self {
            now: MonoTime::ZERO,
            replica,
            outbox: seat.outbox,
            log,
            registry,
            max_payload: max_payload(&seat.genesis),
            actions: actions.into(),
            writes: Writes::default(),
            snapshot: None,
            replacement: None,
            written: Written::default(),
            interval: INTERVAL,
            lag: LAG,
            submitted: Vec::new(),
            open: BTreeMap::new(),
            barriers: BTreeMap::new(),
        }
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The largest payload it takes, in bytes.
    pub fn max_payload(&self) -> u32 {
        self.max_payload
    }

    /// The latest time it was told.
    pub fn now(&self) -> MonoTime {
        self.now
    }

    /// When [`run`](Self::run) has to be called again if nothing arrives.
    pub fn deadline(&self) -> Option<MonoTime> {
        self.replica.next_deadline().map(mono_time)
    }

    /// Takes a snapshot every `slots` and lets it replace the log `lag`
    /// slots later.
    #[cfg(any(test, feature = "testing"))]
    pub fn compact_after(&mut self, slots: u64, lag: u64) {
        self.interval.slots = slots;
        self.lag.slots = lag;
    }

    /// Queues `request`. [`run`](Self::run) carries it out.
    pub fn request(&mut self, now: MonoTime, request: Request, events: &mut Vec<RegistryEvent>) {
        self.now = self.now.max(now);
        match request {
            Request::Submit {
                id,
                proposal,
                payload,
            } => self.submitted.push((id, proposal, payload)),
            Request::Barrier { id, started } => {
                match self.call(|replica, now| replica.read_barrier(now)) {
                    Ok(barrier) => {
                        self.barriers.insert(barrier, (id, started));
                    }
                    Err(error) => events.push(self.refusal(id, error)),
                }
            }
        }
    }

    /// Takes in what another node sent. [`run`](Self::run) answers it.
    pub fn deliver(&mut self, now: MonoTime, origin: Origin, message: RegistryMessage) {
        self.now = self.now.max(now);
        if let RegistryMessage::Consensus(frame) = message {
            // The crate believes what a frame says about its sender. Only
            // the link proves it.
            let sender = quepaxa::peek_header(&frame).map(|header| header.from);
            if sender.is_some() && sender == self.replica_of(origin.peer.node) {
                // A fenced replica ignores this, and `run` finds it fenced.
                let _ = self.call(|replica, now| replica.handle(now, Input::Message(frame)));
            }
        }
    }

    /// Carries out everything queued and whatever is due at `now`. After an
    /// error the engine must not be used again, and every request it was
    /// given has been answered.
    pub fn run(
        &mut self,
        now: MonoTime,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        self.now = self.now.max(now);
        self.propose(events);
        if self.deadline().is_some_and(|at| at <= self.now) {
            let _ = self.call(|replica, now| replica.handle_timeout(now));
        }
        self.advance(events).map_err(|failure| {
            // Whatever reached the replica may be decided without this one.
            let open = std::mem::take(&mut self.open).into_values();
            let barriers = std::mem::take(&mut self.barriers).into_values();
            let requests = open.chain(barriers.map(|(request, _)| request));
            events.extend(requests.map(|request| RegistryEvent::Unknown { request }));
            failure.halts()
        })
    }

    /// Hands over everything submitted at once, so that it shares slots.
    fn propose(&mut self, events: &mut Vec<RegistryEvent>) {
        if self.submitted.is_empty() {
            return;
        }
        let submitted = std::mem::take(&mut self.submitted);
        let payloads = submitted.iter().map(|(_, _, payload)| payload.clone());
        let results = self.call(|replica, now| replica.propose_batch(now, payloads));
        let results = results.unwrap_or_else(|error| vec![Err(error); submitted.len()]);
        for ((request, proposal, _), result) in submitted.into_iter().zip(results) {
            match result {
                Ok(_) => {
                    self.open.insert(proposal, request);
                }
                Err(error) => events.push(self.refusal(request, error)),
            }
        }
    }

    fn refusal(&self, request: RequestId, error: Error) -> RegistryEvent {
        let reason = match error {
            Error::Busy => SubmitError::Busy,
            Error::PayloadTooLarge => SubmitError::TooLarge {
                limit: self.max_payload,
            },
            _ => SubmitError::Halted,
        };
        RegistryEvent::Refused { request, reason }
    }

    /// Makes one call into the replica and takes over what it asks for,
    /// which it insists on before the next call.
    fn call<T>(
        &mut self,
        call: impl FnOnce(&mut Replica, Timestamp) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let result = call(&mut self.replica, timestamp(self.now));
        let mut actions = Vec::new();
        self.replica.poll_actions(&mut actions);
        self.actions.extend(actions);
        result
    }

    /// Applies the slots that the replica read back from its records.
    fn replay(&mut self) -> Result<(), HaltReason> {
        let (actions, written) = (&mut self.actions, &mut self.written);
        let commits = std::iter::from_fn(|| {
            let Some(Action::Commit { .. }) = actions.front() else {
                return None;
            };
            let Some(Action::Commit { slot, entries }) = actions.pop_front() else {
                return None;
            };
            written.slots += 1;
            let slot = Slot(slot.0);
            let proposals = entries.iter().map(|e| decode_proposal(slot, &e.payload));
            Some(proposals.collect::<Result<_, _>>().map(|p| (slot, p)))
        });
        self.registry.replay(commits)
    }

    /// Applies everything decided before now. The only voter waits for
    /// nobody, so it need not wait for its timers either.
    fn settle(&mut self) -> Result<(), Failure> {
        let barrier = self
            .call(|replica, now| replica.read_barrier(now))
            .map_err(refused)?;
        self.barriers.insert(barrier, (RequestId(0), self.now));
        loop {
            self.advance(&mut Vec::new())?;
            if self.barriers.is_empty() {
                return Ok(());
            }
            // Without a timer nothing would ever happen again.
            let next = self.deadline().ok_or(HaltReason::Storage)?;
            self.now = self.now.max(next);
            self.call(|replica, now| replica.handle_timeout(now))
                .map_err(refused)?;
        }
    }

    /// Whether this replica makes a majority without any other.
    fn is_alone(&self) -> bool {
        let members = self.replica.members();
        members.iter().all(|member| member.id == self.replica.id()) && !members.is_empty()
    }

    fn advance(&mut self, events: &mut Vec<RegistryEvent>) -> Result<(), Failure> {
        loop {
            while let Some(action) = self.actions.pop_front() {
                self.carry_out(action, events)?;
            }
            if self.replica.is_fenced() {
                // Nobody reported a failed write to it, so it cannot decode
                // what was decided.
                let slot = self.registry.next_slot();
                return Err(HaltReason::Corrupt { slot }.into());
            }
            // The state covers every slot handed out by now, and that is
            // what the state of the replica covers.
            if self.snapshot.is_none() && self.written.reaches(self.interval) {
                self.capture();
            }
            // Before the write, because it can take the place of one.
            if self.snapshot.is_some() && self.written.reaches(self.lag) {
                self.compact()?;
            } else if let Some(last) = self.writes.last.take() {
                self.write()?;
                self.persisted(last)?;
            } else {
                return Ok(());
            }
        }
    }

    /// Does what the replica asks. Its writes are only gathered: those that
    /// are asked for together become durable together. Nothing else has to
    /// wait for them, because what does is part of the write.
    fn carry_out(
        &mut self,
        action: Action,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), Failure> {
        match action {
            Action::Persist {
                id,
                records,
                then,
                mode,
            } => {
                if mode.is_replace() {
                    // The records cover the earlier ones, written or not.
                    self.writes.records.clear();
                    self.writes.replace = self.replacement.take();
                    if self.writes.replace.is_none() {
                        return Err(HaltReason::Storage.into());
                    }
                }
                let records = records.into_iter().map(Frame::into_bytes);
                self.writes.records.extend(records);
                self.writes.then.extend(then);
                self.writes.last = Some(id);
            }
            Action::Send(message) => self.send(message),
            Action::Commit { slot, entries } => self.commit(Slot(slot.0), &entries, events)?,
            Action::ReadReady { id, slot } => {
                if let Some((request, started)) = self.barriers.remove(&id) {
                    events.push(RegistryEvent::Barrier {
                        request,
                        started,
                        slot: Slot(slot.0),
                    });
                }
            }
            // The fate of a proposal is read from the slot that holds it.
            _ => {}
        }
        Ok(())
    }

    fn commit(
        &mut self,
        slot: Slot,
        entries: &[Entry],
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        let proposals = entries.iter().map(|e| decode_proposal(slot, &e.payload));
        let proposals = proposals.collect::<Result<Vec<_>, _>>()?;
        let applied = self
            .registry
            .apply_slot(slot, &proposals)
            .map_err(|error| error.halts(slot))?;
        self.written.slots += 1;
        if let Some(view) = self.registry.view() {
            events.push(RegistryEvent::Applied {
                view,
                changed: applied.changed,
            });
        }
        for (proposal, outcomes) in proposals.iter().zip(applied.outcomes) {
            if let Some(request) = self.open.remove(&proposal.id) {
                events.push(RegistryEvent::Completed {
                    request,
                    slot,
                    outcomes,
                });
            }
        }
        Ok(())
    }

    fn write(&mut self) -> io::Result<()> {
        let records = std::mem::take(&mut self.writes.records);
        if let Some(snapshot) = self.writes.replace.take() {
            let checkpoint = Checkpoint {
                state: snapshot.state,
                core: snapshot.core,
                records,
            };
            self.log.replace(&checkpoint.to_bytes())?;
        } else {
            for batch in batches(&records) {
                self.log.append(&batch)?;
                self.written.bytes += batch.len() as u64;
            }
        }
        for message in std::mem::take(&mut self.writes.then) {
            self.send(message);
        }
        Ok(())
    }

    fn persisted(&mut self, id: PersistId) -> Result<(), HaltReason> {
        self.call(|replica, now| replica.handle(now, Input::Persisted(id)))
            .map_err(refused)
    }

    fn capture(&mut self) {
        self.written = Written::default();
        self.snapshot = self.registry.applied().map(|through| Snapshot {
            through,
            state: self.registry.snapshot().into(),
            core: self.replica.core_state(),
        });
    }

    /// Has the replica forget every slot that the snapshot covers.
    fn compact(&mut self) -> Result<(), HaltReason> {
        let Some(snapshot) = self.snapshot.take() else {
            return Ok(());
        };
        let through = quepaxa::Slot(snapshot.through.0);
        let core = snapshot.core.clone();
        self.replacement = Some(snapshot);
        self.call(|replica, now| replica.compact(now, through, core))
            .map_err(refused)
    }

    /// Losing a message is fine, whatever the reason.
    fn send(&self, message: Outbound) {
        let view = self.registry.view();
        let nodes = view.iter().flat_map(|view| view.nodes.iter());
        let mut to = nodes.filter(|(_, node)| member(node.replica) == message.to);
        if let Some((to, _)) = to.next() {
            let class = link_class(message.class());
            let frame = RegistryMessage::Consensus(message.frame.into_bytes());
            self.outbox.send(*to, class, frame);
        }
    }

    fn replica_of(&self, node: NodeId) -> Option<quepaxa::NodeId> {
        let view = self.registry.view()?;
        view.nodes.get(&node).map(|node| member(node.replica))
    }
}

/// The replica refuses a call for lack of room, which none of the callers
/// asks for, or when it stopped, which only a failed write makes it do.
fn refused(_: Error) -> HaltReason {
    HaltReason::Storage
}

fn group(error: Error) -> OpenError {
    OpenError::Corrupt(match error {
        Error::InvalidConfig(_) => "the registry belongs to another cluster or generation",
        _ => "a consensus record does not decode",
    })
}

fn restore(state: &[u8]) -> Result<Registry, OpenError> {
    Registry::from_snapshot(state).map_err(|error| match error {
        SnapshotError::Unsupported { needed } => OpenError::Unsupported { needed },
        _ => OpenError::Corrupt("the snapshot does not decode"),
    })
}

/// Encodes `records` for as few appends as their limit allows. An append
/// that is lost takes later ones with it and never an earlier one, which is
/// all that the order of the records promises.
fn batches(records: &[Bytes]) -> Vec<Vec<u8>> {
    const COUNT: usize = 4;
    let mut batches = Vec::new();
    let mut rest = records;
    while !rest.is_empty() {
        let mut size = COUNT;
        let fits = rest.iter().take_while(|record| {
            size += COUNT + record.len();
            size <= MAX_RECORD
        });
        let (batch, later) = rest.split_at(fits.count().max(1));
        batches.push(batch.to_bytes());
        rest = later;
    }
    batches
}
