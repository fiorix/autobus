//! Joins consensus, the log and the state machine, on whatever thread may
//! block on a sync.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{NodeId, ReplicaId, Slot};
use autobus_core::peer::Origin;
use autobus_core::registry::{
    Bootstrap, Changed, Command, Genesis, HaltReason, NodeState, Proposal, ProposalId,
    RegistryEvent, Rejected, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RegistryMessage, RelayRefusal};
use bytes::Bytes;
use quepaxa::{Action, Entry, Error, Frame, Input, Outbound, PersistId, Replica, Timestamp};
use sha2::{Digest, Sha256};

use crate::admission::Admitted;
use crate::consensus::{
    Checkpoint, config, fits_links, link_class, max_payload, member, mono_time, timestamp,
};
use crate::events::join_applied;
use crate::files::Files;
use crate::log::{Contents, Log, MAX_RECORD, OpenError};
use crate::machine::{Registry, SnapshotError, founding, read_proposal};
use crate::metrics::{Counted, Numbers};
use crate::peer::Outbox;
use crate::record::{Fate, Settled};
use crate::relay::{Carried, Errands, Name};
use crate::rewrite;
use crate::state::SCHEMA_VERSION;
#[cfg(test)]
use crate::testing::Trail;
use crate::transfer::{Offer, Snapshot, SnapshotPull};
use crate::voters::Decided;
use health::Contact;

mod health;
mod peers;

/// How often a snapshot replaces the log.
#[derive(Clone, Copy)]
pub(crate) struct Pace {
    /// How much is applied and written from one snapshot to the next.
    interval: Written,
    /// How much a snapshot waits for before it replaces the log. A replica
    /// that is behind by less than this goes on from the log. If a snapshot
    /// counted at once, everyone would need it who had not applied its last
    /// slot.
    lag: Written,
}

impl Default for Pace {
    fn default() -> Self {
        let every = |part: u64| Written {
            slots: 10_000 / part,
            bytes: (64 << 20) / part,
        };
        Self {
            interval: every(1),
            lag: every(10),
        }
    }
}

#[cfg(any(test, feature = "testing"))]
impl Pace {
    /// A snapshot every `slots`, which replaces the log `lag` slots later.
    pub fn of_slots(slots: u64, lag: u64) -> Self {
        assert!(slots > 0, "every slot would be followed by a snapshot");
        let mut pace = Self::default();
        pace.interval.slots = slots;
        pace.lag.slots = lag;
        pace
    }
}

/// What a client asks of the engine.
#[derive(Debug)]
pub(crate) enum Request {
    Submit {
        id: RequestId,
        /// The name that `payload` carries.
        proposal: ProposalId,
        payload: Bytes,
        /// Whether it asks for the boot of this node.
        boots: bool,
    },
    Barrier {
        id: RequestId,
        started: MonoTime,
    },
}

/// Which replica an engine runs, and how it reaches the others.
pub(crate) struct Seat {
    pub genesis: Genesis,
    pub replica: ReplicaId,
    /// Fresh and unpredictable at every start.
    pub seed: [u8; 32],
    pub outbox: Box<dyn Outbox>,
    pub pace: Pace,
    /// The latest cluster version that this process can follow.
    pub latest: u32,
    #[cfg(test)]
    pub trail: Trail,
}

impl Seat {
    pub fn new(
        genesis: Genesis,
        replica: ReplicaId,
        seed: [u8; 32],
        outbox: Box<dyn Outbox>,
    ) -> Self {
        Self {
            genesis,
            replica,
            seed,
            outbox,
            pace: Pace::default(),
            latest: SCHEMA_VERSION,
            #[cfg(test)]
            trail: Trail::default(),
        }
    }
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

/// A payload that was not handed to the replica yet.
struct Submission {
    id: ProposalId,
    payload: Bytes,
    boots: bool,
    /// The other node that asked for it.
    sender: Option<NodeId>,
}

impl Submission {
    fn carried(sender: NodeId, id: ProposalId, payload: Bytes) -> Self {
        Self {
            id,
            payload,
            boots: false,
            sender: Some(sender),
        }
    }
}

/// A proposal that this replica put to consensus.
struct Proposed {
    id: ProposalId,
    payload: Bytes,
    /// The other node that asked for it.
    sender: Option<NodeId>,
}

/// A proposal of this node that was not found in the log yet.
struct Open {
    request: RequestId,
    since: MonoTime,
    boots: bool,
}

impl Open {
    /// When its fate counts as unknown, if `patience` is how long another
    /// node may be silent. The voter that a boot goes through first looks for
    /// the process that it replaces.
    fn until(&self, patience: Duration) -> MonoTime {
        self.since + patience * if self.boots { 2 } else { 1 }
    }
}

struct Barrier {
    request: RequestId,
    /// By the clock of the client.
    started: MonoTime,
    since: MonoTime,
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

    fn and(self, more: Self) -> Self {
        Self {
            slots: self.slots.saturating_add(more.slots),
            bytes: self.bytes.saturating_add(more.bytes),
        }
    }
}

pub(crate) struct Engine<F> {
    now: MonoTime,
    replica: Replica,
    outbox: Box<dyn Outbox>,
    log: Log<F>,
    registry: Registry,
    genesis: Genesis,
    max_payload: u32,
    /// What the replica asked for and nobody carried out yet, in its order.
    actions: VecDeque<Action>,
    writes: Writes,
    /// The newest snapshot, until it replaces the log.
    snapshot: Option<Snapshot>,
    /// Goes with the replacement that the replica was just told to make.
    replacement: Option<Snapshot>,
    written: Written,
    pace: Pace,
    /// They wait for each other, so that they can share a slot.
    submitted: Vec<Submission>,
    open: BTreeMap<ProposalId, Open>,
    /// What the replica was given, by the names that it uses. Its entries
    /// are told from those of others by these alone, because the name in a
    /// payload is the word of whoever wrote it.
    proposed: BTreeMap<quepaxa::ProposalId, Proposed>,
    barriers: BTreeMap<quepaxa::ProposalId, Barrier>,
    /// What other nodes sent, apart from what the replica takes in.
    letters: Vec<(Origin, RegistryMessage)>,
    errands: Errands,
    carried: Carried,
    next_probe: u64,
    /// The snapshot that others read here.
    offer: Offer,
    /// The snapshot that this node reads elsewhere.
    pull: Option<(NodeId, SnapshotPull)>,
    next_read: u64,
    arrived: Option<(NodeId, Snapshot)>,
    /// The nodes that sent a snapshot of another history.
    strangers: BTreeSet<NodeId>,
    /// Whether the client believes that this voter leads.
    leads: bool,
    /// Whether the client believes that the voters hold all that was decided
    /// before them.
    holds_all: bool,
    /// New voters, until the slot that decided them arrives right behind.
    elected: Option<Decided>,
    /// The change of the voters that this replica has put to consensus.
    driving: Option<quepaxa::ProposalId>,
    /// When it may try again, if it could not.
    drive_from: MonoTime,
    /// The slot that recorded the change that waits, and since when this
    /// voter could have put it to consensus.
    ready: Option<(Slot, MonoTime)>,
    /// The slot that recorded a change which consensus can never accept.
    impossible: Option<Slot>,
    contact: Contact,
    counted: Counted,
    #[cfg(test)]
    trail: Trail,
}

impl<F: Files> Engine<F> {
    /// Creates a registry that has applied `bootstrap` at slot 0. The group
    /// has to begin with the voter that this makes.
    pub fn create(files: F, seat: Seat, bootstrap: Bootstrap) -> Result<Self, OpenError> {
        let proposal = founding(bootstrap.clone());
        let mut trial = Registry::up_to(seat.latest);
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
                && fits_links(&seat.genesis)
        });
        if !fits {
            return Err(OpenError::Rejected(Rejected::Invalid));
        }
        let log = Log::create(files)?;
        let follow = bootstrap.settings.follow_interval_ms;
        let empty = Registry::up_to(seat.latest);
        let mut engine = Self::start(seat, empty, log, follow).map_err(group)?;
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

    /// Creates the registry of a node that was admitted and never ran, or of
    /// one that has another member ID because it lost its registry.
    pub fn join(
        files: F,
        admitted: Admitted,
        seed: [u8; 32],
        snapshot: Snapshot,
    ) -> Result<Self, OpenError> {
        let genesis = admitted.genesis.clone();
        let seat = Seat::new(genesis, admitted.replica, seed, Box::new(()));
        let mut engine = Self::receive(files, seat, snapshot)?;
        engine.check_admitted(&admitted).map_err(OpenError::Unfit)?;
        engine.advance(&mut Vec::new()).map_err(Failure::refuses)?;
        Ok(engine)
    }

    /// Creates the registry of a node in the generation that a recovery has
    /// made in `snapshot`.
    pub fn recover(files: F, seat: Seat, snapshot: &Bytes) -> Result<Self, OpenError> {
        let (registry, made) = rewrite::read(snapshot, &seat.genesis)?;
        let takes_part = registry.view().is_some_and(|view| {
            let mut nodes = view.nodes.iter();
            nodes.any(|(id, node)| node.replica == seat.replica && rewrite::is_left(&view, *id))
        });
        if !takes_part {
            return Err(OpenError::Unfit("the node may not take part"));
        }
        let log = Log::create(files)?;
        let config = config(
            &seat.genesis,
            seat.replica,
            seat.seed,
            follow_interval(&registry),
        );
        let (last, start) = (quepaxa::Slot(made.through.0), timestamp(MonoTime::ZERO));
        let replica = Replica::recover_new_cluster(config, last, made.core, start);
        let replica = replica.map_err(|_| OpenError::Unfit("no generation begins with it"))?;
        let core = replica.core_state();
        let mut engine = Self::new(seat, replica, registry, log);
        engine.replacement = Some(Snapshot {
            through: made.through,
            state: made.state,
            core,
        });
        engine.advance(&mut Vec::new()).map_err(Failure::refuses)?;
        Ok(engine)
    }

    /// Creates a registry from the snapshot of another replica, whoever that
    /// was taken for.
    #[cfg(any(test, feature = "testing"))]
    pub fn adopt(files: F, seat: Seat, snapshot: Snapshot) -> Result<Self, OpenError> {
        let mut engine = Self::receive(files, seat, snapshot)?;
        engine.advance(&mut Vec::new()).map_err(Failure::refuses)?;
        Ok(engine)
    }

    /// Starts from the snapshot of another replica. Nothing is written until
    /// the engine is told to go on.
    pub fn receive(files: F, seat: Seat, snapshot: Snapshot) -> Result<Self, OpenError> {
        if !fits_links(&seat.genesis) {
            return Err(OpenError::Unfit(TOO_LARGE));
        }
        let registry = Registry::read(&snapshot.state, seat.latest);
        let registry = registry.map_err(|error| match error {
            SnapshotError::Unsupported { needed } => OpenError::Unsupported { needed },
            _ => OpenError::Unfit("the state does not decode"),
        })?;
        let through = snapshot.through;
        if registry.applied() != Some(through) {
            return Err(OpenError::Unfit("the state ends at another slot"));
        }
        let log = Log::create(files)?;
        let follow = follow_interval(&registry);
        let mut engine = Self::start(seat, registry, log, follow)
            .map_err(|_| OpenError::Unfit("no consensus group can begin like this"))?;
        let core = snapshot.core.clone();
        engine.replacement = Some(snapshot);
        engine
            .call(|replica, now| replica.install_snapshot(now, quepaxa::Slot(through.0), core))
            .map_err(|_| {
                OpenError::Unfit("the consensus state is of another slot or generation")
            })?;
        Ok(engine)
    }

    /// Compares what was just adopted with what the node knows of itself.
    fn check_admitted(&self, admitted: &Admitted) -> Result<(), &'static str> {
        let ensure = |ok: bool, what| if ok { Ok(()) } else { Err(what) };
        let view = self.registry.view().ok_or("the state is empty")?;
        let cluster = &view.cluster;
        ensure(
            cluster.cluster_id == admitted.cluster,
            "it is of another cluster",
        )?;
        ensure(
            view.active_generation() == Some(admitted.genesis.generation),
            "it is of another generation",
        )?;
        ensure(
            self.registry.applied() >= Some(admitted.through),
            "it is older than the admission",
        )?;
        let node = view.nodes.get(&admitted.node);
        let node = node.ok_or("it does not hold this node")?;
        ensure(node.key == admitted.key, "the node has another key")?;
        ensure(
            node.replica == admitted.replica,
            "the node has another replica",
        )?;
        // One that drains has copies to hand over, unless it never ran.
        let drains = node.state == NodeState::Draining && admitted.last_boot.is_some();
        ensure(
            node.state == NodeState::Active || drains,
            "the node may not take part",
        )?;
        // What another boot promised to others or was granted by them would
        // be forgotten here.
        ensure(
            view.incarnation(admitted.node) == admitted.last_boot,
            "the node has run as another boot",
        )?;
        // It was not up when it got its member ID. Whoever asks for the answer
        // again can be a copy of a node that runs with that ID by now.
        ensure(!node.up, "the node counts as up")?;
        let elected = cluster
            .change
            .iter()
            .flat_map(|change| &change.voters)
            .chain(&cluster.voters)
            .any(|voter| *voter == admitted.replica);
        ensure(!elected, "the node votes")?;
        // Whoever decides the next slot is all that both parts tell. If they
        // differ in a change to come, this halts when that begins.
        ensure(
            self.agrees_on_voters(),
            "the consensus state is of another registry",
        )
    }

    /// Opens a registry and applies what its log holds, which is at least
    /// what it reported before it stopped. A voter that needs no other, now
    /// or soon, also applies whatever else was decided. Any other registry
    /// can be behind the others until its first barrier completes.
    pub fn open(files: F, seat: Seat) -> Result<Self, OpenError> {
        let (log, contents) = Log::open(files)?;
        let mut engine = Self::read(log, &contents, seat)?;
        engine.catch_up()?;
        engine.go_on()?;
        Ok(engine)
    }

    /// The first step of [`open`](Self::open): the state of the snapshot,
    /// and a replica that knows what the log holds.
    pub fn read(log: Log<F>, contents: &Contents, seat: Seat) -> Result<Self, OpenError> {
        check_limits(&seat.genesis)?;
        let garbled = |_| OpenError::Corrupt("the log does not decode");
        let checkpoint = Checkpoint::from_bytes(&contents.snapshot).map_err(garbled)?;
        let mut records = checkpoint.records;
        for batch in &contents.records {
            records.extend(Vec::<Bytes>::from_slice(batch).map_err(garbled)?);
        }
        let registry = restore(&checkpoint.state, seat.latest)?;
        let through = registry
            .applied()
            .ok_or(OpenError::Corrupt("the snapshot is empty"))?;
        let follow = follow_interval(&registry);
        let config = config(&seat.genesis, seat.replica, seat.seed, follow);
        let start = timestamp(MonoTime::ZERO);
        let replica = Replica::new(config, records.iter().cloned(), start).map_err(group)?;

        let mut engine = Self::new(seat, replica, registry, log);
        engine.written.bytes = records.iter().map(|record| record.len() as u64).sum();
        // Every replica that starts, with a vote or without, first asks for a
        // write of its new incarnation and sends nothing before. That write
        // takes this along, so what was read is durable before anybody acts
        // on it.
        engine.writes.replace = Some(Snapshot {
            through,
            state: checkpoint.state,
            core: checkpoint.core,
        });
        engine.writes.records = records;
        Ok(engine)
    }

    /// Has the second step keep the digests after `slots` as well.
    pub fn ask(&mut self, slots: BTreeSet<Slot>) {
        self.registry.ask(slots);
    }

    /// The second step: applies what the log proves to be decided. If that
    /// fails, the registry is at the last slot before.
    pub fn catch_up(&mut self) -> Result<(), OpenError> {
        self.replay()
            .map_err(|reason| Failure::Halt(reason).refuses())?;
        if self.replica.emitted_index() == self.registry.next_slot().0 {
            Ok(())
        } else {
            Err(OpenError::Corrupt("the log does not continue the snapshot"))
        }
    }

    /// The last step, and the first that writes.
    pub fn go_on(&mut self) -> Result<(), OpenError> {
        // A snapshot that waits for its lag is lost with the process. If
        // none ever lasted that long, the log would grow for ever.
        let Pace { interval, lag } = self.pace;
        if self.written.reaches(interval.and(lag)) {
            self.capture();
            self.compact()
                .map_err(|reason| Failure::Halt(reason).refuses())?;
        }
        let settled = if self.stays_alone() {
            self.settle()
        } else {
            self.advance(&mut Vec::new())
        };
        settled.map_err(Failure::refuses)
    }

    /// Ends it. Leaves the registry, and what consensus needs to go on. That
    /// is of a later slot if the registry could not apply one.
    pub fn into_parts(self) -> (Registry, Bytes) {
        (self.registry, self.replica.core_state())
    }

    /// An engine whose replica has never run before.
    fn start(seat: Seat, registry: Registry, log: Log<F>, follow: u64) -> Result<Self, Error> {
        let config = config(&seat.genesis, seat.replica, seat.seed, follow);
        let replica = Replica::bootstrap(config, timestamp(MonoTime::ZERO))?;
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
            genesis: seat.genesis,
            actions: actions.into(),
            writes: Writes::default(),
            snapshot: None,
            replacement: None,
            written: Written::default(),
            pace: seat.pace,
            submitted: Vec::new(),
            open: BTreeMap::new(),
            proposed: BTreeMap::new(),
            barriers: BTreeMap::new(),
            letters: Vec::new(),
            errands: Errands::default(),
            carried: Carried::default(),
            next_probe: 0,
            offer: Offer::default(),
            pull: None,
            // An answer to an earlier process of this node can still arrive.
            next_read: first_read(&seat.seed),
            arrived: None,
            strangers: BTreeSet::new(),
            leads: true,
            holds_all: false,
            elected: None,
            driving: None,
            drive_from: MonoTime::ZERO,
            ready: None,
            impossible: None,
            contact: Contact::default(),
            counted: Counted::default(),
            #[cfg(test)]
            trail: seat.trail,
        }
    }

    /// Goes on as the process that booted last, although it ended.
    #[cfg(test)]
    pub fn resume(&mut self) {
        let boot = self.registry.state().and_then(|state| {
            let node = state.nodes.get(&self.node()?)?;
            node.boot.as_ref().map(|boot| boot.nonce)
        });
        self.contact.process = boot;
    }

    /// Changes the state behind the back of the log.
    #[cfg(test)]
    pub fn edit(&mut self, change: impl FnOnce(&mut crate::state::State)) {
        self.registry.edit(change);
    }

    /// Whether a change of the voters that this one put to consensus is
    /// still on its way.
    #[cfg(test)]
    pub fn drives(&self) -> bool {
        self.driving.is_some()
    }

    /// Whether a boot waits for the answer to `probe`.
    #[cfg(test)]
    pub fn holds(&self, probe: u64) -> bool {
        self.carried.held(probe).is_some()
    }

    /// Puts no change of the voters to consensus before `until`, as if that
    /// were busy.
    #[cfg(test)]
    pub fn hold_change(&mut self, until: MonoTime) {
        self.drive_from = until;
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The node that it belongs to, if the registry knows it.
    pub fn node(&self) -> Option<NodeId> {
        self.node_of(self.replica.id())
    }

    /// Numbers the proposals of this process.
    pub fn next_proposal(&self) -> Arc<AtomicU64> {
        self.contact.next_proposal.clone()
    }

    /// What it shows of itself.
    pub fn numbers(&self) -> Numbers {
        let applied = self.registry.applied().map_or(0, |slot| slot.0);
        let (log_bytes, snapshot_bytes) = self.log.sizes();
        let consensus = self.replica.metrics();
        let view = self.registry.view();
        let view = view.as_ref();
        Numbers {
            applied,
            // Consensus counts slots, and the first one is 0.
            decided: self.replica.commit_index().saturating_sub(1).max(applied),
            log_bytes,
            snapshot_bytes,
            counted: self.counted.clone(),
            repeated: self.errands.repeated(),
            leader_slow: consensus.hedged,
            leader_silent: consensus.forward_resends,
            voters: view.map_or(0, |view| view.cluster.voters.len() as u64),
            heard: view.map_or(0, |view| self.voters_heard(view) as u64),
            votes: self.replica.is_member(),
            changes_voters: view.is_some_and(|view| view.cluster.change.is_some()),
            counts: self.registry.counts(),
        }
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
        let patience = self.patience();
        let open = self.open.values().map(|open| open.until(patience)).min();
        let barriers = self.barriers.values().map(|barrier| barrier.since).min();
        let pull = self.pull.as_ref().map(|(_, pull)| pull.deadline());
        let all = [
            self.timer(),
            open,
            barriers.map(|since| since + patience),
            self.errands.deadline(),
            self.carried.deadline(patience),
            self.offer.deadline(),
            pull,
            self.leads_from().filter(|at| *at > self.now),
            self.drives_from(),
            self.contact.liveness.deadline(),
        ];
        all.into_iter().flatten().min()
    }

    /// When the replica has something to do.
    fn timer(&self) -> Option<MonoTime> {
        self.replica.next_deadline().map(mono_time)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn set_pace(&mut self, pace: Pace) {
        self.pace = pace;
    }

    /// Queues `request`. [`run`](Self::run) carries it out.
    pub fn request(&mut self, now: MonoTime, request: Request, events: &mut Vec<RegistryEvent>) {
        self.now = self.now.max(now);
        match request {
            Request::Submit {
                id,
                proposal,
                payload,
                boots,
            } => {
                if boots {
                    self.contact.process = Some(proposal.process);
                }
                let open = Open {
                    request: id,
                    since: self.now,
                    boots,
                };
                self.open.insert(proposal, open);
                self.submitted.push(Submission {
                    id: proposal,
                    payload,
                    boots,
                    sender: None,
                });
            }
            Request::Barrier { id, started } => {
                let since = self.now;
                match self.call(|replica, now| replica.read_barrier(now)) {
                    Ok(barrier) => {
                        let open = Barrier {
                            request: id,
                            started,
                            since,
                        };
                        self.barriers.insert(barrier, open);
                    }
                    Err(error) => events.push(self.refusal(id, error)),
                }
            }
        }
    }

    /// Takes in what another node sent. [`run`](Self::run) answers it.
    pub fn deliver(&mut self, now: MonoTime, origin: Origin, message: RegistryMessage) {
        self.now = self.now.max(now);
        let is_shut_out = self.registry.is_shut_out(origin.peer);
        if !is_shut_out {
            self.contact.heard.insert(origin.peer.node, self.now);
        }
        let RegistryMessage::Consensus(frame) = message else {
            self.letters.push((origin, message));
            return;
        };
        // The crate believes what a frame says about its sender. Only the
        // link proves it. And what belongs on one kind of link must not take
        // the room of another.
        let Some(header) = quepaxa::peek_header(&frame) else {
            return;
        };
        if is_shut_out || origin.dialed || link_class(header.class()) != origin.class {
            return;
        }
        let Some(replica) = self.replica_of(origin.peer.node) else {
            return;
        };
        match header.from.cmp(&member(replica)) {
            Ordering::Equal => {
                // A fenced replica ignores this, and `run` finds it fenced.
                let _ = self.call(|replica, now| replica.handle(now, Input::Message(frame)));
            }
            // Every ID that a node gets is above those that it had before.
            Ordering::Less => {
                let answer = RegistryMessage::Rebound { replica };
                self.outbox.reply(origin, answer);
            }
            // This registry has yet to learn of it.
            Ordering::Greater => {}
        }
    }

    /// Carries out everything queued and whatever is due at `now`. Whatever
    /// it reports is durable here.
    ///
    /// After an error the engine must not be used again, and every request
    /// it was given has been answered. Slots that applied in that turn are
    /// not reported, because the next process may have to learn them again.
    pub fn run(
        &mut self,
        now: MonoTime,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        self.now = self.now.max(now);
        self.take_turn(events).map_err(|failure| {
            events.retain_mut(|event| match event {
                RegistryEvent::Completed { request, .. }
                | RegistryEvent::Barrier { request, .. } => {
                    *event = RegistryEvent::Unknown { request: *request };
                    true
                }
                // The last one is why it stops, if that is why.
                RegistryEvent::Unknown { .. }
                | RegistryEvent::Refused { .. }
                | RegistryEvent::DigestDiffers { .. } => true,
                _ => false,
            });
            // Whatever left this engine may be decided without it.
            let open = std::mem::take(&mut self.open).into_values();
            let barriers = std::mem::take(&mut self.barriers).into_values();
            let requests = open
                .map(|open| open.request)
                .chain(barriers.map(|barrier| barrier.request));
            events.extend(requests.map(|request| RegistryEvent::Unknown { request }));
            failure.halts()
        })
    }

    fn take_turn(&mut self, events: &mut Vec<RegistryEvent>) -> Result<(), Failure> {
        // First of all, so that nothing is asked again or answered after its
        // time, however late this turn comes.
        self.expire(events);
        if self.timer().is_some_and(|at| at <= self.now) {
            let _ = self.call(|replica, now| replica.handle_timeout(now));
        }
        // Only what is asked of the disk waits, for what follows to share
        // it.
        self.carry_out_all(events)?;
        self.observe();
        self.read_letters(events)?;
        self.compare_digests(events)?;
        self.look_after_others(events);
        self.propose(events);
        self.drive_change();
        self.send_due();
        self.advance(events)?;
        if let Some((from, snapshot)) = self.arrived.take() {
            self.install(from, snapshot, events)?;
            self.advance(events)?;
        }
        self.compare_digests(events)?;
        if let Some(replica) = self.successor() {
            return Err(HaltReason::Rebound { replica }.into());
        }
        self.tell_health();
        self.observe();
        let leads = self.leads_from().is_some_and(|at| at <= self.now);
        if leads != self.leads {
            self.leads = leads;
            events.push(RegistryEvent::Leads(leads));
        }
        let holds_all = self.voters_hold_all();
        if holds_all != self.holds_all {
            self.holds_all = holds_all;
            // Whoever waits for a barrier goes by it from then on, and other
            // voters may have begun in this very turn.
            let is_barrier = |event: &_| matches!(event, RegistryEvent::Barrier { .. });
            let first = events.iter().position(is_barrier);
            let at = first.unwrap_or(events.len());
            events.insert(at, RegistryEvent::VotersHoldAll(holds_all));
        }
        Ok(())
    }

    /// Hands over everything submitted at once, so that it shares slots.
    fn propose(&mut self, events: &mut Vec<RegistryEvent>) {
        if self.submitted.is_empty() {
            return;
        }
        let votes = self.replica.is_member();
        let alone = self.is_alone();
        let submitted = std::mem::take(&mut self.submitted);
        let (own, errands) = submitted
            .into_iter()
            .partition::<Vec<_>, _>(|s| s.sender.is_some() || votes && (alone || !s.boots));
        for errand in errands {
            self.errands.add(self.now, errand.id, errand.payload);
        }
        let payloads = own.iter().map(|submission| submission.payload.clone());
        let results = self.call(|replica, now| replica.propose_batch(now, payloads));
        let results = results.unwrap_or_else(|error| vec![Err(error); own.len()]);
        for (submission, result) in own.into_iter().zip(results) {
            let Submission {
                id,
                payload,
                sender,
                ..
            } = submission;
            match (result, sender) {
                (Ok(name), sender) => {
                    let proposed = Proposed {
                        id,
                        payload,
                        sender,
                    };
                    self.proposed.insert(name, proposed);
                }
                (Err(_), Some(sender)) => {
                    if let Some(origin) = self.carried.forget(&(sender, id)) {
                        self.answer(origin, id, Err(RelayRefusal::Busy));
                    }
                }
                (Err(error), None) => {
                    let open = self.open.remove(&id);
                    events.extend(open.map(|open| self.refusal(open.request, error)));
                }
            }
        }
    }

    /// Gives up on whatever took too long. It may still be decided. What
    /// counts is `node_timeout` as it is now: if it got shorter, nobody waits
    /// for as long as it was before.
    fn expire(&mut self, events: &mut Vec<RegistryEvent>) {
        let (now, patience) = (self.now, self.patience());
        let open = self.open.iter();
        let late = open.filter(|(_, open)| open.until(patience) <= now);
        for id in late.map(|(id, _)| *id).collect::<Vec<_>>() {
            self.conclude(&id, None, events);
        }
        self.barriers.retain(|_, barrier| {
            let waits = barrier.since + patience > now;
            if !waits {
                events.push(RegistryEvent::Unknown {
                    request: barrier.request,
                });
            }
            waits
        });
        // The host found no time to look for the process that such a boot
        // replaces. That is no reason to take it for dead: another voter may
        // reach it.
        for (origin, id) in self.carried.expire(now, patience) {
            self.answer(origin, id, Err(RelayRefusal::Busy));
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
        let (elected, latest) = (&mut self.elected, self.registry.latest());
        #[cfg(test)]
        let trail = &self.trail;
        let commits = std::iter::from_fn(|| {
            let told = |action: &mut Action| matches!(action, Action::Reconfigured { .. });
            if let Some(Action::Reconfigured { from, members, .. }) = actions.pop_front_if(told) {
                *elected = Some(decided(from, &members));
            }
            let comes = |action: &mut Action| matches!(action, Action::Commit { .. });
            let Some(Action::Commit { slot, entries }) = actions.pop_front_if(comes) else {
                return None;
            };
            written.slots += 1;
            let slot = Slot(slot.0);
            #[cfg(test)]
            trail.decided(slot, &entries);
            let read = |entry: &Entry| read_proposal(slot, &entry.payload, latest);
            let proposals = entries.iter().map(read);
            let voters = elected.take();
            Some(
                proposals
                    .collect::<Result<_, _>>()
                    .map(|p| (slot, voters, p)),
            )
        });
        self.registry.replay(commits)?;
        #[cfg(test)]
        self.trail.applied(&self.registry);
        Ok(())
    }

    /// Applies everything decided before now. The only voter waits for
    /// nobody, so it need not wait for its timers either. If it turns out
    /// that others are about to vote, the rest needs them.
    fn settle(&mut self) -> Result<(), Failure> {
        let barrier = self
            .call(|replica, now| replica.read_barrier(now))
            .map_err(refused)?;
        let nobody = Barrier {
            request: RequestId(0),
            started: self.now,
            since: self.now,
        };
        self.barriers.insert(barrier, nobody);
        loop {
            self.advance(&mut Vec::new())?;
            if self.barriers.is_empty() || !self.stays_alone() {
                self.barriers.clear();
                return Ok(());
            }
            // Without a timer nothing would ever happen again.
            let next = self.timer().ok_or(HaltReason::Storage)?;
            self.now = self.now.max(next);
            self.call(|replica, now| replica.handle_timeout(now))
                .map_err(refused)?;
        }
    }

    /// Whether the registry has applied everything that is decided as far as
    /// this replica knows. Consensus can be far ahead while the content of a
    /// slot is missing.
    fn is_level(&self) -> bool {
        self.replica.commit_index() == self.registry.next_slot().0
    }

    /// Whether the registry and consensus name the same voters for the next
    /// slot. That tells something only while they are level.
    pub fn agrees_on_voters(&self) -> bool {
        let Some(view) = self.registry.view() else {
            return false;
        };
        let next = self.registry.next_slot();
        let change = view.cluster.change.as_ref();
        let due = change.filter(|change| change.effective.is_some_and(|from| from <= next));
        let voters = due.map_or(&view.cluster.voters, |change| &change.voters);
        let known: BTreeSet<_> = voters.iter().map(|voter| member(*voter)).collect();
        let members = self.replica.members();
        known == members.iter().map(|member| member.id).collect()
    }

    /// Whether this replica makes a majority without any other.
    fn is_alone(&self) -> bool {
        let members = self.replica.members();
        members.iter().all(|member| member.id == self.replica.id()) && !members.is_empty()
    }

    /// The same, now and in every slot known so far.
    fn stays_alone(&self) -> bool {
        let view = self.registry.view();
        let change = view.and_then(|view| view.cluster.change.clone());
        self.is_alone() && change.is_none_or(|change| change.effective.is_none())
    }

    fn carry_out_all(&mut self, events: &mut Vec<RegistryEvent>) -> Result<(), Failure> {
        while let Some(action) = self.actions.pop_front() {
            self.carry_out(action, events)?;
        }
        Ok(())
    }

    fn advance(&mut self, events: &mut Vec<RegistryEvent>) -> Result<(), Failure> {
        loop {
            self.carry_out_all(events)?;
            // Nobody reported a failed write to it, so a fenced replica
            // cannot decode what was decided. And with other voters than
            // consensus has, the registry is not what the log led to.
            let differs = self.is_level() && !self.agrees_on_voters();
            if self.replica.is_fenced() || differs {
                let slot = self.registry.next_slot();
                return Err(HaltReason::Corrupt { slot }.into());
            }
            // The state covers every slot handed out by now, and that is
            // what the state of the replica covers.
            if self.snapshot.is_none() && self.written.reaches(self.pace.interval) {
                self.capture();
            }
            // Before the write, because it can take the place of one.
            if self.snapshot.is_some() && self.written.reaches(self.pace.lag) {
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
                if let Some(barrier) = self.barriers.remove(&id) {
                    events.push(RegistryEvent::Barrier {
                        request: barrier.request,
                        started: barrier.started,
                        slot: Slot(slot.0),
                    });
                }
            }
            Action::Committed { id, .. } if self.driving == Some(id) => self.driving = None,
            // The slot that holds a proposal tells its fate and comes before
            // this. If it did not come, a snapshot took its place.
            Action::Committed { id, .. } => {
                if let Some(proposed) = self.proposed.remove(&id) {
                    let settled = match self.fate(&proposed.payload) {
                        Fate::Settled(settled) => Some(settled),
                        Fate::Open | Fate::Lost => None,
                    };
                    self.settled(proposed, settled, events);
                }
            }
            Action::Dropped { id, .. } => {
                self.proposed.remove(&id);
                self.driving.take_if(|driving| *driving == id);
            }
            Action::Reconfigured { from, members, .. } => {
                self.elected = Some(decided(from, &members));
            }
            Action::SnapshotNeeded { peer, through } => self.fetch(peer, Slot(through.0)),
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
        #[cfg(test)]
        self.trail.decided(slot, entries);
        let latest = self.registry.latest();
        let read = |entry: &Entry| read_proposal(slot, &entry.payload, latest);
        let proposals = entries.iter().map(read);
        let proposals = proposals.collect::<Result<Vec<_>, _>>()?;
        let voters = self.elected.take();
        let applied = self
            .registry
            .apply_decided(slot, voters.as_ref(), &proposals)
            .map_err(|error| error.halts(slot))?;
        #[cfg(test)]
        self.trail.applied(&self.registry);
        self.written.slots += 1;
        self.announce(applied.changed, events);
        let mut acted = BTreeSet::new();
        let decided = entries.iter().zip(proposals).zip(applied.settled);
        for ((entry, proposal), settled) in decided {
            let id = proposal.id;
            // A copy has the outcome of the first, in this slot or before.
            if let Some(settled) = &settled
                && settled.slot == slot
                && acted.insert((proposal.from, id))
            {
                self.counted.count(&settled.outcomes);
            }
            if let Some(sender) = sender(&proposal) {
                self.tell(&(sender, id), &entry.payload, settled.as_ref());
            }
            let completes = match self.take_proposed(entry) {
                Some(proposed) => proposed.sender.is_none(),
                None => self.errands.complete(&id, &entry.payload),
            };
            if completes {
                self.conclude(&id, settled, events);
            }
        }
        Ok(())
    }

    /// Passes on what became of a proposal that this replica put to
    /// consensus, or `None` if that cannot be found out.
    fn settled(
        &mut self,
        proposed: Proposed,
        settled: Option<Settled>,
        events: &mut Vec<RegistryEvent>,
    ) {
        let Proposed {
            id,
            payload,
            sender,
        } = proposed;
        match sender {
            Some(sender) => self.tell(&(sender, id), &payload, settled.as_ref()),
            None => self.conclude(&id, settled, events),
        }
    }

    /// Answers the node that handed `payload` over, if one did.
    fn tell(&mut self, name: &Name, payload: &Bytes, settled: Option<&Settled>) {
        if let Some(origin) = self.carried.settle(name, payload) {
            let slot = settled.map(|settled| settled.slot);
            self.answer(origin, name.1, slot.ok_or(RelayRefusal::Unknown));
        }
    }

    /// The record of `entry`, if this replica proposed it since it started.
    fn take_proposed(&mut self, entry: &Entry) -> Option<Proposed> {
        let is_own =
            entry.origin == self.replica.id() && entry.incarnation == self.replica.incarnation();
        is_own.then(|| self.proposed.remove(&entry.id)).flatten()
    }

    /// Tells the client about the state as it is now.
    fn announce(&self, changed: Changed, events: &mut Vec<RegistryEvent>) {
        let Some(view) = self.registry.view() else {
            return;
        };
        if let Some((view, changed)) = join_applied(events.iter_mut().rev(), view, changed) {
            events.push(RegistryEvent::Applied { view, changed });
        }
    }

    fn write(&mut self) -> io::Result<()> {
        let records = std::mem::take(&mut self.writes.records);
        if let Some(snapshot) = self.writes.replace.take() {
            let began = Instant::now();
            let checkpoint = Checkpoint {
                state: snapshot.state,
                core: snapshot.core,
                records,
            };
            self.log.replace(&checkpoint.to_bytes())?;
            self.counted.replaces.observe(began.elapsed());
        } else {
            for batch in batches(&records) {
                let began = Instant::now();
                self.log.append(&batch)?;
                self.counted.syncs.observe(began.elapsed());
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
        self.snapshot = peers::latest(&self.registry, &self.replica);
    }

    /// What another node would read here.
    #[cfg(test)]
    pub fn export(&self) -> Snapshot {
        peers::latest(&self.registry, &self.replica).expect("something is applied")
    }

    /// The digests that it compares with those of other nodes.
    #[cfg(test)]
    pub fn digests(&self) -> Vec<autobus_core::wire::Digest> {
        self.own_digests().collect()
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

    fn replica_of(&self, node: NodeId) -> Option<ReplicaId> {
        let view = self.registry.view()?;
        view.nodes.get(&node).map(|node| node.replica)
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

pub(crate) const TOO_LARGE: &str = "a consensus message would exceed a link";

fn check_limits(genesis: &Genesis) -> Result<(), OpenError> {
    if fits_links(genesis) {
        Ok(())
    } else {
        Err(OpenError::Corrupt(TOO_LARGE))
    }
}

pub(crate) fn follow_interval(registry: &Registry) -> u64 {
    let view = registry.view();
    // Without a cluster there is nobody to follow.
    view.map_or(u64::from(u32::MAX), |view| {
        view.cluster.settings.follow_interval_ms
    })
}

/// The node that `proposal` speaks for. Its own voter checked that.
fn sender(proposal: &Proposal) -> Option<NodeId> {
    match (proposal.from, proposal.commands.as_slice()) {
        (Some(from), _) => Some(from.node),
        (None, [Command::Boot { node, .. }]) => Some(*node),
        (None, _) => None,
    }
}

/// A number that the transfers of another process of this node do not use.
fn first_read(seed: &[u8; 32]) -> u64 {
    let digest = Sha256::digest(seed);
    digest
        .iter()
        .take(8)
        .fold(0, |n, byte| n << 8 | u64::from(*byte))
}

fn decided(from: quepaxa::Slot, members: &[quepaxa::NodeId]) -> Decided {
    Decided {
        voters: members.iter().map(|member| ReplicaId(member.0)).collect(),
        from: Slot(from.0),
    }
}

pub(crate) fn restore(state: &[u8], latest: u32) -> Result<Registry, OpenError> {
    Registry::read(state, latest).map_err(|error| match error {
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
