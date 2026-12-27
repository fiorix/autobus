//! A whole cluster in one thread, under virtual time.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Waker;
use std::time::Duration;

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{NodeId, ReplicaId, Slot};
use autobus_core::peer::{LinkClass, MAX_UNCHUNKED, Origin, PeerId, PeerMessage};
use autobus_core::registry::{Bootstrap, Genesis, RegistryClient, RegistryView, Rejected};
use autobus_core::time::MonoTime;
use autobus_core::wire::RegistryMessage;
use bytes::Bytes;
use quepaxa::{Action, Input, Outbound, Replica};

#[cfg(test)]
use super::Trail;
use super::disk::{Memory, Unsynced};
use super::{Random, TestNode};
#[cfg(test)]
use crate::Rewritten;
use crate::admission::Admitted;
use crate::client::{Handle, Worker, connect};
use crate::consensus::{config, genesis, member, mono_time, timestamp};
use crate::engine::{Engine, Pace, Seat};
use crate::log::OpenError;
use crate::machine::{Registry, founding};
#[cfg(test)]
use crate::peer::Inbox;
use crate::peer::Outbox;
use crate::rewrite::is_left;
#[cfg(test)]
use crate::state::SCHEMA_VERSION;
use crate::transfer::{PullError, Snapshot, SnapshotPull};

/// What the network between the nodes does to a message.
#[derive(Clone, Copy, Debug)]
pub struct Weather {
    /// The shortest and the longest time that a message takes. Messages
    /// overtake each other within it.
    pub delay: (Duration, Duration),
    /// How many of 100 messages are lost.
    pub lost: u32,
    /// How many of 100 consensus messages arrive twice. Nothing else does.
    pub repeated: u32,
}

/// Half a millisecond each way, and nothing goes wrong.
impl Default for Weather {
    fn default() -> Self {
        let delay = Duration::from_micros(500);
        Self {
            delay: (delay, delay),
            lost: 0,
            repeated: 0,
        }
    }
}

/// The registries of a cluster, with everything around them simulated:
/// clock, disks and network. The same calls with the same seed lead to the
/// same run.
///
/// The registries are real, from the client interface down to the files.
/// Only their threads are missing: they work inside of
/// [`run`](Self::run), and a write takes no time.
///
/// Links keep what [`Outbox`] promises: a message arrives at most once, and
/// only at the process that ran when it was sent. Consensus messages are the
/// exception. They can arrive twice, and at a process that started since.
/// Consensus has to bear that, so the network is harder on it than any link.
pub struct Network {
    now: MonoTime,
    random: Random,
    genesis: Genesis,
    nodes: BTreeMap<NodeId, Host>,
    /// By arrival, then by the order they were sent in.
    flights: BTreeMap<(MonoTime, u64), Flight>,
    sent: u64,
    /// How many processes were started. Each has links of its own.
    starts: u64,
    /// Directions that let nothing through.
    cuts: BTreeSet<(NodeId, NodeId)>,
    weather: Weather,
    pace: Pace,
    /// What arrived for the node that joins right now, and which of all
    /// processes that is.
    joining: Option<(NodeId, u64, Vec<RegistryMessage>)>,
    /// The latest cluster version that the binary of a node can follow, where
    /// that is not the one of this build.
    #[cfg(test)]
    binaries: BTreeMap<NodeId, u32>,
    #[cfg(test)]
    trail: Trail,
    #[cfg(test)]
    largest: usize,
    #[cfg(test)]
    sieve: Option<Sieve>,
    #[cfg(test)]
    lag: Option<Lag>,
}

/// Tells of a message, with its encoding and who is to get it, whether it
/// gets lost.
#[cfg(test)]
type Sieve = Box<dyn FnMut(NodeId, Origin, &RegistryMessage, &[u8]) -> bool>;

/// Tells of a message, with who is to get it and the time, how long it
/// takes, if that is not left to the weather.
#[cfg(test)]
type Lag = Box<dyn FnMut(NodeId, Origin, &RegistryMessage, MonoTime) -> Option<Duration>>;

struct Host {
    replica: ReplicaId,
    disk: Memory,
    process: Option<Process>,
    /// The last slot that its host has seen.
    shown: Option<Slot>,
    /// Until when it stands still.
    #[cfg(test)]
    still: MonoTime,
}

impl Host {
    fn stop(&mut self) {
        if let Some(process) = self.process.take() {
            self.shown = self.shown.max(Some(process.handle.view().applied));
        }
    }
}

struct Process {
    handle: Handle,
    worker: Worker<Memory>,
    /// Which of all processes it is.
    start: u64,
    /// When it started, by the clock of the network and by its own.
    started: (MonoTime, MonoTime),
    outbox: Tray,
    /// Something arrived that it did not take in yet.
    waiting: bool,
    /// The requests and answers it has taken in.
    asked: u64,
    halted: bool,
}

struct Flight {
    to: NodeId,
    /// The only process that may get it, or `None` for whichever runs.
    start: Option<u64>,
    origin: Origin,
    message: RegistryMessage,
}

/// What a node sent and the network did not take yet.
#[derive(Clone, Default)]
struct Tray(Arc<Mutex<Vec<Letter>>>);

enum Letter {
    New(NodeId, LinkClass, RegistryMessage),
    Answer(Origin, RegistryMessage),
}

impl Tray {
    fn put(&self, letter: Letter) -> bool {
        let mut letters = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        letters.push(letter);
        true
    }

    fn take(&self) -> Vec<Letter> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Outbox for Tray {
    fn send(&self, to: NodeId, class: LinkClass, message: RegistryMessage) -> bool {
        self.put(Letter::New(to, class, message))
    }

    fn reply(&self, origin: Origin, message: RegistryMessage) -> bool {
        self.put(Letter::Answer(origin, message))
    }
}

impl Network {
    /// The cluster that `bootstrap` creates, with `voters` as nodes 2, 3
    /// and so on, and after them `others`, which do not vote. All of them
    /// run, and none has booted.
    pub fn new(
        bootstrap: Bootstrap,
        voters: Vec<TestNode>,
        others: Vec<TestNode>,
        seed: u64,
    ) -> Result<Self, Rejected> {
        let (group, state) = Group::found(bootstrap, voters, others)?;
        Self::begin(&group.genesis, &state, seed, |disk, seat| {
            group.join(disk, seat)
        })
    }

    /// The cluster that goes on in a new generation from what a recovery
    /// `made`, once every node that takes part has installed it.
    #[cfg(test)]
    pub(crate) fn recovered(made: &Rewritten, seed: u64) -> Self {
        let begun = Self::begin(&made.genesis, &made.view, seed, |disk, seat| {
            Engine::recover(disk, seat, &made.snapshot)
        });
        begun.expect("a generation to go on in")
    }

    /// The cluster of `genesis` that goes on from `snapshot`, which every node
    /// that is not out for good has.
    #[cfg(test)]
    pub(crate) fn adopted(genesis: &Genesis, snapshot: &Snapshot, seed: u64) -> Self {
        let registry = Registry::from_snapshot(&snapshot.state).expect("it decodes");
        let view = registry.view().expect("a cluster");
        let begun = Self::begin(genesis, &view, seed, |disk, seat| {
            Engine::adopt(disk, seat, snapshot.clone())
        });
        begun.expect("a snapshot of this group")
    }

    /// Starts all nodes of `state` that are not out for good, each with the
    /// engine that `create` makes on its empty disk.
    fn begin(
        genesis: &Genesis,
        state: &RegistryView,
        seed: u64,
        create: impl Fn(Memory, Seat) -> Result<Engine<Memory>, OpenError>,
    ) -> Result<Self, Rejected> {
        let mut network = Self {
            now: MonoTime::ZERO,
            random: Random(seed),
            nodes: BTreeMap::new(),
            flights: BTreeMap::new(),
            sent: 0,
            starts: 0,
            cuts: BTreeSet::new(),
            weather: Weather::default(),
            pace: Pace::default(),
            joining: None,
            #[cfg(test)]
            binaries: BTreeMap::new(),
            #[cfg(test)]
            trail: Trail::new(),
            #[cfg(test)]
            largest: 0,
            #[cfg(test)]
            sieve: None,
            #[cfg(test)]
            lag: None,
            genesis: genesis.clone(),
        };
        let members = state.nodes.iter().filter(|(id, _)| is_left(state, **id));
        for (id, node) in members {
            let disk = Memory::default();
            let (seat, outbox) = network.seat(node.replica);
            let engine = create(disk.clone(), seat);
            let host = Host {
                replica: node.replica,
                disk,
                process: None,
                shown: None,
                #[cfg(test)]
                still: MonoTime::ZERO,
            };
            network.nodes.insert(*id, host);
            network
                .start(*id, engine.map_err(|_| Rejected::Invalid)?, outbox)
                .map_err(|_| Rejected::Invalid)?;
        }
        Ok(network)
    }

    /// The time everywhere.
    pub fn now(&self) -> MonoTime {
        self.now
    }

    /// When something happens next, if nobody asks for anything.
    pub fn deadline(&self) -> Option<MonoTime> {
        let arrival = self.flights.first_key_value().map(|((at, _), _)| *at);
        let due = self.nodes.values().filter_map(Host::deadline).min();
        let next = arrival.into_iter().chain(due).min();
        next.map(|at| at.max(self.now))
    }

    /// Lets everything happen that is due through `until`.
    pub fn run(&mut self, until: MonoTime) {
        while let Some(at) = self.deadline().filter(|at| *at <= until) {
            self.now = self.now.max(at);
            while let Some(flight) = self.flights.first_entry()
                && flight.key().0 <= self.now
            {
                let flight = flight.remove();
                self.deliver(flight);
            }
            let due = self.nodes.iter().filter(|(_, host)| {
                let due = host.deadline();
                due.is_some_and(|at| at <= self.now)
            });
            for node in due.map(|(id, _)| *id).collect::<Vec<_>>() {
                self.turn(node);
            }
        }
        self.now = self.now.max(until);
    }

    /// Lets time pass until `done`, or gives up after `limit`. Returns
    /// whether it was done.
    pub fn run_until(&mut self, limit: Duration, mut done: impl FnMut(&mut Self) -> bool) -> bool {
        let end = self.now + limit;
        loop {
            if done(self) {
                return true;
            }
            match self.deadline() {
                Some(at) if at <= end => self.run(at),
                _ => {
                    self.run(end);
                    return done(self);
                }
            }
        }
    }

    /// The registry of a running `node`. Requests are carried out while the
    /// network runs.
    pub fn registry(&mut self, node: NodeId) -> Option<&mut impl RegistryClient> {
        let process = self.nodes.get_mut(&node)?.process.as_mut()?;
        Some(&mut process.handle)
    }

    /// Cuts the power of `node`. What it had not synced survives or not.
    pub fn crash(&mut self, node: NodeId) {
        let unsynced = [
            Unsynced::Lost,
            Unsynced::Half,
            Unsynced::Zeroed,
            Unsynced::Kept,
        ];
        let unsynced = unsynced[self.random.below(4) as usize];
        let names = self.random.below(2) == 0;
        if let Some(host) = self.nodes.get_mut(&node) {
            host.stop();
            let left = host.disk.disk().after_power_cut(unsynced, names);
            host.disk = Memory::new(left);
        }
    }

    /// Starts `node` again after a crash or a halt, as a new process.
    pub fn restart(&mut self, node: NodeId) -> Result<(), OpenError> {
        let Some(host) = self.nodes.get_mut(&node) else {
            return Err(OpenError::Missing);
        };
        host.stop();
        let (replica, disk, shown) = (host.replica, host.disk.clone(), host.shown);
        #[cfg_attr(not(test), expect(unused_mut, reason = "only tests change the binary"))]
        let (mut seat, outbox) = self.seat(replica);
        #[cfg(test)]
        let engine = match self.binary(node) {
            // A look is one of this build.
            SCHEMA_VERSION => crate::tests::inspect::open_as_seen(&disk, seat)?,
            latest => {
                seat.latest = latest;
                Engine::open(disk, seat)?
            }
        };
        #[cfg(not(test))]
        let engine = Engine::open(disk, seat)?;
        let applied = engine.registry().applied();
        assert!(
            applied >= shown,
            "{node} is back at {applied:?} after {shown:?}"
        );
        self.start(node, engine, outbox)
    }

    /// Reads the registry at `at_least` or later from `seed`, as `node`,
    /// which was admitted and has nothing yet. The network runs meanwhile.
    pub fn read_snapshot(
        &mut self,
        node: NodeId,
        seed: NodeId,
        at_least: Slot,
    ) -> Result<Snapshot, PullError> {
        self.starts += 1;
        self.joining = Some((node, self.starts, Vec::new()));
        let snapshot = self.pull(node, seed, at_least);
        self.joining = None;
        snapshot
    }

    fn pull(&mut self, node: NodeId, seed: NodeId, at_least: Slot) -> Result<Snapshot, PullError> {
        let origin = Origin {
            peer: PeerId { node, boot: None },
            class: LinkClass::Bulk,
            dialed: false,
            link: self.starts << 32,
        };
        let mut pull = SnapshotPull::new(self.now, self.starts, at_least);
        loop {
            while let Some(request) = pull.poll(self.now)? {
                self.post(seed, self.start_of(seed), origin, request);
            }
            let due = pull.deadline();
            let next = self.deadline().map_or(due, |at| at.min(due));
            self.run(next);
            let arrived = self
                .joining
                .as_mut()
                .map(|(_, _, mail)| std::mem::take(mail));
            for answer in arrived.into_iter().flatten() {
                if let Some(snapshot) = pull.receive(self.now, answer)? {
                    return Ok(snapshot);
                }
            }
        }
    }

    /// Gives the `admitted` node a disk with the registry that `snapshot`
    /// holds, and starts it. One that was there before has to be stopped, and
    /// loses its disk.
    pub fn join(&mut self, admitted: Admitted, snapshot: Snapshot) -> Result<(), OpenError> {
        let (node, replica) = (admitted.node, admitted.replica);
        let before = self.nodes.get(&node);
        if before.is_some_and(|host| host.process.is_some()) {
            return Err(OpenError::Exists);
        }
        let shown = before.and_then(|host| host.shown);
        let disk = Memory::default();
        let (seat, _) = self.seat(replica);
        Engine::join(disk.clone(), admitted, seat.seed, snapshot)?;
        let host = Host {
            replica,
            disk,
            process: None,
            shown,
            #[cfg(test)]
            still: MonoTime::ZERO,
        };
        self.nodes.insert(node, host);
        self.restart(node)
    }

    /// Has the next process of `node` be one of a binary that can follow a
    /// cluster up to the version `latest`.
    #[cfg(test)]
    pub(crate) fn set_binary(&mut self, node: NodeId, latest: u32) {
        self.binaries.insert(node, latest);
    }

    /// The latest cluster version that the binary of `node` can follow.
    #[cfg(test)]
    pub(crate) fn binary(&self, node: NodeId) -> u32 {
        self.binaries.get(&node).copied().unwrap_or(SCHEMA_VERSION)
    }

    /// Whether `node` runs and its registry has not halted.
    pub fn is_up(&self, node: NodeId) -> bool {
        let process = self.nodes.get(&node).and_then(|host| host.process.as_ref());
        process.is_some_and(|process| !process.halted)
    }

    /// Stops everything from `from` to `to`, in this direction only.
    pub fn cut(&mut self, from: NodeId, to: NodeId) {
        self.cuts.insert((from, to));
    }

    /// Whether nothing gets from `from` to `to`, or nothing back, so that no
    /// new connection can be made.
    #[cfg(test)]
    pub(crate) fn is_cut(&self, from: NodeId, to: NodeId) -> bool {
        self.cuts.contains(&(from, to)) || self.cuts.contains(&(to, from))
    }

    /// Loses every message for which `sieve` says so, until the next call.
    #[cfg(test)]
    pub(crate) fn lose_if(
        &mut self,
        sieve: impl FnMut(NodeId, Origin, &RegistryMessage, &[u8]) -> bool + 'static,
    ) {
        self.sieve = Some(Box::new(sieve));
    }

    /// Has every message take as long as `lag` says, until the next call.
    #[cfg(test)]
    pub(crate) fn delay_by(
        &mut self,
        lag: impl FnMut(NodeId, Origin, &RegistryMessage, MonoTime) -> Option<Duration> + 'static,
    ) {
        self.lag = Some(Box::new(lag));
    }

    /// Ends every cut.
    pub fn heal(&mut self) {
        self.cuts.clear();
    }

    /// Changes what happens to messages sent from now on.
    pub fn set_weather(&mut self, weather: Weather) {
        self.weather = weather;
    }

    /// Has every node take a snapshot each `slots`, which replaces its log
    /// `lag` slots later. Holds for processes started from now on, too.
    ///
    /// # Panics
    ///
    /// Panics if `slots` is 0.
    pub fn compact_after(&mut self, slots: u64, lag: u64) {
        self.pace = Pace::of_slots(slots, lag);
        for process in self.nodes.values_mut().filter_map(|h| h.process.as_mut()) {
            process.worker.set_pace(self.pace);
        }
    }

    fn seat(&mut self, replica: ReplicaId) -> (Seat, Tray) {
        let outbox = Tray::default();
        let mut seed = [0; 32];
        for part in seed.chunks_mut(8) {
            part.copy_from_slice(&self.random.next().to_le_bytes());
        }
        let genesis = self.genesis.clone();
        let mut seat = Seat::new(genesis, replica, seed, Box::new(outbox.clone()));
        seat.pace = self.pace;
        #[cfg(test)]
        {
            seat.trail = self.trail.clone();
        }
        (seat, outbox)
    }

    fn start(
        &mut self,
        node: NodeId,
        engine: Engine<Memory>,
        outbox: Tray,
    ) -> Result<(), OpenError> {
        let started = (self.now, engine.now());
        let (handle, worker) = connect(engine, Waker::noop().clone())?;
        self.starts += 1;
        if let Some(host) = self.nodes.get_mut(&node) {
            host.process = Some(Process {
                handle,
                worker,
                start: self.starts,
                started,
                outbox,
                waiting: true,
                asked: 0,
                halted: false,
            });
        }
        Ok(())
    }

    fn turn(&mut self, node: NodeId) {
        let Some(process) = self
            .nodes
            .get_mut(&node)
            .and_then(|host| host.process.as_mut())
        else {
            return;
        };
        if !process.halted {
            let (started, base) = process.started;
            let now = base + self.now.saturating_since(started);
            process.waiting = false;
            process.asked = process.handle.asked();
            process.halted = !process.worker.turn(None, now);
        }
        let (boot, start) = (process.handle.boot(), process.start);
        for letter in process.outbox.take() {
            let (to, receiver, origin, message) = match letter {
                Letter::New(to, class, message) => {
                    let peer = PeerId { node, boot };
                    let origin = Origin {
                        peer,
                        class,
                        dialed: false,
                        // One link for each class in each direction.
                        link: start << 32 | to.0 << 8 | class as u64,
                    };
                    (to, self.start_of(to), origin, message)
                }
                Letter::Answer(origin, message) => {
                    let answer = Origin {
                        peer: PeerId { node, boot },
                        dialed: !origin.dialed,
                        ..origin
                    };
                    // Whoever asked has made the link.
                    let asker = Some(origin.link >> 32);
                    (origin.peer.node, asker, answer, message)
                }
            };
            self.post(to, receiver, origin, message);
        }
    }

    /// Which of all processes runs as `node`.
    fn start_of(&self, node: NodeId) -> Option<u64> {
        let process = self.nodes.get(&node)?.process.as_ref()?;
        Some(process.start)
    }

    /// Sends a message on a link that has the process `receiver` of the node
    /// `to` at its other end.
    fn post(
        &mut self,
        to: NodeId,
        receiver: Option<u64>,
        origin: Origin,
        message: RegistryMessage,
    ) {
        let encoded = Bytes::from(PeerMessage::Registry(message).to_bytes());
        let size = encoded.len();
        assert!(size <= MAX_UNCHUNKED, "{size} bytes do not fit one frame");
        #[cfg(test)]
        {
            self.largest = self.largest.max(size);
        }
        let Ok(PeerMessage::Registry(message)) = PeerMessage::from_bytes(&encoded) else {
            unreachable!("it was encoded just now");
        };
        if self.cuts.contains(&(origin.peer.node, to)) {
            return;
        }
        #[cfg(test)]
        if let Some(sieve) = &mut self.sieve
            && sieve(to, origin, &message, &encoded)
        {
            return;
        }
        let is_consensus = matches!(message, RegistryMessage::Consensus(_));
        if !is_consensus && receiver.is_none() {
            return;
        }
        let start = receiver.filter(|_| !is_consensus);
        let copies = match self.random.below(100) as u32 {
            roll if roll < self.weather.lost => 0,
            roll if roll < self.weather.lost + self.weather.repeated && is_consensus => 2,
            _ => 1,
        };
        for _ in 0..copies {
            let (least, most) = self.weather.delay;
            let spread = most.saturating_sub(least).as_nanos() as u64;
            let delay = least + Duration::from_nanos(self.random.below(spread + 1));
            #[cfg(test)]
            let lag = self.lag.as_mut();
            #[cfg(test)]
            let delay = lag
                .and_then(|lag| lag(to, origin, &message, self.now))
                .unwrap_or(delay);
            self.sent += 1;
            let flight = Flight {
                to,
                start,
                origin,
                message: message.clone(),
            };
            self.flights.insert((self.now + delay, self.sent), flight);
        }
    }

    fn deliver(&mut self, flight: Flight) {
        let gets_it = |start: u64| flight.start.is_none_or(|only| only == start);
        if let Some((node, start, mail)) = &mut self.joining
            && *node == flight.to
        {
            if gets_it(*start) {
                mail.push(flight.message);
            }
            return;
        }
        let host = self.nodes.get_mut(&flight.to);
        let process = host.and_then(|host| host.process.as_mut());
        if let Some(process) = process.filter(|process| gets_it(process.start)) {
            process
                .handle
                .inbox()
                .deliver(flight.origin, flight.message);
            process.waiting = true;
        }
    }
}

impl Host {
    fn deadline(&self) -> Option<MonoTime> {
        let due = self.due();
        #[cfg(test)]
        let due = due.map(|at| at.max(self.still));
        due
    }

    /// When it takes a turn, if it runs.
    fn due(&self) -> Option<MonoTime> {
        let process = self.process.as_ref().filter(|process| !process.halted)?;
        if process.waiting || process.asked != process.handle.asked() {
            return Some(MonoTime::ZERO);
        }
        let due = process.worker.deadline()?;
        let (started, base) = process.started;
        Some(started + due.saturating_since(base))
    }
}

#[cfg(test)]
impl Network {
    /// The files of `node`.
    pub(crate) fn disk(&self, node: NodeId) -> Memory {
        self.nodes[&node].disk.clone()
    }

    /// Puts other files under a `node` that does not run.
    pub(crate) fn set_disk(&mut self, node: NodeId, disk: super::disk::Disk) {
        let host = self.nodes.get_mut(&node).expect("a node");
        assert!(host.process.is_none(), "still running");
        host.disk = Memory::new(disk);
    }

    /// The boot that the running process of `node` has seen applied.
    pub(crate) fn boot_of(&self, node: NodeId) -> Option<Slot> {
        self.nodes[&node].process.as_ref()?.handle.boot()
    }

    pub(crate) fn nodes(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.nodes.keys().copied()
    }

    /// Who has part of a snapshot on its way to somebody.
    pub(crate) fn snapshot_from(&self) -> Option<NodeId> {
        let mut flights = self.flights.values();
        let is_part = |message: &_| matches!(message, RegistryMessage::SnapshotPart { .. });
        let part = flights.find(|flight| is_part(&flight.message))?;
        Some(part.origin.peer.node)
    }

    pub(crate) fn state(&self, node: NodeId) -> &Registry {
        let process = self.nodes[&node].process.as_ref().expect("running");
        process.worker.registry()
    }

    /// Whether `node` waits for a change of the voters that it put to
    /// consensus.
    pub(crate) fn drives(&self, node: NodeId) -> bool {
        let process = self.nodes[&node].process.as_ref().expect("running");
        process.worker.drives()
    }

    /// Whether a boot waits for the answer to `probe`, a question of `node`.
    pub(crate) fn holds(&self, node: NodeId, probe: u64) -> bool {
        let process = self.nodes[&node].process.as_ref().expect("running");
        process.worker.holds(probe)
    }

    /// Has the process of `node` stand still until `until`. What is sent to
    /// it arrives and waits.
    pub(crate) fn stand_still(&mut self, node: NodeId, until: MonoTime) {
        self.nodes.get_mut(&node).expect("a node").still = until;
    }

    /// Has `node` put no change of the voters to consensus before `until`.
    pub(crate) fn hold_change(&mut self, node: NodeId, until: MonoTime) {
        let host = self.nodes.get_mut(&node).expect("a node");
        let process = host.process.as_mut().expect("running");
        process.worker.hold_change(until);
    }

    /// Changes the state of `node` behind the back of the log.
    pub(crate) fn edit(&mut self, node: NodeId, change: impl FnOnce(&mut crate::state::State)) {
        let host = self.nodes.get_mut(&node).expect("a node");
        host.process.as_mut().expect("running").worker.edit(change);
    }

    /// How many slots were decided. Every process that applied one of them
    /// or read it back held the same in it and got to the same state.
    pub(crate) fn decided(&self) -> usize {
        self.trail.len()
    }

    /// How many slots hold `payload`.
    pub(crate) fn times_decided(&self, payload: &[u8]) -> usize {
        self.trail.times(payload)
    }

    /// Compares no process that starts from now on with the others.
    pub(crate) fn compare_no_more(&mut self) {
        self.trail = Trail::default();
    }

    /// Loses whatever `node` sent and nobody received yet.
    pub(crate) fn lose_from(&mut self, node: NodeId) {
        self.flights.retain(|_, f| f.origin.peer.node != node);
    }

    pub(crate) fn inbox(&self, node: NodeId) -> Inbox {
        let process = self.nodes[&node].process.as_ref();
        process.expect("running").handle.inbox()
    }

    /// The size of the largest message so far.
    pub(crate) fn largest(&self) -> usize {
        self.largest
    }
}

/// What the voters of a new cluster start from.
pub(crate) struct Group {
    pub genesis: Genesis,
    through: Slot,
    state: Bytes,
    core: Bytes,
}

impl Group {
    /// The cluster that `bootstrap` creates, in which `voters` vote as well
    /// and `others` do not.
    pub fn found(
        bootstrap: Bootstrap,
        voters: Vec<TestNode>,
        others: Vec<TestNode>,
    ) -> Result<(Self, Arc<RegistryView>), Rejected> {
        let mut genesis = genesis(bootstrap.generation, ReplicaId(1));
        let registry = Registry::with_voters_and_others(bootstrap.clone(), voters, others)?;
        let view = registry.view().ok_or(Rejected::Invalid)?;
        genesis.voters.clone_from(&view.cluster.voters);
        genesis.leader_order.clone_from(&view.cluster.voters);
        let payload = founding(bootstrap).to_bytes().into();
        let group = Self {
            through: Slot(0),
            state: registry.snapshot().into(),
            core: decide_first(&genesis, payload).ok_or(Rejected::Invalid)?,
            genesis,
        };
        Ok((group, view))
    }

    /// The engine of one of them, on an empty disk.
    pub fn join(&self, disk: Memory, seat: Seat) -> Result<Engine<Memory>, OpenError> {
        let snapshot = Snapshot {
            through: self.through,
            state: self.state.clone(),
            core: self.core.clone(),
        };
        Engine::adopt(disk, seat, snapshot)
    }
}

/// The core state of the voters of `genesis` behind the slot `through`, as if
/// they had decided nothing but empty entries that nobody proposed.
pub(crate) fn decided_through(genesis: &Genesis, through: Slot) -> Option<Bytes> {
    /// After the version, the flags and the name of the group comes the first
    /// slot that is not decided.
    const NEXT: Range<usize> = 18..26;
    let core = decide_first(genesis, Bytes::from_static(b"first"))?;
    let (state, _) = core.split_last_chunk::<4>()?;
    let mut state = state.to_vec();
    let next = through.0.checked_add(1)?;
    debug_assert_eq!(state[NEXT], 1_u64.to_le_bytes());
    state[NEXT].copy_from_slice(&next.to_le_bytes());
    let sum = crc32c(&state).to_le_bytes();
    state.extend(sum);
    Some(state.into())
}

/// The checksum that ends a core state.
fn crc32c(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ if crc & 1 == 1 { 0x82f6_3b78 } else { 0 }
        })
    })
}

/// Lets the voters of `genesis` decide `payload` as slot 0 and returns the
/// core state behind it. Somebody else proposes it, so that no voter has
/// used up a name that it will use again.
fn decide_first(genesis: &Genesis, payload: Bytes) -> Option<Bytes> {
    const OUTSIDER: ReplicaId = ReplicaId(0);
    let mut now = MonoTime::ZERO;
    let mut replicas = BTreeMap::new();
    for id in genesis.voters.iter().copied().chain([OUTSIDER]) {
        let config = config(genesis, id, [id.0 as u8; 32], 1_000);
        replicas.insert(member(id), Replica::bootstrap(config, timestamp(now)).ok()?);
    }
    let mut actions = Vec::new();
    let mut frames: Vec<Outbound> = Vec::new();
    let mut proposed = false;
    loop {
        for (id, replica) in &mut replicas {
            replica.poll_actions(&mut actions);
            while !actions.is_empty() {
                for action in std::mem::take(&mut actions) {
                    match action {
                        Action::Persist { id, then, .. } => {
                            frames.extend(then);
                            replica.handle(timestamp(now), Input::Persisted(id)).ok()?;
                            replica.poll_actions(&mut actions);
                        }
                        Action::Send(frame) => frames.push(frame),
                        Action::Commit { slot, .. } if *id != member(OUTSIDER) => {
                            debug_assert_eq!(slot.0, 0);
                            return Some(replica.core_state());
                        }
                        _ => {}
                    }
                }
            }
        }
        if !proposed {
            proposed = true;
            let outsider = replicas.get_mut(&member(OUTSIDER))?;
            outsider.propose(timestamp(now), payload.clone()).ok()?;
        } else if let Some(frame) = frames.pop() {
            let replica = replicas.get_mut(&frame.to)?;
            let message = Input::Message(frame.frame.into_bytes());
            replica.handle(timestamp(now), message).ok()?;
        } else {
            let due = replicas.values().filter_map(Replica::next_deadline).min()?;
            now = now.max(mono_time(due));
            for replica in replicas.values_mut() {
                replica.handle_timeout(timestamp(now)).ok()?;
            }
        }
    }
}
