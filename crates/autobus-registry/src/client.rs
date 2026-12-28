//! The client side of a registry, and the thread behind it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use autobus_core::codec::Encode;
use autobus_core::disk::{DiskCalls, DiskWork};
#[cfg(any(test, feature = "testing"))]
use autobus_core::id::Slot;
use autobus_core::id::{Incarnation, NodeId, ReplicaId};
use autobus_core::metrics::Page;
use autobus_core::peer::{Origin, PeerId};
use autobus_core::registry::{
    Applied, Bootstrap, Command, Genesis, HaltReason, Proposal, ProposalId, RegistryClient,
    RegistryEvent, RegistryView, Rejected, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::RegistryMessage;
use bytes::Bytes;

use crate::admission::Admitted;
#[cfg(any(test, feature = "testing"))]
use crate::engine::Pace;
use crate::engine::{Engine, Request, Seat};
use crate::events::join_applied;
use crate::files::{Directory, Files};
use crate::log::OpenError;
use crate::metrics::{Numbers, Requests, write_requests};
use crate::peer::{Inbox, Outbox, Waiting};
use crate::transfer::Snapshot;

/// Requests that may be open or answered and not yet polled. Each can hold
/// a payload of up to half a mebibyte while the disk is slow, and each
/// answer can hold a view while the host is.
pub(crate) const MAX_OPEN: usize = 256;
/// The same for commands that are only tried out. One can take longer than a
/// sync, and nothing else is done meanwhile.
pub(crate) const MAX_REHEARSALS: usize = 4;
/// Inputs taken in before the disk is asked again.
const MAX_TURN: usize = 1_024;

/// A registry kept in a local directory: one replica of the consensus group
/// that all nodes of a cluster share.
///
/// A thread owned by the handle talks to the other replicas, writes and
/// syncs the log and applies it. The calls of [`RegistryClient`] never touch
/// a file. The waker is woken whenever there is something new to
/// [`poll`](RegistryClient::poll).
///
/// Submissions carry the incarnation of the boot this handle submitted
/// last, from the moment `poll` returned its completion. Before that only
/// the boot of this node is accepted, with nothing beside it.
///
/// States that nobody polled in time are announced as one, with everything
/// that changed on the way. What came of a proposal can so follow a later
/// state than the one of its slot, but never an earlier one.
///
/// A request that is not decided within `node_timeout`, or a boot within
/// twice that, ends as unknown. It may still be decided later.
///
/// A request counts as open until its answer has been polled. With 256 open
/// requests the next one is refused as busy.
///
/// Commands that are only rehearsed do not count there. They are tried out
/// one at a time, with everything else that waits in between, and with four
/// of them open the next one is refused as busy.
///
/// Dropping the handle finishes what can be finished without another node,
/// then waits for the thread, so that the directory is no longer in use
/// afterwards. Whatever the thread found on the way is lost with the handle,
/// unless [`close`](RegistryClient::close) comes first and the rest is
/// polled.
#[derive(Debug)]
pub struct LocalRegistry {
    handle: Handle,
    worker: Option<JoinHandle<()>>,
    /// Counted by the thread, which cannot say so itself while a file
    /// operation keeps it.
    disk: Arc<DiskCalls>,
}

impl LocalRegistry {
    /// Creates the registry of a new cluster in `dir` and opens it. `dir`
    /// must exist and be locked by the caller. If this fails or the process
    /// dies, `dir` holds either the whole registry or none.
    ///
    /// `genesis` has to be [`genesis`](crate::genesis) of the generation
    /// that `bootstrap` names and of replica 1. The caller keeps it for
    /// [`open`](Self::open).
    ///
    /// Blocks on file operations.
    pub fn create(
        dir: &Path,
        genesis: Genesis,
        bootstrap: Bootstrap,
        outbox: Box<dyn Outbox>,
        waker: Waker,
    ) -> Result<Self, OpenError> {
        let first = *genesis
            .voters
            .first()
            .ok_or(OpenError::Rejected(Rejected::Invalid))?;
        let seat = seat(genesis, first, outbox)?;
        Self::start_in(dir, waker, |files| Engine::create(files, seat, bootstrap))
    }

    /// Opens the registry in `dir`, which must be locked by the caller, and
    /// applies its log. An interrupted last write is discarded. Damage to
    /// anything written before it is refused.
    ///
    /// The registry holds at least what it showed before it stopped. If other
    /// voters exist or are about to, they can have decided more, until a
    /// [`read_barrier`](RegistryClient::read_barrier) completes. The only
    /// voter has caught up when this returns.
    ///
    /// Blocks on file operations.
    pub fn open(
        dir: &Path,
        genesis: Genesis,
        replica: ReplicaId,
        outbox: Box<dyn Outbox>,
        waker: Waker,
    ) -> Result<Self, OpenError> {
        let seat = seat(genesis, replica, outbox)?;
        Self::start_in(dir, waker, |files| Engine::open(files, seat))
    }

    /// Creates the registry of a node that another one has just admitted, or
    /// got another member ID for, in `dir`, which must exist and be locked by
    /// the caller. If this fails or the process dies, `dir` holds either the
    /// whole registry or none.
    ///
    /// `snapshot` was read from a seed and covers `admitted.through`. It has
    /// to hold the node as `admitted` describes it, with the same last boot,
    /// or it is [`Unfit`](OpenError::Unfit) and nothing is written. A node
    /// that votes, counts as up or has begun another boot is refused, because
    /// what it told the others is not in the snapshot. The caller keeps the
    /// genesis and the replica for [`open`](Self::open).
    ///
    /// Nothing is sent. Until somebody opens the registry, `dir` can be
    /// emptied and filled again.
    ///
    /// Blocks on file operations.
    pub fn join(dir: &Path, admitted: Admitted, snapshot: Snapshot) -> Result<(), OpenError> {
        let files = Directory::new(dir.into());
        Engine::join(files, admitted, random_seed()?, snapshot).map(drop)
    }

    /// Creates the registry of a node in the new generation of a cluster that
    /// was recovered, in `dir`, which must exist and be locked by the caller.
    /// If this fails or the process dies, `dir` holds either the whole
    /// registry or none.
    ///
    /// `genesis` and `snapshot` are what [`rewrite`](crate::rewrite()) made,
    /// and `replica` is the member ID of the node in there. A snapshot of
    /// anything else, or in which the node may not take part, is
    /// [`Unfit`](OpenError::Unfit), and nothing is written. All nodes have to
    /// begin with the same two, or they are not one cluster. The caller keeps
    /// the genesis and the replica for [`open`](Self::open).
    ///
    /// Nothing is sent. Until somebody opens the registry, `dir` can be
    /// emptied and filled again, and never after that: the node would not
    /// know what it has told the others.
    ///
    /// Blocks on file operations.
    pub fn recover(
        dir: &Path,
        genesis: &Genesis,
        snapshot: &Bytes,
        replica: ReplicaId,
    ) -> Result<(), OpenError> {
        let seat = seat(genesis.clone(), replica, Box::new(()))?;
        Engine::recover(Directory::new(dir.into()), seat, snapshot).map(drop)
    }

    /// Starts the engine that `open` makes of the files in `dir`.
    fn start_in(
        dir: &Path,
        waker: Waker,
        open: impl FnOnce(Directory) -> Result<Engine<Directory>, OpenError>,
    ) -> Result<Self, OpenError> {
        let files = Directory::new(dir.into());
        let calls = files.calls();
        let mut registry = Self::start(open(files)?, waker)?;
        registry.disk = calls;
        Ok(registry)
    }

    /// Starts `engine`, and shows a disk that owes nothing.
    pub(crate) fn start<F>(engine: Engine<F>, waker: Waker) -> Result<Self, OpenError>
    where
        F: Files + Send + 'static,
    {
        let (handle, worker) = connect(engine, waker)?;
        let worker = thread::Builder::new()
            .name("registry".to_owned())
            .spawn(move || serve(worker))?;
        Ok(Self {
            handle,
            worker: Some(worker),
            disk: Arc::default(),
        })
    }

    /// Where the messages of other registries go.
    pub fn inbox(&self) -> Inbox {
        self.handle.inbox()
    }
}

fn seat(genesis: Genesis, replica: ReplicaId, outbox: Box<dyn Outbox>) -> Result<Seat, OpenError> {
    Ok(Seat::new(genesis, replica, random_seed()?, outbox))
}

fn random_seed() -> io::Result<[u8; 32]> {
    let mut seed = [0; 32];
    getrandom::fill(&mut seed).map_err(io::Error::other)?;
    Ok(seed)
}

impl RegistryClient for LocalRegistry {
    fn view(&self) -> Arc<RegistryView> {
        self.handle.view()
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        self.handle.submit(commands)
    }

    fn rehearse(&mut self, command: Command) -> RequestId {
        self.handle.rehearse(command)
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        self.handle.read_barrier(now)
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        self.handle.poll()
    }

    fn probed(&mut self, probe: u64, answer: Option<PeerId>) {
        self.handle.probed(probe, answer);
    }

    fn close(&mut self) {
        if let Some(worker) = self.worker.take() {
            self.handle.stop();
            // A panic there has been reported as a halt already.
            let _ = worker.join();
        }
    }

    fn disk(&self) -> DiskWork {
        self.disk.work()
    }

    fn metrics(&self, page: &mut Page) {
        self.handle.metrics(page);
    }
}

impl Drop for LocalRegistry {
    fn drop(&mut self) {
        self.close();
    }
}

/// What reaches a [`Worker`].
#[derive(Debug)]
pub(crate) enum Input {
    Request(Request),
    /// Asks what the only command of the proposal would do.
    Rehearse(RequestId, Proposal),
    Peer(Origin, RegistryMessage),
    Probed(u64, Option<PeerId>),
    /// Nothing that follows counts.
    Stop,
}

/// Asks a [`Worker`] and reads its answers.
#[derive(Debug)]
pub(crate) struct Handle {
    shared: Arc<Shared>,
    inputs: Sender<Input>,
    waiting: Waiting,
    /// The node that this process runs.
    node: NodeId,
    max_payload: u32,
    next_request: u64,
    /// How many probes it has answered.
    #[cfg(any(test, feature = "testing"))]
    probed: u64,
    /// The nonce of the last boot submitted, which names this process in
    /// its proposals.
    process: [u8; 16],
    /// Counts its proposals and nothing else, because the registry tells by
    /// the count which of them are too old to apply. The engine takes
    /// numbers for proposals of its own.
    next_proposal: Arc<AtomicU64>,
    incarnation: Option<Incarnation>,
}

/// Runs an engine for a [`Handle`], on whatever thread calls it.
pub(crate) struct Worker<F> {
    engine: Engine<F>,
    inputs: Receiver<Input>,
    waiting: Waiting,
    shared: Arc<Shared>,
    /// What is still to be tried out, the oldest first.
    rehearsals: VecDeque<(RequestId, Proposal)>,
    /// Only a turn changes it.
    deadline: Option<MonoTime>,
}

/// Splits `engine` into the side that asks and the side that works.
pub(crate) fn connect<F: Files>(
    engine: Engine<F>,
    waker: Waker,
) -> Result<(Handle, Worker<F>), OpenError> {
    let view = engine
        .registry()
        .view()
        .ok_or(OpenError::Corrupt("the log has no cluster"))?;
    let node = engine
        .node()
        .ok_or(OpenError::Corrupt("the registry does not know its node"))?;
    let limit = engine.max_payload();
    let (handle, inputs) = Handle::new(node, view, limit, engine.next_proposal(), waker);
    handle.shared.lock().numbers = engine.numbers();
    let worker = Worker {
        deadline: engine.deadline(),
        engine,
        inputs,
        waiting: handle.waiting.clone(),
        shared: handle.shared.clone(),
        rehearsals: VecDeque::new(),
    };
    Ok((handle, worker))
}

/// What a [`Handle`] reads and whoever works for it writes.
#[derive(Debug)]
pub(crate) struct Shared {
    published: Mutex<Published>,
    waker: Waker,
}

#[derive(Debug)]
struct Published {
    view: Arc<RegistryView>,
    events: VecDeque<RegistryEvent>,
    /// Admitted and not answered.
    pending: BTreeMap<RequestId, Asked>,
    /// Admitted, answered and not polled.
    unread: usize,
    /// Those of both that only try a command out.
    rehearsals: BTreeSet<RequestId>,
    halted: bool,
    /// As of the last turn of the worker.
    numbers: Numbers,
    proposals: Requests,
    barriers: Requests,
}

/// A request that waits for its answer.
#[derive(Clone, Copy, Debug)]
struct Asked {
    kind: Kind,
    at: Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Proposal,
    Barrier,
    Rehearsal,
}

impl Handle {
    /// The handle of a process of `node` that starts from `view`, and what
    /// it asks for from then on.
    pub fn new(
        node: NodeId,
        view: Arc<RegistryView>,
        max_payload: u32,
        next_proposal: Arc<AtomicU64>,
        waker: Waker,
    ) -> (Self, Receiver<Input>) {
        let shared = Arc::new(Shared {
            published: Mutex::new(Published {
                view,
                events: VecDeque::new(),
                pending: BTreeMap::new(),
                unread: 0,
                rehearsals: BTreeSet::new(),
                halted: false,
                numbers: Numbers::default(),
                proposals: Requests::default(),
                barriers: Requests::default(),
            }),
            waker,
        });
        let (sender, inputs) = mpsc::channel();
        let handle = Self {
            shared,
            inputs: sender,
            waiting: Waiting::default(),
            node,
            max_payload,
            next_request: 0,
            #[cfg(any(test, feature = "testing"))]
            probed: 0,
            process: [0; 16],
            next_proposal,
            incarnation: None,
        };
        (handle, inputs)
    }

    /// Where the answers go.
    #[cfg(any(test, feature = "testing"))]
    pub fn shared(&self) -> Arc<Shared> {
        self.shared.clone()
    }

    pub fn inbox(&self) -> Inbox {
        Inbox::new(self.inputs.clone(), self.waiting.clone())
    }

    /// Counts what it has given the worker to do.
    #[cfg(any(test, feature = "testing"))]
    pub fn asked(&self) -> u64 {
        self.next_request + self.probed
    }

    /// The slot of the boot that this process speaks for.
    #[cfg(any(test, feature = "testing"))]
    pub fn boot(&self) -> Option<Slot> {
        self.incarnation.map(|incarnation| incarnation.boot_slot)
    }

    /// Lets the worker end after what it was given so far.
    pub fn stop(&self) {
        // It is gone already if the registry halted.
        let _ = self.inputs.send(Input::Stop);
    }

    fn next_id(&mut self) -> RequestId {
        let id = RequestId(self.next_request);
        self.next_request += 1;
        id
    }

    /// Hands an admitted request to the thread.
    fn send(&self, request: Input) {
        // The worker stops receiving only after it has answered every
        // admitted request, this one included.
        let _ = self.inputs.send(request);
    }

    /// The proposal of `commands` within the limits, so that nothing
    /// oversized waits in memory for its refusal. It has no number yet.
    fn proposal(&self, commands: Vec<Command>) -> Result<Proposal, SubmitError> {
        self.shared.check()?;
        // Without a boot nothing in a proposal says who it is from. A boot
        // says it itself, so it stands alone and is the node's own.
        let boots = |command: &Command| matches!(command, Command::Boot { .. });
        let boots_alone =
            matches!(&commands[..], [Command::Boot { node, .. }] if *node == self.node);
        if !boots_alone && (self.incarnation.is_none() || commands.iter().any(boots)) {
            return Err(SubmitError::NotBooted);
        }
        let proposal = Proposal {
            version: self.view().cluster.cluster_version,
            id: ProposalId {
                process: self.process,
                seq: 0,
            },
            from: self.incarnation.filter(|_| !boots_alone),
            commands,
        };
        // Its number does not change its size. Whatever is refused gets
        // none, because each one brings earlier ones closer to being too
        // old.
        if proposal.to_bytes().len() > self.max_payload as usize {
            let limit = self.max_payload;
            return Err(SubmitError::TooLarge { limit });
        }
        Ok(proposal)
    }

    /// Hands over `commands` to be put to consensus.
    fn try_submit(&self, id: RequestId, commands: Vec<Command>) -> Result<(), SubmitError> {
        let mut proposal = self.proposal(commands)?;
        self.shared.lock().admit(id, Kind::Proposal)?;
        proposal.id.seq = self.next_proposal.fetch_add(1, Ordering::Relaxed);
        self.send(Input::Request(Request::Submit {
            id,
            proposal: proposal.id,
            payload: Bytes::from(proposal.to_bytes()),
            // Only a boot speaks for nobody.
            boots: proposal.from.is_none(),
        }));
        Ok(())
    }

    /// Hands over `command` to be tried out.
    fn try_rehearse(&self, id: RequestId, command: Command) -> Result<(), SubmitError> {
        let proposal = self.proposal(vec![command])?;
        self.shared.lock().admit_rehearsal(id)?;
        self.send(Input::Rehearse(id, proposal));
        Ok(())
    }

    /// Reports a request that was not admitted.
    fn report(&self, request: RequestId, kind: Kind, admitted: Result<(), SubmitError>) {
        if let Err(reason) = admitted {
            let mut published = self.shared.lock();
            if let Some(requests) = published.requests(kind) {
                requests.refused(&reason);
            }
            let refused = RegistryEvent::Refused { request, reason };
            published.events.push_back(refused);
            drop(published);
            self.shared.waker.wake_by_ref();
        }
    }
}

impl RegistryClient for Handle {
    fn view(&self) -> Arc<RegistryView> {
        self.shared.lock().view.clone()
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        let id = self.next_id();
        for command in &commands {
            if let Command::Boot { nonce, .. } = command {
                self.process = *nonce;
            }
        }
        let admitted = self.try_submit(id, commands);
        self.report(id, Kind::Proposal, admitted);
        id
    }

    fn rehearse(&mut self, command: Command) -> RequestId {
        let id = self.next_id();
        let admitted = self.try_rehearse(id, command);
        self.report(id, Kind::Rehearsal, admitted);
        id
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        let id = self.next_id();
        let admitted = self.shared.lock().admit(id, Kind::Barrier);
        if admitted.is_ok() {
            self.send(Input::Request(Request::Barrier { id, started: now }));
        }
        self.report(id, Kind::Barrier, admitted);
        id
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        let event = {
            let mut published = self.shared.lock();
            let event = published.events.pop_front()?;
            if let Some(request) = answered(&event) {
                published.unread -= 1;
                published.rehearsals.remove(&request);
            }
            event
        };
        if let RegistryEvent::Completed { outcomes, .. } = &event {
            for outcome in outcomes {
                if let Ok(Applied::Boot { incarnation }) = outcome
                    && incarnation.node == self.node
                {
                    self.incarnation = Some(*incarnation);
                }
            }
        }
        Some(event)
    }

    fn probed(&mut self, probe: u64, answer: Option<PeerId>) {
        #[cfg(any(test, feature = "testing"))]
        {
            self.probed += 1;
        }
        // Nobody waits for it once the registry has halted.
        let _ = self.inputs.send(Input::Probed(probe, answer));
    }

    fn metrics(&self, page: &mut Page) {
        // The worker waits for the lock, so the page is written without it.
        let (numbers, proposals, barriers, open) = {
            let published = self.shared.lock();
            let open = [Kind::Proposal, Kind::Barrier].map(|kind| {
                let asked = published.pending.values();
                asked.filter(|asked| asked.kind == kind).count() as u64
            });
            (
                published.numbers.clone(),
                published.proposals.clone(),
                published.barriers.clone(),
                open,
            )
        };
        numbers.write(page);
        write_requests(page, &proposals, &barriers, open);
    }
}

impl Shared {
    /// The data is consistent between any two statements that hold the
    /// lock, so a panic elsewhere does not make it unusable.
    fn lock(&self) -> MutexGuard<'_, Published> {
        self.published
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Refuses everything once the registry has halted.
    fn check(&self) -> Result<(), SubmitError> {
        self.lock().check()
    }

    /// Puts down what the worker knows after a turn.
    fn note(&self, numbers: Numbers) {
        self.lock().numbers = numbers;
    }

    pub fn publish(&self, view: Option<Arc<RegistryView>>, events: Vec<RegistryEvent>) {
        if events.is_empty() {
            return;
        }
        let mut published = self.lock();
        published.push(view, events);
        drop(published);
        self.waker.wake_by_ref();
    }

    /// Publishes `events`, answers every other admitted request with `rest`
    /// and announces the halt after them. Nothing is admitted from then on,
    /// and the view stays as it is.
    pub fn halt(
        &self,
        reason: HaltReason,
        events: Vec<RegistryEvent>,
        rest: impl Fn(RequestId) -> RegistryEvent,
    ) {
        let mut published = self.lock();
        published.push(None, events);
        let open = published.pending.keys().copied();
        let rest = open.map(rest).collect();
        published.push(None, rest);
        published.halted = true;
        published.events.push_back(RegistryEvent::Halted(reason));
        drop(published);
        self.waker.wake_by_ref();
    }
}

impl Published {
    fn check(&self) -> Result<(), SubmitError> {
        if self.halted {
            Err(SubmitError::Halted)
        } else {
            Ok(())
        }
    }

    /// Makes `id` a request that is owed an answer.
    fn admit(&mut self, id: RequestId, kind: Kind) -> Result<(), SubmitError> {
        self.check()?;
        if self.pending.len() + self.unread - self.rehearsals.len() >= MAX_OPEN {
            return Err(SubmitError::Busy);
        }
        self.wait_for(id, kind);
        Ok(())
    }

    /// The same for one that only tries a command out. Neither kind takes
    /// room from the other.
    fn admit_rehearsal(&mut self, id: RequestId) -> Result<(), SubmitError> {
        self.check()?;
        if self.rehearsals.len() >= MAX_REHEARSALS {
            return Err(SubmitError::Busy);
        }
        self.wait_for(id, Kind::Rehearsal);
        self.rehearsals.insert(id);
        Ok(())
    }

    fn wait_for(&mut self, id: RequestId, kind: Kind) {
        let at = Instant::now();
        self.pending.insert(id, Asked { kind, at });
    }

    /// What is counted of requests of `kind`. Whoever tries a command out is
    /// there and sees for itself.
    fn requests(&mut self, kind: Kind) -> Option<&mut Requests> {
        match kind {
            Kind::Proposal => Some(&mut self.proposals),
            Kind::Barrier => Some(&mut self.barriers),
            Kind::Rehearsal => None,
        }
    }

    /// Counts the end of `request`, which `event` tells.
    fn end(&mut self, request: RequestId, event: &RegistryEvent) {
        let Some(asked) = self.pending.remove(&request) else {
            return;
        };
        let Some(requests) = self.requests(asked.kind) else {
            return;
        };
        match event {
            RegistryEvent::Unknown { .. } => requests.lost(),
            RegistryEvent::Refused { reason, .. } => requests.refused(reason),
            _ => requests.took.observe(asked.at.elapsed()),
        }
    }

    fn push(&mut self, view: Option<Arc<RegistryView>>, events: Vec<RegistryEvent>) {
        if let Some(view) = view {
            self.view = view;
        }
        for event in events {
            let event = match event {
                RegistryEvent::Applied { view, changed } => {
                    let announced = self.events.iter_mut().rev();
                    let Some((view, changed)) = join_applied(announced, view, changed) else {
                        continue;
                    };
                    RegistryEvent::Applied { view, changed }
                }
                event => event,
            };
            if let Some(request) = answered(&event) {
                self.end(request, &event);
                self.unread += 1;
            } else if let RegistryEvent::Refused { request, .. } = &event {
                self.end(*request, &event);
                self.rehearsals.remove(request);
            }
            self.events.push_back(event);
        }
    }
}

/// The admitted request that `event` answers. A refusal does not count: it
/// holds nothing, and it has to get through when no more requests are
/// admitted.
fn answered(event: &RegistryEvent) -> Option<RequestId> {
    match event {
        RegistryEvent::Completed { request, .. }
        | RegistryEvent::Rehearsed { request, .. }
        | RegistryEvent::Barrier { request, .. }
        | RegistryEvent::Unknown { request } => Some(*request),
        _ => None,
    }
}

impl<F: Files> Worker<F> {
    #[cfg(any(test, feature = "testing"))]
    pub fn set_pace(&mut self, pace: Pace) {
        self.engine.set_pace(pace);
    }

    #[cfg(test)]
    pub fn registry(&self) -> &crate::Registry {
        self.engine.registry()
    }

    #[cfg(test)]
    pub fn drives(&self) -> bool {
        self.engine.drives()
    }

    /// Whether a boot waits for the answer to `probe`.
    #[cfg(test)]
    pub fn holds(&self, probe: u64) -> bool {
        self.engine.holds(probe)
    }

    #[cfg(test)]
    pub fn hold_change(&mut self, until: MonoTime) {
        self.engine.hold_change(until);
    }

    #[cfg(test)]
    pub fn edit(&mut self, change: impl FnOnce(&mut crate::state::State)) {
        self.engine.edit(change);
    }

    /// When it has to take a turn if nothing arrives.
    pub fn deadline(&self) -> Option<MonoTime> {
        self.deadline
    }

    /// Takes in `first` and what else waits, carries it out together with
    /// whatever is due at `now`, and publishes the outcome. Returns whether
    /// there can be another turn.
    pub fn turn(&mut self, first: Option<Input>, now: MonoTime) -> bool {
        let mut events = Vec::new();
        let mut stops = false;
        let mut taken = 0;
        // Everything that arrived during the last sync shares the next one.
        let waiting = first.into_iter().chain(self.inputs.try_iter());
        for input in waiting.take(MAX_TURN) {
            taken += 1;
            match input {
                Input::Request(request) => self.engine.request(now, request, &mut events),
                Input::Rehearse(request, proposal) => {
                    self.rehearsals.push_back((request, proposal));
                }
                Input::Peer(origin, message) => {
                    self.waiting.took(&message);
                    self.engine.deliver(now, origin, message);
                }
                Input::Probed(probe, answer) => self.engine.probed(now, probe, answer),
                Input::Stop => {
                    stops = true;
                    break;
                }
            }
        }
        let result = self.engine.run(now, &mut events);
        self.deadline = if taken < MAX_TURN {
            self.engine.deadline()
        } else {
            // More may wait, and nothing says so again.
            Some(self.engine.now())
        };
        self.shared.note(self.engine.numbers());
        if let Err(reason) = result {
            // The engine answered what it was given. The others never
            // reached the log.
            let rest = |request| RegistryEvent::Refused {
                request,
                reason: SubmitError::Halted,
            };
            self.shared.halt(reason, events, rest);
            return false;
        }
        let view = self.engine.registry().view();
        self.shared.publish(view, events);
        self.rehearse(stops);
        !stops
    }

    /// Tries out the command that waits longest, or `all` of them if there is
    /// no other turn. What arrives meanwhile gets one before the next, and
    /// what came of this turn is told already.
    fn rehearse(&mut self, all: bool) {
        let count = if all { self.rehearsals.len() } else { 1 };
        let count = count.min(self.rehearsals.len());
        for (request, proposal) in self.rehearsals.drain(..count) {
            let answer = match self.engine.registry().rehearse(&proposal) {
                Some((slot, outcome)) => RegistryEvent::Rehearsed {
                    request,
                    slot,
                    outcome,
                },
                None => RegistryEvent::Unknown { request },
            };
            self.shared.publish(None, vec![answer]);
        }
        if !self.rehearsals.is_empty() {
            self.deadline = Some(self.engine.now());
        }
    }

    /// Waits for something to take in, or until something is due.
    fn wait(&self, now: MonoTime) -> Option<Input> {
        let Some(due) = self.deadline() else {
            return Some(self.inputs.recv().unwrap_or(Input::Stop));
        };
        match self.inputs.recv_timeout(due.saturating_since(now)) {
            Ok(input) => Some(input),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => Some(Input::Stop),
        }
    }
}

fn serve<F: Files>(mut worker: Worker<F>) {
    let _guard = HaltOnPanic(worker.shared.clone());
    // Opening can have moved the clock of the engine ahead.
    let (base, started) = (worker.engine.now(), Instant::now());
    let now = || base + started.elapsed();
    let mut input = None;
    while worker.turn(input.take(), now()) {
        input = worker.wait(now());
    }
}

/// Without this a bug in the thread would leave its client waiting for
/// answers that never come.
struct HaltOnPanic(Arc<Shared>);

impl Drop for HaltOnPanic {
    fn drop(&mut self) {
        if thread::panicking() {
            // Any of the requests may have reached the log.
            self.0.halt(HaltReason::Storage, Vec::new(), |request| {
                RegistryEvent::Unknown { request }
            });
        }
    }
}
