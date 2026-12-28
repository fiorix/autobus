//! The async host of a node: a loop that owns the [`Core`], and the handle
//! through which the client edge reaches it.
//!
//! The loop runs the core whenever the registry or the store wakes it, a
//! request arrives or a timer is due. Everything the core produces leaves
//! through channels, so no lock is held across an await and the core is
//! only ever touched by its own task.
//!
//! The core is given the machine's clocks and reads them itself whenever
//! it dates something. The loop reads them too, for how long to sleep and
//! for when a publish arrived.
//!
//! What the core has to say to other nodes the loop hands to the links,
//! and what the links bring it hands to the core, or to the node's
//! registry when it is for that. The loop tells the core at once whether
//! a message was taken for sending, so the core never waits for an
//! answer to something that did not leave.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use autobus_core::id::{ClientKey, EpochKey, NodeId, NodeKey, Permissions, Slot};
use autobus_core::ingress::{
    AdminError, Backend, Holding, NotReady, Publish, PublishAck, PublishError, PublishInfo,
    QueueInfo, QueuePage, ReadBatch, ReadError, ReadRequest, ServerInfo,
};
use autobus_core::metrics::{Histogram, Page};
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::registry::{
    Command, NodeChange, NodeState, Outcome, RegistryClient, RegistryView, Rejected,
};
use autobus_core::store::LocalStore;
use autobus_core::time::MonoTime;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};

use autobus_core::wire::{JoinRequest, RebindRequest, RegistryMessage};

use crate::core::{Alert, Answer, Clock, Core, Errand, Outbound, Probe};
use crate::count::{About, Counted};
use crate::grants::{Fate, Grant};

/// The longest the loop sleeps. The store's own timers, such as its flush
/// interval, run on calls from the loop.
const IDLE_TICK: Duration = Duration::from_millis(50);

/// How often the loop looks at what is due while it is busy. That goes through
/// every shard, and nothing that is due by the time is this urgent.
const LOOK: Duration = Duration::from_millis(1);

/// With many shards a look takes longer than that. The loop then does other
/// things for so many times as long.
const LOOK_REST: u32 = 4;

/// But never longer than this. A look can take a second because the machine was
/// busy with something else, and what is due by the time, such as the next proof
/// that this node still reaches a majority, must not wait for a multiple of it.
const LOOK_REST_MAX: Duration = Duration::from_millis(50);

/// How often the loop looks for reads that nobody waits for any more.
const READ_CALLERS: Duration = Duration::from_millis(100);

/// How often the loop takes something from each queue before it carries what
/// that led to. This is also how long the first of them can be held up.
const TOGETHER: usize = 64;

/// How many control events, and then how many of data, the loop takes for each
/// call and each bulk message. What keeps the cluster together goes first. A
/// publish leads to several messages between the nodes, and those before it have
/// to be finished to make room for the next.
const PEERS_FIRST: usize = 4;

/// How the handle opens a connection to another node of its own accord.
pub(crate) trait Dial: Send + Sync {
    /// Whether a new connection to `url` finds whoever holds `key`.
    fn reach(&self, url: String, key: NodeKey) -> Reached;
}

pub(crate) type Reached = Pin<Box<dyn Future<Output = bool> + Send>>;

type PublishReply = oneshot::Sender<Result<PublishAck, PublishError>>;
// Derives the client addresses of the cluster from an applied view.
type ConnectUrls = Box<dyn Fn(&RegistryView) -> Vec<String> + Send>;
type ReadReply = oneshot::Sender<Result<ReadBatch, ReadError>>;
type CountReply = oneshot::Sender<Result<Counted, ReadError>>;

enum Call {
    // A publish and when it arrived at the handle.
    Publish(Publish, MonoTime, PublishReply),
    Read(ReadRequest, ReadReply),
    Count(About, CountReply),
    PublishInfo(
        QueueName,
        oneshot::Sender<Result<PublishInfo, PublishError>>,
    ),
    // The registry state, proved current.
    Fresh(ViewReply),
    // A command for the registry: an admin's, with the key the admin
    // authenticated as, or this node's own.
    Propose(Option<ClientKey>, Command, OutcomeReply),
    Rehearse(ClientKey, Command, OutcomeReply),
    // An admin key that an operator left with this node, and its ID.
    Grant(Grant, OutcomeReply),
    Metrics(oneshot::Sender<Page>),
    // Who has these records.
    WhoHas(EpochKey, OffsetRange, HoldingsReply),
}

type ViewReply = oneshot::Sender<Result<Arc<RegistryView>, NotReady>>;
type OutcomeReply = oneshot::Sender<Result<Outcome, AdminError>>;
type HoldingsReply = oneshot::Sender<Option<Vec<Holding>>>;

// Who waits for an answer of the registry.
enum Asker {
    View(ViewReply),
    Outcome(OutcomeReply),
}

// How long the loop does other things after a look that took `took`.
fn rest_after(took: Duration) -> Duration {
    (took * LOOK_REST).clamp(LOOK, LOOK_REST_MAX)
}

// Who waits for what the core will say, by the number it was asked under.
#[derive(Default)]
struct Waiting {
    next_id: u64,
    publishes: HashMap<u64, PublishReply>,
    reads: HashMap<u64, ReadReply>,
    counts: HashMap<u64, CountReply>,
    asks: HashMap<u64, Asker>,
    looks: HashMap<u64, HoldingsReply>,
    // How long the publishes waited until the loop got to them.
    waits: Histogram,
}

impl Waiting {
    fn next(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}

// What the edge reads without asking the loop.
struct Shared {
    dial: OnceLock<Box<dyn Dial>>,
    // Until when clients are admitted, in nanoseconds of the node's
    // clock, or zero for not at all. A time and not a flag: the loop that
    // writes it may stand still while the edge goes on admitting.
    ready_until: AtomicU64,
    // How often readiness was gained. Clients that were admitted under
    // one gain are let go when it is lost, also when the next gain came
    // before anybody looked. Whoever reads it with the time above holds
    // this lock, and so does the loop while it writes both: no look
    // finds one without the other.
    gains: Mutex<u64>,
    // A stop was asked for. It is not a call in the queue: a full queue
    // must not delay it, and readiness is withdrawn the moment it is set.
    stopping: AtomicBool,
    view: Mutex<Option<Arc<RegistryView>>>,
    info: Mutex<ServerInfo>,
    // Publishes that the loop did not get to in time.
    late: AtomicU64,
    // What whoever runs the node has yet to be told.
    alerts: Mutex<Vec<Alert>>,
}

// Whether clients may have been admitted anew when the time until which
// they are admitted went from `old` to `new`. The edge reads that time
// without waiting for the loop, so of the moment it changed only this is
// known: it lies between two readings of the clock, `earliest` and
// `latest`. If the time was moved on, the old one may have run out by
// then, and the new one may still have held, that is a gain. It errs to
// one side on purpose. A gain that was none lets clients go that could
// have stayed. A gain that is missed keeps clients that have to go.
fn gained(old: u64, new: u64, earliest: u64, latest: u64) -> bool {
    new > old && old <= latest && new > earliest
}

/// Whether a node admits clients, as one look finds it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Readiness {
    /// How much longer clients are admitted if nothing changes, or `None`
    /// when none is admitted now.
    pub left: Option<Duration>,
    /// How often the node has begun to admit clients. Between two looks
    /// with different counts there was a time in which it admitted none.
    pub gains: u64,
}

/// Wakes the host loop. The registry handle and the store are built with
/// the [`Waker`] this gives.
#[derive(Clone, Debug, Default)]
pub struct Wakeup(Arc<Notify>);

struct NotifyWake(Arc<Notify>);

impl Wake for NotifyWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
}

impl Wakeup {
    /// A waker that makes the loop run once more.
    pub fn waker(&self) -> Waker {
        Waker::from(Arc::new(NotifyWake(Arc::clone(&self.0))))
    }
}

/// The node as the client edge and the daemon see it.
#[derive(Clone)]
pub struct Handle {
    calls: mpsc::Sender<Call>,
    shared: Arc<Shared>,
    wakeup: Wakeup,
    clock: SystemClock,
    // How long a publish may wait before it is admitted.
    admission_budget: Duration,
}

impl Handle {
    /// Asks the node to stop gracefully. From this call on the node is not
    /// ready, whatever is still queued for it. The loop ends once the
    /// store is closed.
    pub fn stop(&self) {
        self.shared.stopping.store(true, Ordering::Release);
        self.wakeup.0.notify_one();
    }
}

impl Handle {
    /// How much longer the node admits clients if nothing changes, or
    /// `None` when it admits none now.
    pub fn ready_for(&self) -> Option<Duration> {
        if self.shared.stopping.load(Ordering::Acquire) {
            return None;
        }
        let until = self.shared.ready_until.load(Ordering::Acquire);
        let left = until.checked_sub(self.clock.now().as_nanos())?;
        (left > 0).then(|| Duration::from_nanos(left))
    }

    /// Whether the node admits clients, and how often it has begun to,
    /// read as one. A look that finds the node not ready under one count
    /// is never followed by one that finds it ready under the same.
    pub fn readiness(&self) -> Readiness {
        let gains = self
            .shared
            .gains
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Readiness {
            left: self.ready_for(),
            gains: *gains,
        }
    }

    /// What whoever runs the node has to be told, since the last call.
    pub fn take_alerts(&self) -> Vec<Alert> {
        std::mem::take(
            &mut *self
                .shared
                .alerts
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// The registry state the loop last made visible, if it has run.
    pub fn view(&self) -> Option<Arc<RegistryView>> {
        self.shared
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Proposes the admission of a node that joins through this one,
    /// under the key its link proved, and waits for what the registry
    /// made of it. The caller has checked the token's secret, whose hash
    /// is `secret_sha256`, against a token that expires at `expires_ms`,
    /// and reached the node at the address it asks to be known by.
    pub fn admit(
        &self,
        key: NodeKey,
        request: JoinRequest,
        secret_sha256: [u8; 32],
        expires_ms: u64,
        weight: u32,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send + use<> {
        self.ask(
            None,
            Command::Admit {
                token: request.token,
                secret_sha256,
                expires_ms,
                key,
                url: request.url,
                zone: request.zone,
                roles: request.roles,
                weight,
            },
        )
    }

    /// Asks the cluster for a new member ID on behalf of a node that has lost
    /// its registry. The caller has checked that the link proved the key of
    /// that node.
    pub(crate) fn rebind(
        &self,
        request: RebindRequest,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send + use<> {
        self.ask(
            None,
            Command::Rebind {
                generation: request.generation,
                node: request.node,
                expect: request.previous,
                operation: request.operation,
                last_boot: request.last_boot,
            },
        )
    }

    fn ask(
        &self,
        caller: Option<ClientKey>,
        command: Command,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send + use<> {
        let calls = self.calls.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            let call = Call::Propose(caller, command, reply);
            // Nothing was handed over: the node is gone.
            if calls.send(call).await.is_err() {
                return Err(AdminError::NotReady);
            }
            // Handed over and never answered: it may have been proposed.
            outcome.await.unwrap_or(Err(AdminError::UnknownOutcome))
        }
    }
}

impl Handle {
    async fn count(&self, about: About) -> Result<Counted, ReadError> {
        let (reply, counted) = oneshot::channel();
        if self.calls.send(Call::Count(about, reply)).await.is_err() {
            return Err(ReadError::Unavailable);
        }
        counted.await.unwrap_or(Err(ReadError::Unavailable))
    }

    /// Proposes an admin key on the word of this node, once.
    pub(crate) async fn grant(&self, grant: Grant) -> Fate {
        let (reply, outcome) = oneshot::channel();
        if self.calls.send(Call::Grant(grant, reply)).await.is_err() {
            return Fate::Open;
        }
        match outcome.await.unwrap_or(Err(AdminError::UnknownOutcome)) {
            Ok(Ok(_) | Err(Rejected::GrantUsed)) => Fate::Used,
            Ok(Err(why)) => Fate::Refused(why),
            // Not proposed, or without an answer.
            Err(_) => Fate::Open,
        }
    }

    /// Has this node reach others through `dial` from now on.
    pub(crate) fn set_dial(&self, dial: Box<dyn Dial>) {
        // Set once, by the one place that builds the transport.
        let _ = self.shared.dial.set(dial);
    }
}

impl Handle {
    // Finds out what `command` counts on and the registry cannot know: that
    // the nodes answer which it takes for alive, or that a node is there at
    // the address it is to have.
    async fn reach_for(&self, caller: ClientKey, command: &Command) -> Result<(), AdminError> {
        let counts = match command {
            Command::Remove { force, .. } => *force,
            Command::UpdateNode { change, .. } => change.url.is_some(),
            _ => false,
        };
        if !counts {
            return Ok(());
        }
        let view = self.registry().await.map_err(|_| AdminError::NotReady)?;
        // The registry refuses it. This node calls no address for somebody
        // who may not ask for that.
        if !view.permissions(&caller).contains(Permissions::ADMIN) {
            return Ok(());
        }
        let dial = self.shared.dial.get().map(|dial| &**dial);
        match command {
            // By force a node goes although it has copies. That none of them
            // is the last one goes by who is up, and a node that has just
            // died counts as up until the voters notice.
            Command::Remove { node, .. } => reach_all_but(&view, *node, dial).await,
            // The others dial the address on record. With a wrong one the
            // node is lost to them once its links break.
            Command::UpdateNode { node, change, .. } => reach_at(&view, *node, change, dial).await,
            _ => Ok(()),
        }
    }
}

// Whether `node` itself answers at the address that `change` gives it.
async fn reach_at(
    view: &RegistryView,
    node: NodeId,
    change: &NodeChange,
    dial: Option<&dyn Dial>,
) -> Result<(), AdminError> {
    let known = view.nodes.get(&node);
    let member = known.filter(|known| known.state != NodeState::Removed);
    // The registry knows better what is wrong with one that is not there.
    let (Some(known), Some(url)) = (member, &change.url) else {
        return Ok(());
    };
    // A copy of a command that is through already, or a change of something
    // else. The node need not be up for that.
    if known.url == *url {
        return Ok(());
    }
    let dial = dial.ok_or(AdminError::NotReached { node })?;
    let reached = dial.reach(url.clone(), known.key).await;
    reached.then_some(()).ok_or(AdminError::NotReached { node })
}

/// Opens a new connection to every node that counts as up in `view`, other
/// than `gone`. The error names one that does not answer.
pub(crate) async fn reach_all_but(
    view: &RegistryView,
    gone: NodeId,
    dial: Option<&dyn Dial>,
) -> Result<(), AdminError> {
    let mut calls = JoinSet::new();
    for (node, known) in view.nodes.iter() {
        if !known.up || !known.state.is_member() || *node == gone {
            continue;
        }
        let node = *node;
        let dial = dial.ok_or(AdminError::NotReached { node })?;
        let reached = dial.reach(known.url.clone(), known.key);
        calls.spawn(async move { (node, reached.await) });
    }
    while let Some(call) = calls.join_next().await {
        match call {
            Ok((_, true)) => {}
            Ok((node, false)) => return Err(AdminError::NotReached { node }),
            Err(_) => return Err(AdminError::NotReady),
        }
    }
    Ok(())
}

#[cfg(test)]
impl Handle {
    // Sets the stop without waking the loop, as a stop does that lands
    // between two looks of the loop.
    pub(crate) fn stop_quietly(&self) {
        self.shared.stopping.store(true, Ordering::Release);
    }

    // Puts a publish in the queue at once. `None` when the queue is full.
    pub(crate) fn enqueue(
        &self,
        publish: Publish,
    ) -> Option<oneshot::Receiver<Result<PublishAck, PublishError>>> {
        let (reply, outcome) = oneshot::channel();
        let call = Call::Publish(publish, self.clock.now(), reply);
        self.calls.try_send(call).ok().map(|()| outcome)
    }
}

impl Backend for Handle {
    fn server_info(&self) -> ServerInfo {
        self.shared
            .info
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn is_ready(&self) -> bool {
        self.ready_for().is_some()
    }

    fn authorize(
        &self,
        key: ClientKey,
    ) -> impl Future<Output = Result<Permissions, NotReady>> + Send {
        let view = self
            .shared
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let ready = self.is_ready();
        async move {
            match view {
                Some(view) if ready => admitted(&view, &key),
                _ => Err(NotReady),
            }
        }
    }

    fn publish(
        &self,
        publish: Publish,
    ) -> impl Future<Output = Result<PublishAck, PublishError>> + Send {
        let calls = self.calls.clone();
        let shared = Arc::clone(&self.shared);
        // The admission budget counts from here, not from when the loop
        // gets to the call.
        let arrived = self.clock.now();
        let budget = self.admission_budget;
        async move {
            let (reply, outcome) = oneshot::channel();
            let call = Call::Publish(publish, arrived, reply);
            // The wait for room in the queue is part of the wait for
            // admission, and is bounded by the same budget.
            match tokio::time::timeout(budget, calls.send(call)).await {
                Ok(Ok(())) => {}
                // Nothing was handed over: the node is gone.
                Ok(Err(_)) => return Err(PublishError::ShardUnavailable),
                Err(_) => {
                    shared.late.fetch_add(1, Ordering::Relaxed);
                    return Err(PublishError::CapacityExhausted);
                }
            }
            // Handed over and never answered: it may have been appended.
            outcome.await.unwrap_or(Err(PublishError::UnknownOutcome))
        }
    }

    fn publish_info(
        &self,
        queue: QueueName,
    ) -> impl Future<Output = Result<PublishInfo, PublishError>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            if calls.send(Call::PublishInfo(queue, reply)).await.is_err() {
                return Err(PublishError::ShardUnavailable);
            }
            outcome.await.unwrap_or(Err(PublishError::ShardUnavailable))
        }
    }

    fn read(
        &self,
        request: ReadRequest,
    ) -> impl Future<Output = Result<ReadBatch, ReadError>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            if calls.send(Call::Read(request, reply)).await.is_err() {
                return Err(ReadError::Unavailable);
            }
            outcome.await.unwrap_or(Err(ReadError::Unavailable))
        }
    }

    fn queue_info(
        &self,
        queue: QueueName,
        after: Option<Cursor>,
    ) -> impl Future<Output = Result<QueueInfo, ReadError>> + Send {
        let handle = self.clone();
        async move {
            match handle.count(About::Queue(queue, after)).await? {
                Counted::Queue(info) => Ok(info),
                Counted::Names(_) => Err(ReadError::Unavailable),
            }
        }
    }

    fn queues(
        &self,
        after: Option<QueueName>,
        max_items: u32,
    ) -> impl Future<Output = Result<QueuePage, ReadError>> + Send {
        let handle = self.clone();
        async move {
            match handle.count(About::Names(after, max_items)).await? {
                Counted::Names(page) => Ok(page),
                Counted::Queue(_) => Err(ReadError::Unavailable),
            }
        }
    }

    fn registry(&self) -> impl Future<Output = Result<Arc<RegistryView>, NotReady>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, view) = oneshot::channel();
            if calls.send(Call::Fresh(reply)).await.is_err() {
                return Err(NotReady);
            }
            view.await.unwrap_or(Err(NotReady))
        }
    }

    fn admin(
        &self,
        caller: ClientKey,
        command: Command,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send {
        let handle = self.clone();
        async move {
            handle.reach_for(caller, &command).await?;
            handle.ask(Some(caller), command).await
        }
    }

    fn rehearse(
        &self,
        caller: ClientKey,
        command: Command,
    ) -> impl Future<Output = Result<Outcome, AdminError>> + Send {
        let handle = self.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            let call = Call::Rehearse(caller, command.clone(), reply);
            if handle.calls.send(call).await.is_err() {
                return Err(AdminError::NotReady);
            }
            let outcome = outcome.await.unwrap_or(Err(AdminError::NotReady))?;
            // What the registry has against it comes first.
            if outcome.is_ok() {
                handle.reach_for(caller, &command).await?;
            }
            Ok(outcome)
        }
    }

    fn who_has(
        &self,
        key: EpochKey,
        range: OffsetRange,
    ) -> impl Future<Output = Result<Vec<Holding>, NotReady>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, said) = oneshot::channel();
            let sent = calls.send(Call::WhoHas(key, range, reply)).await;
            sent.map_err(|_| NotReady)?;
            said.await.ok().flatten().ok_or(NotReady)
        }
    }

    fn metrics(&self) -> impl Future<Output = Result<Page, NotReady>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, page) = oneshot::channel();
            let sent = calls.send(Call::Metrics(reply)).await;
            sent.map_err(|_| NotReady)?;
            page.await.map_err(|_| NotReady)
        }
    }
}

/// The clocks of this machine: a monotonic one that starts with the
/// process, and the wall clock.
#[derive(Clone, Copy, Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    /// A clock whose monotonic origin is now.
    pub fn start() -> Self {
        Self {
            origin: Instant::now(),
        }
    }

    /// The monotonic reading.
    pub fn now(&self) -> MonoTime {
        let nanos = u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        MonoTime::from_nanos(nanos)
    }

    /// The wall clock in milliseconds since the Unix epoch.
    pub fn wall_ms(&self) -> u64 {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    }
}

impl Clock for SystemClock {
    fn now(&self) -> MonoTime {
        SystemClock::now(self)
    }

    fn wall_ms(&self) -> u64 {
        SystemClock::wall_ms(self)
    }
}

/// The links to other nodes, as the loop uses them. No call may block.
pub trait Links: Send {
    /// Queues `message` on the link this node dialed to `to`, and says
    /// which connection took it. `None` when none did: no link is up, or
    /// its queue is full.
    fn send(&self, to: NodeId, class: LinkClass, message: PeerMessage) -> Option<Origin>;

    /// Queues an answer on the connection its request arrived on. It is
    /// dropped when that connection is gone.
    fn reply(&self, origin: Origin, message: PeerMessage);

    /// Whom to dial and to admit, and what this node says of itself.
    fn update(&self, view: Arc<RegistryView>, local: PeerId);

    /// Hands a message between registry handles to this node's registry.
    fn registry(&self, origin: Origin, message: RegistryMessage);

    /// The loop begins a round at `now`. While it does that often enough the
    /// links may hand such messages to the registry themselves.
    fn turns(&self, now: MonoTime) {
        let _ = now;
    }

    /// Asks who answers at a node's address under that node's key, on a
    /// connection of its own. Returns whether the question was taken. The
    /// answer to one that was comes as [`LinkEvent::Probed`] on the
    /// control queue, also when nobody answered.
    fn probe(&self, probe: Probe) -> bool {
        let _ = probe;
        false
    }
}

/// What the links report.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LinkEvent {
    /// A link is up.
    Up(Origin),
    /// A link is gone. What was sent on it and not answered will not be
    /// answered there.
    Down(Origin),
    /// A message arrived, at this reading of the node's clock. The time
    /// it then waits in its queue is charged to what it carries.
    Message(Origin, PeerMessage, MonoTime),
    /// The answer to a probe the links took: who answered under the
    /// node's key, or nobody.
    Probed(u64, Option<PeerId>),
    /// A member of the cluster refused a link and has proved that it was the
    /// one to say so: this node was removed.
    Removed,
    /// Somebody refused a link because this node is blocked.
    Blocked,
}

/// The events of the links, one queue per class, so that a flood on one
/// class cannot hold up another and control is taken first.
pub struct LinkEvents {
    /// Control links.
    pub control: mpsc::Receiver<LinkEvent>,
    /// Data links.
    pub data: mpsc::Receiver<LinkEvent>,
    /// Bulk links.
    pub bulk: mpsc::Receiver<LinkEvent>,
}

// A node on its own: nothing can be sent and nothing arrives.
struct NoLinks;

impl Links for NoLinks {
    fn send(&self, _: NodeId, _: LinkClass, _: PeerMessage) -> Option<Origin> {
        None
    }

    fn reply(&self, _: Origin, _: PeerMessage) {}

    fn update(&self, _: Arc<RegistryView>, _: PeerId) {}

    fn registry(&self, _: Origin, _: RegistryMessage) {}
}

/// The client edge, as the loop uses it. No call may block.
pub(crate) trait Edge: Send {
    /// What `key` may do has changed. The view that says so is out already,
    /// so whoever asks from now on is told of it.
    fn changed(&self, key: ClientKey);

    /// The client addresses of the cluster are now `urls`.
    fn moved(&self, urls: &[String]);
}

/// The host loop of one node.
pub struct Host<S, R> {
    core: Core<S, R, SystemClock>,
    calls: mpsc::Receiver<Call>,
    shared: Arc<Shared>,
    wakeup: Wakeup,
    clock: SystemClock,
    info: ServerInfo,
    advertise: ConnectUrls,
    links: Box<dyn Links>,
    // Nobody to tell while no clients are served.
    edge: Option<Box<dyn Edge>>,
    // The events of the links by class, each absent for a node without
    // links or once its queue has closed.
    control: Option<mpsc::Receiver<LinkEvent>>,
    data: Option<mpsc::Receiver<LinkEvent>>,
    bulk: Option<mpsc::Receiver<LinkEvent>>,
    // What the links were last told: the applied slot and this node's
    // boot.
    told: Option<(Slot, PeerId)>,
    // Puts on record what the core asks for, or says that it cannot. Without
    // it there is no record, and nothing to wait for.
    records: Option<Arc<Records>>,
    recording: Option<JoinHandle<bool>>,
}

/// Carries out one errand of a node, away from its loop.
pub(crate) type Records = dyn Fn(Errand) -> bool + Send + Sync;

impl<S: LocalStore, R: RegistryClient> Host<S, R> {
    /// Wraps `core` in a loop. `info` is what clients are told about this
    /// node; `connect_urls` derives the client addresses of the cluster
    /// from each applied view.
    pub fn new(
        core: Core<S, R, SystemClock>,
        wakeup: Wakeup,
        clock: SystemClock,
        info: ServerInfo,
        connect_urls: impl Fn(&RegistryView) -> Vec<String> + Send + 'static,
    ) -> (Self, Handle) {
        let (sender, calls) = mpsc::channel(1024);
        let shared = Arc::new(Shared {
            dial: OnceLock::new(),
            ready_until: AtomicU64::new(0),
            gains: Mutex::new(0),
            stopping: AtomicBool::new(false),
            view: Mutex::new(None),
            info: Mutex::new(info.clone()),
            late: AtomicU64::new(0),
            alerts: Mutex::new(Vec::new()),
        });
        let handle = Handle {
            calls: sender,
            shared: Arc::clone(&shared),
            wakeup: wakeup.clone(),
            clock,
            admission_budget: core.admission_budget(),
        };
        let host = Self {
            core,
            calls,
            shared,
            wakeup,
            clock,
            info,
            advertise: Box::new(connect_urls),
            links: Box::new(NoLinks),
            edge: None,
            control: None,
            data: None,
            bulk: None,
            told: None,
            records: None,
            recording: None,
        };
        (host, handle)
    }

    /// Gives the node its links to other nodes and the events they
    /// report. Without them it is a cluster of one.
    #[must_use]
    pub fn with_links(mut self, links: Box<dyn Links>, events: LinkEvents) -> Self {
        self.links = links;
        self.control = Some(events.control);
        self.data = Some(events.data);
        self.bulk = Some(events.bulk);
        self
    }

    /// Gives the node what keeps its starts on record.
    #[must_use]
    pub(crate) fn with_records(mut self, records: Arc<Records>) -> Self {
        self.records = Some(records);
        self
    }

    /// Gives the node the edge that its clients are connected to.
    #[must_use]
    pub(crate) fn with_edge(mut self, edge: Box<dyn Edge>) -> Self {
        self.edge = Some(edge);
        self
    }

    #[cfg(test)]
    pub(crate) fn core(&mut self) -> &mut Core<S, R, SystemClock> {
        &mut self.core
    }

    /// Runs until the node has stopped or halted, and gives the core back
    /// so its owner can close the store and the registry in order. What is
    /// still waiting for an answer then gets none: a publish is reported
    /// to its caller as an unknown outcome, a read as unavailable.
    pub async fn run(mut self) -> Core<S, R, SystemClock> {
        let mut waiting = Waiting::default();
        let mut calls_open = true;
        let mut stop_passed_on = false;
        let mut look_at_reads = self.clock.now();
        let mut look_at = self.clock.now();
        loop {
            if !stop_passed_on && self.shared.stopping.load(Ordering::Acquire) {
                stop_passed_on = true;
                self.core.stop();
            }
            let began = self.clock.now();
            self.links.turns(began);
            let looks = began >= look_at;
            if looks {
                self.core.poll();
                let ended = self.clock.now();
                look_at = ended + rest_after(ended.saturating_since(began));
            } else {
                self.core.turn();
            }
            self.record();
            self.carry();
            for (token, result) in self.core.take_acks() {
                if let Some(reply) = waiting.publishes.remove(&token) {
                    // The publisher may have gone away. The record stays.
                    let _ = reply.send(result);
                }
            }
            // The edge hears whose permissions changed before anybody has the
            // view that says so, and drops what it holds for that key.
            self.publish_state();
            for (id, result) in self.core.take_reads() {
                if let Some(reply) = waiting.reads.remove(&id) {
                    let _ = reply.send(result);
                }
            }
            for (id, result) in self.core.take_counts() {
                if let Some(reply) = waiting.counts.remove(&id) {
                    let _ = reply.send(result);
                }
            }
            for (id, said) in self.core.take_looks() {
                if let Some(reply) = waiting.looks.remove(&id) {
                    let _ = reply.send(said);
                }
            }
            self.end_counts(&mut waiting);
            // A read ends with its caller too. One that looks for its
            // starting time can have a long way to go, and there can be many
            // that only wait.
            if self.clock.now() >= look_at_reads {
                look_at_reads = self.clock.now() + READ_CALLERS;
                waiting.reads.retain(|id, reply| {
                    if reply.is_closed() {
                        self.core.drop_read(*id);
                    }
                    !reply.is_closed()
                });
            }
            for (id, answer) in self.core.take_answers() {
                match (waiting.asks.remove(&id), answer) {
                    (Some(Asker::View(reply)), Answer::View(view)) => {
                        let _ = reply.send(view);
                    }
                    (Some(Asker::Outcome(reply)), Answer::Outcome(outcome)) => {
                        let _ = reply.send(outcome);
                    }
                    // Nobody asked, or asked something else: there is
                    // nobody to tell.
                    _ => {}
                }
            }
            // A probe the links do not take is answered at once: nobody
            // was reached, which says nothing against the boot.
            for probe in self.core.take_probes() {
                let name = probe.probe;
                if !self.links.probe(probe) {
                    self.core.probed(name, None);
                }
            }
            if self.core.status().is_over() {
                return self.core;
            }
            let now = self.clock.now();
            let next = if self.core.is_behind() {
                Some(now)
            } else if looks {
                self.core.next_deadline().map(|at| at.max(look_at))
            } else {
                // Without a look nobody knows what is due, so there is one
                // soon.
                Some(look_at)
            };
            let sleep = next.map_or(IDLE_TICK, |at| at.saturating_since(now).min(IDLE_TICK));
            // Whatever is ready first, with no order among them: each of these
            // gets its turn however busy the others are.
            tokio::select! {
                event = next_event(&mut self.control) => {
                    self.on_link(LinkClass::Control, event);
                }
                () = self.wakeup.0.notified() => {}
                is_done = recorded(&mut self.recording) => {
                    self.recording = None;
                    self.core.recorded(is_done);
                }
                event = next_event(&mut self.data) => self.on_link(LinkClass::Data, event),
                event = next_event(&mut self.bulk) => self.on_link(LinkClass::Bulk, event),
                () = tokio::time::sleep(sleep) => {}
                call = self.calls.recv(), if calls_open => match call {
                    Some(call) => self.on_call(call, &mut waiting),
                    // Every handle is gone: nobody is left to serve. A
                    // closed channel stays readable, so it is not asked
                    // again.
                    None => {
                        calls_open = false;
                        self.shared.stopping.store(true, Ordering::Release);
                    }
                },
            }
            self.take_in(&mut waiting, stop_passed_on);
        }
    }

    // A count is work for every disk, and ends with its caller.
    fn end_counts(&mut self, waiting: &mut Waiting) {
        waiting.counts.retain(|id, reply| {
            if reply.is_closed() {
                self.core.drop_count(*id);
            }
            !reply.is_closed()
        });
    }

    // Takes in what else has arrived by now, so that all of it shares one
    // round of the loop.
    fn take_in(&mut self, waiting: &mut Waiting, stop_passed_on: bool) {
        for _ in 0..TOGETHER {
            // A node that was told to stop, or has just ended, acts on that
            // before it takes on anything more.
            let told_to_stop = !stop_passed_on && self.shared.stopping.load(Ordering::Acquire);
            if told_to_stop || self.core.status().is_over() {
                return;
            }
            let mut took = false;
            for class in [LinkClass::Control, LinkClass::Data] {
                for _ in 0..PEERS_FIRST {
                    if !self.take_event(class) {
                        break;
                    }
                    took = true;
                }
            }
            took |= self.take_event(LinkClass::Bulk);
            // The loop finds out itself that nobody can call any more.
            if let Ok(call) = self.calls.try_recv() {
                self.on_call(call, waiting);
                took = true;
            }
            if !took {
                return;
            }
        }
    }

    // Takes one event of this class, if there is any.
    fn take_event(&mut self, class: LinkClass) -> bool {
        let queue = match class {
            LinkClass::Control => &mut self.control,
            LinkClass::Data => &mut self.data,
            LinkClass::Bulk => &mut self.bulk,
        };
        let event = match queue.as_mut().map(mpsc::Receiver::try_recv) {
            Some(Ok(event)) => Some(event),
            Some(Err(mpsc::error::TryRecvError::Disconnected)) => None,
            Some(Err(mpsc::error::TryRecvError::Empty)) | None => return false,
        };
        self.on_link(class, event);
        true
    }

    fn on_call(&mut self, call: Call, waiting: &mut Waiting) {
        // A stop may have been asked for while this call was on its way out
        // of the queue. It is honoured first: the call is refused, not served
        // by a node that was told to stop.
        let stopping = self.shared.stopping.load(Ordering::Acquire);
        match call {
            Call::Publish(_, _, reply) if stopping => {
                self.core.turned_away_publish();
                let _ = reply.send(Err(PublishError::ShardUnavailable));
            }
            Call::Read(_, reply) if stopping => {
                self.core.turned_away_read();
                let _ = reply.send(Err(ReadError::Unavailable));
            }
            Call::PublishInfo(_, reply) if stopping => {
                let _ = reply.send(Err(PublishError::ShardUnavailable));
            }
            Call::Fresh(reply) if stopping => {
                let _ = reply.send(Err(NotReady));
            }
            Call::Propose(_, _, reply) | Call::Rehearse(_, _, reply) | Call::Grant(_, reply)
                if stopping =>
            {
                let _ = reply.send(Err(AdminError::NotReady));
            }
            Call::Publish(publish, arrived, reply) => {
                // A publish that waited longer than the budget it was told is
                // refused before a position is assigned. Once assigned it runs
                // to its end.
                let waited = self.clock.now().saturating_since(arrived);
                waiting.waits.observe(waited);
                let budget = self.core.admission_budget();
                // What the queue did not use up is what the publish has left,
                // here or at the node it is handed to, in whole milliseconds.
                // With none left it is refused, on either path.
                let left = budget.saturating_sub(waited);
                let left_ms = u64::try_from(left.as_millis()).unwrap_or(u64::MAX);
                if left_ms == 0 {
                    self.shared.late.fetch_add(1, Ordering::Relaxed);
                    let _ = reply.send(Err(PublishError::CapacityExhausted));
                } else {
                    let id = waiting.next();
                    waiting.publishes.insert(id, reply);
                    self.core.publish_within(id, publish, left_ms);
                }
            }
            Call::Read(request, reply) => {
                let id = waiting.next();
                waiting.reads.insert(id, reply);
                self.core.read(id, request);
            }
            Call::Count(about, reply) => {
                // There is room for few, and one that nobody waits for any
                // more must not have the place of this one.
                self.end_counts(waiting);
                let id = waiting.next();
                waiting.counts.insert(id, reply);
                self.core.count(id, about);
            }
            Call::PublishInfo(queue, reply) => {
                let _ = reply.send(self.core.publish_info(&queue));
            }
            Call::Fresh(reply) => {
                let id = waiting.next();
                waiting.asks.insert(id, Asker::View(reply));
                self.core.fresh_view(id);
            }
            Call::Propose(caller, command, reply) => {
                let id = waiting.next();
                waiting.asks.insert(id, Asker::Outcome(reply));
                match caller {
                    Some(caller) => self.core.admin(id, caller, command),
                    None => self.core.propose(id, command),
                }
            }
            Call::Rehearse(caller, command, reply) => {
                let id = waiting.next();
                waiting.asks.insert(id, Asker::Outcome(reply));
                self.core.rehearse(id, caller, command);
            }
            Call::Grant(grant, reply) => {
                if let Some(from) = self.core.boot() {
                    let id = waiting.next();
                    waiting.asks.insert(id, Asker::Outcome(reply));
                    let command = Command::NodeGrant {
                        from,
                        grant: grant.id,
                        key: grant.key,
                        seen: grant.seen,
                    };
                    self.core.propose(id, command);
                } else {
                    let _ = reply.send(Err(AdminError::NotReady));
                }
            }
            Call::WhoHas(key, range, reply) => {
                let id = waiting.next();
                waiting.looks.insert(id, reply);
                self.core.who_has(id, key, range);
            }
            Call::Metrics(reply) => {
                let _ = reply.send(self.metrics(&waiting.waits));
            }
        }
    }

    pub(crate) fn metrics(&mut self, waits: &Histogram) -> Page {
        let mut page = self.core.metrics();
        page.gauge(
            "autobus_node_waiting_calls",
            "Calls of clients that wait for the loop of the node.",
            self.calls.len() as u64,
        );
        page.histogram(
            "autobus_node_publish_wait_seconds",
            "Time that publishes waited for the loop of the node, if it got to them.",
            waits,
        );
        page.counter(
            "autobus_node_late_publishes_total",
            "Publishes that were refused as the loop of the node did not get to them in time.",
            self.shared.late.load(Ordering::Relaxed),
        );
        page
    }

    // Has done what the core wants on record. A disk that does not answer
    // holds up the boot, and not the loop.
    fn record(&mut self) {
        while let Some(errand) = self.core.take_errand() {
            match &self.records {
                Some(records) => {
                    let records = Arc::clone(records);
                    self.recording = Some(tokio::task::spawn_blocking(move || records(errand)));
                }
                None => {
                    self.core.recorded(true);
                    self.core.poll();
                }
            }
        }
    }

    // Hands the links what the core has to say, and tells the core at
    // once which connection took each message, or that none did. A core
    // that is over says nothing more, also of what it queued before.
    fn carry(&mut self) {
        // The links learn of a changed view or boot before anything more
        // is sent on them, whichever way the loop got here: what the view
        // no longer allows must not carry a message that was queued
        // under the old one.
        self.tell_links();
        loop {
            let batch = self.core.take_outbound();
            if batch.is_empty() {
                return;
            }
            for outbound in batch {
                if self.core.status().is_over() {
                    return;
                }
                match &outbound {
                    Outbound::To { to, class, message } => {
                        match self.links.send(*to, *class, message.clone()) {
                            Some(origin) => self.core.sent(&outbound, origin),
                            None => self.core.send_failed(outbound),
                        }
                    }
                    Outbound::Reply { origin, message } => {
                        self.links.reply(*origin, message.clone());
                    }
                }
            }
        }
    }

    fn on_link(&mut self, class: LinkClass, event: Option<LinkEvent>) {
        match event {
            Some(LinkEvent::Message(origin, PeerMessage::Registry(message), _)) => {
                self.links.registry(origin, message);
            }
            Some(LinkEvent::Message(origin, message, arrived)) => {
                let waited = self.clock.now().saturating_since(arrived);
                self.core.peer_after(origin, message, waited);
            }
            Some(LinkEvent::Down(origin)) => self.core.peer_down(origin),
            Some(LinkEvent::Up(origin)) => self.core.peer_up(origin),
            Some(LinkEvent::Probed(probe, answer)) => self.core.probed(probe, answer),
            Some(LinkEvent::Removed) => self.core.removed(),
            Some(LinkEvent::Blocked) => self.core.turned_away(),
            // That queue is closed for good: the links are gone. The
            // node goes on without them.
            None => match class {
                LinkClass::Control => self.control = None,
                LinkClass::Data => self.data = None,
                LinkClass::Bulk => self.bulk = None,
            },
        }
    }

    // Tells the links whenever the view or this node's boot moved.
    fn tell_links(&mut self) {
        let view = Arc::clone(self.core.view());
        let local = PeerId {
            node: self.core.node(),
            boot: self.core.boot().map(|boot| boot.boot_slot),
        };
        if self.told != Some((view.applied, local)) {
            self.told = Some((view.applied, local));
            self.links.update(view, local);
        }
    }

    // Makes the latest view and readiness visible to the edge.
    fn publish_state(&mut self) {
        let alerts = self.core.take_alerts();
        if !alerts.is_empty() {
            self.shared
                .alerts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(alerts);
        }
        let view = Arc::clone(self.core.view());
        // Before anybody can read that the node is ready: whom it admits is
        // in the view.
        let before = self
            .shared
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(Arc::clone(&view));
        let until = self.core.ready_until().map_or(0, |until| until.as_nanos());
        {
            let mut gains = self
                .shared
                .gains
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let earliest = self.clock.now().as_nanos();
            let before = self.shared.ready_until.swap(until, Ordering::AcqRel);
            let latest = self.clock.now().as_nanos();
            if gained(before, until, earliest, latest) {
                *gains += 1;
            }
        }
        // All that follows is about the view, and most rounds find the same.
        if before
            .as_ref()
            .is_some_and(|before| Arc::ptr_eq(before, &view))
        {
            return;
        }
        let urls = (self.advertise)(&view);
        let moved = urls != self.info.connect_urls;
        if moved || view.cluster.max_payload != self.info.max_payload {
            self.info.connect_urls = urls;
            self.info.max_payload = view.cluster.max_payload;
            *self
                .shared
                .info
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = self.info.clone();
        }
        // Only now: a client that is let in again asks the view.
        let Some(edge) = &self.edge else { return };
        if let Some(before) = before {
            for key in changed_keys(&before, &view) {
                edge.changed(key);
            }
        }
        if moved {
            edge.moved(&self.info.connect_urls);
        }
    }
}

// The keys that may do more or less than they could. One that is new has no
// connections yet.
fn changed_keys(before: &RegistryView, now: &RegistryView) -> Vec<ClientKey> {
    if Arc::ptr_eq(&before.keys, &now.keys) {
        return Vec::new();
    }
    let known = before.keys.iter();
    known
        .filter(|(key, could)| now.permissions(key) != could.permissions)
        .map(|(key, _)| *key)
        .collect()
}

// The next event of one queue, or never when the node has none.
async fn next_event(queue: &mut Option<mpsc::Receiver<LinkEvent>>) -> Option<LinkEvent> {
    match queue {
        Some(queue) => queue.recv().await,
        None => std::future::pending().await,
    }
}

// Whether the errand under way was carried out, or never if none is.
async fn recorded(errand: &mut Option<JoinHandle<bool>>) -> bool {
    match errand {
        Some(errand) => errand.await.unwrap_or(false),
        None => std::future::pending().await,
    }
}

// What a client with `key` may do at a node that is ready. After a recovery
// only admins are let in, until one of them has looked at the keys and the
// nodes. Any other key has to wait, also one that counts for nothing: whether
// it does is what the admin has to see first.
pub(crate) fn admitted(view: &RegistryView, key: &ClientKey) -> Result<Permissions, NotReady> {
    let may = view.permissions(key);
    if view.cluster.admins_only && !may.contains(Permissions::ADMIN) {
        Err(NotReady)
    } else {
        Ok(may)
    }
}

#[cfg(test)]
mod tests {
    use super::gained;

    #[test]
    fn a_change_of_the_time_counts_as_a_gain_whenever_it_may_have_been_one() {
        // Not ready before, ready for a while to come.
        assert!(gained(0, 500, 100, 101));
        // The time is moved on while it still holds: the same gain.
        assert!(!gained(300, 500, 100, 101));
        // Readiness is taken away, or was never there.
        assert!(!gained(300, 0, 100, 101));
        assert!(!gained(0, 0, 100, 101));
        // The old time had run out before it was moved on.
        assert!(gained(90, 500, 100, 101));
        // The loop stood still between its two looks at the clock. The
        // old time ran out meanwhile: the edge may have seen that before
        // the new time was there.
        assert!(gained(105, 500, 100, 110));
        // A late proof with little time left, and the loop stood still
        // past its end. The edge may have admitted a client in between.
        assert!(gained(0, 130, 100, 140));
        // A proof that had run out before it was written admits nobody.
        assert!(!gained(0, 130, 140, 141));
        // A time that is written again as it was begins nothing, also
        // when it runs out while the loop stands still.
        assert!(!gained(105, 105, 100, 110));
    }
}
