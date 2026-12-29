//! The node's links to other nodes: the client edge's peer transport,
//! fitted to the host loop and to the registry.
//!
//! The transport is told the registry's view and reports what its links
//! bring. Three things stand between it and the node here. The links as
//! the host loop uses them. The registry's own way out, which exists
//! before the transport does, because the transport starts from the view
//! of an opened registry. And the admission of a node that asks to join
//! through this one, which waits on the registry and on a connection to
//! the newcomer and so runs beside the loop, never in it.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::mem::{Discriminant, discriminant};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use autobus_core::id::{ClusterId, Incarnation, NodeId, NodeKey, Paths, Roles};
use autobus_core::ingress::{AdminError, Backend};
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{
    Applied, Genesis, NodeState, Rebind, RegistryView, Rejected, TokenView,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{
    JoinAnswer, JoinRefusal, JoinRequest, RangeDone, RangeError, RangeReply, RebindRequest,
    RegistryMessage, Reply, SeedRequest,
};
use autobus_nats::peer::{
    HandshakeError, HandshakeReject, PeerEvent, PeerHandle, PeerReceivers, PeerSendError,
    ProbeError,
};
use autobus_registry::{Inbox, Outbox, token_hash};
use tokio::sync::{Semaphore, mpsc};

use crate::core::Probe;
use crate::daemon::{Asker, Downtime, Notice, SeedFault};
use crate::host::{Dial, Handle, LinkEvent, LinkEvents, Links, Reached, SystemClock};

/// How long a probe of a node's address may take at most. A boot waits for
/// the answer, so it is short.
pub(crate) const PROBE_WAIT: Duration = Duration::from_secs(3);

/// How long the admission of one node may take, from its request to its
/// answer. The newcomer waits on the same connection and asks again.
const ADMIT_WAIT: Duration = Duration::from_secs(20);

/// How many admissions run at once. One more is told to ask again.
const ADMISSIONS: usize = 8;

/// How long an answer that found its queue full waits before it is tried
/// again.
const ROOM_WAIT: Duration = Duration::from_millis(50);

/// How many events of one class wait for the host loop. The transport
/// holds back what does not fit.
const EVENTS: usize = 64;

/// How many more of the control links are taken from the transport while the
/// loop is busy. What the registries say to each other is among them, and must
/// not wait for the loop: with many shards a round can take seconds, and a node
/// that is not heard for that long counts as down. All that the others ask at
/// once has room here. One with a long list counts for several.
const CONTROL_AHEAD: usize = 16_384;

/// How many ranges in a list take about as much memory as an event does.
const RANGES: usize = 16;

/// The same for the other links, whose messages can be large and may wait.
const AHEAD: usize = 1;

/// How long the host loop may take for a round before the registry is cut off
/// from the other nodes. A node whose loop hangs does nothing for its shards,
/// and has to count as down. How long the registry waits for the host to say
/// who answers a dial follows from this.
const LOOP_HANGS: Duration = Duration::from_secs(10);

/// The weight a node is admitted with. An operator changes it later.
const WEIGHT: u32 = 1;

/// How long a node takes at most to find out what it can without the others.
const ALONE_WAIT: Duration = Duration::from_millis(100);

/// The registry's way to other nodes. A registry is opened with it and
/// reaches nobody until the transport is bound.
#[derive(Clone, Default)]
pub(crate) struct Wire(Arc<OnceLock<PeerHandle>>);

impl Wire {
    /// Lets the registry's messages leave through `peer`.
    pub(crate) fn bind(&self, peer: PeerHandle) {
        // Bound once, by the one place that builds the transport.
        let _ = self.0.set(peer);
    }

    /// How long a handshake of `me` may wait for news of the registry. There
    /// is none before links lead to a majority of the voters and back, and the
    /// handshake that waits may be the one that such a link needs. What this
    /// node can find out alone it knows at once.
    pub(crate) fn patience(&self, view: &RegistryView, me: NodeId) -> Duration {
        let up = self.0.get().map(PeerHandle::links_up).unwrap_or_default();
        if is_answered(&up, view, me) {
            Duration::MAX
        } else {
            ALONE_WAIT
        }
    }
}

// Whether a majority of the voters gets what the registry of `me` asks, and
// `me` their answers.
fn is_answered(up: &[(PeerId, LinkClass, bool)], view: &RegistryView, me: NodeId) -> bool {
    let has = |peer, dialed| up.contains(&(peer, LinkClass::Control, dialed));
    let answers = up.iter().map(|(peer, ..)| *peer);
    let answers = answers.filter(|peer| has(*peer, true) && has(*peer, false));
    let nodes: BTreeSet<NodeId> = answers.map(|peer| peer.node).chain([me]).collect();
    let voters = &view.cluster.voters;
    let known = nodes.iter().filter_map(|node| view.nodes.get(node));
    known.filter(|node| voters.contains(&node.replica)).count() > voters.len() / 2
}

impl Outbox for Wire {
    fn send(
        &self,
        to: autobus_core::id::NodeId,
        class: LinkClass,
        message: RegistryMessage,
    ) -> bool {
        self.0.get().is_some_and(|peer| {
            peer.try_send(to, class, PeerMessage::Registry(message))
                .is_ok()
        })
    }

    fn reply(&self, origin: Origin, message: RegistryMessage) -> bool {
        self.0
            .get()
            .is_some_and(|peer| peer.reply(origin, PeerMessage::Registry(message)).is_ok())
    }
}

impl Dial for PeerHandle {
    fn reach(&self, url: String, key: NodeKey) -> Reached {
        let peer = self.clone();
        Box::pin(async move { peer.probe(&url, Some(key), PROBE_WAIT).await.is_ok() })
    }
}

/// The links as the host loop uses them.
pub(crate) struct NodeLinks {
    peer: PeerHandle,
    inbox: Inbox,
    // Where the answer to a probe goes: the control queue of the loop.
    answers: mpsc::Sender<LinkEvent>,
    refused: Refused,
    pulse: Arc<Pulse>,
}

/// When the host loop last began a round, in nanoseconds on its clock.
#[derive(Debug)]
struct Pulse(AtomicU64);

impl Pulse {
    // The loop is about to begin.
    fn new(now: MonoTime) -> Self {
        Self(AtomicU64::new(now.as_nanos()))
    }

    fn beat(&self, now: MonoTime) {
        self.0.store(now.as_nanos(), Ordering::Relaxed);
    }

    fn is_alive(&self, now: MonoTime) -> bool {
        let last = MonoTime::from_nanos(self.0.load(Ordering::Relaxed));
        now.saturating_since(last) < LOOP_HANGS
    }
}

/// What the last new connection to a node ran into, for each node to which it
/// did not work.
pub(crate) type Refused = Arc<Mutex<BTreeMap<NodeId, ProbeError>>>;

impl Links for NodeLinks {
    fn send(
        &self,
        to: autobus_core::id::NodeId,
        class: LinkClass,
        message: PeerMessage,
    ) -> Option<Origin> {
        self.peer.try_send(to, class, message).ok()
    }

    fn reply(&self, origin: Origin, message: PeerMessage) {
        let Some(refusal) = send_back(message, |message| self.peer.reply(origin, message)) else {
            return;
        };
        let peer = self.peer.clone();
        tokio::spawn(send_later(refusal, move |message| {
            peer.reply(origin, message)
        }));
    }

    fn update(&self, view: Arc<RegistryView>, local: PeerId) {
        self.peer.update(view, local);
    }

    fn registry(&self, origin: Origin, message: RegistryMessage) {
        self.inbox.deliver(origin, message);
    }

    fn turns(&self, now: MonoTime) {
        self.pulse.beat(now);
    }

    fn probe(&self, probe: Probe) -> bool {
        let peer = self.peer.clone();
        let (answers, refused) = (self.answers.clone(), Arc::clone(&self.refused));
        tokio::spawn(async move {
            let wait = probe_wait(probe.patience);
            let found = peer.probe(&probe.url, Some(probe.key), wait).await;
            {
                let mut refused = refused.lock().unwrap_or_else(PoisonError::into_inner);
                match &found {
                    Ok(_) => refused.remove(&probe.node),
                    Err(error) => refused.insert(probe.node, error.clone()),
                };
            }
            // Who the answering process says it is, and nothing more. A
            // process that holds the key and names no node, as one that
            // is still joining does, is reported as nobody: it is not
            // the boot the registry asks about.
            let answer = found.ok().and_then(|found| found.peer);
            let _ = answers.send(LinkEvent::Probed(probe.probe, answer)).await;
        });
        true
    }
}

// How long to try, where a node that is not heard for `patience` counts as
// down. A boot waits for the answer, and goes on as soon as there is none.
fn probe_wait(patience: Duration) -> Duration {
    PROBE_WAIT.min(patience / 2)
}

// Answers on the connection of the request. When that is gone, whoever asked
// on it asks again.
//
// A few pages fill the queue of a link. Who waits for one that found no room
// would wait as long as a whole copy may take, and give the next one twice
// that. It is told that this node is busy. That is small, and is returned
// when the pages in front of it leave no room even for that.
fn send_back(
    message: PeerMessage,
    send: impl Fn(PeerMessage) -> Result<(), PeerSendError>,
) -> Option<PeerMessage> {
    let refusal = match &message {
        PeerMessage::Reply(Reply::Range(reply))
            if matches!(reply.result, Ok(RangeDone::Page(_) | RangeDone::Counted(_))) =>
        {
            let call = reply.call;
            let result = Err(RangeError::Busy);
            PeerMessage::Reply(Reply::Range(Box::new(RangeReply { call, result })))
        }
        _ => {
            let _ = send(message);
            return None;
        }
    };
    let full = |sent| matches!(sent, Err(PeerSendError::Full { .. }));
    (full(send(message)) && full(send(refusal.clone()))).then_some(refusal)
}

// Tries until the queue has room for `message` or the link is gone. One of
// the two comes: a link that takes nothing for a few seconds is closed.
async fn send_later(message: PeerMessage, send: impl Fn(PeerMessage) -> Result<(), PeerSendError>) {
    loop {
        tokio::time::sleep(ROOM_WAIT).await;
        if !matches!(send(message.clone()), Err(PeerSendError::Full { .. })) {
            return;
        }
    }
}

/// Admits the nodes that ask to join through this one.
#[derive(Clone)]
pub(crate) struct Desk {
    handle: Handle,
    peer: PeerHandle,
    cluster: ClusterId,
    genesis: Genesis,
    permits: Arc<Semaphore>,
    clock: SystemClock,
    notices: mpsc::Sender<Notice>,
    faults: Arc<Mutex<FaultLog>>,
}

impl Desk {
    /// The desk of a node of `cluster`, whose registry began with
    /// `genesis`. Why it lets nobody in goes to `notices`.
    pub(crate) fn new(
        handle: Handle,
        peer: PeerHandle,
        cluster: ClusterId,
        genesis: Genesis,
        clock: SystemClock,
        notices: mpsc::Sender<Notice>,
    ) -> Self {
        Self {
            handle,
            peer,
            cluster,
            genesis,
            permits: Arc::new(Semaphore::new(ADMISSIONS)),
            clock,
            notices,
            faults: Arc::default(),
        }
    }

    // Takes one request. Its answer goes back on the connection it came
    // on, whenever it is ready.
    fn take(&self, link: u64, key: NodeKey, request: SeedRequest) {
        let asker = asker(&request);
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            let busy = self.settle(asker, Err(SeedFault::Busy));
            let _ = self.peer.answer_join(link, busy);
            return;
        };
        let desk = self.clone();
        tokio::spawn(async move {
            let answer = tokio::time::timeout(ADMIT_WAIT, desk.answer(key, request))
                .await
                .unwrap_or(Err(SeedFault::Slow));
            let answer = desk.settle(asker, answer);
            // The newcomer may have gone. It asks again under the same
            // key and is given the same identity.
            let _ = desk.peer.answer_join(link, answer);
            drop(permit);
        });
    }

    // What is sent for `answer`. A fault of this node has no word of its own
    // on the wire, so whoever asked only hears that it may ask again, and the
    // log of this node has to say why.
    fn settle(&self, asker: Asker, answer: Result<JoinAnswer, SeedFault>) -> JoinAnswer {
        let mut faults = self.faults.lock().unwrap_or_else(PoisonError::into_inner);
        match answer {
            Ok(answer) => {
                if matches!(answer, JoinAnswer::Admitted { .. }) {
                    faults.clear();
                }
                answer
            }
            Err(why) => {
                faults.tell(asker, why, self.clock.now(), |notice| {
                    self.notices.try_send(notice).is_ok()
                });
                JoinAnswer::Refused(JoinRefusal::Retry)
            }
        }
    }

    // What the registry has against the word of this node.
    fn fault(&self, why: Rejected) -> SeedFault {
        seed_fault(why, self.handle.view().as_deref())
    }

    async fn answer(&self, key: NodeKey, request: SeedRequest) -> Result<JoinAnswer, SeedFault> {
        match request {
            SeedRequest::Join(request) => self.admit(key, request).await,
            SeedRequest::Rebind(request) => self.rebind(key, request).await,
        }
    }

    // A node of the cluster has lost its registry and asks for a new member
    // ID. The registry has no key of whoever asks, so that is checked here.
    async fn rebind(&self, key: NodeKey, request: RebindRequest) -> Result<JoinAnswer, SeedFault> {
        let refused = |refusal| Ok(JoinAnswer::Refused(refusal));
        if request.cluster != self.cluster {
            return refused(JoinRefusal::WrongCluster);
        }
        let mut view = self.registry().await?;
        if view.active_generation() != Some(request.generation) {
            return refused(JoinRefusal::OtherGeneration);
        }
        let node = request.node;
        let made = Rebind {
            operation: request.operation,
            previous: request.previous,
        };
        let itself = |view: &RegistryView| {
            let known = view.nodes.get(&node);
            known.filter(|known| known.key == key).cloned()
        };
        let Some(mut known) = itself(&view) else {
            return refused(JoinRefusal::Unknown);
        };
        // Whoever asks does not run. If somebody answers where the node is
        // known to be, that is the node, and this one is a copy.
        let found = self.peer.probe(&known.url, Some(key), PROBE_WAIT).await;
        if found.is_ok_and(|found| found.key == key) {
            return refused(JoinRefusal::StillRuns);
        }
        if known.rebind != Some(made) {
            match self.handle.rebind(request.clone()).await {
                Ok(Ok(Applied::Rebind { .. })) => {}
                Ok(Ok(_)) => return Err(SeedFault::Changed),
                Ok(Err(why)) => {
                    let refusal = no_new_id(why, &view, node);
                    return refused(refusal.map_err(|why| self.fault(why))?);
                }
                Err(error) => return Err(SeedFault::Registry(error)),
            }
            view = self.registry().await?;
            match itself(&view) {
                Some(node) => known = node,
                None => return refused(JoinRefusal::Unknown),
            }
        }
        // The answer to an operation that went through can have been lost, so
        // it is given again. But only until the node starts with it: from
        // then on whoever still asks is a copy.
        if known.rebind != Some(made) {
            return Err(SeedFault::Changed);
        }
        if !known.state.is_member() {
            return refused(JoinRefusal::Blocked);
        }
        if view.incarnation(node) != request.last_boot {
            return refused(JoinRefusal::OtherBoot { last: None });
        }
        if known.up {
            return refused(JoinRefusal::StillRuns);
        }
        let replica = known.replica;
        Ok(JoinAnswer::Admitted {
            node,
            replica,
            genesis: self.genesis.clone(),
            through: view.applied,
        })
    }

    async fn registry(&self) -> Result<Arc<RegistryView>, SeedFault> {
        let view = self.handle.registry().await;
        view.map_err(|_| SeedFault::Registry(AdminError::NotReady))
    }

    // The link has proved `key`. Everything else is checked here, and
    // again by the registry when it applies the admission.
    async fn admit(&self, key: NodeKey, request: JoinRequest) -> Result<JoinAnswer, SeedFault> {
        let refused = |refusal| Ok(JoinAnswer::Refused(refusal));
        if request.cluster != self.cluster {
            return refused(JoinRefusal::WrongCluster);
        }
        // A token made a moment ago through another node must not be
        // refused for being unknown here: the view is proved current
        // first.
        let view = self.registry().await?;
        // The registry admits a new key only against a token that holds
        // this hash and this expiry, so the admission cannot spend a
        // token that was made later under the same name, also not one
        // with the same secret.
        let hash = token_hash(self.cluster, request.token, &request.secret);
        let expires_ms = match view.nodes.values().find(|node| node.key == key) {
            // The key is pinned already. One that never booted is a join
            // that was interrupted: it gets its identity again, with no
            // token and no further use. One that booted has its registry
            // and does not join again.
            Some(known) => {
                if matches!(known.state, NodeState::Blocked | NodeState::Removed) {
                    return refused(JoinRefusal::Blocked);
                }
                if known.boot.is_some() {
                    return refused(JoinRefusal::Joined);
                }
                if let Some(pinned) = differs(known, &request) {
                    return refused(pinned);
                }
                // A known key gets its first answer whatever token the
                // command names.
                0
            }
            None => match view.tokens.get(&request.token) {
                Some(token) if admits(token, &hash, request.roles) => token.expires_ms,
                _ => return refused(JoinRefusal::Token),
            },
        };
        // The newcomer has to answer at the address it wants to be known
        // by, under the key it joins with.
        let reached = self
            .peer
            .probe(&request.url, Some(key), PROBE_WAIT)
            .await
            .is_ok_and(|found| found.key == key);
        if !reached {
            return refused(JoinRefusal::NotReachable { url: request.url });
        }
        let described = request.clone();
        let admitted = self.handle.admit(key, request, hash, expires_ms, WEIGHT);
        let (node, replica) = match admitted.await {
            Ok(Ok(Applied::Admit { node, replica })) => (node, replica),
            Ok(Err(Rejected::TokenRefused)) => return refused(JoinRefusal::Token),
            // Refused for another reason, not proposed, or nobody knows:
            // the newcomer asks again, here or at another node, and an
            // admission that did apply answers it the same way.
            Ok(Ok(_)) => return Err(SeedFault::Changed),
            Ok(Err(why)) => return Err(self.fault(why)),
            Err(error) => return Err(SeedFault::Registry(error)),
        };
        // The answer names a slot this node has applied, at or after the
        // admission, and the newcomer reads a snapshot that covers it.
        // The node may have booted meanwhile, through another attempt
        // under the same key that got further than this one.
        let view = self.registry().await?;
        match view.nodes.get(&node) {
            Some(known) if known.boot.is_some() => refused(JoinRefusal::Joined),
            // Another attempt under the same key may have been admitted
            // first, as something else. What the registry holds is what
            // counts.
            Some(known) => match differs(known, &described) {
                Some(pinned) => refused(pinned),
                None => Ok(JoinAnswer::Admitted {
                    node,
                    replica,
                    genesis: self.genesis.clone(),
                    through: view.applied,
                }),
            },
            None => Err(SeedFault::Changed),
        }
    }
}

// Who sent `request`, as far as it says.
fn asker(request: &SeedRequest) -> Asker {
    match request {
        SeedRequest::Join(request) => Asker::New {
            url: request.url.clone(),
        },
        SeedRequest::Rebind(request) => Asker::Known(request.node),
    }
}

// Why the registry did not take the word of the seed. `view` is what the seed
// knows by now.
fn seed_fault(why: Rejected, view: Option<&RegistryView>) -> SeedFault {
    if let Rejected::NotReady { node } = why {
        let seed = view.and_then(|view| view.nodes.get(&node));
        if seed.is_some_and(|seed| seed.state == NodeState::Draining) {
            return SeedFault::Draining { node };
        }
    }
    SeedFault::Refused(why)
}

// When each kind of fault was last run into. Anybody who reaches this node can
// ask, with or without a token and as often as they like, so neither the lines
// nor what is kept here may grow with that.
#[derive(Default)]
struct FaultLog(HashMap<FaultKind, MonoTime>);

type FaultKind = (Discriminant<SeedFault>, Option<Discriminant<Rejected>>);

impl FaultLog {
    // Says `why` to `say` unless nodes have run into the like of it all along.
    // What `say` does not take is said the next time.
    fn tell(&mut self, asker: Asker, why: SeedFault, now: MonoTime, say: impl Fn(Notice) -> bool) {
        let rejected = match &why {
            SeedFault::Refused(rejected) => Some(discriminant(rejected)),
            _ => None,
        };
        let kind = (discriminant(&why), rejected);
        let last = self.0.insert(kind, now);
        let is_news = last.is_none_or(|last| now.saturating_since(last) >= QUIET);
        if is_news && !say(Notice::LetsNobodyIn { asker, why }) {
            self.0.remove(&kind);
        }
    }

    // A node came in, so none of it holds any more.
    fn clear(&mut self) {
        self.0.clear();
    }
}

// What `node` is told that gets no new member ID, or `why` again if that is
// nothing against the node. `view` can be older than the answer.
fn no_new_id(why: Rejected, view: &RegistryView, node: NodeId) -> Result<JoinRefusal, Rejected> {
    Ok(match why {
        Rejected::Invalid => JoinRefusal::OtherGeneration,
        Rejected::UnknownNode => JoinRefusal::Unknown,
        Rejected::NodeIs { .. } => JoinRefusal::Blocked,
        Rejected::StaleBoot { current, nonce } => {
            let boot = current.and_then(|boot_slot| {
                Some(Incarnation {
                    generation: view.cluster.generation_at(boot_slot)?,
                    node,
                    boot_slot,
                })
            });
            JoinRefusal::OtherBoot {
                last: boot.zip(nonce),
            }
        }
        Rejected::StillVotes => JoinRefusal::StillVotes,
        Rejected::StillRuns => JoinRefusal::StillRuns,
        Rejected::Rebound { replica, operation } => JoinRefusal::Rebound { replica, operation },
        // This node cannot vouch for it now.
        _ => return Err(why),
    })
}

// Whether the registry would let a new node in with `token`. It decides, but
// before that this node calls the address in the request, and does not do so
// for somebody whose token is revoked or used up.
fn admits(token: &TokenView, hash: &[u8; 32], roles: Roles) -> bool {
    token.secret_sha256 == *hash && token.uses_left > 0 && token.roles.contains(roles)
}

// What the registry holds of a node, if it is not what a request to
// join under that node's key describes. The other nodes dial the address
// the registry holds, and place by its zone and roles: a join that ended
// with other values in the node's own files would leave the node
// unreachable or misplaced.
fn differs(known: &autobus_core::registry::NodeView, request: &JoinRequest) -> Option<JoinRefusal> {
    let same =
        known.url == request.url && known.zone == request.zone && known.roles == request.roles;
    (!same).then(|| JoinRefusal::Pinned {
        url: known.url.clone(),
        zone: known.zone.clone(),
        roles: known.roles,
    })
}

// Says every link that comes up or goes down, where that was asked for.
// These lines are a convenience and may be dropped when nobody reads
// them fast enough. What matters of the links is said from their state,
// by [`LinkLog`].
struct Voice {
    said: Said,
}

/// Where the node says what happens to its links, and how much of it.
pub(crate) struct Said {
    pub(crate) notices: mpsc::Sender<Notice>,
    /// Every link that comes up or goes down.
    pub(crate) every_link: bool,
}

impl Voice {
    fn link(&self, origin: Origin, up: bool) {
        if self.said.every_link {
            let _ = self.said.notices.try_send(Notice::Link {
                node: origin.peer.node,
                class: origin.class,
                dialed: origin.dialed,
                up,
            });
        }
    }
}

/// One link with another node: the node, the class, and whether this
/// node dials it.
pub(crate) type Link = (NodeId, LinkClass, bool);

/// How a link with another node stands.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum LinkState {
    /// It is up.
    Up,
    /// It is not, and the last handshake for it ran into this.
    Failing(HandshakeError),
    /// It is not, and nothing has failed: it is being made, or it has
    /// just gone.
    Between,
}

/// What was last said of the links with each node. The transport keeps
/// dialing a node that does not answer, and how its links stand is read
/// from it again and again: only a change is said, so nothing is lost
/// when nobody listens for a while, and nothing is said twice.
#[derive(Default)]
pub(crate) struct LinkLog {
    // The kind of failure last said, for each link of which one was said
    // and that has not been seen up since.
    said: BTreeMap<Link, String>,
    // The nodes of which a failure was said and that have not been called
    // linked since.
    owed: BTreeSet<NodeId>,
}

impl LinkLog {
    /// Takes how every link with every other node stands and returns what
    /// is new: a failure of a kind not yet said of that link, and a node
    /// of which a failure was said and every link with which is up.
    ///
    /// That nothing fails any more does not make a link: the transport
    /// forgets a failure as soon as a handshake succeeds, and the link
    /// may be gone again before anybody used it. A node that is no
    /// longer among `links` has left the cluster, and is forgotten
    /// without a word.
    pub(crate) fn changes(&mut self, links: &BTreeMap<Link, LinkState>) -> Vec<Notice> {
        // The classes of one node that newly fail in one direction and
        // with the same words are said in one line.
        let mut fresh: BTreeMap<(NodeId, bool, String), Vec<LinkClass>> = BTreeMap::new();
        let mut known = BTreeSet::new();
        let mut short = BTreeSet::new();
        for (link, state) in links {
            let (node, class, dialed) = *link;
            known.insert(node);
            match state {
                LinkState::Up => {
                    self.said.remove(link);
                    continue;
                }
                LinkState::Failing(error) => {
                    let kind = kind_of(error);
                    if self.said.get(link) != Some(&kind) {
                        self.said.insert(*link, kind);
                        self.owed.insert(node);
                        fresh
                            .entry((node, dialed, error.to_string()))
                            .or_default()
                            .push(class);
                    }
                }
                LinkState::Between => {}
            }
            short.insert(node);
        }
        self.said.retain(|link, _| known.contains(&link.0));
        self.owed.retain(|node| known.contains(node));
        let mut notices: Vec<Notice> = fresh
            .into_iter()
            .map(|((node, dialed, reason), classes)| Notice::LinkFailed {
                node,
                classes,
                dialed,
                reason,
            })
            .collect();
        let back: Vec<NodeId> = self.owed.difference(&short).copied().collect();
        for node in back {
            self.owed.remove(&node);
            notices.push(Notice::LinkUp(node));
        }
        notices
    }
}

/// What was last said of whether each node is up, and of new connections to
/// it.
///
/// A node can be taken down while every link with it lives, because nobody can
/// connect to it any more. Its links have nothing to say then, and it leads
/// nothing from there on.
#[derive(Default)]
pub(crate) struct NodeLog {
    // The nodes that were up at the last look.
    up: BTreeSet<NodeId>,
    // Those of which it was said that they are down.
    down: BTreeSet<NodeId>,
    // Those of which it was said why new connections to them fail.
    refusing: BTreeMap<NodeId, Refusing>,
    // Whether they reached too few nodes at the last look.
    few: bool,
}

// What was last said of new connections to a node that fail.
struct Refusing {
    said_at: MonoTime,
    // Whether they did not fail at some look since.
    is_over: bool,
    // Whether it was said since that the node is up again, or that new
    // connections reach enough nodes again.
    is_told_over: bool,
}

// For how long that is not said once more, unless it was said to be over. New
// connections that fail and succeed by turns would have a line each time
// otherwise, for as long as it lasts.
const QUIET: Duration = Duration::from_secs(600);

impl NodeLog {
    /// What there is to say of the state in `view`, at node `me`. New
    /// connections run into `refused`, and `few` tells that they reach too few
    /// nodes to count against any.
    ///
    /// A node that is down at the first look is not said to be: that is no
    /// news, and its links tell of it.
    pub(crate) fn changes(
        &mut self,
        view: &RegistryView,
        me: NodeId,
        refused: &BTreeMap<NodeId, ProbeError>,
        few: bool,
        now: MonoTime,
    ) -> Vec<Notice> {
        let mut notices = Vec::new();
        let is_enough_again = std::mem::replace(&mut self.few, few) && !few;
        for (id, node) in view.nodes.iter() {
            let (node_id, is_own) = (*id, *id == me);
            let mut is_told_over = is_enough_again;
            if node.up {
                self.up.insert(node_id);
                if self.down.remove(id) {
                    notices.push(Notice::NodeUp { node_id, is_own });
                    is_told_over = true;
                }
            } else if self.up.remove(id) && !(is_own && node.stopped) {
                self.down.insert(node_id);
                let why = match node.stopped {
                    // Whoever still reports it does so because of that.
                    _ if node.state == NodeState::Blocked => Downtime::Blocked,
                    true => Downtime::Stopped,
                    false => Downtime::Suspected {
                        voters: node.suspected_by.keys().copied().collect(),
                        failed: (node.suspected_by.values())
                            .fold(Paths::NONE, |all, voter| all.union(voter.failed)),
                    },
                };
                notices.push(Notice::NodeDown {
                    node_id,
                    is_own,
                    why,
                });
            }
            // If more than new connections failed, its links tell of it.
            let mine = node.suspected_by.get(&me);
            let is_suspected = mine.is_some_and(|mine| mine.failed == Paths::FRESH_DIAL);
            let failing = refused.get(id);
            let failing = failing.filter(|_| is_suspected || (few && node.up));
            let is_due = match self.refusing.get_mut(id) {
                None => true,
                Some(last) => {
                    last.is_over |= failing.is_none();
                    last.is_told_over |= is_told_over;
                    let is_long_ago = now.saturating_since(last.said_at) >= QUIET;
                    last.is_over && (last.is_told_over || is_long_ago)
                }
            };
            if let Some(error) = failing.filter(|_| is_due) {
                let said = Refusing {
                    said_at: now,
                    is_over: false,
                    is_told_over: false,
                };
                self.refusing.insert(node_id, said);
                let reason = error.to_string();
                notices.push(Notice::Unreachable { node_id, reason });
            }
        }
        for known in [&mut self.up, &mut self.down] {
            known.retain(|id| view.nodes.contains_key(id));
        }
        self.refusing.retain(|id, _| view.nodes.contains_key(id));
        notices
    }
}

// What makes two failures the same for whoever reads the log. A dial
// that is refused and one that is cut off are one kind: the detail
// changes from attempt to attempt while the node is away.
fn kind_of(error: &HandshakeError) -> String {
    match error {
        HandshakeError::Transport(_) => "transport".to_owned(),
        other => other.to_string(),
    }
}

/// How every link with every other node of `view` stands now.
///
/// Which links are up is read from the transport in one piece, so that
/// part of the answer is one moment's: a link that went and another that
/// came cannot both count. What failed is read after, link by link. A
/// link that came up in between is neither up nor failing here, and is
/// up at the next look.
pub(crate) fn links(
    peer: &PeerHandle,
    view: &RegistryView,
    me: NodeId,
) -> BTreeMap<Link, LinkState> {
    let up: BTreeSet<(PeerId, LinkClass, bool)> = peer.links_up().into_iter().collect();
    let nodes = view
        .nodes
        .iter()
        .filter(|(node, known)| **node != me && !matches!(known.state, NodeState::Removed))
        .map(|(node, known)| PeerId {
            node: *node,
            boot: known.boot,
        });
    states(&up, nodes, |(node, class, dialed)| {
        peer.last_handshake_error_in(node, class, dialed)
    })
}

// How the links with `nodes` stand, given the links that are up and what
// last failed on each. Each node comes with the boot the view has for it,
// and only a link with that boot counts as up. While a node comes back,
// links with its old boot and links with its new one stand side by side
// for a while, and together they are not what either boot has.
fn states(
    up: &BTreeSet<(PeerId, LinkClass, bool)>,
    nodes: impl Iterator<Item = PeerId>,
    failed: impl Fn(Link) -> Option<HandshakeError>,
) -> BTreeMap<Link, LinkState> {
    let mut links = BTreeMap::new();
    for current in nodes {
        for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
            for dialed in [true, false] {
                let link = (current.node, class, dialed);
                let state = if up.contains(&(current, class, dialed)) {
                    LinkState::Up
                } else {
                    match failed(link) {
                        Some(error) => LinkState::Failing(error),
                        None => LinkState::Between,
                    }
                };
                links.insert(link, state);
            }
        }
    }
    links
}

/// Fits the transport to the node: the links for the host loop, and the
/// queues its events arrive on. Requests to join go to `desk`, and what
/// happens to a link is said as `said` has it. Must be called inside the
/// runtime that runs the loop.
pub(crate) fn fit(
    peer: PeerHandle,
    receivers: PeerReceivers,
    inbox: Inbox,
    desk: Desk,
    clock: SystemClock,
    said: Said,
    refused: Refused,
) -> (NodeLinks, LinkEvents) {
    let (control, control_events) = mpsc::channel(EVENTS);
    let (data, data_events) = mpsc::channel(EVENTS);
    let (bulk, bulk_events) = mpsc::channel(EVENTS);
    let pulse = Arc::new(Pulse::new(clock.now()));
    let direct = Direct {
        hand: {
            let inbox = inbox.clone();
            move |origin, message| inbox.deliver(origin, message)
        },
        pulse: Arc::clone(&pulse),
    };
    let links = NodeLinks {
        peer,
        inbox,
        answers: control.clone(),
        refused,
        pulse,
    };
    let voice = Arc::new(Voice { said });
    for (from, to, ahead) in [
        (receivers.control, control, CONTROL_AHEAD),
        (receivers.data, data, AHEAD),
        (receivers.bulk, bulk, AHEAD),
    ] {
        let (desk, voice, direct) = (desk.clone(), Arc::clone(&voice), direct.clone());
        tokio::spawn(pump(
            from,
            Ahead::new(to, ahead),
            clock,
            desk,
            voice,
            direct,
        ));
    }
    let events = LinkEvents {
        control: control_events,
        data: data_events,
        bulk: bulk_events,
    };
    (links, events)
}

// What a link that failed says about this node. What this node says when it
// turns another one away looks much the same.
fn refusal(dialed: bool, error: &HandshakeError) -> Option<LinkEvent> {
    match error {
        // The transport has checked who says so.
        HandshakeError::Rejected(HandshakeReject::NodeRemoved { .. }) if dialed => {
            Some(LinkEvent::Removed)
        }
        HandshakeError::Rejected(HandshakeReject::NodeBlocked) if dialed => {
            Some(LinkEvent::Blocked)
        }
        _ => None,
    }
}

// The way to the registry that does not lead through the host loop.
#[derive(Clone)]
struct Direct<F> {
    hand: F,
    pulse: Arc<Pulse>,
}

impl<F: Fn(Origin, RegistryMessage)> Direct<F> {
    // Hands `message` over, or gives it back if it is for the loop. While that
    // hangs, what is for the registry is lost, as it may be on any link.
    fn take(&self, now: MonoTime, origin: Origin, message: PeerMessage) -> Option<PeerMessage> {
        match message {
            PeerMessage::Registry(message) => {
                if self.pulse.is_alive(now) {
                    (self.hand)(origin, message);
                }
                None
            }
            message => Some(message),
        }
    }
}

// Whether `message` may come on a link of `class` at all. The loop knows better
// and looks again. But so many may wait for it on a control link that none of
// them can be one that carries records.
fn may_come_on(class: LinkClass, message: &PeerMessage) -> bool {
    class != LinkClass::Control
        || match message {
            PeerMessage::Request(request) => request.class() == class,
            PeerMessage::Reply(Reply::Range(answer)) => !matches!(
                answer.result,
                Ok(RangeDone::Page(_) | RangeDone::Counted(_))
            ),
            PeerMessage::Reply(Reply::Store { .. } | Reply::Durable { .. })
            | PeerMessage::Forward(_)
            | PeerMessage::Forwarded(_)
            | PeerMessage::AskCommit(_)
            | PeerMessage::Commits(_) => false,
            PeerMessage::Reply(_) | PeerMessage::Registry(_) => true,
        }
}

// For how many events `event` counts while it waits.
fn size(event: &LinkEvent) -> usize {
    let ranges = match event {
        LinkEvent::Message(_, PeerMessage::Reply(Reply::Sealed(answer)), _) => answer
            .tail
            .as_ref()
            .map_or(0, |tail| tail.beyond.len() + tail.unavailable.len()),
        LinkEvent::Message(_, PeerMessage::Reply(Reply::Range(answer)), _) => {
            match &answer.result {
                Ok(RangeDone::Verified(receipt)) => receipt.ranges.len(),
                _ => 0,
            }
        }
        _ => 0,
    };
    1 + ranges / RANGES
}

// The queue to the host loop, and what waits for room in it.
struct Ahead {
    to: mpsc::Sender<LinkEvent>,
    waiting: VecDeque<LinkEvent>,
    size: usize,
    most: usize,
}

impl Ahead {
    fn new(to: mpsc::Sender<LinkEvent>, most: usize) -> Self {
        Self {
            to,
            waiting: VecDeque::new(),
            size: 0,
            most,
        }
    }

    // The next event, while what came before moves on. `None` once either end
    // is gone. The loop may end while the transport is idle: without a look at
    // that end, the task would wait on the transport for good and keep it and
    // the last view alive.
    async fn next(&mut self, from: &mut mpsc::Receiver<PeerEvent>) -> Option<PeerEvent> {
        loop {
            tokio::select! {
                room = self.to.reserve(), if !self.waiting.is_empty() => {
                    let room = room.ok()?;
                    if let Some(event) = self.waiting.pop_front() {
                        self.size -= size(&event);
                        room.send(event);
                    }
                }
                event = from.recv(), if self.size < self.most => return event,
                () = self.to.closed() => return None,
            }
        }
    }

    fn push(&mut self, event: LinkEvent) {
        self.size += size(&event);
        self.waiting.push_back(event);
    }

    // Hands over what still waits.
    async fn finish(self) {
        for event in self.waiting {
            if self.to.send(event).await.is_err() {
                return;
            }
        }
    }
}

// Carries the events of one class to the host loop until either end is
// gone. A request to join never reaches the loop: it is answered from
// here. Neither does what another registry says.
async fn pump(
    mut from: mpsc::Receiver<PeerEvent>,
    mut to: Ahead,
    clock: SystemClock,
    desk: Desk,
    voice: Arc<Voice>,
    direct: Direct<impl Fn(Origin, RegistryMessage)>,
) {
    while let Some(event) = to.next(&mut from).await {
        let event = match event {
            PeerEvent::Up { origin } => {
                voice.link(origin, true);
                LinkEvent::Up(origin)
            }
            PeerEvent::Down { origin, .. } => {
                voice.link(origin, false);
                LinkEvent::Down(origin)
            }
            // The transport says when the message arrived. On the node's
            // clock that is now, less what has passed since: the time
            // in the transport's queue counts as time waited, like the
            // time in the queue to the loop.
            PeerEvent::Message {
                origin,
                message,
                arrived,
            } => {
                let now = clock.now();
                let Some(message) = direct.take(now, origin, message) else {
                    continue;
                };
                if !may_come_on(origin.class, &message) {
                    continue;
                }
                let waited = u64::try_from(arrived.elapsed().as_nanos()).unwrap_or(u64::MAX);
                let at = MonoTime::from_nanos(now.as_nanos().saturating_sub(waited));
                LinkEvent::Message(origin, message, at)
            }
            PeerEvent::Join { link, key, request } => {
                desk.take(link, key, request);
                continue;
            }
            // A link that did not come up is dialed again by the
            // transport. The loop has nothing to do about it unless it says
            // something about this node, and what the transport last ran into
            // is read from it where the node's log is written.
            PeerEvent::HandshakeFailed { dialed, error, .. } => match refusal(dialed, &error) {
                Some(event) => event,
                None => continue,
            },
        };
        to.push(event);
    }
    to.finish().await;
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use autobus_core::id::{
        ClientKey, Epoch, EpochKey, GenerationId, Offset, ReplicaId, ShardId, Slot,
    };
    use autobus_core::peer::AskCommit;
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{Bootstrap, RepairReceipt, Settings, Suspicion};
    use autobus_core::store::{ReadItems, ReadPage};
    use autobus_core::wire::RangeCall;
    use autobus_registry::{ScriptedRegistry, TestNode};

    use super::*;
    use LinkClass::{Bulk, Control, Data};

    // Nodes 1 to 5, of which the first three vote.
    fn three_of_five() -> Arc<RegistryView> {
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([2; 16]),
            generation: GenerationId([1; 16]),
            cluster_version: 1,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: Settings::default().dedup_window_ms,
            settings: Settings::default(),
            node_key: NodeKey([1; 32]),
            url: "wss://node-1.test".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ClientKey([3; 32]),
        };
        let other = TestNode {
            roles: Roles::ALL,
            weight: 1,
            zone: None,
        };
        let registry = ScriptedRegistry::new(bootstrap, vec![other.clone(); 2], vec![other; 2]);
        registry.expect("a cluster").view()
    }

    // `view`, in which `voters` say that `failed` of node 4.
    fn suspected(view: &RegistryView, voters: &[u64], failed: Paths) -> RegistryView {
        let mut view = view.clone();
        let nodes = Arc::make_mut(&mut view.nodes);
        let node = nodes.get_mut(&NodeId(4)).expect("node 4");
        let reports = voters.iter().map(|voter| {
            let reporter = Incarnation {
                generation: GenerationId([1; 16]),
                node: NodeId(*voter),
                boot_slot: Slot(3),
            };
            let seq = 1;
            (
                NodeId(*voter),
                Suspicion {
                    reporter,
                    seq,
                    failed,
                },
            )
        });
        node.suspected_by = reports.collect();
        node.up = voters.len() < 2;
        view
    }

    #[test]
    fn a_node_is_said_to_be_down_and_why_although_its_links_live() {
        let up = suspected(&three_of_five(), &[], Paths::NONE);
        let expired = ProbeError::Transport("certificate expired".to_owned());
        let refused = BTreeMap::from([(NodeId(4), expired.clone())]);
        let node_id = NodeId(4);
        let unreachable = Notice::Unreachable {
            node_id,
            reason: expired.to_string(),
        };
        let down = |voters: &[u64], failed, is_own| Notice::NodeDown {
            node_id,
            is_own,
            why: Downtime::Suspected {
                voters: voters.iter().copied().map(NodeId).collect(),
                failed,
            },
        };
        let (none, dials) = (BTreeMap::new(), Paths::FRESH_DIAL);
        let start = MonoTime::from_millis(5_000);
        let mut log = NodeLog::default();
        assert!(log.changes(&up, NodeId(1), &none, false, start).is_empty());
        // One failure says nothing yet: it dials again at once.
        assert!(
            log.changes(&up, NodeId(1), &refused, false, start)
                .is_empty()
        );
        let one = suspected(&up, &[1], dials);
        assert_eq!(
            log.changes(&one, NodeId(1), &refused, false, start),
            std::slice::from_ref(&unreachable)
        );
        let two = suspected(&up, &[1, 3], dials);
        assert_eq!(
            log.changes(&two, NodeId(1), &refused, false, start),
            [down(&[1, 3], dials, false)]
        );
        assert!(
            log.changes(&two, NodeId(1), &refused, false, start)
                .is_empty()
        );
        let back = Notice::NodeUp {
            node_id,
            is_own: false,
        };
        assert_eq!(log.changes(&up, NodeId(1), &none, false, start), [back]);
        // It says so again when it happens again.
        let mut said = |at, view, refused| log.changes(view, NodeId(1), refused, false, at);
        let later = |secs| start + Duration::from_secs(secs);
        assert_eq!(said(later(1), &two, &refused).len(), 2);
        // New connections that fail and succeed by turns are not worth a line
        // each time.
        for secs in 2..601 {
            let refused = if secs % 2 == 0 { &none } else { &refused };
            assert!(said(later(secs), &two, refused).is_empty());
        }
        let again = std::slice::from_ref(&unreachable);
        assert_eq!(said(later(601), &two, &refused), again);
        // While they always fail, once is enough.
        for secs in [602, 1_300, 9_000] {
            assert!(said(later(secs), &two, &refused).is_empty());
        }

        // The node itself has no other way to learn of it.
        let mut log = NodeLog::default();
        assert!(log.changes(&up, node_id, &none, false, start).is_empty());
        assert_eq!(
            log.changes(&two, node_id, &none, false, start),
            [down(&[1, 3], dials, true)]
        );

        // One that is gone altogether: its links say what they ran into.
        let gone = Paths::HEARTBEAT.union(Paths::PROBE).union(dials);
        let gone = suspected(&up, &[1, 2], gone);
        let mut log = NodeLog::default();
        log.changes(&up, NodeId(1), &none, false, start);
        let said = log.changes(&gone, NodeId(1), &refused, false, start);
        assert!(matches!(&said[..], [Notice::NodeDown { .. }]), "{said:?}");
        // It was down before this node looked for the first time.
        let mut log = NodeLog::default();
        assert!(
            log.changes(&gone, NodeId(1), &none, false, start)
                .is_empty()
        );

        // They reach too few, and nobody is down for it.
        let mut log = NodeLog::default();
        assert!(
            log.changes(&up, NodeId(1), &refused, false, start)
                .is_empty()
        );
        assert_eq!(
            log.changes(&up, NodeId(1), &refused, true, start),
            std::slice::from_ref(&unreachable)
        );
        assert!(
            log.changes(&up, NodeId(1), &refused, true, start)
                .is_empty()
        );
        for refused in [&none, &refused, &none, &refused] {
            assert!(log.changes(&up, NodeId(1), refused, true, start).is_empty());
        }
        // Whoever runs the node has heard that they reach enough of them again.
        assert!(log.changes(&up, NodeId(1), &none, false, start).is_empty());
        assert_eq!(
            log.changes(&up, NodeId(1), &refused, true, start),
            std::slice::from_ref(&unreachable)
        );
        // The node is up again by that alone, and that is no news of them.
        let mut log = NodeLog::default();
        log.changes(&up, NodeId(1), &none, false, start);
        assert_eq!(
            log.changes(&two, NodeId(1), &refused, false, start).len(),
            2
        );
        assert_eq!(
            log.changes(&up, NodeId(1), &refused, true, start),
            [Notice::NodeUp {
                node_id,
                is_own: false
            }]
        );
    }

    #[test]
    fn a_node_that_stops_in_order_or_is_blocked_is_said_to_have_been() {
        let start = MonoTime::from_millis(5_000);
        let up = suspected(&three_of_five(), &[], Paths::NONE);
        let mut stopped = up.clone();
        let nodes = Arc::make_mut(&mut stopped.nodes);
        let node = nodes.get_mut(&NodeId(4)).expect("node 4");
        (node.up, node.stopped) = (false, true);
        let (mut log, none) = (NodeLog::default(), BTreeMap::new());
        log.changes(&up, NodeId(1), &none, false, start);
        let why = Downtime::Stopped;
        assert_eq!(
            log.changes(&stopped, NodeId(1), &none, false, start),
            [Notice::NodeDown {
                node_id: NodeId(4),
                is_own: false,
                why
            }]
        );
        // Somebody blocked it, whatever the voters make of it.
        let mut blocked = suspected(&up, &[1, 3], Paths::FRESH_DIAL);
        let nodes = Arc::make_mut(&mut blocked.nodes);
        nodes.get_mut(&NodeId(4)).expect("node 4").state = NodeState::Blocked;
        for me in [NodeId(1), NodeId(4)] {
            let mut log = NodeLog::default();
            log.changes(&up, me, &none, false, start);
            assert_eq!(
                log.changes(&blocked, me, &none, false, start),
                [Notice::NodeDown {
                    node_id: NodeId(4),
                    is_own: me == NodeId(4),
                    why: Downtime::Blocked,
                }]
            );
        }
        // Whoever stopped it knows.
        let mut log = NodeLog::default();
        log.changes(&up, NodeId(4), &none, false, start);
        assert!(
            log.changes(&stopped, NodeId(4), &none, false, start)
                .is_empty()
        );
    }

    #[test]
    fn the_registry_is_answered_once_control_links_lead_to_a_majority_and_back() {
        let view = three_of_five();
        let peer = |node, boot| PeerId {
            node: NodeId(node),
            boot: Some(Slot(boot)),
        };
        let both = |node| {
            let peer = peer(node, 5);
            [(peer, Control, true), (peer, Control, false)]
        };
        let is_answered = |me, up: &[_]| is_answered(up, &view, NodeId(me));
        // A voter needs one other, and a node that does not vote needs two.
        assert!(is_answered(1, &both(2)));
        assert!(!is_answered(4, &both(2)));
        assert!(is_answered(4, &[both(2), both(3)].concat()));
        // Those that do not vote know nothing of a decision.
        assert!(!is_answered(4, &both(5)));
        assert!(!is_answered(1, &[both(4), both(5)].concat()));
        let [to, from] = both(2);
        for up in [
            vec![],
            vec![to],
            vec![from],
            // Another class does not carry the answer, and another process of
            // the node does not have it.
            vec![to, (peer(2, 5), Bulk, false)],
            vec![to, (peer(2, 4), Control, false)],
        ] {
            assert!(!is_answered(1, &up), "{up:?}");
        }
    }

    #[test]
    fn a_token_that_admits_nobody_makes_a_seed_call_nobody() {
        let good = TokenView {
            by: autobus_core::id::ClientKey([1; 32]),
            secret_sha256: [2; 32],
            expires_ms: 1_000,
            uses_left: 1,
            roles: Roles::STORAGE,
        };
        assert!(admits(&good, &[2; 32], Roles::STORAGE));
        assert!(!admits(&good, &[3; 32], Roles::STORAGE), "another secret");
        assert!(!admits(&good, &[2; 32], Roles::ALL), "more than it allows");
        let used = TokenView {
            uses_left: 0,
            ..good
        };
        assert!(!admits(&used, &[2; 32], Roles::STORAGE), "used or revoked");
    }

    #[test]
    fn a_seed_that_is_being_drained_knows_why_its_word_does_not_count() {
        let mut view = RegistryView::clone(&three_of_five());
        let not_ready = |node| Rejected::NotReady { node: NodeId(node) };
        let refused = SeedFault::Refused;
        assert_eq!(seed_fault(not_ready(4), Some(&view)), refused(not_ready(4)));
        let nodes = Arc::make_mut(&mut view.nodes);
        nodes.get_mut(&NodeId(4)).expect("node 4").state = NodeState::Draining;
        let draining = SeedFault::Draining { node: NodeId(4) };
        assert_eq!(seed_fault(not_ready(4), Some(&view)), draining);
        // Neither another node nor another refusal has to do with it.
        for why in [not_ready(3), Rejected::Invalid] {
            assert_eq!(seed_fault(why.clone(), Some(&view)), refused(why));
        }
        assert_eq!(seed_fault(not_ready(4), None), refused(not_ready(4)));
    }

    #[test]
    fn a_seed_says_each_reason_once_however_often_it_is_asked() {
        // How many lines there are when `node` asks at second `at`.
        let ask = |log: &mut FaultLog, node, why: SeedFault, at: u64, is_heard: bool| {
            let said = RefCell::new(0);
            let at = MonoTime::from_nanos(at * 1_000_000_000);
            log.tell(Asker::Known(NodeId(node)), why, at, |_| {
                *said.borrow_mut() += u32::from(is_heard);
                is_heard
            });
            said.into_inner()
        };
        let mut log = FaultLog::default();
        let draining = || SeedFault::Draining { node: NodeId(1) };
        // What nobody took is not said yet.
        assert_eq!(ask(&mut log, 7, draining(), 0, false), 0);
        assert_eq!(ask(&mut log, 7, draining(), 1, true), 1);
        // For longer than a reason stays quiet, and whoever asks.
        for at in 2..2_000 {
            assert_eq!(ask(&mut log, at, draining(), at, true), 0, "{at}");
        }
        // Another reason is news, and the same with another number is not.
        let later = |registry_ms| SeedFault::Refused(Rejected::RetryAfter { registry_ms });
        let invalid = SeedFault::Refused(Rejected::Invalid);
        assert_eq!(ask(&mut log, 7, invalid, 2_000, true), 1);
        assert_eq!(ask(&mut log, 7, later(5), 2_000, true), 1);
        assert_eq!(ask(&mut log, 7, later(6), 2_001, true), 0);
        // After a while without it, it is.
        let quiet = QUIET.as_secs();
        let last = 1_999 + quiet - 1;
        assert_eq!(ask(&mut log, 7, draining(), last, true), 0);
        assert_eq!(ask(&mut log, 7, draining(), last + quiet, true), 1);
        // Also as soon as a node came in.
        assert_eq!(ask(&mut log, 7, draining(), last + quiet, true), 0);
        log.clear();
        assert_eq!(ask(&mut log, 7, draining(), last + quiet, true), 1);
    }

    #[test]
    fn a_node_goes_only_by_the_refusal_of_one_that_it_dialed() {
        let removed = || HandshakeReject::NodeRemoved {
            slot: Slot(412),
            signature: [0; 64],
        };
        let blocked = || HandshakeReject::NodeBlocked;
        let said = |reject| refusal(true, &HandshakeError::Rejected(reject));
        assert!(matches!(said(removed()), Some(LinkEvent::Removed)));
        assert!(matches!(said(blocked()), Some(LinkEvent::Blocked)));
        assert!(said(HandshakeReject::BootBanned).is_none());
        assert!(refusal(true, &refused()).is_none());
        // What this node says itself about another one.
        for reject in [removed, blocked] {
            assert!(refusal(false, &HandshakeError::Rejected(reject())).is_none());
            assert!(refusal(false, &HandshakeError::LocalReject(reject())).is_none());
            assert!(refusal(true, &HandshakeError::LocalReject(reject())).is_none());
        }
    }

    fn refused() -> HandshakeError {
        HandshakeError::Transport("connection refused".to_owned())
    }

    // Every link with each of `nodes`, up.
    fn all_up(nodes: &[u64]) -> BTreeMap<Link, LinkState> {
        let mut links = BTreeMap::new();
        for node in nodes {
            for class in [Control, Data, Bulk] {
                for dialed in [true, false] {
                    links.insert((NodeId(*node), class, dialed), LinkState::Up);
                }
            }
        }
        links
    }

    // Node 3 is gone: nothing comes from it, and every dial is refused.
    fn third_gone() -> BTreeMap<Link, LinkState> {
        let mut links = all_up(&[2, 3]);
        for class in [Control, Data, Bulk] {
            links.insert((NodeId(3), class, true), LinkState::Failing(refused()));
            links.insert((NodeId(3), class, false), LinkState::Between);
        }
        links
    }

    // What a link takes of an answer when it refuses pages for `reason`.
    fn taken(message: PeerMessage, reason: &PeerSendError) -> Vec<PeerMessage> {
        let taken = RefCell::new(Vec::new());
        let left = send_back(message, |message| {
            if let PeerMessage::Reply(Reply::Range(reply)) = &message
                && let Ok(RangeDone::Page(_)) = reply.result
            {
                return Err(*reason);
            }
            taken.borrow_mut().push(message);
            Ok(())
        });
        assert_eq!(left, None);
        taken.into_inner()
    }

    fn answer(result: Result<RangeDone, RangeError>) -> PeerMessage {
        let offset = |at| Offset::new(at).expect("offset");
        let generation = GenerationId([1; 16]);
        let call = RangeCall {
            id: 7,
            to: Incarnation {
                generation,
                node: NodeId(1),
                boot_slot: Slot(3),
            },
            key: EpochKey {
                generation,
                shard: ShardId(0),
                epoch: Epoch::FIRST,
            },
            required_slot: Slot(9),
            decision: None,
            range: OffsetRange::new(offset(1), offset(100_000)).expect("range"),
            timeout_ms: 60_000,
        };
        PeerMessage::Reply(Reply::Range(Box::new(RangeReply { call, result })))
    }

    fn page() -> PeerMessage {
        answer(Ok(RangeDone::Page(ReadPage {
            items: ReadItems::Records(Vec::new()),
            scanned_through: Offset::new(1_000).expect("offset"),
        })))
    }

    const FULL: PeerSendError = PeerSendError::Full {
        class: Bulk,
        queued_bytes: 8 << 20,
    };

    #[test]
    fn a_probe_ends_well_before_the_voter_gives_up_on_it() {
        let wait = |patience| probe_wait(Duration::from_millis(patience));
        assert_eq!(wait(60_000), PROBE_WAIT);
        assert_eq!(wait(5_000), Duration::from_millis(2_500));
        assert_eq!(wait(1_000), Duration::from_millis(500));
    }

    #[test]
    fn who_waits_for_a_page_hears_that_the_queue_had_no_room_for_it() {
        assert_eq!(taken(page(), &FULL), [answer(Err(RangeError::Busy))]);
        // Nothing more is said on a connection that is gone.
        assert!(taken(page(), &PeerSendError::Disconnected).is_empty());
        // Any other answer is sent as it is, once.
        let late = answer(Err(RangeError::OutOfTime));
        assert_eq!(taken(late.clone(), &FULL), [late]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_that_finds_no_room_either_is_sent_when_there_is_some() {
        let busy = answer(Err(RangeError::Busy));
        assert_eq!(send_back(page(), |_| Err(FULL)), Some(busy.clone()));
        for end in [Ok(()), Err(PeerSendError::Disconnected)] {
            let tried = RefCell::new(Vec::new());
            send_later(busy.clone(), |message| {
                tried.borrow_mut().push(message);
                if tried.borrow().len() < 3 {
                    return Err(FULL);
                }
                end
            })
            .await;
            assert_eq!(tried.into_inner(), vec![busy.clone(); 3]);
        }
    }

    fn from_two() -> Origin {
        Origin {
            peer: PeerId {
                node: NodeId(2),
                boot: None,
            },
            class: Control,
            dialed: false,
            link: 7,
        }
    }

    #[test]
    fn registries_talk_past_a_loop_that_is_busy_but_not_past_one_that_hangs() {
        let handed = RefCell::new(0);
        let at = MonoTime::from_millis;
        let pulse = Arc::new(Pulse::new(at(4_000)));
        let direct = Direct {
            hand: |_, _| *handed.borrow_mut() += 1,
            pulse: Arc::clone(&pulse),
        };
        let said = PeerMessage::Registry(RegistryMessage::Rebound {
            replica: ReplicaId(3),
        });
        // Before the first round begins, too.
        for (now, count) in [(13_999, 1), (14_000, 1)] {
            assert_eq!(direct.take(at(now), from_two(), said.clone()), None);
            assert_eq!(*handed.borrow(), count);
        }
        pulse.beat(at(15_000));
        for (now, count) in [(14_000, 2), (15_000, 3), (24_999, 4), (25_000, 4)] {
            assert_eq!(direct.take(at(now), from_two(), said.clone()), None);
            assert_eq!(*handed.borrow(), count);
        }
        // What is for the loop goes there in any case.
        let other = answer(Err(RangeError::Busy));
        assert_eq!(
            direct.take(at(15_000), from_two(), other.clone()),
            Some(other)
        );
        assert_eq!(*handed.borrow(), 4);
    }

    #[test]
    fn nothing_with_records_waits_on_a_control_link() {
        let ask = AskCommit {
            id: 1,
            key: EpochKey {
                generation: GenerationId([1; 16]),
                shard: ShardId(0),
                epoch: Epoch::FIRST,
            },
        };
        for (message, on_control) in [
            (page(), false),
            (PeerMessage::AskCommit(ask), false),
            (answer(Err(RangeError::Busy)), true),
        ] {
            assert_eq!(may_come_on(Control, &message), on_control);
            for class in [Data, Bulk] {
                assert!(may_come_on(class, &message));
            }
        }
    }

    #[tokio::test]
    async fn what_comes_after_the_loops_queue_is_full_is_still_taken_in() {
        let event = |link| {
            let origin = Origin { link, ..from_two() };
            (PeerEvent::Up { origin }, LinkEvent::Up(origin))
        };
        let (given, mut from) = mpsc::channel(8);
        let (to, mut taken) = mpsc::channel(1);
        let mut ahead = Ahead::new(to, 3);
        for link in 1..=5 {
            assert!(given.try_send(event(link).0).is_ok());
        }
        // One finds room in the queue, and three wait.
        for link in 1..=4 {
            assert!(ahead.next(&mut from).await.is_some());
            ahead.push(event(link).1);
        }
        let wait = Duration::from_millis(20);
        let more = tokio::time::timeout(wait, ahead.next(&mut from)).await;
        assert!(more.is_err(), "it takes in what it has no room for");
        // They move on in their order, and make room.
        assert_eq!(taken.recv().await, Some(event(1).1));
        assert!(ahead.next(&mut from).await.is_some());
        ahead.push(event(5).1);
        drop(given);
        let (last, ()) = tokio::join!(ahead.next(&mut from), async {
            assert_eq!(taken.recv().await, Some(event(2).1));
        });
        assert!(last.is_none());
        let rest = async {
            let mut rest = Vec::new();
            while let Some(event) = taken.recv().await {
                rest.push(event);
            }
            rest
        };
        let ((), rest) = tokio::join!(ahead.finish(), rest);
        assert_eq!(rest, [event(3).1, event(4).1, event(5).1]);
    }

    #[tokio::test]
    async fn an_event_with_a_long_list_takes_the_room_of_several() {
        let at = |offset| Offset::new(offset).expect("offset");
        let held = |ranges: u64| {
            let ranges = (1..=ranges).map(|it| OffsetRange::new(at(it * 2), at(it * 2)));
            let receipt = RepairReceipt {
                key: EpochKey {
                    generation: GenerationId([1; 16]),
                    shard: ShardId(0),
                    epoch: Epoch::FIRST,
                },
                holder: Incarnation {
                    generation: GenerationId([1; 16]),
                    node: NodeId(2),
                    boot_slot: Slot(3),
                },
                decided_at: Slot(9),
                ranges: ranges.map(|range| range.expect("range")).collect(),
            };
            let message = answer(Ok(RangeDone::Verified(receipt)));
            LinkEvent::Message(from_two(), message, MonoTime::ZERO)
        };
        let sizes = [0, 15, 16, 47, 48].map(|ranges| size(&held(ranges)));
        assert_eq!(sizes, [1, 1, 2, 3, 4]);
        let (given, mut from) = mpsc::channel(8);
        let (to, mut taken) = mpsc::channel(1);
        let mut ahead = Ahead::new(to, 4);
        for _ in 0..3 {
            let origin = from_two();
            assert!(given.try_send(PeerEvent::Up { origin }).is_ok());
        }
        // The first one goes to the loop at once, and the second fills it up.
        ahead.push(LinkEvent::Removed);
        assert!(ahead.next(&mut from).await.is_some());
        ahead.push(held(48));
        let wait = Duration::from_millis(20);
        while let Ok(more) = tokio::time::timeout(wait, ahead.next(&mut from)).await {
            assert!(more.is_some() && ahead.size < 4, "{}", ahead.size);
        }
        assert_eq!(ahead.size, 4);
        assert_eq!(taken.recv().await, Some(LinkEvent::Removed));
        let more = tokio::time::timeout(wait, ahead.next(&mut from)).await;
        assert!(matches!(more, Ok(Some(_))), "{more:?}");
        assert_eq!(ahead.size, 0);
    }

    #[tokio::test]
    async fn nothing_is_taken_in_for_a_loop_that_is_gone() {
        let (_given, mut from) = mpsc::channel(8);
        let (to, taken) = mpsc::channel(1);
        let mut ahead = Ahead::new(to, 3);
        drop(taken);
        assert!(ahead.next(&mut from).await.is_none());
    }

    #[test]
    fn a_node_that_cannot_be_reached_is_named_once_until_something_changes() {
        let mut log = LinkLog::default();
        // Links that are up, or that are being made, are nothing to say.
        let mut links = all_up(&[2, 3]);
        links.insert((NodeId(2), Data, false), LinkState::Between);
        assert!(log.changes(&links).is_empty());
        // All three dials to node 3 are refused: one line.
        let mut links = third_gone();
        let expected = Notice::LinkFailed {
            node: NodeId(3),
            classes: vec![Control, Data, Bulk],
            dialed: true,
            reason: refused().to_string(),
        };
        assert_eq!(log.changes(&links), [expected]);
        // The transport dials again and again and runs into the same,
        // or into another detail of the same kind: nothing is said.
        assert!(log.changes(&links).is_empty());
        let reset = HandshakeError::Transport("connection reset".to_owned());
        links.insert((NodeId(3), Control, true), LinkState::Failing(reset));
        assert!(log.changes(&links).is_empty());
        // Another kind is news, and so is the other direction.
        links.insert(
            (NodeId(3), Data, true),
            LinkState::Failing(HandshakeError::Timeout),
        );
        links.insert((NodeId(3), Bulk, false), LinkState::Failing(refused()));
        let said = log.changes(&links);
        let timeout = Notice::LinkFailed {
            node: NodeId(3),
            classes: vec![Data],
            dialed: true,
            reason: HandshakeError::Timeout.to_string(),
        };
        let incoming = Notice::LinkFailed {
            node: NodeId(3),
            classes: vec![Bulk],
            dialed: false,
            reason: refused().to_string(),
        };
        assert_eq!(said, [incoming, timeout]);
        assert!(log.changes(&links).is_empty());
    }

    #[test]
    fn failures_in_other_words_are_not_said_as_one() {
        // A dial that is refused and one that is reset are one kind,
        // which keeps the log quiet while a node is away. When both are
        // news, each is said with its own words.
        let mut log = LinkLog::default();
        let mut links = all_up(&[2]);
        let reset = HandshakeError::Transport("connection reset".to_owned());
        links.insert((NodeId(2), Control, true), LinkState::Failing(refused()));
        links.insert((NodeId(2), Data, true), LinkState::Failing(reset.clone()));
        let said = log.changes(&links);
        let line = |class, error: &HandshakeError| Notice::LinkFailed {
            node: NodeId(2),
            classes: vec![class],
            dialed: true,
            reason: error.to_string(),
        };
        assert_eq!(said, [line(Control, &refused()), line(Data, &reset)]);
    }

    #[test]
    fn a_node_is_linked_again_only_when_every_link_with_it_is_up() {
        let mut log = LinkLog::default();
        assert_eq!(log.changes(&third_gone()).len(), 1);
        // A handshake succeeds for each dial, and the transport forgets
        // what failed. The control link is gone again before this look,
        // and nothing has come from the node yet: no link fails, and the
        // node is not linked.
        let mut links = all_up(&[2, 3]);
        links.insert((NodeId(3), Control, true), LinkState::Between);
        for class in [Control, Data, Bulk] {
            links.insert((NodeId(3), class, false), LinkState::Between);
        }
        assert!(log.changes(&links).is_empty());
        // The next dial is refused like the ones before it: that was
        // said.
        links.insert((NodeId(3), Control, true), LinkState::Failing(refused()));
        assert!(log.changes(&links).is_empty());
        // All but one are up.
        let mut links = all_up(&[2, 3]);
        links.insert((NodeId(3), Bulk, false), LinkState::Between);
        assert!(log.changes(&links).is_empty());
        // All are: said once.
        let links = all_up(&[2, 3]);
        assert_eq!(log.changes(&links), [Notice::LinkUp(NodeId(3))]);
        assert!(log.changes(&links).is_empty());
        // What fails after that is said anew.
        assert_eq!(log.changes(&third_gone()).len(), 1);
    }

    #[test]
    fn a_node_that_left_the_cluster_is_forgotten_without_a_word() {
        let mut log = LinkLog::default();
        assert_eq!(log.changes(&third_gone()).len(), 1);
        // It is removed: nothing is linked again, and nothing fails.
        assert!(log.changes(&all_up(&[2])).is_empty());
        // A node of that number that is seen again starts anew.
        assert!(log.changes(&all_up(&[2, 3])).is_empty());
        assert_eq!(log.changes(&third_gone()).len(), 1);
    }

    #[test]
    fn what_was_missed_while_nobody_looked_is_said_at_the_next_look() {
        // The log is written from the state of the links, not from what
        // happened to them: a failure that is still there is said however
        // late the look comes, and one that came and went between two
        // looks leaves nothing to say.
        let mut log = LinkLog::default();
        assert!(log.changes(&all_up(&[2, 3])).is_empty());
        assert_eq!(log.changes(&third_gone()).len(), 1);
        let mut links = all_up(&[2, 3]);
        links.insert(
            (NodeId(2), Data, true),
            LinkState::Failing(HandshakeError::Timeout),
        );
        let said = log.changes(&links);
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said.contains(&Notice::LinkUp(NodeId(3))), "{said:?}");
    }

    #[test]
    fn links_with_two_boots_of_a_node_do_not_make_it_linked() {
        use autobus_core::id::Slot;
        let boot = |boot| PeerId {
            node: NodeId(2),
            boot,
        };
        let (old, new) = (boot(Some(Slot(5))), boot(Some(Slot(11))));
        let all = |peer| -> BTreeSet<(PeerId, LinkClass, bool)> {
            [Control, Data, Bulk]
                .into_iter()
                .flat_map(|class| [true, false].map(|dialed| (peer, class, dialed)))
                .collect()
        };
        // Five links with the boot the view has. Nothing comes in on
        // bulk, and the last handshake there failed.
        let mut five = all(old);
        five.remove(&(old, Bulk, false));
        let failed = |link: Link| (link == (NodeId(2), Bulk, false)).then(refused);
        let mut log = LinkLog::default();
        assert_eq!(
            log.changes(&states(&five, [old].into_iter(), failed)).len(),
            1
        );
        // The node starts again. The end of its old links is not noticed
        // yet, and the new process dials in on bulk, first without a
        // boot and then with its new one. Six directions are up, and
        // neither boot has six.
        for late in [boot(None), new] {
            let mut six = five.clone();
            six.insert((late, Bulk, false));
            assert_eq!(six.len(), 6);
            let links = states(&six, [old].into_iter(), |_| None);
            assert_eq!(links[&(NodeId(2), Bulk, false)], LinkState::Between);
            assert!(log.changes(&links).is_empty());
        }
        // The view has the new boot. One link is with it.
        let mut six = five.clone();
        six.insert((new, Bulk, false));
        let links = states(&six, [new].into_iter(), |_| None);
        let up = links.values().filter(|state| **state == LinkState::Up);
        assert_eq!(up.count(), 1);
        assert!(log.changes(&links).is_empty());
        // All six are.
        let links = states(&all(new), [new].into_iter(), |_| None);
        assert_eq!(log.changes(&links), [Notice::LinkUp(NodeId(2))]);
    }
}
