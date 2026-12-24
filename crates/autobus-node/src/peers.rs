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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use autobus_core::id::{ClusterId, NodeId, NodeKey};
use autobus_core::ingress::Backend;
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{Applied, Genesis, NodeState, RegistryView, Rejected};
use autobus_core::time::MonoTime;
use autobus_core::wire::{JoinAnswer, JoinRefusal, JoinRequest, RegistryMessage};
use autobus_nats::peer::{HandshakeError, PeerEvent, PeerHandle, PeerReceivers};
use autobus_registry::{Inbox, Outbox, token_hash};
use tokio::sync::{Semaphore, mpsc};

use crate::core::Probe;
use crate::daemon::Notice;
use crate::host::{Handle, LinkEvent, LinkEvents, Links, SystemClock};

/// How long a probe of another node's address may take. A voter holds a
/// boot back for the answer, so it is short.
const PROBE_WAIT: Duration = Duration::from_secs(3);

/// How long the admission of one node may take, from its request to its
/// answer. The newcomer waits on the same connection and asks again.
const ADMIT_WAIT: Duration = Duration::from_secs(20);

/// How many admissions run at once. One more is told to ask again.
const ADMISSIONS: usize = 8;

/// How many events of one class wait for the host loop. The transport
/// holds back what does not fit, and its queues are bounded in bytes.
const EVENTS: usize = 64;

/// The weight a node is admitted with. An operator changes it later.
const WEIGHT: u32 = 1;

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

/// The links as the host loop uses them.
pub(crate) struct NodeLinks {
    peer: PeerHandle,
    inbox: Inbox,
    // Where the answer to a probe goes: the control queue of the loop.
    answers: mpsc::Sender<LinkEvent>,
}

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
        // The connection may be gone. Whoever asked on it asks again.
        let _ = self.peer.reply(origin, message);
    }

    fn update(&self, view: Arc<RegistryView>, local: PeerId) {
        self.peer.update(view, local);
    }

    fn registry(&self, origin: Origin, message: RegistryMessage) {
        self.inbox.deliver(origin, message);
    }

    fn probe(&self, probe: Probe) -> bool {
        let peer = self.peer.clone();
        let answers = self.answers.clone();
        tokio::spawn(async move {
            let found = peer.probe(&probe.url, Some(probe.key), PROBE_WAIT).await;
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

/// Admits the nodes that ask to join through this one.
#[derive(Clone)]
pub(crate) struct Desk {
    handle: Handle,
    peer: PeerHandle,
    cluster: ClusterId,
    genesis: Genesis,
    permits: Arc<Semaphore>,
}

impl Desk {
    /// The desk of a node of `cluster`, whose registry began with
    /// `genesis`.
    pub(crate) fn new(
        handle: Handle,
        peer: PeerHandle,
        cluster: ClusterId,
        genesis: Genesis,
    ) -> Self {
        Self {
            handle,
            peer,
            cluster,
            genesis,
            permits: Arc::new(Semaphore::new(ADMISSIONS)),
        }
    }

    // Takes one request. Its answer goes back on the connection it came
    // on, whenever it is ready.
    fn take(&self, link: u64, key: NodeKey, request: JoinRequest) {
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            let busy = JoinAnswer::Refused(JoinRefusal::Retry);
            let _ = self.peer.answer_join(link, busy);
            return;
        };
        let desk = self.clone();
        tokio::spawn(async move {
            let answer = tokio::time::timeout(ADMIT_WAIT, desk.admit(key, request))
                .await
                .unwrap_or(JoinAnswer::Refused(JoinRefusal::Retry));
            // The newcomer may have gone. It asks again under the same
            // key and is given the same identity.
            let _ = desk.peer.answer_join(link, answer);
            drop(permit);
        });
    }

    // The link has proved `key`. Everything else is checked here, and
    // again by the registry when it applies the admission.
    async fn admit(&self, key: NodeKey, request: JoinRequest) -> JoinAnswer {
        let refused = JoinAnswer::Refused;
        if request.cluster != self.cluster {
            return refused(JoinRefusal::WrongCluster);
        }
        // A token made a moment ago through another node must not be
        // refused for being unknown here: the view is proved current
        // first.
        let Ok(view) = self.handle.registry().await else {
            return refused(JoinRefusal::Retry);
        };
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
                Some(token) if token.secret_sha256 == hash => token.expires_ms,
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
            _ => return refused(JoinRefusal::Retry),
        };
        // The answer names a slot this node has applied, at or after the
        // admission, and the newcomer reads a snapshot that covers it.
        // The node may have booted meanwhile, through another attempt
        // under the same key that got further than this one.
        let Ok(view) = self.handle.registry().await else {
            return refused(JoinRefusal::Retry);
        };
        match view.nodes.get(&node) {
            Some(known) if known.boot.is_some() => refused(JoinRefusal::Joined),
            // Another attempt under the same key was admitted first, as
            // something else. What the registry holds is what counts.
            Some(known) if differs(known, &described).is_some() => {
                refused(differs(known, &described).unwrap_or(JoinRefusal::Retry))
            }
            Some(_) => JoinAnswer::Admitted {
                node,
                replica,
                genesis: self.genesis.clone(),
                through: view.applied,
            },
            None => refused(JoinRefusal::Retry),
        }
    }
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

/// What was last said of the links to each node. The transport keeps
/// dialing a node that does not answer, and what it last ran into is
/// read from it again and again: only a change is said, so nothing is
/// lost when nobody listens for a while, and nothing is said twice.
#[derive(Default)]
pub(crate) struct LinkLog {
    // The kind of failure last said, for each link that is failing.
    said: BTreeMap<(NodeId, LinkClass), String>,
}

impl LinkLog {
    /// Takes the links that are failing now, with what each last ran
    /// into, and returns what is new: a failure of a kind not yet said
    /// of that link, and a node all of whose links are well again.
    pub(crate) fn changes(
        &mut self,
        failing: &BTreeMap<(NodeId, LinkClass), HandshakeError>,
    ) -> Vec<Notice> {
        // The classes of one node that newly fail in the same way are
        // said in one line.
        let mut fresh: BTreeMap<(NodeId, String), (Vec<LinkClass>, String)> = BTreeMap::new();
        for ((node, class), error) in failing {
            let kind = kind_of(error);
            if self.said.get(&(*node, *class)) == Some(&kind) {
                continue;
            }
            self.said.insert((*node, *class), kind.clone());
            let (classes, _) = fresh
                .entry((*node, kind))
                .or_insert_with(|| (Vec::new(), error.to_string()));
            classes.push(*class);
        }
        let mut notices: Vec<Notice> = fresh
            .into_iter()
            .map(|((node, _), (classes, reason))| Notice::LinkFailed {
                node,
                classes,
                reason,
            })
            .collect();
        let over: Vec<(NodeId, LinkClass)> = self
            .said
            .keys()
            .filter(|link| !failing.contains_key(link))
            .copied()
            .collect();
        let mut back = BTreeSet::new();
        for link in over {
            self.said.remove(&link);
            back.insert(link.0);
        }
        for node in back {
            if !self.said.keys().any(|(other, _)| *other == node) {
                notices.push(Notice::LinkUp(node));
            }
        }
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

/// The links to the other nodes of `view` that are failing now, with
/// what each last ran into.
pub(crate) fn failing(
    peer: &PeerHandle,
    view: &RegistryView,
    me: NodeId,
) -> BTreeMap<(NodeId, LinkClass), HandshakeError> {
    let mut failing = BTreeMap::new();
    for (node, known) in view.nodes.iter() {
        if *node == me || matches!(known.state, NodeState::Removed) {
            continue;
        }
        for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
            if let Some(error) = peer.last_handshake_error(*node, class) {
                failing.insert((*node, class), error);
            }
        }
    }
    failing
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
) -> (NodeLinks, LinkEvents) {
    let (control, control_events) = mpsc::channel(EVENTS);
    let (data, data_events) = mpsc::channel(EVENTS);
    let (bulk, bulk_events) = mpsc::channel(EVENTS);
    let links = NodeLinks {
        peer,
        inbox,
        answers: control.clone(),
    };
    let voice = Arc::new(Voice { said });
    for (from, to) in [
        (receivers.control, control),
        (receivers.data, data),
        (receivers.bulk, bulk),
    ] {
        tokio::spawn(pump(from, to, clock, desk.clone(), Arc::clone(&voice)));
    }
    let events = LinkEvents {
        control: control_events,
        data: data_events,
        bulk: bulk_events,
    };
    (links, events)
}

// Carries the events of one class to the host loop until either end is
// gone. A request to join never reaches the loop: it is answered from
// here.
async fn pump(
    mut from: mpsc::Receiver<PeerEvent>,
    to: mpsc::Sender<LinkEvent>,
    clock: SystemClock,
    desk: Desk,
    voice: Arc<Voice>,
) {
    loop {
        // The loop may end while this side is idle. Without a look at
        // that end, the task would wait on the transport for good and
        // keep it and the last view alive.
        let event = tokio::select! {
            event = from.recv() => event,
            () = to.closed() => None,
        };
        let Some(event) = event else {
            return;
        };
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
                let waited = u64::try_from(arrived.elapsed().as_nanos()).unwrap_or(u64::MAX);
                let at = MonoTime::from_nanos(clock.now().as_nanos().saturating_sub(waited));
                LinkEvent::Message(origin, message, at)
            }
            PeerEvent::Join { link, key, request } => {
                desk.take(link, key, request);
                continue;
            }
            // A link that did not come up is dialed again by the
            // transport. The loop has nothing to do about it, and what
            // the transport last ran into is read from it where the
            // node's log is written.
            PeerEvent::HandshakeFailed { .. } => continue,
        };
        if to.send(event).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused() -> HandshakeError {
        HandshakeError::Transport("connection refused".to_owned())
    }

    #[test]
    fn a_node_that_cannot_be_reached_is_named_once_until_something_changes() {
        use LinkClass::{Bulk, Control, Data};
        let mut log = LinkLog::default();
        let mut failing = BTreeMap::new();
        // All three classes are refused by node 3: one line.
        for class in [Control, Data, Bulk] {
            failing.insert((NodeId(3), class), refused());
        }
        let expected = Notice::LinkFailed {
            node: NodeId(3),
            classes: vec![Control, Data, Bulk],
            reason: refused().to_string(),
        };
        assert_eq!(log.changes(&failing), [expected]);
        // The transport dials again and again and runs into the same,
        // or into another detail of the same kind: nothing is said.
        assert!(log.changes(&failing).is_empty());
        let reset = HandshakeError::Transport("connection reset".to_owned());
        failing.insert((NodeId(3), Control), reset);
        assert!(log.changes(&failing).is_empty());
        // Another node is another matter, and so is another kind.
        failing.insert((NodeId(2), Control), refused());
        failing.insert((NodeId(3), Data), HandshakeError::Timeout);
        let said = log.changes(&failing);
        assert_eq!(said.len(), 2, "{said:?}");
        // The node is linked again when no class is failing any more,
        // and that is said once.
        failing.remove(&(NodeId(3), Control));
        failing.remove(&(NodeId(3), Data));
        assert!(log.changes(&failing).is_empty());
        failing.remove(&(NodeId(3), Bulk));
        assert_eq!(log.changes(&failing), [Notice::LinkUp(NodeId(3))]);
        assert!(log.changes(&failing).is_empty());
        // What fails after that is said anew.
        failing.insert((NodeId(3), Control), refused());
        assert_eq!(log.changes(&failing).len(), 1);
    }

    #[test]
    fn what_was_missed_while_nobody_looked_is_said_at_the_next_look() {
        // The log is written from the state of the links, not from what
        // happened to them: a failure that began and a recovery that
        // followed between two looks leave nothing to say, and a failure
        // that is still there is said however late the look comes.
        let mut log = LinkLog::default();
        let mut failing = BTreeMap::new();
        assert!(log.changes(&failing).is_empty());
        failing.insert((NodeId(2), LinkClass::Control), refused());
        assert_eq!(log.changes(&failing).len(), 1);
        failing.clear();
        failing.insert((NodeId(3), LinkClass::Data), HandshakeError::Timeout);
        let said = log.changes(&failing);
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said.contains(&Notice::LinkUp(NodeId(2))), "{said:?}");
    }
}
