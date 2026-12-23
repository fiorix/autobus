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

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use autobus_core::id::{ClusterId, NodeKey};
use autobus_core::ingress::Backend;
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{Applied, Genesis, NodeState, RegistryView, Rejected};
use autobus_core::time::MonoTime;
use autobus_core::wire::{JoinAnswer, JoinRefusal, JoinRequest, RegistryMessage};
use autobus_nats::peer::{PeerEvent, PeerHandle, PeerReceivers};
use autobus_registry::{Inbox, Outbox, token_hash};
use tokio::sync::{Semaphore, mpsc};

use crate::core::Probe;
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
struct Desk {
    handle: Handle,
    peer: PeerHandle,
    cluster: ClusterId,
    genesis: Genesis,
    permits: Arc<Semaphore>,
}

impl Desk {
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
        // this hash, so the admission cannot spend a token that was made
        // later under the same name.
        let hash = token_hash(self.cluster, request.token, &request.secret);
        match view.nodes.values().find(|node| node.key == key) {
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
            }
            None => {
                let held = view.tokens.get(&request.token);
                if held.is_none_or(|token| token.secret_sha256 != hash) {
                    return refused(JoinRefusal::Token);
                }
            }
        }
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
        let (node, replica) = match self.handle.admit(key, request, hash, WEIGHT).await {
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

/// Fits the transport to the node: the links for the host loop, and the
/// queues its events arrive on. Must be called inside the runtime that
/// runs the loop.
pub(crate) fn fit(
    peer: PeerHandle,
    receivers: PeerReceivers,
    inbox: Inbox,
    handle: Handle,
    clock: SystemClock,
    cluster: ClusterId,
    genesis: Genesis,
) -> (NodeLinks, LinkEvents) {
    let desk = Desk {
        handle,
        peer: peer.clone(),
        cluster,
        genesis,
        permits: Arc::new(Semaphore::new(ADMISSIONS)),
    };
    let (control, control_events) = mpsc::channel(EVENTS);
    let (data, data_events) = mpsc::channel(EVENTS);
    let (bulk, bulk_events) = mpsc::channel(EVENTS);
    let links = NodeLinks {
        peer,
        inbox,
        answers: control.clone(),
    };
    for (from, to) in [
        (receivers.control, control),
        (receivers.data, data),
        (receivers.bulk, bulk),
    ] {
        tokio::spawn(pump(from, to, clock, desk.clone()));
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
            PeerEvent::Up { origin } => LinkEvent::Up(origin),
            PeerEvent::Down { origin, .. } => LinkEvent::Down(origin),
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
            // transport. The loop has nothing to do about it.
            PeerEvent::HandshakeFailed { .. } => continue,
        };
        if to.send(event).await.is_err() {
            return;
        }
    }
}
