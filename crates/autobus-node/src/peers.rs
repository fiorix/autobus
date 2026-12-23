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
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use autobus_core::id::{ClusterId, NodeId, NodeKey};
use autobus_core::ingress::Backend;
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{Applied, Genesis, NodeState, RegistryView, Rejected};
use autobus_core::time::MonoTime;
use autobus_core::wire::{JoinAnswer, JoinRefusal, JoinRequest, RegistryMessage};
use autobus_nats::peer::{PeerEvent, PeerHandle, PeerReceivers};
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

// What the node says about its links, kept for the three classes
// together. The transport keeps dialing a node that does not answer, on
// every class. Whoever runs this node is told once, again when the
// reason changes, and once more when every link that failed is up:
// saying it at every attempt would bury everything else.
struct Voice {
    troubles: Mutex<Troubles>,
    said: Said,
}

/// Where the node says what happens to its links, and how much of it.
pub(crate) struct Said {
    pub(crate) notices: mpsc::Sender<Notice>,
    /// Every link that comes up or goes down, not only what fails.
    pub(crate) every_link: bool,
}

impl Voice {
    fn failed(&self, node: NodeId, class: Option<LinkClass>, dialed: bool, reason: String) {
        let notice = self.troubles().failed(node, class, dialed, reason);
        self.say(notice);
    }

    fn up(&self, origin: Origin) {
        self.link(origin, true);
        let notice = self.troubles().up(origin.peer.node, origin.class);
        self.say(notice);
    }

    fn link(&self, origin: Origin, up: bool) {
        if self.said.every_link {
            self.say(Some(Notice::Link {
                node: origin.peer.node,
                class: origin.class,
                dialed: origin.dialed,
                up,
            }));
        }
    }

    fn troubles(&self) -> std::sync::MutexGuard<'_, Troubles> {
        // Nothing can fail while the lock is held, so it is never found
        // poisoned by anything but a bug that has already ended a task.
        self.troubles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    // Nobody waits for a notice. One that does not fit is dropped.
    fn say(&self, notice: Option<Notice>) {
        if let Some(notice) = notice {
            let _ = self.said.notices.try_send(notice);
        }
    }
}

// The nodes no link could be made to: the classes that failed and are
// not up since, and the reasons said since.
#[derive(Default)]
struct Troubles {
    failing: BTreeMap<NodeId, (BTreeSet<LinkClass>, BTreeSet<String>)>,
}

// How many reasons are said of one node before it is linked again. A
// node that goes away fails in a few ways in turn, refused on one class
// and cut off on another; past that, more of them tell nothing new.
const REASONS: usize = 8;

impl Troubles {
    fn failed(
        &mut self,
        node: NodeId,
        class: Option<LinkClass>,
        dialed: bool,
        reason: String,
    ) -> Option<Notice> {
        let (classes, said) = self.failing.entry(node).or_default();
        classes.extend(class);
        if said.len() >= REASONS || !said.insert(reason.clone()) {
            return None;
        }
        Some(Notice::LinkFailed {
            node,
            class,
            dialed,
            reason,
        })
    }

    fn up(&mut self, node: NodeId, class: LinkClass) -> Option<Notice> {
        let (classes, _) = self.failing.get_mut(&node)?;
        classes.remove(&class);
        if !classes.is_empty() {
            return None;
        }
        self.failing.remove(&node);
        Some(Notice::LinkUp(node))
    }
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
    let voice = Arc::new(Voice {
        troubles: Mutex::default(),
        said,
    });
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
                voice.up(origin);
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
            // transport. The loop has nothing to do about it; whoever
            // runs the node may have.
            PeerEvent::HandshakeFailed {
                node,
                class,
                dialed,
                error,
            } => {
                if let Some(node) = node {
                    voice.failed(node, class, dialed, error.to_string());
                }
                continue;
            }
        };
        if to.send(event).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Whether the failure of a link this node dialed is said.
    fn said(troubles: &mut Troubles, node: u64, class: LinkClass, reason: &str) -> bool {
        let notice = troubles.failed(NodeId(node), Some(class), true, reason.to_owned());
        notice.is_some()
    }

    #[test]
    fn a_node_that_cannot_be_reached_is_named_once_until_something_changes() {
        use LinkClass::{Bulk, Control, Data};
        let mut troubles = Troubles::default();
        let refused = "connection refused";
        let notice = troubles.failed(NodeId(3), Some(Control), true, refused.to_owned());
        let expected = Notice::LinkFailed {
            node: NodeId(3),
            class: Some(Control),
            dialed: true,
            reason: refused.to_owned(),
        };
        assert_eq!(notice, Some(expected));
        // The transport dials again and again, on three classes.
        assert!(!said(&mut troubles, 3, Data, refused));
        assert!(!said(&mut troubles, 3, Bulk, refused));
        assert!(!said(&mut troubles, 3, Control, refused));
        // Another node is another matter, and so is another reason, once.
        assert!(said(&mut troubles, 2, Control, refused));
        assert!(said(&mut troubles, 3, Data, "not allowed before boot"));
        assert!(!said(&mut troubles, 3, Bulk, refused));
        assert!(!said(&mut troubles, 3, Data, "not allowed before boot"));
        // The node is linked again when every class that failed is up,
        // and that is said once. A node that was never named is not.
        assert_eq!(troubles.up(NodeId(3), Control), None);
        assert_eq!(troubles.up(NodeId(3), Data), None);
        let linked = troubles.up(NodeId(3), Bulk);
        assert_eq!(linked, Some(Notice::LinkUp(NodeId(3))));
        assert_eq!(troubles.up(NodeId(3), Bulk), None);
        assert_eq!(troubles.up(NodeId(1), Control), None);
        // What fails after that is said anew, up to a few reasons.
        assert!(said(&mut troubles, 3, Control, refused));
        let more = (0..20)
            .filter(|n| said(&mut troubles, 3, Control, &format!("reason {n}")))
            .count();
        assert_eq!(more, REASONS - 1);
    }
}
