//! Shared peer state, active link registry, and outbound dialer supervisor.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autobus_core::id::{GenerationId, NodeId, NodeKey, Slot};
use autobus_core::metrics::Page;
use autobus_core::peer::{FRAME_BYTES, LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{NodeState, RegistryView};
use autobus_core::wire::JoinAnswer;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{Connector, connect_async_tls_with_config};

use crate::client::build_tls_config;
use crate::metrics::PeerMetrics;
use crate::peer::link::{
    HandshakeError, LinkOutbound, PeerViewReject, ProbeError, ProbeResult, is_incarnation_banned,
    other_history, run_outbound_connection, run_probe, validate_peer_in_view,
};
use crate::peer::proto::{HandshakeReject, peer_endpoint_url};
use crate::peer::signer::NodeSigner;
use crate::peer::{
    DisconnectReason, PeerCatchUp, PeerConfig, PeerEvent, PeerLimits, PeerSendError,
};

/// Admission metadata captured during a handshake and re-validated under the
/// `links` lock at registration time so registry updates racing the handshake
/// are never lost.
pub(crate) struct LinkAdmission {
    /// Local [`PeerId`] bound into the handshake transcript.
    pub(crate) local: PeerId,
    /// Active recovery generation bound into the handshake transcript, or `None`
    /// for a promoted pre-boot join link.
    pub(crate) generation: Option<GenerationId>,
    /// Normalized `/_autobus/peer` URL dialed for an outbound link (`origin.dialed == true`).
    pub(crate) dialed_url: Option<String>,
    /// Fresher view returned by the catch-up hook during this handshake, if any.
    pub(crate) catch_up_view: Option<Arc<RegistryView>>,
    /// True when promoting an admitted join or rebind connection directly to `Bulk`.
    pub(crate) from_join: bool,
    /// Registry slot `through` named in `JoinAnswer::Admitted`, if `from_join`.
    pub(crate) admitted_through: Option<Slot>,
}

struct RegisteredLink {
    origin: Origin,
    outbound: LinkOutbound,
    close_tx: watch::Sender<Option<DisconnectReason>>,
    dialed_url: Option<String>,
    generation: Option<GenerationId>,
    peer_boot_at_register: Option<Slot>,
    admitted_through: Option<Slot>,
    announced: bool,
}

#[derive(Default)]
struct ActiveLinks {
    by_link_id: HashMap<u64, RegisteredLink>,
    outbound_index: HashMap<(NodeId, LinkClass), u64>,
    inbound_index: HashMap<(NodeId, LinkClass), u64>,
    inbound_preboot_index: HashMap<(NodeId, LinkClass), u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HandshakeStage {
    AwaitingHello,
    InCatchUp,
    AwaitingAuth,
}

struct HandshakeSlot {
    seq: u64,
    stage: HandshakeStage,
    evict_tx: watch::Sender<bool>,
}

struct HandshakePoolInner {
    cap: usize,
    next_seq: u64,
    active: HashMap<u64, HandshakeSlot>,
}

/// Bounded pool of in-flight inbound `/_autobus/peer` handshakes that evicts
/// the oldest stalled unauthenticated slot instead of letting silent upgrades
/// lock out honest peers.
pub(crate) struct HandshakePool {
    inner: Mutex<HandshakePoolInner>,
}

pub(crate) struct HandshakePermit {
    pool: Arc<HandshakePool>,
    id: u64,
    evict_rx: watch::Receiver<bool>,
}

impl HandshakePool {
    pub(crate) fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(HandshakePoolInner {
                cap: cap.max(1),
                next_seq: 1,
                active: HashMap::new(),
            }),
        })
    }

    pub(crate) fn acquire(self: &Arc<Self>) -> Option<HandshakePermit> {
        let mut inner = self.inner.lock().expect("handshake_pool lock poisoned");
        if inner.active.len() >= inner.cap {
            // Prefer evicting the oldest silent connection that has not even
            // sent its first frame; otherwise evict the oldest stalled auth
            // step, leaving active catch-up flights untouched.
            let victim_id = inner
                .active
                .iter()
                .filter(|(_, s)| s.stage == HandshakeStage::AwaitingHello)
                .min_by_key(|(_, s)| s.seq)
                .or_else(|| {
                    inner
                        .active
                        .iter()
                        .filter(|(_, s)| s.stage == HandshakeStage::AwaitingAuth)
                        .min_by_key(|(_, s)| s.seq)
                })
                .map(|(&id, _)| id)?;
            if let Some(victim) = inner.active.remove(&victim_id) {
                let _ = victim.evict_tx.send(true);
            }
        }
        let id = inner.next_seq;
        inner.next_seq = inner.next_seq.wrapping_add(1);
        let (evict_tx, evict_rx) = watch::channel(false);
        inner.active.insert(
            id,
            HandshakeSlot {
                seq: id,
                stage: HandshakeStage::AwaitingHello,
                evict_tx,
            },
        );
        Some(HandshakePermit {
            pool: Arc::clone(self),
            id,
            evict_rx,
        })
    }
}

impl HandshakePermit {
    pub(crate) fn mark_stage(&self, stage: HandshakeStage) {
        let mut inner = self
            .pool
            .inner
            .lock()
            .expect("handshake_pool lock poisoned");
        if let Some(slot) = inner.active.get_mut(&self.id) {
            slot.stage = stage;
        }
    }

    pub(crate) async fn wait_evicted(&mut self) {
        wait_for_true(&mut self.evict_rx).await;
    }
}

impl Drop for HandshakePermit {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.pool.inner.lock() {
            inner.active.remove(&self.id);
        }
    }
}

#[derive(Clone)]
enum CatchUpOutcome {
    Completed(Option<Arc<RegistryView>>),
    TimedOut,
}

#[derive(Clone)]
struct CatchUpFlight {
    target: Slot,
    rx: watch::Receiver<Option<CatchUpOutcome>>,
}

struct CatchUpSlotGuard<'a> {
    slot: &'a Mutex<Option<CatchUpFlight>>,
}

impl Drop for CatchUpSlotGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.slot.lock() {
            *guard = None;
        }
    }
}

pub(crate) struct EventSenders {
    pub(crate) control: mpsc::Sender<PeerEvent>,
    pub(crate) data: mpsc::Sender<PeerEvent>,
    pub(crate) bulk: mpsc::Sender<PeerEvent>,
}

struct RecordedHandshakeFailure {
    error: HandshakeError,
    delivered: bool,
}

pub(crate) struct PeerState {
    pub(crate) signer: NodeSigner,
    pub(crate) limits: PeerLimits,
    pub(crate) min_version: u16,
    pub(crate) max_version: u16,
    catch_up: Option<PeerCatchUp>,
    catch_up_inflight: Mutex<Option<CatchUpFlight>>,
    handshake_pool: Arc<HandshakePool>,
    view: Mutex<Arc<RegistryView>>,
    local: Mutex<PeerId>,
    next_link_id: AtomicU64,
    shutting_down: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    topology_seq: AtomicU64,
    topology_tx: watch::Sender<u64>,
    links: Mutex<ActiveLinks>,
    pending_joins: Mutex<HashMap<u64, oneshot::Sender<JoinAnswer>>>,
    last_handshake_failures: Mutex<HashMap<(NodeId, LinkClass, bool), RecordedHandshakeFailure>>,
    anonymous_handshake_failures: AtomicU64,
    metrics: Arc<PeerMetrics>,
    down_tasks: Mutex<Vec<JoinHandle<()>>>,
    events: EventSenders,
    tls_config: Result<Arc<rustls::ClientConfig>, String>,
    dial_bulk: bool,
}

impl PeerState {
    pub(crate) fn new(
        config: PeerConfig,
        events: EventSenders,
        dial_bulk: bool,
    ) -> (Arc<Self>, watch::Receiver<u64>, watch::Receiver<bool>) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (topology_tx, topology_rx) = watch::channel(0u64);
        let tls_config = build_tls_config(config.ca_pem.as_deref()).map_err(|e| e.to_string());
        let handshake_cap = config.limits.max_concurrent_handshakes.max(1);
        let state = Arc::new(Self {
            signer: config.signer,
            limits: config.limits,
            min_version: config.min_version,
            max_version: config.max_version,
            catch_up: config.catch_up,
            catch_up_inflight: Mutex::new(None),
            handshake_pool: HandshakePool::new(handshake_cap),
            view: Mutex::new(config.view),
            local: Mutex::new(config.local),
            next_link_id: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            shutdown_tx,
            topology_seq: AtomicU64::new(0),
            topology_tx,
            links: Mutex::new(ActiveLinks::default()),
            pending_joins: Mutex::new(HashMap::new()),
            last_handshake_failures: Mutex::new(HashMap::new()),
            anonymous_handshake_failures: AtomicU64::new(0),
            metrics: Arc::new(PeerMetrics::default()),
            down_tasks: Mutex::new(Vec::new()),
            events,
            tls_config,
            dial_bulk,
        });
        (state, topology_rx, shutdown_rx)
    }

    pub(crate) fn acquire_handshake(&self) -> Option<HandshakePermit> {
        self.handshake_pool.acquire()
    }

    pub(crate) fn register_pending_join(&self, link: u64, tx: oneshot::Sender<JoinAnswer>) -> bool {
        if self.is_shutting_down() {
            return false;
        }
        let mut pending = self
            .pending_joins
            .lock()
            .expect("pending_joins lock poisoned");
        if self.is_shutting_down() || pending.len() >= self.limits.max_concurrent_handshakes.max(1)
        {
            return false;
        }
        pending.insert(link, tx);
        true
    }

    pub(crate) fn remove_pending_join(&self, link: u64) {
        self.pending_joins
            .lock()
            .expect("pending_joins lock poisoned")
            .remove(&link);
    }

    pub(crate) fn answer_join(&self, link: u64, answer: JoinAnswer) -> Result<(), PeerSendError> {
        let sender = self
            .pending_joins
            .lock()
            .expect("pending_joins lock poisoned")
            .remove(&link);
        match sender {
            Some(tx) => tx.send(answer).map_err(|_| PeerSendError::Disconnected),
            None => Err(PeerSendError::Disconnected),
        }
    }

    pub(crate) fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, String> {
        self.tls_config.clone()
    }

    pub(crate) async fn probe(
        &self,
        url: &str,
        expected_key: Option<NodeKey>,
        timeout: Duration,
    ) -> Result<ProbeResult, ProbeError> {
        let tls = self.tls_config().map_err(ProbeError::Config)?;
        run_probe(url, expected_key, tls, timeout).await
    }

    pub(crate) fn next_link_id(&self) -> u64 {
        self.next_link_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    pub(crate) fn subscribe_topology(&self) -> watch::Receiver<u64> {
        self.topology_tx.subscribe()
    }

    /// Delivers a `PeerEvent::Down` for a link whose `Up` was already queued.
    ///
    /// Attempts a non-blocking send first so ordinary disconnects queue `Down`
    /// synchronously; if the class queue is full, hands delivery to a tracked
    /// task that waits until space opens, the receiver closes, or the transport
    /// shuts down (never dropping `Down` on a timeout).
    pub(crate) fn deliver_down(&self, class: LinkClass, down: PeerEvent) {
        let tx = self.event_sender(class);
        match tx.try_send(down) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(down)) => {
                if self.is_shutting_down() {
                    return;
                }
                let mut shutdown_rx = self.subscribe_shutdown();
                let handle = tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        _ = wait_for_true(&mut shutdown_rx) => {}
                        _ = tx.send(down) => {}
                    }
                });
                let mut tasks = self.down_tasks.lock().expect("down_tasks lock poisoned");
                tasks.retain(|h| !h.is_finished());
                if self.is_shutting_down() {
                    handle.abort();
                } else {
                    tasks.push(handle);
                }
            }
        }
    }

    pub(crate) fn take_down_tasks(&self) -> Vec<JoinHandle<()>> {
        let mut tasks = self.down_tasks.lock().expect("down_tasks lock poisoned");
        std::mem::take(&mut *tasks)
    }

    pub(crate) fn mark_link_announced(&self, link_id: u64) {
        let mut links = self.links.lock().expect("peer links lock poisoned");
        if let Some(reg) = links.by_link_id.get_mut(&link_id) {
            reg.announced = true;
        }
    }

    pub(crate) fn snapshot(&self) -> (Arc<RegistryView>, PeerId) {
        let view = Arc::clone(&self.view.lock().expect("peer view lock poisoned"));
        let local = *self.local.lock().expect("peer local lock poisoned");
        (view, local)
    }

    pub(crate) fn event_sender(&self, class: LinkClass) -> mpsc::Sender<PeerEvent> {
        match class {
            LinkClass::Control => self.events.control.clone(),
            LinkClass::Data => self.events.data.clone(),
            LinkClass::Bulk => self.events.bulk.clone(),
        }
    }

    pub(crate) fn record_anonymous_handshake_failure(&self) {
        self.anonymous_handshake_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn anonymous_handshake_failures(&self) -> u64 {
        self.anonymous_handshake_failures.load(Ordering::Relaxed)
    }

    pub(crate) fn metrics(&self) -> Arc<PeerMetrics> {
        Arc::clone(&self.metrics)
    }

    pub(crate) fn write_metrics(&self, page: &mut Page) {
        self.metrics.write_to(page);
    }

    /// Records a handshake failure for an outbound dial or an authenticated
    /// inbound node. Updates `last_handshake_error` to the latest details, and
    /// emits `PeerEvent::HandshakeFailed` on `events.control` when the failure
    /// kind changes for `(node, class, dialed)`.
    ///
    /// For an outbound removal or block (`dialed == true` and
    /// `HandshakeError::Rejected(HandshakeReject::NodeRemoved { .. } |
    /// HandshakeReject::NodeBlocked)`), if `events.control` is full,
    /// `delivered` stays `false` so subsequent refusals keep retrying
    /// `try_send` until the event is accepted into the control queue.
    pub(crate) fn record_handshake_failure(
        &self,
        node: NodeId,
        class: LinkClass,
        dialed: bool,
        error: HandshakeError,
    ) {
        if dialed {
            self.metrics.dial_failure(class);
        }
        let mut map = self
            .last_handshake_failures
            .lock()
            .expect("last_handshake_failures lock poisoned");
        let key = (node, class, dialed);
        let must_deliver = dialed
            && matches!(
                error,
                HandshakeError::Rejected(
                    HandshakeReject::NodeRemoved { .. } | HandshakeReject::NodeBlocked
                )
            );
        let already_reported = map.get(&key).is_some_and(|prev| {
            same_handshake_error_kind(&prev.error, &error) && (!must_deliver || prev.delivered)
        });
        let delivered = if already_reported {
            true
        } else {
            let sent = self
                .events
                .control
                .try_send(PeerEvent::HandshakeFailed {
                    node: Some(node),
                    class: Some(class),
                    dialed,
                    error: error.clone(),
                })
                .is_ok();
            !must_deliver || sent
        };
        map.insert(key, RecordedHandshakeFailure { error, delivered });
    }

    pub(crate) fn clear_handshake_failure(&self, node: NodeId, class: LinkClass, dialed: bool) {
        self.last_handshake_failures
            .lock()
            .expect("last_handshake_failures lock poisoned")
            .remove(&(node, class, dialed));
    }

    pub(crate) fn last_handshake_error(
        &self,
        node: NodeId,
        class: LinkClass,
    ) -> Option<HandshakeError> {
        let map = self
            .last_handshake_failures
            .lock()
            .expect("last_handshake_failures lock poisoned");
        map.get(&(node, class, true))
            .or_else(|| map.get(&(node, class, false)))
            .map(|r| r.error.clone())
    }

    pub(crate) fn last_handshake_error_in(
        &self,
        node: NodeId,
        class: LinkClass,
        dialed: bool,
    ) -> Option<HandshakeError> {
        self.last_handshake_failures
            .lock()
            .expect("last_handshake_failures lock poisoned")
            .get(&(node, class, dialed))
            .map(|r| r.error.clone())
    }

    pub(crate) fn links_up(&self) -> Vec<(PeerId, LinkClass, bool)> {
        let links = self.links.lock().expect("peer links lock poisoned");
        links
            .outbound_index
            .values()
            .chain(links.inbound_index.values())
            .chain(links.inbound_preboot_index.values())
            .filter_map(|id| links.by_link_id.get(id))
            .filter(|reg| {
                reg.announced && !reg.close_tx.is_closed() && reg.close_tx.borrow().is_none()
            })
            .map(|reg| (reg.origin.peer, reg.origin.class, reg.origin.dialed))
            .collect()
    }

    /// Runs at most one catch-up hook invocation in flight across all
    /// concurrent handshakes without mutating `self.view` (which stays driven
    /// strictly by host `update()` calls so URL/state transitions are never
    /// masked).
    ///
    /// Followers reuse a leader's result only when it satisfies their own
    /// `target_slot` (or the leader completed normally for the exact same
    /// target); if the leader asked for a different slot that did not cover
    /// ours, or timed out, the follower starts its own flight within its
    /// remaining deadline.
    pub(crate) async fn run_catch_up(
        &self,
        target_slot: Slot,
        timeout: Duration,
    ) -> Option<Arc<RegistryView>> {
        let hook = self.catch_up.as_ref()?;
        let deadline = tokio::time::Instant::now() + timeout;
        let max_flight = (self.limits.handshake_timeout / 2).max(Duration::from_millis(50));
        let mut best_view: Option<Arc<RegistryView>> = None;

        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return best_view;
            }

            let existing_or_tx = {
                let mut guard = self
                    .catch_up_inflight
                    .lock()
                    .expect("catch_up_inflight lock poisoned");
                if let Some(flight) = guard.as_ref() {
                    Err(flight.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    *guard = Some(CatchUpFlight {
                        target: target_slot,
                        rx,
                    });
                    Ok(tx)
                }
            };

            match existing_or_tx {
                Ok(tx) => {
                    let _slot_guard = CatchUpSlotGuard {
                        slot: &self.catch_up_inflight,
                    };
                    let flight_budget = rem.min(max_flight);
                    let outcome = match tokio::time::timeout(flight_budget, hook(target_slot)).await
                    {
                        Ok(refreshed) => {
                            if let Some(ref v) = refreshed
                                && best_view.as_ref().is_none_or(|b| v.applied > b.applied)
                            {
                                best_view = Some(Arc::clone(v));
                            }
                            CatchUpOutcome::Completed(refreshed)
                        }
                        Err(_) => CatchUpOutcome::TimedOut,
                    };
                    let _ = tx.send(Some(outcome));
                    return best_view;
                }
                Err(mut flight) => {
                    let outcome = if let Some(out) = flight.rx.borrow().clone() {
                        Some(out)
                    } else {
                        match tokio::time::timeout(rem, flight.rx.changed()).await {
                            Ok(Ok(())) => flight.rx.borrow().clone(),
                            Ok(Err(_)) => flight.rx.borrow().clone(),
                            Err(_) => return best_view,
                        }
                    };
                    match outcome {
                        Some(CatchUpOutcome::Completed(refreshed)) => {
                            if let Some(ref v) = refreshed
                                && best_view.as_ref().is_none_or(|b| v.applied > b.applied)
                            {
                                best_view = Some(Arc::clone(v));
                            }
                            if best_view.as_ref().is_some_and(|v| v.applied >= target_slot) {
                                return best_view;
                            }
                            if flight.target == target_slot {
                                return best_view;
                            }
                            // Leader targeted a different slot and did not cover
                            // ours; start a fresh flight for our own target.
                            continue;
                        }
                        Some(CatchUpOutcome::TimedOut) | None => {
                            // Leader timed out or was cancelled; start our own
                            // flight within our remaining deadline.
                            continue;
                        }
                    }
                }
            }
        }
    }

    /// Atomically re-validates admission against the latest `(view, local)`
    /// under the `links` lock and registers the link.
    ///
    /// Lock order is `links` -> `view` -> `local` (matching `try_send`), while
    /// `update` swaps `view`/`local` and drops them before locking `links`, so
    /// either `update` sees this link or `register_link` sees the updated view.
    pub(crate) fn register_link(
        &self,
        origin: Origin,
        outbound: LinkOutbound,
        close_tx: watch::Sender<Option<DisconnectReason>>,
        admission: &LinkAdmission,
    ) -> Result<(), PeerViewReject> {
        if self.is_shutting_down() {
            return Err(PeerViewReject::Other(HandshakeReject::Protocol(
                "transport shutting down".into(),
            )));
        }
        let mut links = self.links.lock().expect("peer links lock poisoned");
        if self.is_shutting_down() {
            return Err(PeerViewReject::Other(HandshakeReject::Protocol(
                "transport shutting down".into(),
            )));
        }

        let peer_boot_at_register = {
            let view = self.view.lock().expect("peer view lock poisoned");
            let current_local = *self.local.lock().expect("peer local lock poisoned");

            if admission.from_join {
                if let Some(node_view) = view.nodes.get(&origin.peer.node) {
                    match node_view.state {
                        NodeState::Active | NodeState::Draining => {}
                        NodeState::Blocked => return Err(PeerViewReject::NodeBlocked),
                        NodeState::Removed => {
                            return Err(PeerViewReject::NodeRemoved {
                                slot: node_view.changed,
                            });
                        }
                    }
                    node_view.boot
                } else {
                    None
                }
            } else {
                if current_local != admission.local {
                    return Err(PeerViewReject::Other(HandshakeReject::Protocol(
                        "local node identity changed during handshake".into(),
                    )));
                }
                let effective_view: &RegistryView = match admission.catch_up_view.as_deref() {
                    Some(cv) if cv.applied > view.applied => cv,
                    _ => &view,
                };
                if let Some(bound_gen) = admission.generation
                    && effective_view.active_generation() != Some(bound_gen)
                {
                    if let Some(local_gen) = effective_view.active_generation() {
                        return Err(PeerViewReject::Other(HandshakeReject::GenerationMismatch {
                            local: local_gen,
                            remote: bound_gen,
                        }));
                    }
                    return Err(PeerViewReject::Other(HandshakeReject::Protocol(
                        "active generation changed during handshake".into(),
                    )));
                }

                validate_peer_in_view(
                    effective_view,
                    current_local,
                    origin.peer.node,
                    origin.peer.boot,
                    origin.class,
                )?;

                let node_view = effective_view
                    .nodes
                    .get(&origin.peer.node)
                    .expect("validate_peer_in_view proved node exists");
                if origin.dialed {
                    let current_url = peer_endpoint_url(&node_view.url).ok();
                    if current_url != admission.dialed_url {
                        return Err(PeerViewReject::Other(HandshakeReject::Protocol(
                            "peer url changed during handshake".into(),
                        )));
                    }
                }
                node_view.boot
            }
        };

        let key = (origin.peer.node, origin.class);
        let replaced_id = if origin.dialed {
            links.outbound_index.insert(key, origin.link)
        } else if let Some(new_boot) = origin.peer.boot {
            // A booted inbound link replaces any previous booted inbound link,
            // and supersedes a pre-boot inbound link from an older boot.
            if let Some(&pre_id) = links.inbound_preboot_index.get(&key)
                && let Some(pre) = links.by_link_id.get(&pre_id)
                && pre
                    .generation
                    .is_none_or(|g| Some(g) == admission.generation)
                && pre
                    .peer_boot_at_register
                    .is_none_or(|old_b| new_boot > old_b)
            {
                let _ = pre
                    .close_tx
                    .send(Some(DisconnectReason::Superseded { by: new_boot }));
                links.inbound_preboot_index.remove(&key);
            }
            links.inbound_index.insert(key, origin.link)
        } else {
            // A pre-boot inbound link never displaces a booted inbound link;
            // it occupies a separate slot so both can stay until a new boot
            // applies, while bounding pre-boot links to one per (node, class).
            links.inbound_preboot_index.insert(key, origin.link)
        };
        if let Some(old_id) = replaced_id
            && let Some(old) = links.by_link_id.get(&old_id)
        {
            let _ = old.close_tx.send(Some(DisconnectReason::Replaced));
        }
        links.by_link_id.insert(
            origin.link,
            RegisteredLink {
                origin,
                outbound,
                close_tx,
                dialed_url: admission.dialed_url.clone(),
                generation: admission.generation,
                peer_boot_at_register,
                admitted_through: admission.admitted_through,
                announced: false,
            },
        );
        self.metrics.conn_inc(origin.class);
        drop(links);
        self.clear_handshake_failure(origin.peer.node, origin.class, origin.dialed);
        Ok(())
    }

    pub(crate) fn unregister_link(&self, origin: Origin) {
        let mut links = self.links.lock().expect("peer links lock poisoned");
        if links.by_link_id.remove(&origin.link).is_some() {
            self.metrics.conn_dec(origin.class);
        }
        let key = (origin.peer.node, origin.class);
        let index = if origin.dialed {
            &mut links.outbound_index
        } else if origin.peer.boot.is_some() {
            &mut links.inbound_index
        } else {
            &mut links.inbound_preboot_index
        };
        if index.get(&key).copied() == Some(origin.link) {
            index.remove(&key);
        }
    }

    pub(crate) fn try_send(
        &self,
        to: NodeId,
        class: LinkClass,
        message: PeerMessage,
    ) -> Result<Origin, PeerSendError> {
        let (origin, outbound) = {
            let links = self.links.lock().expect("peer links lock poisoned");
            let Some(&link_id) = links.outbound_index.get(&(to, class)) else {
                let view = self.view.lock().expect("peer view lock poisoned");
                if !view.nodes.contains_key(&to) {
                    return Err(PeerSendError::UnknownPeer);
                }
                return Err(PeerSendError::Disconnected);
            };
            match links.by_link_id.get(&link_id) {
                Some(r) if r.announced => (r.origin, r.outbound.clone()),
                _ => return Err(PeerSendError::Disconnected),
            }
        };
        outbound.try_send(message)?;
        Ok(origin)
    }

    pub(crate) fn reply(&self, origin: Origin, message: PeerMessage) -> Result<(), PeerSendError> {
        let outbound = {
            let links = self.links.lock().expect("peer links lock poisoned");
            links
                .by_link_id
                .get(&origin.link)
                .filter(|r| r.announced && r.origin == origin)
                .map(|r| r.outbound.clone())
        };
        match outbound {
            Some(sender) => sender.try_send(message),
            None => Err(PeerSendError::Disconnected),
        }
    }

    pub(crate) fn update(&self, new_view: Arc<RegistryView>, new_local: PeerId) {
        let old_local = {
            let mut vg = self.view.lock().expect("peer view lock poisoned");
            let mut lg = self.local.lock().expect("peer local lock poisoned");
            *vg = Arc::clone(&new_view);
            std::mem::replace(&mut *lg, new_local)
        };

        // Close any active links invalidated by the new registry state or our
        // own boot transition (a link's NodeId, generation, and boot_slot remain
        // fixed for its lifetime).
        let local_boot_changed = old_local != new_local;
        let new_gen = new_view.active_generation();
        {
            let links = self.links.lock().expect("peer links lock poisoned");
            for reg in links.by_link_id.values() {
                if local_boot_changed {
                    let _ = reg.close_tx.send(Some(DisconnectReason::LocalBootChanged));
                    continue;
                }
                if is_incarnation_banned(&new_view, new_local.node, new_local.boot) {
                    let _ = reg.close_tx.send(Some(DisconnectReason::Banned));
                    continue;
                }
                if reg.generation.is_some() && reg.generation != new_gen {
                    let _ = reg.close_tx.send(Some(DisconnectReason::GenerationChanged));
                    continue;
                }
                let peer_node = reg.origin.peer.node;
                match new_view.nodes.get(&peer_node) {
                    None => {
                        if reg
                            .admitted_through
                            .is_none_or(|through| new_view.applied >= through)
                        {
                            let _ = reg.close_tx.send(Some(DisconnectReason::Blocked));
                        }
                    }
                    Some(node_view) => {
                        if !matches!(node_view.state, NodeState::Active | NodeState::Draining) {
                            let _ = reg.close_tx.send(Some(DisconnectReason::Blocked));
                            continue;
                        }
                        if is_incarnation_banned(&new_view, peer_node, reg.origin.peer.boot) {
                            let _ = reg.close_tx.send(Some(DisconnectReason::Banned));
                            continue;
                        }
                        if let Some(claimed_boot) = reg.origin.peer.boot
                            && new_view.applied >= claimed_boot
                            && node_view.boot != Some(claimed_boot)
                        {
                            let reason = match node_view.boot {
                                Some(cur) if cur > claimed_boot => {
                                    DisconnectReason::Superseded { by: cur }
                                }
                                _ => DisconnectReason::ProtocolError(other_history(
                                    peer_node,
                                    claimed_boot,
                                )),
                            };
                            let _ = reg.close_tx.send(Some(reason));
                            continue;
                        }
                        if let Some(cur_boot) = node_view.boot {
                            let effective_boot = reg.origin.peer.boot.or(reg.peer_boot_at_register);
                            if effective_boot.is_none_or(|b| cur_boot > b) {
                                let _ = reg
                                    .close_tx
                                    .send(Some(DisconnectReason::Superseded { by: cur_boot }));
                                continue;
                            }
                        }
                        if reg.origin.dialed
                            && peer_endpoint_url(&node_view.url).ok() != reg.dialed_url
                        {
                            let _ = reg.close_tx.send(Some(DisconnectReason::UrlChanged));
                        }
                    }
                }
            }
        }

        self.last_handshake_failures
            .lock()
            .expect("last_handshake_failures lock poisoned")
            .retain(|(node, _, _), _| new_view.nodes.contains_key(node));

        let seq = self.topology_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.topology_tx.send(seq);
    }

    pub(crate) fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        self.pending_joins
            .lock()
            .expect("pending_joins lock poisoned")
            .clear();
        let links = self.links.lock().expect("peer links lock poisoned");
        for reg in links.by_link_id.values() {
            let _ = reg.close_tx.send(Some(DisconnectReason::Shutdown));
        }
    }

    pub(crate) fn peer_url(&self, node: NodeId) -> Option<String> {
        self.view
            .lock()
            .expect("peer view lock poisoned")
            .nodes
            .get(&node)
            .filter(|n| matches!(n.state, NodeState::Active | NodeState::Draining))
            .map(|n| n.url.clone())
    }

    fn desired_outbound_targets(&self) -> HashMap<(NodeId, LinkClass), DialerTarget> {
        let (view, local) = self.snapshot();
        if is_incarnation_banned(&view, local.node, local.boot) {
            return HashMap::new();
        }
        let mut out = HashMap::new();
        for (&node_id, node_view) in view.nodes.iter() {
            if node_id == local.node {
                continue;
            }
            if !matches!(node_view.state, NodeState::Active | NodeState::Draining) {
                continue;
            }
            let target = DialerTarget {
                url: node_view.url.clone(),
                peer_boot: node_view.boot,
                local,
            };
            out.insert((node_id, LinkClass::Control), target.clone());
            if local.boot.is_some() && node_view.boot.is_some() {
                out.insert((node_id, LinkClass::Data), target.clone());
            }
            if self.dial_bulk {
                out.insert((node_id, LinkClass::Bulk), target);
            }
        }
        out
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DialerTarget {
    url: String,
    peer_boot: Option<Slot>,
    local: PeerId,
}

struct DialerWorker {
    target: DialerTarget,
    nudge_tx: watch::Sender<u64>,
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

/// Owns and supervises all outbound peer dialer tasks until shutdown.
pub struct PeerRunner {
    state: Arc<PeerState>,
    topology_rx: watch::Receiver<u64>,
    shutdown_rx: watch::Receiver<bool>,
}

impl PeerRunner {
    pub(crate) fn new(
        state: Arc<PeerState>,
        topology_rx: watch::Receiver<u64>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            state,
            topology_rx,
            shutdown_rx,
        }
    }

    /// Runs the outbound dialer supervisor until [`PeerHandle::shutdown`][ph]
    /// is called, then stops and awaits all dialer tasks within a bound.
    ///
    /// [ph]: crate::peer::PeerHandle::shutdown
    pub async fn run(mut self) {
        let mut workers: HashMap<(NodeId, LinkClass), DialerWorker> = HashMap::new();
        let mut draining: JoinSet<()> = JoinSet::new();
        reconcile_dialers(&self.state, &mut workers, &mut draining, 0);

        loop {
            tokio::select! {
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        break;
                    }
                }
                changed = self.topology_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let seq = *self.topology_rx.borrow();
                    reconcile_dialers(&self.state, &mut workers, &mut draining, seq);
                }
                Some(_) = draining.join_next(), if !draining.is_empty() => {}
            }
        }

        for worker in workers.values() {
            let _ = worker.stop_tx.send(true);
        }
        let deadline = tokio::time::Instant::now() + self.state.limits.shutdown_timeout;
        for (_, mut worker) in workers {
            if tokio::time::timeout_at(deadline, &mut worker.handle)
                .await
                .is_err()
            {
                worker.handle.abort();
                let _ = worker.handle.await;
            }
        }
        let _ = tokio::time::timeout_at(deadline, async {
            while draining.join_next().await.is_some() {}
        })
        .await;
        draining.abort_all();
        while draining.join_next().await.is_some() {}

        let down_tasks = self.state.take_down_tasks();
        for mut handle in down_tasks {
            if tokio::time::timeout_at(deadline, &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
        }
    }
}

fn reconcile_dialers(
    state: &Arc<PeerState>,
    workers: &mut HashMap<(NodeId, LinkClass), DialerWorker>,
    draining: &mut JoinSet<()>,
    seq: u64,
) {
    let desired = state.desired_outbound_targets();
    let active_keys: HashSet<(NodeId, LinkClass)> = workers.keys().copied().collect();

    for key in active_keys {
        let should_remove = !desired.contains_key(&key)
            || workers.get(&key).is_some_and(|w| w.handle.is_finished());
        if should_remove && let Some(worker) = workers.remove(&key) {
            let _ = worker.stop_tx.send(true);
            let handle = worker.handle;
            draining.spawn(async move {
                let _ = handle.await;
            });
        }
    }

    for (key, target) in desired {
        if let Some(worker) = workers.get_mut(&key) {
            if worker.target != target {
                worker.target = target;
                let _ = worker.nudge_tx.send(seq);
            }
        } else {
            let (nudge_tx, nudge_rx) = watch::channel(seq);
            let (stop_tx, stop_rx) = watch::channel(false);
            let topology_rx = state.subscribe_topology();
            let task_state = Arc::clone(state);
            let handle = tokio::spawn(dialer_loop(
                task_state,
                key.0,
                key.1,
                nudge_rx,
                topology_rx,
                stop_rx,
            ));
            workers.insert(
                key,
                DialerWorker {
                    target,
                    nudge_tx,
                    stop_tx,
                    handle,
                },
            );
        }
    }
}

async fn dialer_loop(
    state: Arc<PeerState>,
    target_node: NodeId,
    class: LinkClass,
    mut nudge_rx: watch::Receiver<u64>,
    mut topology_rx: watch::Receiver<u64>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut attempt: u32 = 0;

    loop {
        if *stop_rx.borrow() || state.is_shutting_down() {
            break;
        }
        // Mark topology seen BEFORE reading peer_url so an unblock applied
        // concurrently with our read always leaves an unseen notification.
        let _ = topology_rx.borrow_and_update();
        let Some(raw_url) = state.peer_url(target_node) else {
            if !wait_for_park_wakeup(&mut topology_rx, &mut nudge_rx, &mut stop_rx).await {
                break;
            }
            attempt = 0;
            continue;
        };
        let ws_url = match peer_endpoint_url(&raw_url) {
            Ok(u) => u,
            Err(msg) => {
                state.record_handshake_failure(
                    target_node,
                    class,
                    true,
                    HandshakeError::Config(format!("invalid peer url: {msg}")),
                );
                if wait_backoff(&state.limits, &mut attempt, &mut nudge_rx, &mut stop_rx).await {
                    continue;
                }
                break;
            }
        };

        let tls = match state.tls_config() {
            Ok(t) => t,
            Err(msg) => {
                state.record_handshake_failure(
                    target_node,
                    class,
                    true,
                    HandshakeError::Config(msg),
                );
                if !wait_for_nudge_or_stop(&mut nudge_rx, &mut stop_rx).await {
                    break;
                }
                attempt = 0;
                continue;
            }
        };

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(FRAME_BYTES);
        ws_cfg.max_frame_size = Some(FRAME_BYTES);

        let dial_res = tokio::select! {
            biased;
            _ = stop_rx.changed() => break,
            res = tokio::time::timeout(
                state.limits.handshake_timeout,
                connect_async_tls_with_config(
                    &ws_url,
                    Some(ws_cfg),
                    true,
                    Some(Connector::Rustls(tls)),
                ),
            ) => res,
        };

        match dial_res {
            Ok(Ok((ws, _))) => {
                match run_outbound_connection(
                    ws,
                    Arc::clone(&state),
                    target_node,
                    class,
                    ws_url,
                    stop_rx.clone(),
                )
                .await
                {
                    Ok(reason) => {
                        attempt = 0;
                        if matches!(reason, DisconnectReason::Shutdown) {
                            break;
                        }
                        if matches!(reason, DisconnectReason::Blocked) {
                            // Mark topology seen BEFORE reading peer_url so a
                            // concurrent Blocked -> Active transition that the
                            // runner coalesced never leaves this dialer parked.
                            let _ = topology_rx.borrow_and_update();
                            if state.peer_url(target_node).is_some() {
                                continue;
                            }
                            if !wait_for_park_wakeup(&mut topology_rx, &mut nudge_rx, &mut stop_rx)
                                .await
                            {
                                break;
                            }
                            continue;
                        }
                        if matches!(
                            reason,
                            DisconnectReason::UrlChanged
                                | DisconnectReason::Superseded { .. }
                                | DisconnectReason::LocalBootChanged
                                | DisconnectReason::GenerationChanged
                        ) {
                            continue;
                        }
                    }
                    Err(err) => {
                        state.record_handshake_failure(target_node, class, true, err);
                    }
                }
            }
            Ok(Err(err)) => {
                state.record_handshake_failure(
                    target_node,
                    class,
                    true,
                    HandshakeError::Transport(err.to_string()),
                );
            }
            Err(_) => {
                state.record_handshake_failure(target_node, class, true, HandshakeError::Timeout);
            }
        }

        if nudge_rx.has_changed().unwrap_or(false) {
            let _ = nudge_rx.borrow_and_update();
            attempt = 0;
            continue;
        }
        if !wait_backoff(&state.limits, &mut attempt, &mut nudge_rx, &mut stop_rx).await {
            break;
        }
    }
}

async fn wait_for_park_wakeup(
    topology_rx: &mut watch::Receiver<u64>,
    nudge_rx: &mut watch::Receiver<u64>,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        changed = stop_rx.changed() => changed.is_ok() && !*stop_rx.borrow(),
        changed = topology_rx.changed() => changed.is_ok(),
        changed = nudge_rx.changed() => changed.is_ok(),
    }
}

async fn wait_for_nudge_or_stop(
    nudge_rx: &mut watch::Receiver<u64>,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        changed = stop_rx.changed() => changed.is_ok() && !*stop_rx.borrow(),
        changed = nudge_rx.changed() => changed.is_ok(),
    }
}

fn same_handshake_error_kind(a: &HandshakeError, b: &HandshakeError) -> bool {
    match (a, b) {
        (HandshakeError::Transport(_), HandshakeError::Transport(_)) => true,
        (
            HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot: a, .. }),
            HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot: b, .. }),
        )
        | (
            HandshakeError::LocalReject(HandshakeReject::NodeRemoved { slot: a, .. }),
            HandshakeError::LocalReject(HandshakeReject::NodeRemoved { slot: b, .. }),
        ) => a == b,
        _ => a == b,
    }
}

pub(crate) async fn wait_for_true(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Sleeps for a jittered exponential backoff interval, returning `false` if
/// stopped or `true` if ready to dial again (waking early if this peer's
/// target changed).
async fn wait_backoff(
    limits: &PeerLimits,
    attempt: &mut u32,
    nudge_rx: &mut watch::Receiver<u64>,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    *attempt = attempt.saturating_add(1);
    let delay = jittered_backoff(limits.reconnect_base, limits.reconnect_max, *attempt);
    tokio::select! {
        biased;
        changed = stop_rx.changed() => changed.is_ok() && !*stop_rx.borrow(),
        changed = nudge_rx.changed() => {
            if changed.is_err() {
                return false;
            }
            *attempt = 0;
            true
        }
        _ = tokio::time::sleep(delay) => true,
    }
}

pub(crate) fn jittered_backoff(base: Duration, max: Duration, attempt: u32) -> Duration {
    let base_ms = u64::try_from(base.as_millis()).unwrap_or(50).max(1);
    let max_ms = u64::try_from(max.as_millis()).unwrap_or(1_000).max(base_ms);
    let shift = attempt.saturating_sub(1).min(10);
    let ceiling = base_ms.saturating_mul(1u64 << shift).min(max_ms);
    let mut rand_bytes = [0u8; 8];
    let jitter_ms = if getrandom::fill(&mut rand_bytes).is_ok() {
        let sample = u64::from_le_bytes(rand_bytes);
        sample % ceiling.saturating_add(1)
    } else {
        ceiling / 2
    };
    Duration::from_millis(jitter_ms.max(1))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use autobus_core::id::{ClusterId, GenerationId, ReplicaId};
    use autobus_core::registry::{ClusterView, NodeView, Settings};
    use tokio::net::TcpListener;

    use super::*;
    use crate::peer::PeerAcceptor;
    use crate::peer::link::run_inbound_connection;

    fn test_view(
        applied: Slot,
        s1: &NodeSigner,
        url1: String,
        s2: &NodeSigner,
        url2: String,
        n2_state: NodeState,
    ) -> Arc<RegistryView> {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            NodeView {
                key: s1.node_key(),
                url: url1,
                boot: Some(Slot(5)),
                ..crate::test_views::plain_node(1)
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                key: s2.node_key(),
                url: url2,
                state: n2_state,
                boot: Some(Slot(6)),
                ..crate::test_views::plain_node(2)
            },
        );
        Arc::new(RegistryView {
            applied,
            time_ms: 1_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x41; 16]),
                cluster_version: 1,
                generations: vec![GenerationId([0x42; 16])],
                begins: vec![Slot(0)],
                destroyed: std::collections::BTreeSet::new(),
                admins_only: false,
                shard_count: 16,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: Vec::new(),
        })
    }

    #[test]
    fn jittered_backoff_stays_within_bounded_exponential_ceiling() {
        let base = Duration::from_millis(50);
        let max = Duration::from_millis(1_000);
        for attempt in 1..=20 {
            let expected_cap = base
                .as_millis()
                .saturating_mul(1u128 << (attempt - 1).min(10))
                .min(max.as_millis()) as u64;
            for _ in 0..64 {
                let d = jittered_backoff(base, max, attempt);
                assert!(d >= Duration::from_millis(1));
                assert!(d <= Duration::from_millis(expected_cap));
            }
        }
    }

    /// The registry goes on every second, and each change of the words would be
    /// one more line in the log.
    #[test]
    fn a_peer_of_another_history_is_refused_with_the_same_words_as_time_goes_on() {
        let (s1, s2) = (NodeSigner::generate(), NodeSigner::generate());
        let local = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        // Node 2 is on record with a start in slot 6.
        let refused = |applied| {
            let state = NodeState::Active;
            let view = test_view(applied, &s1, String::new(), &s2, String::new(), state);
            let claimed = Some(Slot(8));
            match validate_peer_in_view(&view, local, NodeId(2), claimed, LinkClass::Control) {
                Err(PeerViewReject::Other(reject)) => Some(reject),
                Err(_) => panic!("refused for another reason"),
                Ok(_) => None,
            }
        };
        assert_eq!(refused(Slot(7)), None);
        let words = HandshakeReject::Protocol(other_history(NodeId(2), Slot(8)));
        assert_eq!(refused(Slot(8)), Some(words.clone()));
        assert_eq!(refused(Slot(9)), Some(words));
    }

    /// Deterministically reproduces the parked-dialer schedule: a dialer parks
    /// when `peer_url` is `None` (blocked), then `update()` unblocks the peer
    /// WITHOUT sending a per-worker nudge (matching `reconcile_dialers` when
    /// the target tuple is unchanged). The parked dialer must wake on the
    /// topology update and establish the outbound link.
    #[tokio::test]
    async fn parked_dialer_wakes_on_unblock_without_nudge() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url2 = format!("ws://{}", listener.local_addr().expect("addr"));
        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let blocked_view = test_view(
            Slot(10),
            &s1,
            "ws://127.0.0.1:1".into(),
            &s2,
            url2.clone(),
            NodeState::Blocked,
        );
        let active_view = test_view(
            Slot(11),
            &s1,
            "ws://127.0.0.1:1".into(),
            &s2,
            url2,
            NodeState::Active,
        );
        let local1 = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        let local2 = PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        };

        let (ctrl_tx1, mut ctrl_rx1) = mpsc::channel(16);
        let (data_tx1, _data_rx1) = mpsc::channel(16);
        let (bulk_tx1, _bulk_rx1) = mpsc::channel(16);
        let (state1, _topo_rx1, _shut_rx1) = PeerState::new(
            PeerConfig::new(s1, blocked_view, local1),
            EventSenders {
                control: ctrl_tx1,
                data: data_tx1,
                bulk: bulk_tx1,
            },
            false,
        );

        let (ctrl_tx2, _ctrl_rx2) = mpsc::channel(16);
        let (data_tx2, _data_rx2) = mpsc::channel(16);
        let (bulk_tx2, _bulk_rx2) = mpsc::channel(16);
        let (state2, _topo_rx2, _shut_rx2) = PeerState::new(
            PeerConfig::new(s2, Arc::clone(&active_view), local2),
            EventSenders {
                control: ctrl_tx2,
                data: data_tx2,
                bulk: bulk_tx2,
            },
            false,
        );

        let (_srv_shut_tx, srv_shut_rx) = watch::channel(false);
        let state2_bg = Arc::clone(&state2);
        let accept_task = tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await
                && let Ok(ws) = tokio_tungstenite::accept_async(tcp).await
            {
                let permit = state2_bg.acquire_handshake().expect("handshake permit");
                run_inbound_connection(ws, state2_bg, srv_shut_rx, permit).await;
            }
        });
        let _keep_acceptor_type = std::marker::PhantomData::<PeerAcceptor>;

        let (_nudge_tx, nudge_rx) = watch::channel(0u64);
        let (stop_tx, stop_rx) = watch::channel(false);
        let topo_rx = state1.subscribe_topology();
        let dialer_handle = tokio::spawn(dialer_loop(
            Arc::clone(&state1),
            NodeId(2),
            LinkClass::Control,
            nudge_rx,
            topo_rx,
            stop_rx,
        ));

        // Let the dialer read peer_url == None and enter its parked select.
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Unblock via update() without ever touching _nudge_tx.
        state1.update(active_view, local1);

        let up_origin = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(ev) = ctrl_rx1.recv().await {
                if let PeerEvent::Up { origin } = ev
                    && origin.peer.node == NodeId(2)
                    && origin.dialed
                {
                    return origin;
                }
            }
            panic!("channel closed before Up");
        })
        .await
        .expect("parked dialer must wake on topology update without a worker nudge");
        assert_eq!(up_origin.peer.node, NodeId(2));

        let _ = stop_tx.send(true);
        state1.shutdown();
        state2.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), dialer_handle).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), accept_task).await;
    }

    #[tokio::test]
    async fn handshake_failure_dedup_groups_transport_errors_and_emits_on_kind_change() {
        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let view = test_view(
            Slot(10),
            &s1,
            "ws://127.0.0.1:1".into(),
            &s2,
            "ws://127.0.0.1:2".into(),
            NodeState::Active,
        );
        let local1 = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        let (ctrl_tx, mut ctrl_rx) = mpsc::channel(16);
        let (data_tx, _data_rx) = mpsc::channel(16);
        let (bulk_tx, _bulk_rx) = mpsc::channel(16);
        let (state, _topo_rx, _shut_rx) = PeerState::new(
            PeerConfig::new(s1, view, local1),
            EventSenders {
                control: ctrl_tx,
                data: data_tx,
                bulk: bulk_tx,
            },
            false,
        );

        let e1 = HandshakeError::Transport("Connection reset by peer (os error 104)".into());
        let e2 = HandshakeError::Transport("Connection refused (os error 111)".into());
        let e3 = HandshakeError::Timeout;

        state.record_handshake_failure(NodeId(2), LinkClass::Control, true, e1.clone());
        state.record_handshake_failure(NodeId(2), LinkClass::Control, true, e2.clone());
        // Latest transport detail is recorded, but only one event was emitted.
        assert_eq!(
            state.last_handshake_error(NodeId(2), LinkClass::Control),
            Some(e2)
        );
        assert_eq!(
            ctrl_rx.try_recv().ok(),
            Some(PeerEvent::HandshakeFailed {
                node: Some(NodeId(2)),
                class: Some(LinkClass::Control),
                dialed: true,
                error: e1,
            })
        );
        assert!(ctrl_rx.try_recv().is_err());

        // Switching to a different kind emits a new event.
        state.record_handshake_failure(NodeId(2), LinkClass::Control, true, e3.clone());
        assert_eq!(
            state.last_handshake_error(NodeId(2), LinkClass::Control),
            Some(e3.clone())
        );
        assert_eq!(
            ctrl_rx.try_recv().ok(),
            Some(PeerEvent::HandshakeFailed {
                node: Some(NodeId(2)),
                class: Some(LinkClass::Control),
                dialed: true,
                error: e3,
            })
        );
    }
}
