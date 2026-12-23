//! Shared peer state, active link registry, and outbound dialer supervisor.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autobus_core::id::{NodeId, NodeKey, Slot};
use autobus_core::peer::{FRAME_BYTES, LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{NodeState, RegistryView};
use autobus_core::wire::JoinAnswer;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{Connector, connect_async_tls_with_config};

use crate::client::build_tls_config;
use crate::peer::link::{
    LinkOutbound, ProbeError, ProbeResult, run_outbound_connection, run_probe,
};
use crate::peer::proto::peer_endpoint_url;
use crate::peer::signer::NodeSigner;
use crate::peer::{
    DisconnectReason, PeerCatchUp, PeerConfig, PeerEvent, PeerLimits, PeerSendError,
};

struct RegisteredLink {
    origin: Origin,
    outbound: LinkOutbound,
    close_tx: watch::Sender<Option<DisconnectReason>>,
}

#[derive(Default)]
struct ActiveLinks {
    by_link_id: HashMap<u64, RegisteredLink>,
    outbound_index: HashMap<(NodeId, LinkClass), u64>,
    inbound_index: HashMap<(NodeId, LinkClass), u64>,
}

pub(crate) struct EventSenders {
    pub(crate) control: mpsc::Sender<PeerEvent>,
    pub(crate) data: mpsc::Sender<PeerEvent>,
    pub(crate) bulk: mpsc::Sender<PeerEvent>,
}

pub(crate) struct PeerState {
    pub(crate) signer: NodeSigner,
    pub(crate) limits: PeerLimits,
    pub(crate) min_version: u16,
    pub(crate) max_version: u16,
    catch_up: Option<PeerCatchUp>,
    view: Mutex<Arc<RegistryView>>,
    local: Mutex<PeerId>,
    next_link_id: AtomicU64,
    shutting_down: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    topology_seq: AtomicU64,
    topology_tx: watch::Sender<u64>,
    links: Mutex<ActiveLinks>,
    pending_joins: Mutex<HashMap<u64, oneshot::Sender<JoinAnswer>>>,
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
        let state = Arc::new(Self {
            signer: config.signer,
            limits: config.limits,
            min_version: config.min_version,
            max_version: config.max_version,
            catch_up: config.catch_up,
            view: Mutex::new(config.view),
            local: Mutex::new(config.local),
            next_link_id: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            shutdown_tx,
            topology_seq: AtomicU64::new(0),
            topology_tx,
            links: Mutex::new(ActiveLinks::default()),
            pending_joins: Mutex::new(HashMap::new()),
            events,
            tls_config,
            dial_bulk,
        });
        (state, topology_rx, shutdown_rx)
    }

    pub(crate) fn register_pending_join(&self, link: u64, tx: oneshot::Sender<JoinAnswer>) -> bool {
        if self.is_shutting_down() {
            return false;
        }
        let mut pending = self
            .pending_joins
            .lock()
            .expect("pending_joins lock poisoned");
        if self.is_shutting_down() {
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

    pub(crate) async fn run_catch_up(
        &self,
        target_slot: Slot,
        timeout: Duration,
    ) -> Option<Arc<RegistryView>> {
        let hook = self.catch_up.as_ref()?;
        let fut = hook(target_slot);
        let refreshed = tokio::time::timeout(timeout, fut).await.ok().flatten()?;
        {
            let mut guard = self.view.lock().expect("peer view lock poisoned");
            if refreshed.applied > guard.applied {
                *guard = Arc::clone(&refreshed);
            }
        }
        Some(refreshed)
    }

    pub(crate) fn register_link(
        &self,
        origin: Origin,
        outbound: LinkOutbound,
        close_tx: watch::Sender<Option<DisconnectReason>>,
    ) -> bool {
        if self.is_shutting_down() {
            return false;
        }
        let mut links = self.links.lock().expect("peer links lock poisoned");
        if self.is_shutting_down() {
            return false;
        }
        let key = (origin.peer.node, origin.class);
        let replaced_id = if origin.dialed {
            links.outbound_index.insert(key, origin.link)
        } else {
            links.inbound_index.insert(key, origin.link)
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
            },
        );
        true
    }

    pub(crate) fn unregister_link(&self, origin: Origin) {
        let mut links = self.links.lock().expect("peer links lock poisoned");
        links.by_link_id.remove(&origin.link);
        let key = (origin.peer.node, origin.class);
        let index = if origin.dialed {
            &mut links.outbound_index
        } else {
            &mut links.inbound_index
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
    ) -> Result<(), PeerSendError> {
        let outbound = {
            let links = self.links.lock().expect("peer links lock poisoned");
            let Some(&link_id) = links.outbound_index.get(&(to, class)) else {
                let view = self.view.lock().expect("peer view lock poisoned");
                if !view.nodes.contains_key(&to) {
                    return Err(PeerSendError::UnknownPeer);
                }
                return Err(PeerSendError::Disconnected);
            };
            links.by_link_id.get(&link_id).map(|r| r.outbound.clone())
        };
        match outbound {
            Some(sender) => sender.try_send(message),
            None => Err(PeerSendError::Disconnected),
        }
    }

    pub(crate) fn reply(&self, origin: Origin, message: PeerMessage) -> Result<(), PeerSendError> {
        let outbound = {
            let links = self.links.lock().expect("peer links lock poisoned");
            links
                .by_link_id
                .get(&origin.link)
                .map(|r| r.outbound.clone())
        };
        match outbound {
            Some(sender) => sender.try_send(message),
            None => Err(PeerSendError::Disconnected),
        }
    }

    pub(crate) fn update(&self, new_view: Arc<RegistryView>, new_local: PeerId) {
        let (old_view, old_local) = {
            let mut vg = self.view.lock().expect("peer view lock poisoned");
            let mut lg = self.local.lock().expect("peer local lock poisoned");
            let prev_v = std::mem::replace(&mut *vg, Arc::clone(&new_view));
            let prev_l = std::mem::replace(&mut *lg, new_local);
            (prev_v, prev_l)
        };

        // Close any active links invalidated by the new registry state or our
        // own boot transition (a link's NodeId and boot_slot remain fixed for
        // its lifetime).
        let local_boot_changed = old_local != new_local;
        {
            let links = self.links.lock().expect("peer links lock poisoned");
            for reg in links.by_link_id.values() {
                if local_boot_changed {
                    let _ = reg.close_tx.send(Some(DisconnectReason::LocalBootChanged));
                    continue;
                }
                let peer_node = reg.origin.peer.node;
                match new_view.nodes.get(&peer_node) {
                    None => {
                        let _ = reg.close_tx.send(Some(DisconnectReason::Blocked));
                    }
                    Some(node_view) => {
                        if !matches!(node_view.state, NodeState::Active | NodeState::Draining) {
                            let _ = reg.close_tx.send(Some(DisconnectReason::Blocked));
                            continue;
                        }
                        if let (Some(link_boot), Some(cur_boot)) =
                            (reg.origin.peer.boot, node_view.boot)
                            && link_boot < cur_boot
                        {
                            let _ = reg
                                .close_tx
                                .send(Some(DisconnectReason::Superseded { by: cur_boot }));
                            continue;
                        }
                        if reg.origin.dialed
                            && old_view
                                .nodes
                                .get(&peer_node)
                                .is_some_and(|old_n| old_n.url != node_view.url)
                        {
                            let _ = reg.close_tx.send(Some(DisconnectReason::UrlChanged));
                        }
                    }
                }
            }
        }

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

    fn desired_outbound_targets(&self) -> HashMap<(NodeId, LinkClass), String> {
        let (view, local) = self.snapshot();
        let mut out = HashMap::new();
        for (&node_id, node_view) in view.nodes.iter() {
            if node_id == local.node {
                continue;
            }
            if !matches!(node_view.state, NodeState::Active | NodeState::Draining) {
                continue;
            }
            out.insert((node_id, LinkClass::Control), node_view.url.clone());
            if local.boot.is_some() && node_view.boot.is_some() {
                out.insert((node_id, LinkClass::Data), node_view.url.clone());
            }
            if self.dial_bulk {
                out.insert((node_id, LinkClass::Bulk), node_view.url.clone());
            }
        }
        out
    }
}

struct DialerWorker {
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
        if !desired.contains_key(&key)
            && let Some(worker) = workers.remove(&key)
        {
            // Signal graceful stop and let the active link finish teardown and
            // emit PeerEvent::Down rather than aborting it mid-cleanup.
            let _ = worker.stop_tx.send(true);
            let handle = worker.handle;
            draining.spawn(async move {
                let _ = handle.await;
            });
        }
    }

    for (key, _url) in desired {
        if let Some(worker) = workers.get(&key) {
            let _ = worker.nudge_tx.send(seq);
        } else {
            let (nudge_tx, nudge_rx) = watch::channel(seq);
            let (stop_tx, stop_rx) = watch::channel(false);
            let task_state = Arc::clone(state);
            let handle = tokio::spawn(dialer_loop(task_state, key.0, key.1, nudge_rx, stop_rx));
            workers.insert(
                key,
                DialerWorker {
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
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut attempt: u32 = 0;

    loop {
        if *stop_rx.borrow() || state.is_shutting_down() {
            break;
        }
        let Some(raw_url) = state.peer_url(target_node) else {
            break;
        };
        let Ok(ws_url) = peer_endpoint_url(&raw_url) else {
            if wait_backoff(&state.limits, &mut attempt, &mut nudge_rx, &mut stop_rx).await {
                continue;
            }
            break;
        };

        let Ok(tls) = state.tls_config() else {
            break;
        };

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(FRAME_BYTES);
        ws_cfg.max_frame_size = Some(FRAME_BYTES);

        let dial_res = tokio::select! {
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

        if let Ok(Ok((ws, _))) = dial_res
            && let Ok(reason) =
                run_outbound_connection(ws, Arc::clone(&state), target_node, class, ws_url).await
        {
            attempt = 0;
            if matches!(
                reason,
                DisconnectReason::Shutdown | DisconnectReason::Blocked
            ) {
                break;
            }
            if matches!(
                reason,
                DisconnectReason::UrlChanged
                    | DisconnectReason::Superseded { .. }
                    | DisconnectReason::LocalBootChanged
            ) {
                // Immediate redial when topology explicitly moved.
                continue;
            }
        }

        if !wait_backoff(&state.limits, &mut attempt, &mut nudge_rx, &mut stop_rx).await {
            break;
        }
    }
}

/// Sleeps for a jittered exponential backoff interval, returning `false` if
/// stopped or `true` if ready to dial again (waking early if topology changed).
async fn wait_backoff(
    limits: &PeerLimits,
    attempt: &mut u32,
    nudge_rx: &mut watch::Receiver<u64>,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    *attempt = attempt.saturating_add(1);
    let delay = jittered_backoff(limits.reconnect_base, limits.reconnect_max, *attempt);
    tokio::select! {
        _ = stop_rx.changed() => !*stop_rx.borrow(),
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

fn jittered_backoff(base: Duration, max: Duration, attempt: u32) -> Duration {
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
