//! Authenticated inter-node WebSocket links sharing `/_autobus/peer`.
//!
//! Each node dials separate links per [`LinkClass`] to active or draining
//! peers, authenticating both ends with pinned Ed25519 node keys (`NodeKey`).
//! Control messages stay strictly unchunked (`<= MAX_UNCHUNKED`), while data
//! and bulk links chunk larger payloads into `<= FRAME_BYTES` WebSocket frames
//! with bounded reassembly. Nothing is replayed after a drop.

pub mod link;
pub mod manager;
pub mod proto;
pub mod signer;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{NodeId, NodeKey, Slot};
use autobus_core::metrics::Page;
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::RegistryView;
use autobus_core::wire::{JoinAnswer, SeedRequest};
use hyper_util::rt::TokioIo;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::WebSocketStream;

use crate::client::build_tls_config;
use crate::peer::link::{
    run_dial_join, run_inbound_connection, run_probe, run_probe_only_connection,
};
use crate::peer::manager::{EventSenders, HandshakePermit, HandshakePool, PeerRunner, PeerState};
use crate::peer::proto::{WIRE_VERSION_MAX, WIRE_VERSION_MIN};

pub use crate::peer::link::{
    HandshakeError, JoinError, JoinLink, JoinOutcome, ProbeError, ProbeResult,
};
pub use crate::peer::manager::PeerRunner as PeerTransportRunner;
pub use crate::peer::proto::{
    HandshakeReject, MAX_DIALED_URL_BYTES, MAX_HANDSHAKE_FRAME_BYTES, NodeRemovedTranscriptInput,
    build_node_removed_transcript, peer_endpoint_url,
};
pub use crate::peer::signer::{NodeSigner, verify_node_signature};

/// Boxed future returned by [`PeerCatchUp`].
pub type CatchUpFuture = Pin<Box<dyn Future<Output = Option<Arc<RegistryView>>> + Send>>;

/// Callback invoked during a peer handshake when the peer's node ID is absent
/// from the local registry view or presents a newer boot/registry slot, giving
/// the node a chance to catch up before admitting or rejecting the connection.
pub type PeerCatchUp = Arc<dyn Fn(Slot) -> CatchUpFuture + Send + Sync>;

/// Per-link resource, queue, and timing limits for `/_autobus/peer`.
#[derive(Clone, Debug)]
pub struct PeerLimits {
    /// Maximum concurrent accepted `/_autobus/peer` connections, isolated from
    /// the client WebSocket connection limit.
    pub max_peer_connections: usize,
    /// Maximum unauthenticated `/_autobus/peer` handshakes in flight at once,
    /// so stalled unauthenticated dials cannot consume all established peer
    /// connection slots.
    pub max_concurrent_handshakes: usize,
    /// Upper bound for completing the 3-step peer handshake (including catch-up).
    pub handshake_timeout: Duration,
    /// Upper bound for the seed to process a [`PeerEvent::Join`] request
    /// (catch-up, dial-back probe, and `Admit` proposal) before dropping it.
    pub join_timeout: Duration,
    /// Upper bound for a single outbound WebSocket write before closing the link.
    pub write_timeout: Duration,
    /// Interval between application-level keepalive pings on an active link.
    pub keepalive_interval: Duration,
    /// Maximum silence from a peer before closing the link as idle.
    pub idle_timeout: Duration,
    /// Outbound queue byte limit for a `Control` link.
    pub control_queue_bytes: usize,
    /// Outbound queue message limit for a `Control` link.
    pub control_queue_msgs: usize,
    /// Outbound queue byte limit for a `Data` link.
    pub data_queue_bytes: usize,
    /// Outbound queue message limit for a `Data` link.
    pub data_queue_msgs: usize,
    /// Outbound queue byte limit for a `Bulk` link.
    pub bulk_queue_bytes: usize,
    /// Outbound queue message limit for a `Bulk` link.
    pub bulk_queue_msgs: usize,
    /// Bounded capacity of each per-class [`PeerEvent`] receiver channel.
    pub event_channel_capacity: usize,
    /// Initial redial backoff delay.
    pub reconnect_base: Duration,
    /// Maximum redial backoff delay.
    pub reconnect_max: Duration,
    /// Upper bound for awaiting peer tasks during shutdown.
    pub shutdown_timeout: Duration,
}

impl Default for PeerLimits {
    fn default() -> Self {
        Self {
            max_peer_connections: 256,
            max_concurrent_handshakes: 32,
            handshake_timeout: Duration::from_secs(5),
            join_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(3),
            keepalive_interval: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(4),
            control_queue_bytes: 4 * 1024 * 1024,
            control_queue_msgs: 1024,
            data_queue_bytes: 16 * 1024 * 1024,
            data_queue_msgs: 2048,
            bulk_queue_bytes: 8 * 1024 * 1024,
            bulk_queue_msgs: 512,
            event_channel_capacity: 512,
            reconnect_base: Duration::from_millis(50),
            reconnect_max: Duration::from_secs(1),
            shutdown_timeout: Duration::from_secs(1),
        }
    }
}

impl PeerLimits {
    /// Clamps degenerate values so timer creation and queue bounds cannot panic
    /// or make links unusable.
    pub(crate) fn sanitized(mut self) -> Self {
        self.max_peer_connections = self.max_peer_connections.max(1);
        self.max_concurrent_handshakes = self
            .max_concurrent_handshakes
            .max(1)
            .min(self.max_peer_connections);
        self.handshake_timeout = self.handshake_timeout.max(Duration::from_millis(50));
        self.join_timeout = self.join_timeout.max(Duration::from_millis(50));
        self.write_timeout = self.write_timeout.max(Duration::from_millis(10));
        self.keepalive_interval = self.keepalive_interval.max(Duration::from_millis(10));
        self.idle_timeout = self
            .idle_timeout
            .max(self.keepalive_interval + Duration::from_millis(10));
        self.control_queue_bytes = self.control_queue_bytes.max(1);
        self.control_queue_msgs = self.control_queue_msgs.max(1);
        self.data_queue_bytes = self.data_queue_bytes.max(1);
        self.data_queue_msgs = self.data_queue_msgs.max(1);
        self.bulk_queue_bytes = self.bulk_queue_bytes.max(1);
        self.bulk_queue_msgs = self.bulk_queue_msgs.max(1);
        self.event_channel_capacity = self.event_channel_capacity.max(1);
        self.reconnect_base = self.reconnect_base.max(Duration::from_millis(1));
        self.reconnect_max = self.reconnect_max.max(self.reconnect_base);
        self.shutdown_timeout = self.shutdown_timeout.max(Duration::from_millis(10));
        self
    }

    pub(crate) fn queue_bounds(&self, class: LinkClass) -> (usize, usize) {
        match class {
            LinkClass::Control => (self.control_queue_bytes, self.control_queue_msgs),
            LinkClass::Data => (self.data_queue_bytes, self.data_queue_msgs),
            LinkClass::Bulk => (self.bulk_queue_bytes, self.bulk_queue_msgs),
        }
    }
}

/// Configuration for building a peer transport via [`peer_transport`].
#[derive(Clone)]
pub struct PeerConfig {
    /// Local node's Ed25519 signer (loaded by the node from `META/node.key`).
    pub signer: NodeSigner,
    /// Initial applied registry view.
    pub view: Arc<RegistryView>,
    /// Local node identity (`boot: None` while booting).
    pub local: PeerId,
    /// Queue, connection, and keepalive limits.
    pub limits: PeerLimits,
    /// Optional hook to catch up the local registry before rejecting an unknown
    /// or ahead peer during handshake.
    pub catch_up: Option<PeerCatchUp>,
    /// Optional custom PEM CA bundle for outgoing `wss://` peer dials and probes.
    pub ca_pem: Option<Vec<u8>>,
    /// Lowest wire protocol version advertised/accepted (defaults to `1`).
    pub min_version: u16,
    /// Highest wire protocol version advertised/accepted (defaults to `1`).
    pub max_version: u16,
}

impl PeerConfig {
    /// Creates a [`PeerConfig`] with default limits and wire protocol versions.
    pub fn new(signer: NodeSigner, view: Arc<RegistryView>, local: PeerId) -> Self {
        Self {
            signer,
            view,
            local,
            limits: PeerLimits::default(),
            catch_up: None,
            ca_pem: None,
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
        }
    }
}

/// Why a non-blocking send on a peer link failed immediately.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerSendError {
    /// The link's bounded send queue is full; nothing was queued.
    Full {
        /// Link class whose queue is full.
        class: LinkClass,
        /// Bytes currently queued on that link.
        queued_bytes: usize,
    },
    /// No active link exists for that peer/class or `Origin`.
    Disconnected,
    /// Target `NodeId` is absent from the registry view.
    UnknownPeer,
    /// Encoded message exceeded the link class maximum (`MAX_UNCHUNKED` or `MAX_CHUNKED`).
    TooLarge {
        /// Encoded byte length of the message.
        len: usize,
        /// Allowed limit for the class.
        limit: usize,
    },
}

impl fmt::Display for PeerSendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full {
                class,
                queued_bytes,
            } => write!(
                f,
                "peer {class:?} send queue full ({queued_bytes} bytes queued)"
            ),
            Self::Disconnected => f.write_str("peer link disconnected"),
            Self::UnknownPeer => f.write_str("unknown peer node id"),
            Self::TooLarge { len, limit } => {
                write!(f, "peer message {len} bytes exceeds class limit {limit}")
            }
        }
    }
}

impl std::error::Error for PeerSendError {}

/// Why an established peer link closed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DisconnectReason {
    /// Remote peer closed the connection or EOF occurred.
    PeerClosed,
    /// Socket or WebSocket transport error.
    IoError(String),
    /// No frame or keepalive pong arrived before `idle_timeout`.
    IdleTimeout,
    /// An outbound write stalled past `write_timeout`.
    WriteTimeout,
    /// Remote peer violated framing or pre-boot message rules.
    ProtocolError(String),
    /// Peer became `Blocked` or `Removed` in the registry.
    Blocked,
    /// Peer's or local node's incarnation was banned in the registry.
    Banned,
    /// Peer booted a newer slot superseding this link's incarnation.
    Superseded {
        /// The superseding boot slot.
        by: Slot,
    },
    /// Peer's advertised URL changed; outbound link is redialing the new URL.
    UrlChanged,
    /// Local node's own `PeerId` changed (for example, `Boot` applied).
    LocalBootChanged,
    /// Active recovery generation changed in the registry.
    GenerationChanged,
    /// Replaced by a newer authenticated link for the same peer and class.
    Replaced,
    /// Local transport or listener is shutting down.
    Shutdown,
}

/// Lifecycle and message events emitted per link class to the node host loop.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerEvent {
    /// An authenticated link came up.
    Up {
        /// The link's identity.
        origin: Origin,
    },
    /// An authenticated link went down; unsent messages were discarded.
    Down {
        /// The link's identity.
        origin: Origin,
        /// Why it closed.
        reason: DisconnectReason,
    },
    /// A complete message arrived on the link.
    Message {
        /// The link it arrived on (pass to [`PeerHandle::reply`] to answer on
        /// the exact same connection).
        origin: Origin,
        /// The decoded core peer message.
        message: PeerMessage,
        /// Monotonic arrival time captured right after the message's final
        /// frame was decoded, before waiting for space in the receiver queue.
        arrived: std::time::Instant,
    },
    /// A node proved ownership of `key` on `/_autobus/peer` and sent a
    /// [`SeedRequest`] (either to join the cluster or to rebind a lost
    /// registry). Delivered on [`PeerReceivers::control`]; answer via
    /// [`PeerHandle::answer_join`].
    Join {
        /// Connection identifier to pass to [`PeerHandle::answer_join`].
        link: u64,
        /// Verified Ed25519 public key of the requesting node.
        key: NodeKey,
        /// Signed seed request (`Join` or `Rebind`).
        request: SeedRequest,
    },
    /// A peer link handshake failed before reaching [`PeerEvent::Up`].
    ///
    /// Delivered on [`PeerReceivers::control`] via non-blocking `try_send` so
    /// unauthenticated floods can never backpressure live traffic.
    ///
    /// - Ordinary failures are deduplicated per `(node, class, dialed)` while
    ///   the failure kind stays unchanged and are best-effort if the control
    ///   queue is full.
    /// - Outbound removal (`dialed == true` and
    ///   `HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot, .. })`,
    ///   emitted only after verifying the acceptor's Ed25519 signature over
    ///   [`build_node_removed_transcript`] against the acceptor's pinned key
    ///   in the local registry view) and outbound block (`dialed == true` and
    ///   `HandshakeError::Rejected(HandshakeReject::NodeBlocked)`) are retried
    ///   on every subsequent refusal until [`PeerReceivers::control`] accepts
    ///   them. A full control queue therefore delays delivery until the next
    ///   refusal after space opens rather than losing the event.
    HandshakeFailed {
        /// Remote node ID when known.
        node: Option<NodeId>,
        /// Link class when known.
        class: Option<LinkClass>,
        /// Whether this node initiated the connection.
        dialed: bool,
        /// Structured handshake failure reason.
        error: HandshakeError,
    },
}

/// Per-class bounded event receivers so the node loop can prioritize `control`
/// ahead of `data` ahead of `bulk`.
pub struct PeerReceivers {
    /// Events from `Control` links.
    pub control: mpsc::Receiver<PeerEvent>,
    /// Events from `Data` links.
    pub data: mpsc::Receiver<PeerEvent>,
    /// Events from `Bulk` links.
    pub bulk: mpsc::Receiver<PeerEvent>,
}

/// Cloneable handle used by the node host loop to send messages, reply on
/// inbound links, push registry topology updates, and stop peer links.
#[derive(Clone)]
pub struct PeerHandle {
    state: Arc<PeerState>,
}

impl PeerHandle {
    /// Sends `message` on the outbound link this node dialed to `(to, class)`
    /// and returns the [`Origin`] of the connection that accepted it. Never
    /// blocks; returns [`PeerSendError::Full`] if the link queue is full.
    pub fn try_send(
        &self,
        to: NodeId,
        class: LinkClass,
        message: PeerMessage,
    ) -> Result<Origin, PeerSendError> {
        self.state.try_send(to, class, message)
    }

    /// Sends `message` back on the exact connection named by `origin`. Never
    /// blocks; fails with [`PeerSendError::Disconnected`] if that link is gone.
    pub fn reply(&self, origin: Origin, message: PeerMessage) -> Result<(), PeerSendError> {
        self.state.reply(origin, message)
    }

    /// Updates the peer set, pinned keys, advertised URLs, allowed states, and
    /// this node's own [`PeerId`]. Closes links to blocked/superseded peers and
    /// triggers redials for updated URLs or local boot changes.
    pub fn update(&self, view: Arc<RegistryView>, local: PeerId) {
        self.state.update(view, local);
    }

    /// Returns the most recent handshake failure recorded for `(node, class)`,
    /// preferring outbound dial failures when present, cleared for a direction
    /// once a link in that direction reaches `Up`.
    pub fn last_handshake_error(&self, node: NodeId, class: LinkClass) -> Option<HandshakeError> {
        self.state.last_handshake_error(node, class)
    }

    /// The most recent handshake failure recorded for `(node, class)` in one
    /// direction: `dialed` is true for the link this node dials. Cleared as
    /// `last_handshake_error` says.
    pub fn last_handshake_error_in(
        &self,
        node: NodeId,
        class: LinkClass,
        dialed: bool,
    ) -> Option<HandshakeError> {
        self.state.last_handshake_error_in(node, class, dialed)
    }

    /// The links with other nodes that are up now: current (not replaced),
    /// announced with [`PeerEvent::Up`], and not ordered closed. Each is named
    /// by the remote [`PeerId`] of the link (including its actual boot, or
    /// `None` before boot), its class, and whether this node dialed it. Read
    /// under one lock, so the answer is one moment's: no link in it had gone
    /// when another came.
    pub fn links_up(&self) -> Vec<(PeerId, LinkClass, bool)> {
        self.state.links_up()
    }

    /// Total count of unauthenticated/anonymous inbound `/_autobus/peer`
    /// handshake failures observed since startup.
    pub fn anonymous_handshake_failures(&self) -> u64 {
        self.state.anonymous_handshake_failures()
    }

    /// Writes the peer transport's current numbers (`autobus_peer_*`) onto `page`.
    pub fn write_metrics(&self, page: &mut Page) {
        self.state.write_metrics(page);
    }

    /// Opens a fresh connection to `url` (`/_autobus/peer`), verifying TLS
    /// against this transport's configured CA bundle when `wss://`, and returns
    /// the answering process's verified [`NodeKey`] and optional [`PeerId`].
    pub async fn probe(
        &self,
        url: &str,
        expected_key: Option<NodeKey>,
        timeout: Duration,
    ) -> Result<ProbeResult, ProbeError> {
        self.state.probe(url, expected_key, timeout).await
    }

    /// Answers an incoming [`PeerEvent::Join`] request on `link`.
    ///
    /// On [`JoinAnswer::Admitted { node, .. }`], the seed sends the answer and
    /// promotes that same connection into an authenticated `LinkClass::Bulk`
    /// link for `PeerId { node, boot: None }` (emitting [`PeerEvent::Up`] on
    /// [`PeerReceivers::bulk`]). On [`JoinAnswer::Refused`], the seed sends the
    /// refusal and closes the connection.
    pub fn answer_join(&self, link: u64, answer: JoinAnswer) -> Result<(), PeerSendError> {
        self.state.answer_join(link, answer)
    }

    /// Stops all outbound dialers and closes active peer links.
    pub fn shutdown(&self) {
        self.state.shutdown();
    }
}

/// Connects to `seed_url` (`/_autobus/peer`) with `signer`, verifies the seed's
/// cluster ID and signature, sends `request` (`Join` or `Rebind`) bound to
/// `signer`'s Ed25519 signature, receives [`JoinAnswer`], and on admission
/// returns a live [`JoinLink`] over the exact same WebSocket connection.
pub async fn dial_join(
    seed_url: &str,
    signer: &NodeSigner,
    request: SeedRequest,
    ca_pem: Option<&[u8]>,
    timeout: Duration,
) -> Result<JoinOutcome, JoinError> {
    let tls = build_tls_config(ca_pem).map_err(|e| JoinError::Config(e.to_string()))?;
    run_dial_join(seed_url, signer, request, tls, timeout).await
}

/// Standalone peer probe without a running [`PeerHandle`]. Opens a fresh
/// connection to `url` (`/_autobus/peer`), verifying TLS with `ca_pem` (or
/// public roots when `None`) for `wss://`, and returns the answering process's
/// verified [`NodeKey`] and optional [`PeerId`].
pub async fn probe_peer(
    url: &str,
    expected_key: Option<NodeKey>,
    ca_pem: Option<&[u8]>,
    timeout: Duration,
) -> Result<ProbeResult, ProbeError> {
    let tls = build_tls_config(ca_pem).map_err(|e| ProbeError::Config(e.to_string()))?;
    run_probe(url, expected_key, tls, timeout).await
}

#[derive(Clone)]
enum AcceptorMode {
    Full(Arc<PeerState>),
    ProbeOnly {
        signer: Arc<NodeSigner>,
        max_peer_connections: usize,
        handshake_pool: Arc<HandshakePool>,
        timeout: Duration,
    },
}

/// Inbound `/_autobus/peer` acceptor attached to [`ServerConfig::peer`][sc].
///
/// [sc]: crate::ServerConfig::peer
#[derive(Clone)]
pub struct PeerAcceptor {
    mode: AcceptorMode,
}

impl PeerAcceptor {
    /// Creates a lightweight acceptor that answers only identity probes with
    /// `peer: None` (used by a node before admission, such as during `join`
    /// dial-back).
    pub fn probe_only(signer: NodeSigner, max_peer_connections: usize) -> Self {
        let cap = max_peer_connections.max(1);
        Self {
            mode: AcceptorMode::ProbeOnly {
                signer: Arc::new(signer),
                max_peer_connections: cap,
                handshake_pool: HandshakePool::new(cap.min(32)),
                timeout: Duration::from_secs(5),
            },
        }
    }

    pub(crate) fn max_peer_connections(&self) -> usize {
        match &self.mode {
            AcceptorMode::Full(state) => state.limits.max_peer_connections,
            AcceptorMode::ProbeOnly {
                max_peer_connections,
                ..
            } => *max_peer_connections,
        }
    }

    pub(crate) fn acquire_handshake(&self) -> Option<HandshakePermit> {
        match &self.mode {
            AcceptorMode::Full(state) => state.acquire_handshake(),
            AcceptorMode::ProbeOnly { handshake_pool, .. } => handshake_pool.acquire(),
        }
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        match &self.mode {
            AcceptorMode::Full(state) => state.is_shutting_down(),
            AcceptorMode::ProbeOnly { .. } => false,
        }
    }

    pub(crate) fn write_metrics(&self, page: &mut Page) {
        if let AcceptorMode::Full(state) = &self.mode {
            state.write_metrics(page);
        }
    }

    pub(crate) async fn accept_ws(
        &self,
        ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
        server_shutdown_rx: watch::Receiver<bool>,
        handshake_permit: HandshakePermit,
    ) {
        match &self.mode {
            AcceptorMode::Full(state) => {
                run_inbound_connection(ws, Arc::clone(state), server_shutdown_rx, handshake_permit)
                    .await;
            }
            AcceptorMode::ProbeOnly {
                signer, timeout, ..
            } => {
                run_probe_only_connection(ws, (**signer).clone(), *timeout, handshake_permit).await;
            }
        }
    }
}

/// Constructs the peer transport components:
/// - [`PeerRunner`]: run as a task to supervise outbound dialers.
/// - [`PeerHandle`]: passed to the node host loop for sends, probes, and topology updates.
/// - [`PeerReceivers`]: per-class bounded event receivers polled by the host loop.
/// - [`PeerAcceptor`]: attached to [`crate::ServerConfig::peer`] to serve `/_autobus/peer`.
pub fn peer_transport(
    mut config: PeerConfig,
) -> (PeerRunner, PeerHandle, PeerReceivers, PeerAcceptor) {
    config.limits = config.limits.sanitized();
    let cap = config.limits.event_channel_capacity;
    let (ctrl_tx, ctrl_rx) = mpsc::channel(cap);
    let (data_tx, data_rx) = mpsc::channel(cap);
    let (bulk_tx, bulk_rx) = mpsc::channel(cap);
    let events = EventSenders {
        control: ctrl_tx,
        data: data_tx,
        bulk: bulk_tx,
    };
    let (state, topology_rx, shutdown_rx) = PeerState::new(config, events, true);
    let runner = PeerRunner::new(Arc::clone(&state), topology_rx, shutdown_rx);
    let handle = PeerHandle {
        state: Arc::clone(&state),
    };
    let acceptor = PeerAcceptor {
        mode: AcceptorMode::Full(state),
    };
    let receivers = PeerReceivers {
        control: ctrl_rx,
        data: data_rx,
        bulk: bulk_rx,
    };
    (runner, handle, receivers, acceptor)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use autobus_core::id::{ClusterId, GenerationId, ReplicaId, Roles, Slot};
    use autobus_core::registry::{ClusterView, NodeState, NodeView, Settings};
    use tokio::sync::watch;

    use super::*;
    use crate::peer::link::LinkOutbound;
    use crate::peer::manager::LinkAdmission;
    use crate::peer::proto::peer_endpoint_url;

    fn test_handle() -> PeerHandle {
        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let mut nodes = BTreeMap::new();
        for (id, signer, port) in [(1u64, &s1, 1u16), (2u64, &s2, 2u16)] {
            nodes.insert(
                NodeId(id),
                NodeView {
                    replica: ReplicaId(id as u32),
                    rebind: None,
                    key: signer.node_key(),
                    url: format!("ws://127.0.0.1:{port}"),
                    zone: None,
                    roles: Roles::ALL,
                    weight: 1,
                    state: NodeState::Active,
                    changed: Slot(1),
                    full: false,
                    up: true,
                    boot: Some(Slot(5)),
                    binary: None,
                    stopped: false,
                    suspected_by: BTreeMap::new(),
                    banned: Vec::new(),
                },
            );
        }
        let view = Arc::new(RegistryView {
            applied: Slot(10),
            time_ms: 1_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x11; 16]),
                cluster_version: 1,
                generations: vec![GenerationId([0x22; 16])],
                begins: vec![Slot(0)],
                destroyed: std::collections::BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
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
        });
        let local = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        let (_runner, handle, _rx, _acceptor) = peer_transport(PeerConfig::new(s1, view, local));
        handle
    }

    #[test]
    fn last_handshake_error_in_returns_each_direction_independently() {
        let handle = test_handle();
        let node = NodeId(2);
        let class = LinkClass::Control;
        let out_err = HandshakeError::Transport("Connection refused".into());
        let in_err = HandshakeError::LocalReject(HandshakeReject::NodeBlocked);

        assert_eq!(handle.last_handshake_error_in(node, class, true), None);
        assert_eq!(handle.last_handshake_error_in(node, class, false), None);

        // Dialed only.
        handle
            .state
            .record_handshake_failure(node, class, true, out_err.clone());
        assert_eq!(
            handle.last_handshake_error_in(node, class, true),
            Some(out_err.clone())
        );
        assert_eq!(handle.last_handshake_error_in(node, class, false), None);

        // Incoming only.
        handle.state.clear_handshake_failure(node, class, true);
        handle
            .state
            .record_handshake_failure(node, class, false, in_err.clone());
        assert_eq!(handle.last_handshake_error_in(node, class, true), None);
        assert_eq!(
            handle.last_handshake_error_in(node, class, false),
            Some(in_err.clone())
        );

        // Both at once: each direction returns its own error; existing helper
        // keeps preferring the dialed direction.
        handle
            .state
            .record_handshake_failure(node, class, true, out_err.clone());
        assert_eq!(
            handle.last_handshake_error_in(node, class, true),
            Some(out_err.clone())
        );
        assert_eq!(
            handle.last_handshake_error_in(node, class, false),
            Some(in_err)
        );
        assert_eq!(handle.last_handshake_error(node, class), Some(out_err));
    }

    #[test]
    fn links_up_reflects_announced_registrations_and_clears_on_unregister() {
        let handle = test_handle();
        let local = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        let generation = GenerationId([0x22; 16]);

        // Nothing up initially.
        assert!(handle.links_up().is_empty());

        // Registered but not yet announced does not appear in links_up.
        let out_origin = Origin {
            peer: PeerId {
                node: NodeId(2),
                boot: Some(Slot(5)),
            },
            class: LinkClass::Control,
            dialed: true,
            link: handle.state.next_link_id(),
        };
        let (max_bytes, max_msgs) = handle.state.limits.queue_bounds(LinkClass::Control);
        let out_outbound = LinkOutbound::for_test(LinkClass::Control, max_bytes, max_msgs);
        let (out_close_tx, _out_close_rx) = watch::channel(None);
        let out_admission = LinkAdmission {
            local,
            generation: Some(generation),
            dialed_url: Some(peer_endpoint_url("ws://127.0.0.1:2").expect("url")),
            catch_up_view: None,
            from_join: false,
            admitted_through: None,
        };
        handle
            .state
            .register_link(out_origin, out_outbound, out_close_tx, &out_admission)
            .expect("register outbound control");
        assert!(handle.links_up().is_empty());

        // Once announced, it appears with its PeerId, class, and direction.
        handle.state.mark_link_announced(out_origin.link);
        assert_eq!(
            handle.links_up(),
            vec![(out_origin.peer, LinkClass::Control, true)]
        );

        // A promoted join Bulk link (boot = None, incoming) counts once announced.
        let join_origin = Origin {
            peer: PeerId {
                node: NodeId(3),
                boot: None,
            },
            class: LinkClass::Bulk,
            dialed: false,
            link: handle.state.next_link_id(),
        };
        let (b_bytes, b_msgs) = handle.state.limits.queue_bounds(LinkClass::Bulk);
        let join_outbound = LinkOutbound::for_test(LinkClass::Bulk, b_bytes, b_msgs);
        let (join_close_tx, _join_close_rx) = watch::channel(None);
        let join_admission = LinkAdmission {
            local,
            generation: None,
            dialed_url: None,
            catch_up_view: None,
            from_join: true,
            admitted_through: Some(Slot(10)),
        };
        handle
            .state
            .register_link(join_origin, join_outbound, join_close_tx, &join_admission)
            .expect("register promoted join bulk");
        assert_eq!(
            handle.links_up(),
            vec![(out_origin.peer, LinkClass::Control, true)]
        );
        handle.state.mark_link_announced(join_origin.link);
        let up = handle.links_up();
        assert_eq!(up.len(), 2);
        assert!(up.contains(&(out_origin.peer, LinkClass::Control, true)));
        assert!(up.contains(&(join_origin.peer, LinkClass::Bulk, false)));

        // Unregistering immediately removes the link without consuming any Down.
        handle.state.unregister_link(out_origin);
        assert_eq!(
            handle.links_up(),
            vec![(join_origin.peer, LinkClass::Bulk, false)]
        );

        handle.state.unregister_link(join_origin);
        assert!(handle.links_up().is_empty());
    }

    #[test]
    fn links_up_excludes_closing_and_replaced_registrations() {
        let handle = test_handle();
        let local = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        let generation = GenerationId([0x22; 16]);
        let dialed_url = peer_endpoint_url("ws://127.0.0.1:2").expect("url");
        let n2_boot5 = PeerId {
            node: NodeId(2),
            boot: Some(Slot(5)),
        };
        let n2_unbooted = PeerId {
            node: NodeId(2),
            boot: None,
        };
        let n2_boot11 = PeerId {
            node: NodeId(2),
            boot: Some(Slot(11)),
        };

        let register_announced = |boot: Option<Slot>, class: LinkClass, dialed: bool| {
            let origin = Origin {
                peer: PeerId {
                    node: NodeId(2),
                    boot,
                },
                class,
                dialed,
                link: handle.state.next_link_id(),
            };
            let (max_bytes, max_msgs) = handle.state.limits.queue_bounds(class);
            let outbound = LinkOutbound::for_test(class, max_bytes, max_msgs);
            let (close_tx, close_rx) = watch::channel(None);
            let admission = LinkAdmission {
                local,
                generation: Some(generation),
                dialed_url: dialed.then(|| dialed_url.clone()),
                catch_up_view: None,
                from_join: false,
                admitted_through: None,
            };
            handle
                .state
                .register_link(origin, outbound, close_tx, &admission)
                .expect("register link");
            handle.state.mark_link_announced(origin.link);
            (origin, close_rx)
        };

        // 1. Five links with node 2 at boot 5 are registered and announced
        //    (incoming bulk is missing). Keep all close_rx receivers alive so
        //    none of these registrations have unregistered yet.
        let five = [
            (LinkClass::Control, true),
            (LinkClass::Control, false),
            (LinkClass::Data, true),
            (LinkClass::Data, false),
            (LinkClass::Bulk, true),
        ];
        let _old_links: Vec<_> = five
            .into_iter()
            .map(|(class, dialed)| register_announced(Some(Slot(5)), class, dialed))
            .collect();
        let up = handle.links_up();
        assert_eq!(up.len(), 5);
        for (class, dialed) in five {
            assert!(up.contains(&(n2_boot5, class, dialed)));
        }

        // 2. With no update applied yet (view still holds boot 5), a restarted
        //    process dials in on incoming bulk with no boot yet: links_up
        //    reports six entries, five at boot 5 and one at boot None (not
        //    peer_boot_at_register), so a caller sees they are not one boot's.
        let (_unbooted_in_bulk, _unbooted_in_bulk_rx) =
            register_announced(None, LinkClass::Bulk, false);
        let up = handle.links_up();
        assert_eq!(up.len(), 6);
        for (class, dialed) in five {
            assert!(up.contains(&(n2_boot5, class, dialed)));
        }
        assert!(up.contains(&(n2_unbooted, LinkClass::Bulk, false)));

        // 3. Still with no update applied, an incoming bulk with boot 11
        //    replaces the unbooted incoming bulk: links_up reports six
        //    entries, five at boot 5 and one at boot 11.
        let (_new_in_bulk, _new_in_bulk_rx) =
            register_announced(Some(Slot(11)), LinkClass::Bulk, false);
        let up = handle.links_up();
        assert_eq!(up.len(), 6);
        for (class, dialed) in five {
            assert!(up.contains(&(n2_boot5, class, dialed)));
        }
        assert!(up.contains(&(n2_boot11, LinkClass::Bulk, false)));

        // 4. Apply boot 11 for node 2: all five old boot-5 links are ordered
        //    closed, so links_up immediately drops all five before any task
        //    unregisters, leaving only the boot-11 incoming bulk link.
        let (old_view, _) = handle.state.snapshot();
        let mut new_nodes = (*old_view.nodes).clone();
        new_nodes.get_mut(&NodeId(2)).expect("node 2").boot = Some(Slot(11));
        let view_boot11 = Arc::new(RegistryView {
            applied: Slot(11),
            nodes: Arc::new(new_nodes),
            ..(*old_view).clone()
        });
        handle.update(view_boot11, local);
        assert_eq!(handle.links_up(), vec![(n2_boot11, LinkClass::Bulk, false)]);

        // 5. Outgoing control at boot 11 is registered, announced, and then
        //    replaced by a newer outgoing control registration without
        //    unregistering the old one.
        let (_old_out_ctrl, _old_out_ctrl_rx) =
            register_announced(Some(Slot(11)), LinkClass::Control, true);
        let up = handle.links_up();
        assert_eq!(up.len(), 2);
        assert!(up.contains(&(n2_boot11, LinkClass::Bulk, false)));
        assert!(up.contains(&(n2_boot11, LinkClass::Control, true)));

        let new_out_origin = Origin {
            peer: n2_boot11,
            class: LinkClass::Control,
            dialed: true,
            link: handle.state.next_link_id(),
        };
        let (max_bytes, max_msgs) = handle.state.limits.queue_bounds(LinkClass::Control);
        let new_outbound = LinkOutbound::for_test(LinkClass::Control, max_bytes, max_msgs);
        let (new_close_tx, _new_close_rx) = watch::channel(None);
        let new_admission = LinkAdmission {
            local,
            generation: Some(generation),
            dialed_url: Some(dialed_url),
            catch_up_view: None,
            from_join: false,
            admitted_through: None,
        };
        handle
            .state
            .register_link(new_out_origin, new_outbound, new_close_tx, &new_admission)
            .expect("register replacement outgoing control");

        // Replaced outgoing link is gone immediately even before the
        // replacement is announced.
        assert_eq!(handle.links_up(), vec![(n2_boot11, LinkClass::Bulk, false)]);

        // Once the replacement is announced, only the replacement counts (no
        // duplicate entry from the old un-unregistered registration).
        handle.state.mark_link_announced(new_out_origin.link);
        let up = handle.links_up();
        assert_eq!(up.len(), 2);
        assert!(up.contains(&(n2_boot11, LinkClass::Bulk, false)));
        assert!(up.contains(&(n2_boot11, LinkClass::Control, true)));

        // Unregistering the replacement leaves the old replaced registration
        // excluded as well.
        handle.state.unregister_link(new_out_origin);
        assert_eq!(handle.links_up(), vec![(n2_boot11, LinkClass::Bulk, false)]);
    }

    #[test]
    fn inbound_preboot_registration_coexists_with_booted_link_and_both_supersede_on_new_boot() {
        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let generation = GenerationId([0x43; 16]);
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            NodeView {
                replica: ReplicaId(1),
                rebind: None,
                key: s1.node_key(),
                url: "ws://127.0.0.1:7101".into(),
                zone: None,
                roles: Roles::ALL,
                weight: 1,
                state: NodeState::Active,
                changed: Slot(1),
                full: false,
                up: true,
                boot: Some(Slot(5)),
                binary: None,
                stopped: false,
                suspected_by: BTreeMap::new(),
                banned: Vec::new(),
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                replica: ReplicaId(2),
                rebind: None,
                key: s2.node_key(),
                url: "ws://127.0.0.1:7102".into(),
                zone: None,
                roles: Roles::ALL,
                weight: 1,
                state: NodeState::Active,
                changed: Slot(1),
                full: false,
                up: true,
                boot: Some(Slot(5)),
                binary: None,
                stopped: false,
                suspected_by: BTreeMap::new(),
                banned: Vec::new(),
            },
        );
        let view = Arc::new(RegistryView {
            applied: Slot(10),
            time_ms: 1_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([0x41; 16]),
                cluster_version: 1,
                generations: vec![generation],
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
        });
        let local = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };
        let (_runner, handle, _rx, _acceptor) =
            peer_transport(PeerConfig::new(s1, Arc::clone(&view), local));

        let register = |boot: Option<Slot>, class: LinkClass| {
            let origin = Origin {
                peer: PeerId {
                    node: NodeId(2),
                    boot,
                },
                class,
                dialed: false,
                link: handle.state.next_link_id(),
            };
            let (max_bytes, max_msgs) = handle.state.limits.queue_bounds(class);
            let outbound = LinkOutbound::for_test(class, max_bytes, max_msgs);
            let (close_tx, close_rx) = watch::channel(None);
            let admission = LinkAdmission {
                local,
                generation: Some(generation),
                dialed_url: None,
                catch_up_view: None,
                from_join: false,
                admitted_through: None,
            };
            handle
                .state
                .register_link(origin, outbound, close_tx, &admission)
                .expect("register link");
            handle.state.mark_link_announced(origin.link);
            (origin, close_rx)
        };

        let n2_boot5 = PeerId {
            node: NodeId(2),
            boot: Some(Slot(5)),
        };
        let n2_preboot = PeerId {
            node: NodeId(2),
            boot: None,
        };

        let (booted_origin, booted_rx) = register(Some(Slot(5)), LinkClass::Control);
        let (pre1_origin, pre1_rx) = register(None, LinkClass::Control);
        assert!(
            booted_rx.borrow().is_none(),
            "pre-boot must not close booted"
        );
        assert!(pre1_rx.borrow().is_none());
        let up = handle.links_up();
        assert_eq!(up.len(), 2);
        assert!(up.contains(&(n2_boot5, LinkClass::Control, false)));
        assert!(up.contains(&(n2_preboot, LinkClass::Control, false)));

        // A second pre-boot replaces only the previous pre-boot link.
        let (pre2_origin, pre2_rx) = register(None, LinkClass::Control);
        assert_eq!(*pre1_rx.borrow(), Some(DisconnectReason::Replaced));
        assert!(booted_rx.borrow().is_none());
        assert!(pre2_rx.borrow().is_none());
        handle.state.unregister_link(pre1_origin);
        let up = handle.links_up();
        assert_eq!(up.len(), 2);
        assert!(up.contains(&(n2_boot5, LinkClass::Control, false)));
        assert!(up.contains(&(n2_preboot, LinkClass::Control, false)));

        // A same-boot redial replaces only the booted link, leaving pre-boot alone.
        let (booted2_origin, booted2_rx) = register(Some(Slot(5)), LinkClass::Control);
        assert_eq!(*booted_rx.borrow(), Some(DisconnectReason::Replaced));
        assert!(booted2_rx.borrow().is_none());
        assert!(pre2_rx.borrow().is_none());
        handle.state.unregister_link(booted_origin);

        // Once a new boot applies in the registry, update() closes both as Superseded.
        let mut new_nodes = (*view.nodes).clone();
        new_nodes.get_mut(&NodeId(2)).expect("node 2").boot = Some(Slot(11));
        let view_boot11 = Arc::new(RegistryView {
            applied: Slot(11),
            nodes: Arc::new(new_nodes),
            ..(*view).clone()
        });
        handle.update(view_boot11, local);
        assert_eq!(
            *booted2_rx.borrow(),
            Some(DisconnectReason::Superseded { by: Slot(11) })
        );
        assert_eq!(
            *pre2_rx.borrow(),
            Some(DisconnectReason::Superseded { by: Slot(11) })
        );
        assert!(handle.links_up().is_empty());

        handle.state.unregister_link(booted2_origin);
        handle.state.unregister_link(pre2_origin);
    }
}
