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
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::RegistryView;
use autobus_core::wire::{JoinAnswer, JoinRequest};
use hyper_util::rt::TokioIo;
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;

use crate::client::build_tls_config;
use crate::peer::link::{
    run_dial_join, run_inbound_connection, run_probe, run_probe_only_connection,
};
use crate::peer::manager::{EventSenders, PeerRunner, PeerState};
use crate::peer::proto::{WIRE_VERSION_MAX, WIRE_VERSION_MIN};

pub use crate::peer::link::{
    HandshakeError, JoinError, JoinLink, JoinOutcome, ProbeError, ProbeResult,
};
pub use crate::peer::manager::PeerRunner as PeerTransportRunner;
pub use crate::peer::proto::{HandshakeReject, peer_endpoint_url};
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
    pub(crate) fn queue_bounds(&self, class: LinkClass) -> (usize, usize) {
        match class {
            LinkClass::Control => (self.control_queue_bytes, self.control_queue_msgs),
            LinkClass::Data => (self.data_queue_bytes, self.data_queue_msgs),
            LinkClass::Bulk => (self.bulk_queue_bytes, self.bulk_queue_msgs),
        }
    }
}

/// Configuration for building a [`PeerTransport`].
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
    /// Peer booted a newer slot superseding this link's incarnation.
    Superseded {
        /// The superseding boot slot.
        by: Slot,
    },
    /// Peer's advertised URL changed; outbound link is redialing the new URL.
    UrlChanged,
    /// Local node's own `PeerId` changed (for example, `Boot` applied).
    LocalBootChanged,
    /// Replaced by a newer authenticated link for the same peer and class.
    Replaced,
    /// Local transport is shutting down.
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
    },
    /// An unadmitted node proved ownership of `key` on `/_autobus/peer` and
    /// asked to join the cluster. Delivered on [`PeerReceivers::control`];
    /// answer via [`PeerHandle::answer_join`].
    Join {
        /// Connection identifier to pass to [`PeerHandle::answer_join`].
        link: u64,
        /// Verified Ed25519 public key of the joining node.
        key: NodeKey,
        /// Signed join request carrying the token secret and node metadata.
        request: JoinRequest,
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
    /// Sends `message` on the outbound link this node dialed to `(to, class)`.
    /// Never blocks; returns [`PeerSendError::Full`] if the link queue is full.
    pub fn try_send(
        &self,
        to: NodeId,
        class: LinkClass,
        message: PeerMessage,
    ) -> Result<(), PeerSendError> {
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

/// Connects to `seed_url` (`/_autobus/peer`) with an unadmitted [`NodeSigner`],
/// verifies the seed's cluster ID and signature, sends `request` bound to
/// `signer`'s Ed25519 signature, receives [`JoinAnswer`], and on admission
/// returns a live [`JoinLink`] over the exact same WebSocket connection.
pub async fn dial_join(
    seed_url: &str,
    signer: &NodeSigner,
    request: JoinRequest,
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
        Self {
            mode: AcceptorMode::ProbeOnly {
                signer: Arc::new(signer),
                max_peer_connections: max_peer_connections.max(1),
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

    pub(crate) fn is_shutting_down(&self) -> bool {
        match &self.mode {
            AcceptorMode::Full(state) => state.is_shutting_down(),
            AcceptorMode::ProbeOnly { .. } => false,
        }
    }

    pub(crate) async fn accept_ws(&self, ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>) {
        match &self.mode {
            AcceptorMode::Full(state) => run_inbound_connection(ws, Arc::clone(state)).await,
            AcceptorMode::ProbeOnly {
                signer, timeout, ..
            } => run_probe_only_connection(ws, (**signer).clone(), *timeout).await,
        }
    }
}

/// Constructs the peer transport components:
/// - [`PeerRunner`]: run as a task to supervise outbound dialers.
/// - [`PeerHandle`]: passed to the node host loop for sends, probes, and topology updates.
/// - [`PeerReceivers`]: per-class bounded event receivers polled by the host loop.
/// - [`PeerAcceptor`]: attached to [`crate::ServerConfig::peer`] to serve `/_autobus/peer`.
pub fn peer_transport(config: PeerConfig) -> (PeerRunner, PeerHandle, PeerReceivers, PeerAcceptor) {
    let cap = config.limits.event_channel_capacity.max(1);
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
