//! Per-connection peer WebSocket handshake, framed send/receive loops,
//! keepalive, and bounded teardown.

use std::fmt;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{ClusterId, GenerationId, Incarnation, NodeId, NodeKey, ReplicaId, Slot};
use autobus_core::peer::{FRAME_BYTES, LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{Genesis, NodeState, RegistryView};
use autobus_core::wire::{JoinAnswer, JoinRefusal, SeedRequest};
use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};

use crate::metrics::PeerMetrics;
use crate::peer::manager::{
    HandshakePermit, HandshakeStage, LinkAdmission, PeerState, wait_for_true,
};
use crate::peer::proto::{
    ClientAuth, ClientHello, ConnectHello, DecodedFrame, FrameDecoder, HandshakeReject,
    HandshakeRole, JoinHello, JoinServerHello, JoinSubmit, LOCAL_CAPABILITIES,
    MAX_DIALED_URL_BYTES, MAX_HANDSHAKE_FRAME_BYTES, NodeRemovedTranscriptInput, PeerFrame,
    ProbeHello, ProbeReply, ServerAuthAck, ServerHandshakeMsg, ServerHello, TranscriptInput,
    WIRE_VERSION_MAX, WIRE_VERSION_MIN, build_join_challenge_transcript,
    build_join_submit_transcript, build_link_transcript, build_node_removed_transcript,
    build_probe_transcript, encode_message_frames, negotiate_version, peer_endpoint_url,
};
use crate::peer::signer::{NodeSigner, verify_node_signature};
use crate::peer::{DisconnectReason, PeerEvent, PeerSendError};

/// Grace period granted to a link's writer task to flush final close frames
/// before aborting it on teardown.
const WRITER_FLUSH_GRACE: Duration = Duration::from_millis(250);

/// Maximum incoming frames drained after sending a refusal or one-shot reply
/// while waiting for the peer to close its side of the socket.
const CLOSE_DRAIN_MAX_FRAMES: usize = 16;

/// Sends a WebSocket Close frame, flushes/shuts down the write half, and
/// briefly drains incoming frames until the peer closes (EOF) or
/// `WRITER_FLUSH_GRACE` elapses. Draining keeps the kernel from sending a TCP
/// RST if unread bytes from the peer are still in the receive buffer, which
/// could otherwise discard an unread refusal (such as signed `NodeRemoved`) on
/// the dialer.
async fn close_after_reply<S>(
    ws: &mut WebSocketStream<S>,
    mut handshake_permit: Option<&mut HandshakePermit>,
    mut shutdown_rx: Option<&mut watch::Receiver<bool>>,
    mut server_shutdown_rx: Option<&mut watch::Receiver<bool>>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
    let drain = async {
        let mut seen = 0usize;
        while seen < CLOSE_DRAIN_MAX_FRAMES {
            match ws.next().await {
                Some(Ok(_)) => seen += 1,
                Some(Err(_)) | None => break,
            }
        }
    };
    let evicted = async {
        match handshake_permit.as_mut() {
            Some(permit) => permit.wait_evicted().await,
            None => std::future::pending().await,
        }
    };
    let shutdown = async {
        match shutdown_rx.as_mut() {
            Some(rx) => wait_for_true(rx).await,
            None => std::future::pending().await,
        }
    };
    let server_shutdown = async {
        match server_shutdown_rx.as_mut() {
            Some(rx) => wait_for_true(rx).await,
            None => std::future::pending().await,
        }
    };
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, async {
        tokio::select! {
            biased;
            _ = evicted => {}
            _ = shutdown => {}
            _ = server_shutdown => {}
            _ = drain => {}
        }
    })
    .await;
}

/// Why a peer handshake failed before the link reached `Up`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandshakeError {
    /// Local peer URL or TLS CA configuration error.
    Config(String),
    /// Handshake exceeded `limits.handshake_timeout`.
    Timeout,
    /// Remote peer explicitly rejected the handshake.
    Rejected(HandshakeReject),
    /// Local node rejected the remote peer during verification.
    LocalReject(HandshakeReject),
    /// Transport I/O or unexpected close during handshake.
    Transport(String),
}

impl fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(msg) => write!(f, "peer handshake config error: {msg}"),
            Self::Timeout => f.write_str("peer handshake timed out"),
            Self::Rejected(r) => write!(f, "peer rejected handshake: {r}"),
            Self::LocalReject(r) => write!(f, "rejected peer handshake: {r}"),
            Self::Transport(msg) => write!(f, "peer handshake transport error: {msg}"),
        }
    }
}

struct OutboundFrames {
    frames: Vec<Bytes>,
    bytes: usize,
    metrics: Option<(Arc<PeerMetrics>, LinkClass)>,
}

impl Drop for OutboundFrames {
    fn drop(&mut self) {
        if let Some((metrics, class)) = self.metrics.take() {
            metrics.queue_dec(class, self.bytes);
        }
    }
}

#[derive(Default)]
struct ControlSlots {
    ping: Option<u64>,
    pong: Option<u64>,
    closed: bool,
}

/// Non-blocking bounded sender for one active peer link.
///
/// Data frames travel through a bounded `mpsc::Sender` additionally gated by
/// byte and message limits; keepalive pings, pongs, and close notifications
/// occupy single replaceable slots so a flood of peer pings can never grow
/// memory without bound.
#[derive(Clone)]
pub(crate) struct LinkOutbound {
    class: LinkClass,
    tx: mpsc::Sender<OutboundFrames>,
    queued_bytes: Arc<AtomicUsize>,
    queued_msgs: Arc<AtomicUsize>,
    max_bytes: usize,
    max_msgs: usize,
    next_stream_id: Arc<AtomicU32>,
    control: Arc<Mutex<ControlSlots>>,
    control_notify: Arc<Notify>,
    metrics: Option<Arc<PeerMetrics>>,
}

struct OutboundPair {
    outbound: LinkOutbound,
    rx: mpsc::Receiver<OutboundFrames>,
}

impl LinkOutbound {
    fn create(
        class: LinkClass,
        max_bytes: usize,
        max_msgs: usize,
        metrics: Option<Arc<PeerMetrics>>,
    ) -> OutboundPair {
        let cap = max_msgs.max(1);
        let (tx, rx) = mpsc::channel(cap);
        let outbound = Self {
            class,
            tx,
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            queued_msgs: Arc::new(AtomicUsize::new(0)),
            max_bytes: max_bytes.max(1),
            max_msgs: cap,
            next_stream_id: Arc::new(AtomicU32::new(1)),
            control: Arc::new(Mutex::new(ControlSlots::default())),
            control_notify: Arc::new(Notify::new()),
            metrics,
        };
        OutboundPair { outbound, rx }
    }

    #[cfg(test)]
    pub(crate) fn for_test(class: LinkClass, max_bytes: usize, max_msgs: usize) -> Self {
        Self::create(class, max_bytes, max_msgs, None).outbound
    }

    pub(crate) fn try_send(&self, message: PeerMessage) -> Result<(), PeerSendError> {
        let mut stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let frames = encode_message_frames(self.class, &message, &mut stream_id).map_err(|e| {
            PeerSendError::TooLarge {
                len: e.len,
                limit: e.limit,
            }
        })?;
        let bytes: usize = frames.iter().map(Bytes::len).sum();

        let prev_msgs = self.queued_msgs.fetch_add(1, Ordering::AcqRel);
        if prev_msgs >= self.max_msgs {
            self.queued_msgs.fetch_sub(1, Ordering::AcqRel);
            if let Some(ref m) = self.metrics {
                m.queue_full(self.class);
            }
            return Err(PeerSendError::Full {
                class: self.class,
                queued_bytes: self.queued_bytes.load(Ordering::Acquire),
            });
        }
        let prev_bytes = self.queued_bytes.fetch_add(bytes, Ordering::AcqRel);
        if prev_msgs > 0 && prev_bytes.saturating_add(bytes) > self.max_bytes {
            self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
            self.queued_msgs.fetch_sub(1, Ordering::AcqRel);
            if let Some(ref m) = self.metrics {
                m.queue_full(self.class);
            }
            return Err(PeerSendError::Full {
                class: self.class,
                queued_bytes: prev_bytes,
            });
        }

        let item_metrics = self.metrics.as_ref().map(|m| {
            m.queue_inc(self.class, bytes);
            (Arc::clone(m), self.class)
        });
        let item = OutboundFrames {
            frames,
            bytes,
            metrics: item_metrics,
        };
        match self.tx.try_send(item) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                if let Some(ref m) = self.metrics {
                    m.queue_full(self.class);
                }
                self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
                self.queued_msgs.fetch_sub(1, Ordering::AcqRel);
                Err(PeerSendError::Full {
                    class: self.class,
                    queued_bytes: self.queued_bytes.load(Ordering::Acquire),
                })
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
                self.queued_msgs.fetch_sub(1, Ordering::AcqRel);
                Err(PeerSendError::Disconnected)
            }
        }
    }

    fn set_ping(&self, seq: u64) -> bool {
        if self.tx.is_closed() {
            return false;
        }
        {
            let mut c = self.control.lock().expect("control lock poisoned");
            if c.closed {
                return false;
            }
            c.ping = Some(seq);
        }
        self.control_notify.notify_one();
        true
    }

    fn set_pong(&self, seq: u64) -> bool {
        if self.tx.is_closed() {
            return false;
        }
        {
            let mut c = self.control.lock().expect("control lock poisoned");
            if c.closed {
                return false;
            }
            c.pong = Some(seq);
        }
        self.control_notify.notify_one();
        true
    }

    fn close(&self) {
        {
            let mut c = self.control.lock().expect("control lock poisoned");
            c.closed = true;
        }
        self.control_notify.notify_one();
    }
}

/// Ensures an admitted link is always unregistered and its writer task stopped
/// even if the connection task is cancelled or aborted externally.
struct ActiveLinkGuard {
    state: Arc<PeerState>,
    origin: Origin,
    outbound: LinkOutbound,
    writer_handle: Option<JoinHandle<()>>,
    disarmed: bool,
}

impl ActiveLinkGuard {
    fn new(state: Arc<PeerState>, origin: Origin, outbound: LinkOutbound) -> Self {
        Self {
            state,
            origin,
            outbound,
            writer_handle: None,
            disarmed: false,
        }
    }

    fn attach_writer(&mut self, handle: JoinHandle<()>) {
        self.writer_handle = Some(handle);
    }

    fn take_writer(&mut self) -> Option<JoinHandle<()>> {
        self.writer_handle.take()
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for ActiveLinkGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            self.state.unregister_link(self.origin);
            self.outbound.close();
            if let Some(handle) = self.writer_handle.take() {
                handle.abort();
            }
        }
    }
}

fn random_nonce_32() -> Result<[u8; 32], HandshakeError> {
    let mut nonce = [0u8; 32];
    getrandom::fill(&mut nonce).map_err(|e| HandshakeError::Transport(format!("entropy: {e}")))?;
    Ok(nonce)
}

async fn recv_handshake_frame<S>(ws_rx: &mut S, deadline: Instant) -> Result<Bytes, HandshakeError>
where
    S: Stream<Item = Result<Message, WsError>> + Unpin,
{
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(HandshakeError::Timeout);
        }
        let item = tokio::time::timeout(rem, ws_rx.next())
            .await
            .map_err(|_| HandshakeError::Timeout)?;
        let Some(frame_res) = item else {
            return Err(HandshakeError::Transport("EOF during handshake".into()));
        };
        let frame = frame_res.map_err(|e| HandshakeError::Transport(e.to_string()))?;
        match frame {
            Message::Binary(data) => {
                if data.len() > MAX_HANDSHAKE_FRAME_BYTES {
                    return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
                        "handshake frame exceeds limit".into(),
                    )));
                }
                return Ok(data);
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => {
                return Err(HandshakeError::Transport("closed during handshake".into()));
            }
            Message::Text(_) | Message::Frame(_) => {
                return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
                    "non-binary WebSocket frame on peer link".into(),
                )));
            }
        }
    }
}

async fn recv_handshake_frame_inbound<S>(
    ws: &mut S,
    deadline: Instant,
    permit: &mut HandshakePermit,
    shutdown_rx: &mut watch::Receiver<bool>,
    server_shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Bytes, HandshakeError>
where
    S: Stream<Item = Result<Message, WsError>> + Unpin,
{
    tokio::select! {
        biased;
        _ = permit.wait_evicted() => Err(HandshakeError::Transport("handshake slot evicted".into())),
        _ = wait_for_true(shutdown_rx) => Err(HandshakeError::Transport("transport shutting down".into())),
        _ = wait_for_true(server_shutdown_rx) => Err(HandshakeError::Transport("server shutting down".into())),
        res = recv_handshake_frame(ws, deadline) => res,
    }
}

async fn upgrade_ws_to_link_limits<S>(ws: WebSocketStream<S>) -> WebSocketStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(FRAME_BYTES);
    cfg.max_frame_size = Some(FRAME_BYTES);
    WebSocketStream::from_raw_socket(ws.into_inner(), Role::Server, Some(cfg)).await
}

async fn send_binary_frame<S>(
    ws_tx: &mut S,
    payload: Vec<u8>,
    deadline: Instant,
) -> Result<(), HandshakeError>
where
    S: Sink<Message, Error = WsError> + Unpin,
{
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(HandshakeError::Timeout);
    }
    tokio::time::timeout(rem, ws_tx.send(Message::Binary(Bytes::from(payload))))
        .await
        .map_err(|_| HandshakeError::Timeout)?
        .map_err(|e| HandshakeError::Transport(e.to_string()))
}

async fn maybe_catch_up(
    state: &PeerState,
    view: Arc<RegistryView>,
    remote_node: NodeId,
    remote_boot: Option<Slot>,
    remote_slot: Slot,
    deadline: Instant,
) -> (Arc<RegistryView>, Option<Arc<RegistryView>>) {
    let needs_catchup = match view.nodes.get(&remote_node) {
        None => true,
        Some(node) => {
            node.state != NodeState::Removed
                && (remote_boot.is_some_and(|claimed| node.boot.is_none_or(|cur| claimed > cur))
                    || (remote_slot > view.applied && node.state == NodeState::Blocked))
        }
    };
    if !needs_catchup {
        return (view, None);
    }
    let target = remote_slot.max(remote_boot.unwrap_or(Slot(0)));
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return (view, None);
    }
    if let Some(refreshed) = state.run_catch_up(target, rem).await
        && refreshed.applied > view.applied
    {
        return (Arc::clone(&refreshed), Some(refreshed));
    }
    let latest = state.snapshot().0;
    if latest.applied > view.applied {
        (latest, None)
    } else {
        (view, None)
    }
}

/// Returns whether `(node, boot)` is listed in that node's permanently banned
/// incarnations for the registry's active generation.
pub(crate) fn is_incarnation_banned(view: &RegistryView, node: NodeId, boot: Option<Slot>) -> bool {
    let (Some(generation), Some(boot_slot)) = (view.active_generation(), boot) else {
        return false;
    };
    view.is_banned(Incarnation {
        generation,
        node,
        boot_slot,
    })
}

/// Unsigned peer-view validation rejection.
///
/// Separating `NodeRemoved { slot }` from wire [`HandshakeReject`] guarantees
/// that every inbound refusal signs the removal transcript before writing to
/// the wire rather than sending an unsigned placeholder signature.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PeerViewReject {
    /// Node is blocked by an operator.
    NodeBlocked,
    /// Node was permanently removed at `slot` (`NodeView::changed`).
    NodeRemoved { slot: Slot },
    /// Peer's or local node's boot incarnation is permanently banned.
    BootBanned,
    /// Any other structured rejection.
    Other(HandshakeReject),
}

impl PeerViewReject {
    /// Converts this rejection into a local-only [`HandshakeReject`] for
    /// [`HandshakeError::LocalReject`] (never sent over the wire).
    pub(crate) fn into_local_reject(self) -> HandshakeReject {
        match self {
            Self::NodeBlocked => HandshakeReject::NodeBlocked,
            Self::NodeRemoved { slot } => HandshakeReject::NodeRemoved {
                slot,
                signature: [0u8; 64],
            },
            Self::BootBanned => HandshakeReject::BootBanned,
            Self::Other(reject) => reject,
        }
    }

    /// Converts this rejection into a wire [`HandshakeReject`], signing
    /// [`HandshakeReject::NodeRemoved`] with the acceptor's Ed25519 node key.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn into_wire_reject(
        self,
        signer: &NodeSigner,
        cluster_id: ClusterId,
        recovery_generation: GenerationId,
        dialer_node: NodeId,
        acceptor_node: NodeId,
        dialer_nonce: &[u8; 32],
    ) -> Result<HandshakeReject, HandshakeError> {
        match self {
            Self::NodeBlocked => Ok(HandshakeReject::NodeBlocked),
            Self::NodeRemoved { slot } => {
                let transcript = build_node_removed_transcript(&NodeRemovedTranscriptInput {
                    cluster_id,
                    recovery_generation,
                    dialer_node,
                    acceptor_node,
                    dialer_nonce,
                    removed_slot: slot,
                });
                let signature = signer
                    .sign(&transcript)
                    .map_err(|e| HandshakeError::Transport(e.to_string()))?;
                Ok(HandshakeReject::NodeRemoved { slot, signature })
            }
            Self::BootBanned => Ok(HandshakeReject::BootBanned),
            Self::Other(reject) => Ok(reject),
        }
    }
}

/// Why a peer is refused whose start this registry has gone past without it.
/// It stays the same while the registry goes on, since a failure is told again
/// as soon as its words change.
pub(crate) fn other_history(peer: NodeId, claimed: Slot) -> String {
    format!(
        "node {peer} says that it started in slot {claimed} of the registry, and the one here has \
         something else in that slot: the two have different histories"
    )
}

pub(crate) fn validate_peer_in_view(
    view: &RegistryView,
    local: PeerId,
    remote_node: NodeId,
    remote_boot: Option<Slot>,
    class: LinkClass,
) -> Result<NodeKey, PeerViewReject> {
    if remote_node == local.node {
        return Err(PeerViewReject::Other(HandshakeReject::Protocol(
            "self peer connection".into(),
        )));
    }
    if is_incarnation_banned(view, local.node, local.boot) {
        return Err(PeerViewReject::BootBanned);
    }
    if (remote_boot.is_none() || local.boot.is_none()) && class == LinkClass::Data {
        return Err(PeerViewReject::Other(
            HandshakeReject::ClassNotAllowedBeforeBoot,
        ));
    }
    let Some(node_view) = view.nodes.get(&remote_node) else {
        return Err(PeerViewReject::Other(HandshakeReject::UnknownNode));
    };
    match node_view.state {
        NodeState::Active | NodeState::Draining => {}
        NodeState::Blocked => return Err(PeerViewReject::NodeBlocked),
        NodeState::Removed => {
            return Err(PeerViewReject::NodeRemoved {
                slot: node_view.changed,
            });
        }
    }
    if is_incarnation_banned(view, remote_node, remote_boot) {
        return Err(PeerViewReject::BootBanned);
    }
    if let Some(claimed) = remote_boot {
        if let Some(current) = node_view.boot
            && claimed < current
        {
            return Err(PeerViewReject::Other(HandshakeReject::StaleBoot {
                current,
            }));
        }
        // Reject a claimed boot slot that the local applied view already
        // covers without recording that boot for this node.
        if view.applied >= claimed && node_view.boot != Some(claimed) {
            return Err(PeerViewReject::Other(HandshakeReject::Protocol(
                other_history(remote_node, claimed),
            )));
        }
    }
    Ok(node_view.key)
}

/// Identity proved by a remote listener answering a peer probe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProbeResult {
    /// Verified Ed25519 public key of the answering process.
    pub key: NodeKey,
    /// Answering node's [`PeerId`], or `None` if the process is not yet admitted
    /// (for example, a joining node answering dial-back).
    pub peer: Option<PeerId>,
}

/// Failure probing a URL at `/_autobus/peer`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProbeError {
    /// Invalid URL or TLS CA configuration.
    Config(String),
    /// Dial or probe exchange exceeded `timeout`.
    Timeout,
    /// Transport, TLS verification, or WebSocket error.
    Transport(String),
    /// Answering process proved a different key than `expected_key`.
    UnexpectedKey {
        /// Key expected by the caller.
        expected: NodeKey,
        /// Key actually presented by the listener.
        actual: NodeKey,
    },
    /// Probe signature failed strict Ed25519 verification.
    BadSignature,
    /// Malformed or unexpected probe response.
    Protocol(String),
}

impl fmt::Display for ProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(msg) => write!(f, "probe config error: {msg}"),
            Self::Timeout => f.write_str("peer probe timed out"),
            Self::Transport(msg) => write!(f, "peer probe transport error: {msg}"),
            Self::UnexpectedKey { expected, actual } => {
                write!(
                    f,
                    "peer probe key mismatch: expected {expected}, got {actual}"
                )
            }
            Self::BadSignature => f.write_str("peer probe signature verification failed"),
            Self::Protocol(msg) => write!(f, "peer probe protocol error: {msg}"),
        }
    }
}

impl std::error::Error for ProbeError {}

/// Opens a brand-new connection to `url` (`/_autobus/peer`), runs TLS
/// verification against `tls_config` when `wss://`, and verifies the answering
/// process's Ed25519 proof of key ownership.
pub(crate) async fn run_probe(
    url: &str,
    expected_key: Option<NodeKey>,
    tls_config: Arc<rustls::ClientConfig>,
    timeout: Duration,
) -> Result<ProbeResult, ProbeError> {
    let ws_url = peer_endpoint_url(url).map_err(ProbeError::Config)?;
    if ws_url.len() > MAX_DIALED_URL_BYTES {
        return Err(ProbeError::Config("peer URL exceeds maximum length".into()));
    }
    let deadline = Instant::now() + timeout;

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_HANDSHAKE_FRAME_BYTES);
    ws_cfg.max_frame_size = Some(MAX_HANDSHAKE_FRAME_BYTES);

    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(ProbeError::Timeout);
    }
    let (ws, _) = tokio::time::timeout(
        rem,
        connect_async_tls_with_config(
            &ws_url,
            Some(ws_cfg),
            true,
            Some(Connector::Rustls(tls_config)),
        ),
    )
    .await
    .map_err(|_| ProbeError::Timeout)?
    .map_err(|e| ProbeError::Transport(e.to_string()))?;

    let (mut ws_tx, mut ws_rx) = ws.split();
    let nonce = random_nonce_32().map_err(|e| ProbeError::Transport(e.to_string()))?;
    let hello = ConnectHello::Probe(ProbeHello {
        nonce,
        dialed_url: ws_url.clone(),
    });
    send_binary_frame(&mut ws_tx, hello.to_bytes(), deadline)
        .await
        .map_err(map_handshake_to_probe_err)?;

    let raw_reply = recv_handshake_frame(&mut ws_rx, deadline)
        .await
        .map_err(map_handshake_to_probe_err)?;
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;

    let reply = ProbeReply::from_slice(&raw_reply)
        .map_err(|e| ProbeError::Protocol(format!("invalid probe reply: {e}")))?;
    if let Some(expected) = expected_key
        && reply.key != expected
    {
        return Err(ProbeError::UnexpectedKey {
            expected,
            actual: reply.key,
        });
    }
    let transcript = build_probe_transcript(&nonce, &ws_url, reply.key, reply.peer);
    verify_node_signature(reply.key, &transcript, &reply.signature)
        .map_err(|_| ProbeError::BadSignature)?;
    Ok(ProbeResult {
        key: reply.key,
        peer: reply.peer,
    })
}

fn map_handshake_to_probe_err(err: HandshakeError) -> ProbeError {
    match err {
        HandshakeError::Config(msg) => ProbeError::Config(msg),
        HandshakeError::Timeout => ProbeError::Timeout,
        HandshakeError::Transport(msg) => ProbeError::Transport(msg),
        HandshakeError::Rejected(r) | HandshakeError::LocalReject(r) => {
            ProbeError::Protocol(r.to_string())
        }
    }
}

/// Runs a probe-only `/_autobus/peer` connection (used by a node before
/// admission, such as during `join` dial-back), answering only `Probe`
/// challenges with `peer: None`.
pub(crate) async fn run_probe_only_connection<S>(
    mut ws: WebSocketStream<S>,
    signer: NodeSigner,
    timeout: Duration,
    mut handshake_permit: HandshakePermit,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let first_deadline = Instant::now() + timeout.min(Duration::from_secs(1));
    let deadline = Instant::now() + timeout;
    let first = tokio::select! {
        biased;
        _ = handshake_permit.wait_evicted() => Err(HandshakeError::Transport("evicted".into())),
        res = recv_handshake_frame(&mut ws, first_deadline) => res,
    };
    if let Ok(first) = first
        && let Ok(ConnectHello::Probe(probe)) = ConnectHello::from_slice(&first)
        && probe.dialed_url.len() <= MAX_DIALED_URL_BYTES
    {
        let _ = answer_probe(&mut ws, &signer, None, &probe, deadline).await;
        close_after_reply(&mut ws, Some(&mut handshake_permit), None, None).await;
        return;
    }
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
}

async fn answer_probe<Tx>(
    ws_tx: &mut Tx,
    signer: &NodeSigner,
    local_peer: Option<PeerId>,
    probe: &ProbeHello,
    deadline: Instant,
) -> Result<(), HandshakeError>
where
    Tx: Sink<Message, Error = WsError> + Unpin,
{
    if probe.dialed_url.len() > MAX_DIALED_URL_BYTES {
        return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
            "probe dialed_url exceeds limit".into(),
        )));
    }
    let key = signer.node_key();
    let transcript = build_probe_transcript(&probe.nonce, &probe.dialed_url, key, local_peer);
    let signature = signer
        .sign(&transcript)
        .map_err(|e| HandshakeError::Transport(e.to_string()))?;
    let reply = ProbeReply {
        key,
        peer: local_peer,
        signature,
    };
    send_binary_frame(ws_tx, reply.to_bytes(), deadline).await
}

/// Failure during a join handshake or post-admission message exchange on a
/// [`JoinLink`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinError {
    /// Invalid seed URL or TLS CA configuration.
    Config(String),
    /// Handshake, admission, or message I/O exceeded `timeout`.
    Timeout,
    /// Seed belongs to a different cluster than the join token named.
    WrongCluster {
        /// Cluster ID from the join token.
        expected: ClusterId,
        /// Cluster ID reported by the seed.
        actual: ClusterId,
    },
    /// Seed explicitly rejected the join handshake.
    Rejected(HandshakeReject),
    /// Seed's Ed25519 challenge signature did not verify.
    BadSignature,
    /// Transport, TLS verification, or WebSocket error.
    Transport(String),
    /// Malformed frame or protocol violation.
    Protocol(String),
    /// Encoded [`PeerMessage`] exceeded [`LinkClass::Bulk`] size limit.
    TooLarge {
        /// Encoded message length in bytes.
        len: usize,
        /// Maximum allowed message length.
        limit: usize,
    },
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(msg) => write!(f, "join config error: {msg}"),
            Self::Timeout => f.write_str("join operation timed out"),
            Self::WrongCluster { expected, actual } => {
                write!(
                    f,
                    "seed cluster mismatch: expected {expected}, got {actual}"
                )
            }
            Self::Rejected(r) => write!(f, "seed rejected join handshake: {r}"),
            Self::BadSignature => f.write_str("seed signature verification failed"),
            Self::Transport(msg) => write!(f, "join transport error: {msg}"),
            Self::Protocol(msg) => write!(f, "join protocol error: {msg}"),
            Self::TooLarge { len, limit } => {
                write!(f, "join message {len} bytes exceeds limit {limit}")
            }
        }
    }
}

impl std::error::Error for JoinError {}

/// Active post-admission connection on the joiner side, carrying chunked
/// [`LinkClass::Bulk`] [`PeerMessage`] frames over the exact WebSocket used for
/// admission (for example, to pull the initial registry snapshot).
pub struct JoinLink {
    inner: Box<JoinLinkInner>,
}

type SeedSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type SeedSink = futures_util::stream::SplitSink<SeedSocket, Message>;
type SeedStream = futures_util::stream::SplitStream<SeedSocket>;

struct JoinLinkInner {
    ws_tx: SeedSink,
    ws_rx: SeedStream,
    decoder: FrameDecoder,
    next_stream_id: u32,
}

impl fmt::Debug for JoinLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JoinLink(..)")
    }
}

impl JoinLink {
    fn new(ws_tx: SeedSink, ws_rx: SeedStream) -> Self {
        Self {
            inner: Box::new(JoinLinkInner {
                ws_tx,
                ws_rx,
                decoder: FrameDecoder::new(LinkClass::Bulk),
                next_stream_id: 1,
            }),
        }
    }

    /// Sends one [`PeerMessage`] over the admitted join connection, chunking
    /// up to `MAX_CHUNKED` across `<= FRAME_BYTES` binary WebSocket frames.
    pub async fn send(&mut self, message: PeerMessage, timeout: Duration) -> Result<(), JoinError> {
        let frames =
            encode_message_frames(LinkClass::Bulk, &message, &mut self.inner.next_stream_id)
                .map_err(|e| JoinError::TooLarge {
                    len: e.len,
                    limit: e.limit,
                })?;
        let deadline = Instant::now() + timeout;
        for frame in frames {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(JoinError::Timeout);
            }
            tokio::time::timeout(rem, self.inner.ws_tx.send(Message::Binary(frame)))
                .await
                .map_err(|_| JoinError::Timeout)?
                .map_err(|e| JoinError::Transport(e.to_string()))?;
        }
        Ok(())
    }

    /// Receives the next [`PeerMessage`] from the seed on the admitted join
    /// connection, answering keepalive pings transparently.
    pub async fn recv(&mut self, timeout: Duration) -> Result<PeerMessage, JoinError> {
        let deadline = Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(JoinError::Timeout);
            }
            let item = tokio::time::timeout(rem, self.inner.ws_rx.next())
                .await
                .map_err(|_| JoinError::Timeout)?;
            let Some(frame_res) = item else {
                return Err(JoinError::Transport("join link closed".into()));
            };
            let frame = frame_res.map_err(|e| JoinError::Transport(e.to_string()))?;
            match frame {
                Message::Binary(data) => match self.inner.decoder.feed(&data) {
                    Ok(DecodedFrame::Message(msg)) => return Ok(msg),
                    Ok(DecodedFrame::Partial) | Ok(DecodedFrame::Pong(_)) => {}
                    Ok(DecodedFrame::Ping(seq)) => {
                        let pong = Bytes::from(PeerFrame::Pong { seq }.to_bytes());
                        let _ = tokio::time::timeout(
                            WRITER_FLUSH_GRACE,
                            self.inner.ws_tx.send(Message::Binary(pong)),
                        )
                        .await;
                    }
                    Err(err) => return Err(JoinError::Protocol(err.to_string())),
                },
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Close(_) => {
                    return Err(JoinError::Transport("seed closed join link".into()));
                }
                Message::Text(_) | Message::Frame(_) => {
                    return Err(JoinError::Protocol(
                        "non-binary WebSocket frame on join link".into(),
                    ));
                }
            }
        }
    }

    /// Gracefully closes the join WebSocket connection.
    pub async fn close(mut self) {
        let _ = tokio::time::timeout(
            WRITER_FLUSH_GRACE,
            self.inner.ws_tx.send(Message::Close(None)),
        )
        .await;
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, self.inner.ws_tx.close()).await;
    }
}

/// Result of dialing a seed on `/_autobus/peer` for admission.
#[derive(Debug)]
pub enum JoinOutcome {
    /// The seed admitted this node. `link` stays open as a bulk-framed
    /// [`PeerMessage`] connection to pull the initial registry snapshot.
    Admitted {
        /// Permanent node ID allocated by the registry.
        node: NodeId,
        /// Consensus member ID allocated by the registry.
        replica: ReplicaId,
        /// Consensus genesis configuration of the active generation.
        genesis: Genesis,
        /// Registry slot that recorded admission.
        through: Slot,
        /// Live connection over which the joiner pulls its snapshot.
        link: JoinLink,
    },
    /// The seed refused admission.
    Refused(JoinRefusal),
}

fn seed_endpoint(seed_url: &str) -> Result<String, JoinError> {
    let ws_url = peer_endpoint_url(seed_url).map_err(JoinError::Config)?;
    if ws_url.len() > MAX_DIALED_URL_BYTES {
        return Err(JoinError::Config("seed URL exceeds maximum length".into()));
    }
    Ok(ws_url)
}

async fn connect_seed(
    ws_url: &str,
    tls_config: Arc<rustls::ClientConfig>,
    deadline: Instant,
) -> Result<SeedSocket, JoinError> {
    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(FRAME_BYTES);
    ws_cfg.max_frame_size = Some(FRAME_BYTES);

    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(JoinError::Timeout);
    }
    let connector = Some(Connector::Rustls(tls_config));
    let connect = connect_async_tls_with_config(ws_url, Some(ws_cfg), true, connector);
    let connected = tokio::time::timeout(rem, connect).await;
    let (ws, _) = connected
        .map_err(|_| JoinError::Timeout)?
        .map_err(|e| JoinError::Transport(e.to_string()))?;
    Ok(ws)
}

/// The node on whose behalf [`dial_registry`](super::dial_registry) reads. No
/// process of it runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegistryReader {
    /// The cluster that it belongs to.
    pub cluster: ClusterId,
    /// The recovery generation that it ran in last.
    pub generation: GenerationId,
    /// The node.
    pub node: NodeId,
    /// The last slot of the registry that it has applied.
    pub applied: Slot,
}

pub(crate) async fn run_dial_registry(
    seed_url: &str,
    signer: &NodeSigner,
    reader: RegistryReader,
    tls_config: Arc<rustls::ClientConfig>,
    timeout: Duration,
) -> Result<JoinLink, JoinError> {
    let ws_url = seed_endpoint(seed_url)?;
    let deadline = Instant::now() + timeout;
    let transport = |e: HandshakeError| JoinError::Transport(e.to_string());
    let protocol = |why: String| JoinError::Protocol(why);

    // The answer on a link names the node and not its key. The registry that
    // the reader has can be too old to know either.
    let probed = run_probe(seed_url, None, Arc::clone(&tls_config), timeout).await;
    let probed = probed.map_err(|error| match error {
        ProbeError::Config(why) => JoinError::Config(why),
        ProbeError::Timeout => JoinError::Timeout,
        ProbeError::BadSignature => JoinError::BadSignature,
        error => JoinError::Transport(error.to_string()),
    })?;
    let seed = probed.peer.ok_or_else(|| {
        protocol("the seed takes part in no cluster yet, so it has no registry".into())
    })?;

    let ws = connect_seed(&ws_url, tls_config, deadline).await?;
    let (mut ws_tx, mut ws_rx) = ws.split();
    let nonce = random_nonce_32().map_err(transport)?;
    let hello = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: reader.cluster,
        recovery_generation: reader.generation,
        node: reader.node,
        boot_slot: None,
        nonce,
        dialed_url: ws_url.clone(),
        class: LinkClass::Bulk,
        registry_slot: reader.applied,
    };
    send_binary_frame(&mut ws_tx, ConnectHello::Link(hello).to_bytes(), deadline)
        .await
        .map_err(map_handshake_to_join_err)?;
    let answer = recv_handshake_frame(&mut ws_rx, deadline)
        .await
        .map_err(map_handshake_to_join_err)?;
    let answer = match ServerHandshakeMsg::from_slice(&answer) {
        Ok(ServerHandshakeMsg::Hello(answer)) => *answer,
        Ok(ServerHandshakeMsg::Reject(reason)) => return Err(JoinError::Rejected(reason)),
        Err(error) => return Err(protocol(format!("invalid server hello: {error}"))),
    };
    if answer.node != seed.node || answer.recovery_generation != reader.generation {
        return Err(protocol("the seed answered as another node".into()));
    }
    if !(WIRE_VERSION_MIN..=WIRE_VERSION_MAX).contains(&answer.version)
        || answer.capabilities & !LOCAL_CAPABILITIES != 0
    {
        return Err(protocol("the seed chose what was not offered".into()));
    }

    let transcript = |role| {
        build_link_transcript(&TranscriptInput {
            cluster_id: reader.cluster,
            recovery_generation: reader.generation,
            version: answer.version,
            capabilities: answer.capabilities,
            dialer_node: reader.node,
            acceptor_node: answer.node,
            dialer_boot: None,
            acceptor_boot: answer.boot_slot,
            dialer_nonce: &nonce,
            acceptor_nonce: &answer.nonce,
            dialed_url: &ws_url,
            class: LinkClass::Bulk,
            dialer_slot: reader.applied,
            acceptor_slot: answer.registry_slot,
            role,
        })
    };
    let theirs = transcript(HandshakeRole::Acceptor);
    verify_node_signature(probed.key, &theirs, &answer.signature)
        .map_err(|_| JoinError::BadSignature)?;
    let signature = signer.sign(&transcript(HandshakeRole::Dialer));
    let signature = signature.map_err(|e| JoinError::Transport(e.to_string()))?;
    send_binary_frame(&mut ws_tx, ClientAuth { signature }.to_bytes(), deadline)
        .await
        .map_err(map_handshake_to_join_err)?;
    let ack = recv_handshake_frame(&mut ws_rx, deadline)
        .await
        .map_err(map_handshake_to_join_err)?;
    match ServerAuthAck::from_slice(&ack) {
        Ok(ServerAuthAck::Ok) => Ok(JoinLink::new(ws_tx, ws_rx)),
        Ok(ServerAuthAck::Reject(reason)) => Err(JoinError::Rejected(reason)),
        Err(error) => Err(protocol(format!("invalid answer: {error}"))),
    }
}

pub(crate) async fn run_dial_join(
    seed_url: &str,
    signer: &NodeSigner,
    request: SeedRequest,
    tls_config: Arc<rustls::ClientConfig>,
    timeout: Duration,
) -> Result<JoinOutcome, JoinError> {
    let ws_url = seed_endpoint(seed_url)?;
    let deadline = Instant::now() + timeout;
    let ws = connect_seed(&ws_url, tls_config, deadline).await?;
    let (mut ws_tx, mut ws_rx) = ws.split();
    let joiner_nonce = random_nonce_32().map_err(|e| JoinError::Transport(e.to_string()))?;
    let joiner_key = signer.node_key();
    let hello = ConnectHello::Join(JoinHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        key: joiner_key,
        nonce: joiner_nonce,
        dialed_url: ws_url.clone(),
    });
    send_binary_frame(&mut ws_tx, hello.to_bytes(), deadline)
        .await
        .map_err(map_handshake_to_join_err)?;

    let raw_challenge = recv_handshake_frame(&mut ws_rx, deadline)
        .await
        .map_err(map_handshake_to_join_err)?;
    let (version, cluster_id, seed_key, seed_nonce) =
        match JoinServerHello::from_slice(&raw_challenge) {
            Ok(JoinServerHello::Challenge {
                version,
                cluster_id,
                seed_key,
                nonce,
                signature,
            }) => {
                if cluster_id != request.cluster() {
                    let _ =
                        tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None)))
                            .await;
                    return Err(JoinError::WrongCluster {
                        expected: request.cluster(),
                        actual: cluster_id,
                    });
                }
                if !(WIRE_VERSION_MIN..=WIRE_VERSION_MAX).contains(&version) {
                    return Err(JoinError::Rejected(HandshakeReject::IncompatibleVersion {
                        local_min: WIRE_VERSION_MIN,
                        local_max: WIRE_VERSION_MAX,
                    }));
                }
                let transcript = build_join_challenge_transcript(
                    cluster_id,
                    version,
                    joiner_key,
                    seed_key,
                    &joiner_nonce,
                    &nonce,
                    &ws_url,
                );
                verify_node_signature(seed_key, &transcript, &signature)
                    .map_err(|_| JoinError::BadSignature)?;
                (version, cluster_id, seed_key, nonce)
            }
            Ok(JoinServerHello::Reject(reason)) => return Err(JoinError::Rejected(reason)),
            Err(err) => {
                return Err(JoinError::Protocol(format!(
                    "invalid JoinServerHello: {err}"
                )));
            }
        };

    let submit_transcript = build_join_submit_transcript(
        cluster_id,
        version,
        joiner_key,
        seed_key,
        &joiner_nonce,
        &seed_nonce,
        &ws_url,
        &request,
    );
    let submit_sig = signer
        .sign(&submit_transcript)
        .map_err(|e| JoinError::Transport(e.to_string()))?;
    let submit = JoinSubmit {
        request,
        signature: submit_sig,
    };
    send_binary_frame(&mut ws_tx, submit.to_bytes(), deadline)
        .await
        .map_err(map_handshake_to_join_err)?;

    let raw_answer = recv_handshake_frame(&mut ws_rx, deadline)
        .await
        .map_err(map_handshake_to_join_err)?;
    let answer = JoinAnswer::from_slice(&raw_answer)
        .map_err(|e| JoinError::Protocol(format!("invalid JoinAnswer: {e}")))?;

    match answer {
        JoinAnswer::Admitted {
            node,
            replica,
            genesis,
            through,
        } => Ok(JoinOutcome::Admitted {
            node,
            replica,
            genesis,
            through,
            link: JoinLink::new(ws_tx, ws_rx),
        }),
        JoinAnswer::Refused(refusal) => {
            let _ =
                tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
            Ok(JoinOutcome::Refused(refusal))
        }
    }
}

fn map_handshake_to_join_err(err: HandshakeError) -> JoinError {
    match err {
        HandshakeError::Config(msg) => JoinError::Config(msg),
        HandshakeError::Timeout => JoinError::Timeout,
        HandshakeError::Transport(msg) => JoinError::Transport(msg),
        HandshakeError::Rejected(r) | HandshakeError::LocalReject(r) => JoinError::Rejected(r),
    }
}

async fn run_inbound_join<S>(
    mut ws: WebSocketStream<S>,
    state: Arc<PeerState>,
    hello: JoinHello,
    handshake_deadline: Instant,
    mut server_shutdown_rx: watch::Receiver<bool>,
    mut handshake_permit: HandshakePermit,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if hello.dialed_url.len() > MAX_DIALED_URL_BYTES {
        let reject = HandshakeReject::Protocol("join dialed_url exceeds limit".into());
        let _ = send_binary_frame(
            &mut ws,
            JoinServerHello::Reject(reject).to_bytes(),
            handshake_deadline,
        )
        .await;
        let mut shutdown_rx = state.subscribe_shutdown();
        close_after_reply(
            &mut ws,
            Some(&mut handshake_permit),
            Some(&mut shutdown_rx),
            Some(&mut server_shutdown_rx),
        )
        .await;
        return;
    }

    let Some(version) = negotiate_version(
        state.min_version,
        state.max_version,
        hello.min_version,
        hello.max_version,
    ) else {
        let reject = HandshakeReject::IncompatibleVersion {
            local_min: state.min_version,
            local_max: state.max_version,
        };
        let _ = send_binary_frame(
            &mut ws,
            JoinServerHello::Reject(reject).to_bytes(),
            handshake_deadline,
        )
        .await;
        let mut shutdown_rx = state.subscribe_shutdown();
        close_after_reply(
            &mut ws,
            Some(&mut handshake_permit),
            Some(&mut shutdown_rx),
            Some(&mut server_shutdown_rx),
        )
        .await;
        return;
    };

    let (view, local) = state.snapshot();
    let cluster_id = view.cluster.cluster_id;
    let seed_key = state.signer.node_key();
    let Ok(seed_nonce) = random_nonce_32() else {
        return;
    };
    let challenge_transcript = build_join_challenge_transcript(
        cluster_id,
        version,
        hello.key,
        seed_key,
        &hello.nonce,
        &seed_nonce,
        &hello.dialed_url,
    );
    let Ok(seed_sig) = state.signer.sign(&challenge_transcript) else {
        return;
    };
    let challenge = JoinServerHello::Challenge {
        version,
        cluster_id,
        seed_key,
        nonce: seed_nonce,
        signature: seed_sig,
    };
    if send_binary_frame(&mut ws, challenge.to_bytes(), handshake_deadline)
        .await
        .is_err()
    {
        return;
    }

    handshake_permit.mark_stage(HandshakeStage::AwaitingAuth);
    let mut shutdown_rx = state.subscribe_shutdown();
    let Ok(raw_submit) = recv_handshake_frame_inbound(
        &mut ws,
        handshake_deadline,
        &mut handshake_permit,
        &mut shutdown_rx,
        &mut server_shutdown_rx,
    )
    .await
    else {
        return;
    };
    let Ok(submit) = JoinSubmit::from_slice(&raw_submit) else {
        return;
    };
    let submit_transcript = build_join_submit_transcript(
        cluster_id,
        version,
        hello.key,
        seed_key,
        &hello.nonce,
        &seed_nonce,
        &hello.dialed_url,
        &submit.request,
    );
    if verify_node_signature(hello.key, &submit_transcript, &submit.signature).is_err() {
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
        return;
    }

    let link_id = state.next_link_id();
    let (answer_tx, answer_rx) = oneshot::channel::<JoinAnswer>();
    if !state.register_pending_join(link_id, answer_tx) {
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
        return;
    }

    let control_tx = state.event_sender(LinkClass::Control);
    let rem = handshake_deadline.saturating_duration_since(Instant::now());
    let control_permit = if rem.is_zero() {
        None
    } else {
        tokio::select! {
            biased;
            _ = handshake_permit.wait_evicted() => None,
            _ = wait_for_true(&mut shutdown_rx) => None,
            _ = wait_for_true(&mut server_shutdown_rx) => None,
            res = tokio::time::timeout(rem, control_tx.reserve()) => res.ok().and_then(Result::ok),
        }
    };
    let Some(control_permit) = control_permit else {
        state.remove_pending_join(link_id);
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
        return;
    };

    // Release the handshake slot before delivering PeerEvent::Join so the slot
    // is already free the moment the host observes the event and awaits
    // admission.
    drop(handshake_permit);
    control_permit.send(PeerEvent::Join {
        link: link_id,
        key: hello.key,
        request: submit.request,
    });

    let join_deadline = tokio::time::sleep(state.limits.join_timeout);
    tokio::pin!(join_deadline);

    let answer = tokio::select! {
        biased;
        _ = wait_for_true(&mut shutdown_rx) => {
            state.remove_pending_join(link_id);
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            return;
        }
        _ = wait_for_true(&mut server_shutdown_rx) => {
            state.remove_pending_join(link_id);
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            return;
        }
        res = answer_rx => match res {
            Ok(ans) => ans,
            Err(_) => {
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
                return;
            }
        },
        _ = &mut join_deadline => {
            state.remove_pending_join(link_id);
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            return;
        }
        frame = ws.next() => {
            let _ = frame;
            state.remove_pending_join(link_id);
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            return;
        }
    };

    let write_deadline = Instant::now() + state.limits.write_timeout;
    match answer {
        JoinAnswer::Admitted { node, through, .. } => {
            let origin = Origin {
                peer: PeerId { node, boot: None },
                class: LinkClass::Bulk,
                dialed: false,
                link: link_id,
            };
            let admission = LinkAdmission {
                local,
                generation: None,
                dialed_url: None,
                catch_up_view: None,
                from_join: true,
                admitted_through: Some(through),
            };
            let (max_bytes, max_msgs) = state.limits.queue_bounds(origin.class);
            let pair =
                LinkOutbound::create(origin.class, max_bytes, max_msgs, Some(state.metrics()));
            let (close_tx, close_rx) = watch::channel::<Option<DisconnectReason>>(None);
            if state
                .register_link(origin, pair.outbound.clone(), close_tx, &admission)
                .is_err()
            {
                let _ =
                    tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
                return;
            }
            let mut guard = ActiveLinkGuard::new(Arc::clone(&state), origin, pair.outbound.clone());
            // Raise the WebSocket message/frame limit from the 16 KiB handshake
            // bound to FRAME_BYTES before sending Admitted (while the joiner is
            // blocked waiting for JoinAnswer and has not sent bulk frames yet).
            let mut ws = upgrade_ws_to_link_limits(ws).await;
            if send_binary_frame(&mut ws, answer.to_bytes(), write_deadline)
                .await
                .is_err()
            {
                drop(guard);
                let _ =
                    tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
                return;
            }
            guard.disarm();
            let (ws_tx, ws_rx) = ws.split();
            run_active_link_registered(
                ws_tx,
                ws_rx,
                state,
                origin,
                pair,
                close_rx,
                server_shutdown_rx,
                false,
            )
            .await;
        }
        JoinAnswer::Refused(_) => {
            let _ = send_binary_frame(&mut ws, answer.to_bytes(), write_deadline).await;
            close_after_reply(
                &mut ws,
                None,
                Some(&mut shutdown_rx),
                Some(&mut server_shutdown_rx),
            )
            .await;
        }
    }
}

/// Runs an accepted `/_autobus/peer` WebSocket connection through a `Probe`
/// response, a `Join` admission link, or the 3-step link handshake and active
/// message loop.
pub(crate) async fn run_inbound_connection<S>(
    mut ws: WebSocketStream<S>,
    state: Arc<PeerState>,
    mut server_shutdown_rx: watch::Receiver<bool>,
    mut handshake_permit: HandshakePermit,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let now = Instant::now();
    let first_frame_deadline = now + state.limits.handshake_timeout.min(Duration::from_secs(1));
    let deadline = now + state.limits.handshake_timeout;
    let mut shutdown_rx = state.subscribe_shutdown();

    let first = match recv_handshake_frame_inbound(
        &mut ws,
        first_frame_deadline,
        &mut handshake_permit,
        &mut shutdown_rx,
        &mut server_shutdown_rx,
    )
    .await
    {
        Ok(bytes) => bytes,
        Err(_) => {
            state.record_anonymous_handshake_failure();
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            return;
        }
    };

    let hello = match ConnectHello::decode_hello(&first) {
        Ok(ConnectHello::Probe(probe)) => {
            let (_, local) = state.snapshot();
            let _ = answer_probe(&mut ws, &state.signer, Some(local), &probe, deadline).await;
            close_after_reply(
                &mut ws,
                Some(&mut handshake_permit),
                Some(&mut shutdown_rx),
                Some(&mut server_shutdown_rx),
            )
            .await;
            return;
        }
        Ok(ConnectHello::Join(join_hello)) => {
            run_inbound_join(
                ws,
                state,
                join_hello,
                deadline,
                server_shutdown_rx,
                handshake_permit,
            )
            .await;
            return;
        }
        Ok(ConnectHello::Link(hello)) => hello,
        Err(err) => {
            let reject = HandshakeReject::Protocol(err.to_string());
            state.record_anonymous_handshake_failure();
            let _ = send_binary_frame(
                &mut ws,
                ServerHandshakeMsg::Reject(reject).to_bytes(),
                deadline,
            )
            .await;
            close_after_reply(
                &mut ws,
                Some(&mut handshake_permit),
                Some(&mut shutdown_rx),
                Some(&mut server_shutdown_rx),
            )
            .await;
            return;
        }
    };

    let admitted = match handshake_inbound(
        &mut ws,
        &state,
        hello,
        deadline,
        &mut handshake_permit,
        &mut shutdown_rx,
        &mut server_shutdown_rx,
    )
    .await
    {
        Ok(admitted) => admitted,
        Err(err) => {
            // The peer never completed Ed25519 authentication, so count it as
            // an anonymous failure without touching any known node's record or
            // consuming control queue slots.
            state.record_anonymous_handshake_failure();
            if matches!(err, HandshakeError::LocalReject(_)) {
                close_after_reply(
                    &mut ws,
                    Some(&mut handshake_permit),
                    Some(&mut shutdown_rx),
                    Some(&mut server_shutdown_rx),
                )
                .await;
            } else {
                let _ =
                    tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            }
            return;
        }
    };

    let link_id = state.next_link_id();
    let origin = Origin {
        peer: admitted.peer,
        class: admitted.class,
        dialed: false,
        link: link_id,
    };
    let (max_bytes, max_msgs) = state.limits.queue_bounds(origin.class);
    let pair = LinkOutbound::create(origin.class, max_bytes, max_msgs, Some(state.metrics()));
    let (close_tx, close_rx) = watch::channel::<Option<DisconnectReason>>(None);

    // Register atomically under the links lock BEFORE answering ServerAuthAck::Ok
    // so any block, removal, supersede, or local boot change applied while the
    // handshake was parked rejects the link instead of admitting it.
    if let Err(view_reject) =
        state.register_link(origin, pair.outbound.clone(), close_tx, &admitted.admission)
    {
        let wire_reject = match admitted.admission.generation {
            Some(generation) => view_reject.into_wire_reject(
                &state.signer,
                admitted.cluster_id,
                generation,
                origin.peer.node,
                admitted.admission.local.node,
                &admitted.dialer_nonce,
            ),
            None => Ok(view_reject.into_local_reject()),
        };
        match wire_reject {
            Ok(reject) => {
                state.record_handshake_failure(
                    origin.peer.node,
                    origin.class,
                    false,
                    HandshakeError::LocalReject(reject.clone()),
                );
                let _ =
                    send_binary_frame(&mut ws, ServerAuthAck::Reject(reject).to_bytes(), deadline)
                        .await;
                close_after_reply(
                    &mut ws,
                    Some(&mut handshake_permit),
                    Some(&mut shutdown_rx),
                    Some(&mut server_shutdown_rx),
                )
                .await;
            }
            Err(err) => {
                state.record_handshake_failure(origin.peer.node, origin.class, false, err);
                let _ =
                    tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
            }
        }
        return;
    }

    let mut guard = ActiveLinkGuard::new(Arc::clone(&state), origin, pair.outbound.clone());
    // Raise the WebSocket message/frame limit from the 16 KiB handshake bound
    // to FRAME_BYTES before sending ServerAuthAck::Ok (while the dialer is
    // blocked waiting for ServerAuthAck and has not sent peer frames yet).
    let mut ws = upgrade_ws_to_link_limits(ws).await;
    if let Err(err) = send_binary_frame(&mut ws, ServerAuthAck::Ok.to_bytes(), deadline).await {
        state.record_handshake_failure(origin.peer.node, origin.class, false, err);
        drop(guard);
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.send(Message::Close(None))).await;
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws.close(None)).await;
        return;
    }

    // Handshake finished; release the concurrency permit before entering the
    // long-lived active link loop.
    drop(handshake_permit);
    guard.disarm();
    let (ws_tx, ws_rx) = ws.split();
    run_active_link_registered(
        ws_tx,
        ws_rx,
        state,
        origin,
        pair,
        close_rx,
        server_shutdown_rx,
        false,
    )
    .await;
}

/// Runs a dialed `/_autobus/peer` WebSocket connection through the 3-step
/// handshake and then its active message loop. Returns `Ok(reason)` once an
/// admitted link disconnects, or `Err(HandshakeError)` if the handshake failed.
pub(crate) async fn run_outbound_connection<S>(
    ws: S,
    state: Arc<PeerState>,
    target_node: NodeId,
    class: LinkClass,
    dialed_url: String,
    stop_rx: watch::Receiver<bool>,
) -> Result<DisconnectReason, HandshakeError>
where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Send + 'static,
{
    let (mut ws_tx, mut ws_rx) = ws.split();
    let deadline = Instant::now() + state.limits.handshake_timeout;

    let admitted = match handshake_outbound(
        &mut ws_tx,
        &mut ws_rx,
        &state,
        target_node,
        class,
        &dialed_url,
        deadline,
    )
    .await
    {
        Ok(admitted) => admitted,
        Err(err) => {
            let _ =
                tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
            return Err(err);
        }
    };

    let link_id = state.next_link_id();
    let origin = Origin {
        peer: admitted.peer,
        class: admitted.class,
        dialed: true,
        link: link_id,
    };
    let (max_bytes, max_msgs) = state.limits.queue_bounds(origin.class);
    let pair = LinkOutbound::create(origin.class, max_bytes, max_msgs, Some(state.metrics()));
    let (close_tx, close_rx) = watch::channel::<Option<DisconnectReason>>(None);

    if let Err(view_reject) =
        state.register_link(origin, pair.outbound.clone(), close_tx, &admitted.admission)
    {
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
        let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
        return Err(HandshakeError::LocalReject(view_reject.into_local_reject()));
    }

    let reason =
        run_active_link_registered(ws_tx, ws_rx, state, origin, pair, close_rx, stop_rx, true)
            .await;
    Ok(reason)
}

struct AdmittedPeer {
    peer: PeerId,
    class: LinkClass,
    cluster_id: ClusterId,
    dialer_nonce: [u8; 32],
    admission: LinkAdmission,
}

async fn handshake_inbound<W>(
    ws: &mut W,
    state: &PeerState,
    hello: ClientHello,
    deadline: Instant,
    handshake_permit: &mut HandshakePermit,
    shutdown_rx: &mut watch::Receiver<bool>,
    server_shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<AdmittedPeer, HandshakeError>
where
    W: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
{
    if hello.dialed_url.len() > MAX_DIALED_URL_BYTES {
        let reject = HandshakeReject::Protocol("dialed_url exceeds maximum length".into());
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    let (view, local) = state.snapshot();
    if hello.cluster_id != view.cluster.cluster_id {
        let reject = HandshakeReject::ClusterMismatch;
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    let Some(local_gen) = view.active_generation() else {
        let reject = HandshakeReject::Protocol("local node has no active generation".into());
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    };
    if hello.recovery_generation != local_gen {
        let reject = HandshakeReject::GenerationMismatch {
            local: local_gen,
            remote: hello.recovery_generation,
        };
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    let Some(version) = negotiate_version(
        state.min_version,
        state.max_version,
        hello.min_version,
        hello.max_version,
    ) else {
        let reject = HandshakeReject::IncompatibleVersion {
            local_min: state.min_version,
            local_max: state.max_version,
        };
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    };
    let capabilities = LOCAL_CAPABILITIES & hello.capabilities;

    handshake_permit.mark_stage(HandshakeStage::InCatchUp);
    let (view, catch_up_view) = maybe_catch_up(
        state,
        view,
        hello.node,
        hello.boot_slot,
        hello.registry_slot,
        deadline,
    )
    .await;
    // Re-check active generation if catch-up returned a newer view.
    let Some(effective_gen) = view.active_generation() else {
        let reject = HandshakeReject::Protocol("local node has no active generation".into());
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    };
    if hello.recovery_generation != effective_gen {
        let reject = HandshakeReject::GenerationMismatch {
            local: effective_gen,
            remote: hello.recovery_generation,
        };
        let _ = send_binary_frame(
            ws,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    let peer_key =
        match validate_peer_in_view(&view, local, hello.node, hello.boot_slot, hello.class) {
            Ok(key) => key,
            Err(view_reject) => {
                let reject = view_reject.into_wire_reject(
                    &state.signer,
                    view.cluster.cluster_id,
                    effective_gen,
                    hello.node,
                    local.node,
                    &hello.nonce,
                )?;
                let _ = send_binary_frame(
                    ws,
                    ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
                    deadline,
                )
                .await;
                return Err(HandshakeError::LocalReject(reject));
            }
        };

    let acceptor_nonce = random_nonce_32()?;
    let acceptor_slot = view.applied;
    let server_transcript = build_link_transcript(&TranscriptInput {
        cluster_id: view.cluster.cluster_id,
        recovery_generation: effective_gen,
        version,
        capabilities,
        dialer_node: hello.node,
        acceptor_node: local.node,
        dialer_boot: hello.boot_slot,
        acceptor_boot: local.boot,
        dialer_nonce: &hello.nonce,
        acceptor_nonce: &acceptor_nonce,
        dialed_url: &hello.dialed_url,
        class: hello.class,
        dialer_slot: hello.registry_slot,
        acceptor_slot,
        role: HandshakeRole::Acceptor,
    });
    let server_sig = state
        .signer
        .sign(&server_transcript)
        .map_err(|e| HandshakeError::Transport(e.to_string()))?;

    let server_hello = ServerHello {
        version,
        capabilities,
        recovery_generation: effective_gen,
        node: local.node,
        boot_slot: local.boot,
        nonce: acceptor_nonce,
        registry_slot: acceptor_slot,
        signature: server_sig,
    };
    send_binary_frame(
        ws,
        ServerHandshakeMsg::Hello(Box::new(server_hello)).to_bytes(),
        deadline,
    )
    .await?;

    handshake_permit.mark_stage(HandshakeStage::AwaitingAuth);
    let third = recv_handshake_frame_inbound(
        ws,
        deadline,
        handshake_permit,
        shutdown_rx,
        server_shutdown_rx,
    )
    .await?;
    let auth = match ClientAuth::from_slice(&third) {
        Ok(auth) => auth,
        Err(err) => {
            let reject = HandshakeReject::Protocol(err.to_string());
            let _ = send_binary_frame(
                ws,
                ServerAuthAck::Reject(reject.clone()).to_bytes(),
                deadline,
            )
            .await;
            return Err(HandshakeError::LocalReject(reject));
        }
    };

    let dialer_transcript = build_link_transcript(&TranscriptInput {
        cluster_id: view.cluster.cluster_id,
        recovery_generation: effective_gen,
        version,
        capabilities,
        dialer_node: hello.node,
        acceptor_node: local.node,
        dialer_boot: hello.boot_slot,
        acceptor_boot: local.boot,
        dialer_nonce: &hello.nonce,
        acceptor_nonce: &acceptor_nonce,
        dialed_url: &hello.dialed_url,
        class: hello.class,
        dialer_slot: hello.registry_slot,
        acceptor_slot,
        role: HandshakeRole::Dialer,
    });
    if verify_node_signature(peer_key, &dialer_transcript, &auth.signature).is_err() {
        let reject = HandshakeReject::BadSignature;
        let _ = send_binary_frame(
            ws,
            ServerAuthAck::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    Ok(AdmittedPeer {
        peer: PeerId {
            node: hello.node,
            boot: hello.boot_slot,
        },
        class: hello.class,
        cluster_id: view.cluster.cluster_id,
        dialer_nonce: hello.nonce,
        admission: LinkAdmission {
            local,
            generation: Some(effective_gen),
            dialed_url: None,
            catch_up_view,
            from_join: false,
            admitted_through: None,
        },
    })
}

/// Validates a remote [`HandshakeReject`] received by an outbound dialer.
///
/// [`HandshakeReject::NodeRemoved`] must carry a valid Ed25519 signature by
/// `target_node`'s pinned key (which must be an active or draining member in
/// the dialer's local view) over [`build_node_removed_transcript`]. An
/// unverifiable removal refusal or one from an unknown/shut-out node is
/// downgraded to a local rejection so the dialer treats it as an ordinary
/// failed handshake and never halts on unauthenticated input.
fn verify_remote_reject(
    view: &RegistryView,
    local_gen: GenerationId,
    local_node: NodeId,
    target_node: NodeId,
    dialer_nonce: &[u8; 32],
    reason: HandshakeReject,
) -> HandshakeError {
    match reason {
        HandshakeReject::NodeRemoved { slot, signature } => {
            let Some(acceptor) = view.nodes.get(&target_node) else {
                return HandshakeError::LocalReject(HandshakeReject::UnknownNode);
            };
            if !matches!(acceptor.state, NodeState::Active | NodeState::Draining) {
                return HandshakeError::LocalReject(HandshakeReject::BadSignature);
            }
            let transcript = build_node_removed_transcript(&NodeRemovedTranscriptInput {
                cluster_id: view.cluster.cluster_id,
                recovery_generation: local_gen,
                dialer_node: local_node,
                acceptor_node: target_node,
                dialer_nonce,
                removed_slot: slot,
            });
            if verify_node_signature(acceptor.key, &transcript, &signature).is_err() {
                return HandshakeError::LocalReject(HandshakeReject::BadSignature);
            }
            HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot, signature })
        }
        other => HandshakeError::Rejected(other),
    }
}

async fn handshake_outbound<Tx, Rx>(
    ws_tx: &mut Tx,
    ws_rx: &mut Rx,
    state: &PeerState,
    target_node: NodeId,
    class: LinkClass,
    dialed_url: &str,
    deadline: Instant,
) -> Result<AdmittedPeer, HandshakeError>
where
    Tx: Sink<Message, Error = WsError> + Unpin,
    Rx: Stream<Item = Result<Message, WsError>> + Unpin,
{
    let (view, local) = state.snapshot();
    let Some(local_gen) = view.active_generation() else {
        return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
            "local node has no active generation".into(),
        )));
    };
    let dialer_nonce = random_nonce_32()?;
    let dialer_slot = view.applied;
    let hello = ClientHello {
        min_version: state.min_version,
        max_version: state.max_version,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: view.cluster.cluster_id,
        recovery_generation: local_gen,
        node: local.node,
        boot_slot: local.boot,
        nonce: dialer_nonce,
        dialed_url: dialed_url.to_owned(),
        class,
        registry_slot: dialer_slot,
    };
    send_binary_frame(ws_tx, ConnectHello::Link(hello).to_bytes(), deadline).await?;

    let second = recv_handshake_frame(ws_rx, deadline).await?;
    let server_hello = match ServerHandshakeMsg::from_slice(&second) {
        Ok(ServerHandshakeMsg::Hello(h)) => *h,
        Ok(ServerHandshakeMsg::Reject(reason)) => {
            return Err(verify_remote_reject(
                &view,
                local_gen,
                local.node,
                target_node,
                &dialer_nonce,
                reason,
            ));
        }
        Err(err) => {
            return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
                err.to_string(),
            )));
        }
    };

    if server_hello.node != target_node {
        return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
            format!(
                "expected peer node {}, got {}",
                target_node, server_hello.node
            ),
        )));
    }
    if server_hello.recovery_generation != local_gen {
        return Err(HandshakeError::LocalReject(
            HandshakeReject::GenerationMismatch {
                local: local_gen,
                remote: server_hello.recovery_generation,
            },
        ));
    }
    if server_hello.version < state.min_version || server_hello.version > state.max_version {
        return Err(HandshakeError::LocalReject(
            HandshakeReject::IncompatibleVersion {
                local_min: state.min_version,
                local_max: state.max_version,
            },
        ));
    }
    if server_hello.capabilities & !LOCAL_CAPABILITIES != 0 {
        return Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
            "acceptor negotiated unoffered capability bits".into(),
        )));
    }

    let server_transcript = build_link_transcript(&TranscriptInput {
        cluster_id: view.cluster.cluster_id,
        recovery_generation: local_gen,
        version: server_hello.version,
        capabilities: server_hello.capabilities,
        dialer_node: local.node,
        acceptor_node: server_hello.node,
        dialer_boot: local.boot,
        acceptor_boot: server_hello.boot_slot,
        dialer_nonce: &dialer_nonce,
        acceptor_nonce: &server_hello.nonce,
        dialed_url,
        class,
        dialer_slot,
        acceptor_slot: server_hello.registry_slot,
        role: HandshakeRole::Acceptor,
    });

    // If the target node is already pinned in our view, verify its signature
    // before triggering catch-up so an unauthenticated listener cannot trigger
    // registry catch-up work by claiming a high boot slot.
    let mut verified_with_key: Option<NodeKey> = None;
    if let Some(existing) = view.nodes.get(&server_hello.node) {
        if verify_node_signature(existing.key, &server_transcript, &server_hello.signature).is_err()
        {
            return Err(HandshakeError::LocalReject(HandshakeReject::BadSignature));
        }
        verified_with_key = Some(existing.key);
    }

    let (view, catch_up_view) = maybe_catch_up(
        state,
        view,
        server_hello.node,
        server_hello.boot_slot,
        server_hello.registry_slot,
        deadline,
    )
    .await;
    let peer_key = validate_peer_in_view(
        &view,
        local,
        server_hello.node,
        server_hello.boot_slot,
        class,
    )
    .map_err(|r| HandshakeError::LocalReject(r.into_local_reject()))?;

    if verified_with_key != Some(peer_key)
        && verify_node_signature(peer_key, &server_transcript, &server_hello.signature).is_err()
    {
        return Err(HandshakeError::LocalReject(HandshakeReject::BadSignature));
    }

    let dialer_transcript = build_link_transcript(&TranscriptInput {
        cluster_id: view.cluster.cluster_id,
        recovery_generation: local_gen,
        version: server_hello.version,
        capabilities: server_hello.capabilities,
        dialer_node: local.node,
        acceptor_node: server_hello.node,
        dialer_boot: local.boot,
        acceptor_boot: server_hello.boot_slot,
        dialer_nonce: &dialer_nonce,
        acceptor_nonce: &server_hello.nonce,
        dialed_url,
        class,
        dialer_slot,
        acceptor_slot: server_hello.registry_slot,
        role: HandshakeRole::Dialer,
    });
    let dialer_sig = state
        .signer
        .sign(&dialer_transcript)
        .map_err(|e| HandshakeError::Transport(e.to_string()))?;
    send_binary_frame(
        ws_tx,
        ClientAuth {
            signature: dialer_sig,
        }
        .to_bytes(),
        deadline,
    )
    .await?;

    let ack_bytes = recv_handshake_frame(ws_rx, deadline).await?;
    match ServerAuthAck::from_slice(&ack_bytes) {
        Ok(ServerAuthAck::Ok) => Ok(AdmittedPeer {
            peer: PeerId {
                node: server_hello.node,
                boot: server_hello.boot_slot,
            },
            class,
            cluster_id: view.cluster.cluster_id,
            dialer_nonce,
            admission: LinkAdmission {
                local,
                generation: Some(local_gen),
                dialed_url: Some(dialed_url.to_owned()),
                catch_up_view,
                from_join: false,
                admitted_through: None,
            },
        }),
        Ok(ServerAuthAck::Reject(reason)) => Err(verify_remote_reject(
            &view,
            local_gen,
            local.node,
            target_node,
            &dialer_nonce,
            reason,
        )),
        Err(err) => Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
            err.to_string(),
        ))),
    }
}

async fn wait_for_extra_stop(rx: &mut watch::Receiver<bool>, closes_on_drop: bool) {
    if closes_on_drop {
        loop {
            if *rx.borrow() {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    } else {
        wait_for_true(rx).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_active_link_registered<Tx, Rx>(
    mut ws_tx: Tx,
    mut ws_rx: Rx,
    state: Arc<PeerState>,
    origin: Origin,
    pair: OutboundPair,
    mut close_rx: watch::Receiver<Option<DisconnectReason>>,
    mut extra_stop_rx: watch::Receiver<bool>,
    extra_stop_closes_on_drop: bool,
) -> DisconnectReason
where
    Tx: Sink<Message, Error = WsError> + Send + Unpin + 'static,
    Rx: Stream<Item = Result<Message, WsError>> + Unpin,
{
    let OutboundPair {
        outbound,
        rx: mut out_rx,
    } = pair;
    let mut guard = ActiveLinkGuard::new(Arc::clone(&state), origin, outbound.clone());

    let writer_bytes = Arc::clone(&outbound.queued_bytes);
    let writer_msgs = Arc::clone(&outbound.queued_msgs);
    let writer_control = Arc::clone(&outbound.control);
    let writer_notify = Arc::clone(&outbound.control_notify);
    let writer_metrics = state.metrics();
    let link_class = origin.class;
    let write_timeout = state.limits.write_timeout;

    let (writer_done_tx, mut writer_done_rx) = tokio::sync::oneshot::channel::<DisconnectReason>();
    let writer_handle = tokio::spawn(async move {
        let mut exit_reason = DisconnectReason::PeerClosed;
        loop {
            let (pong, ping, is_closed) = {
                let mut c = writer_control.lock().expect("control lock poisoned");
                (c.pong.take(), c.ping.take(), c.closed)
            };
            if let Some(seq) = pong {
                let frame = Bytes::from(PeerFrame::Pong { seq }.to_bytes());
                let frame_len = frame.len();
                match tokio::time::timeout(write_timeout, ws_tx.send(Message::Binary(frame))).await
                {
                    Ok(Ok(())) => {
                        writer_metrics.bytes_out(link_class, frame_len);
                        continue;
                    }
                    Ok(Err(err)) => {
                        exit_reason = DisconnectReason::IoError(err.to_string());
                        break;
                    }
                    Err(_) => {
                        exit_reason = DisconnectReason::WriteTimeout;
                        break;
                    }
                }
            }
            if let Some(seq) = ping {
                let frame = Bytes::from(PeerFrame::Ping { seq }.to_bytes());
                let frame_len = frame.len();
                match tokio::time::timeout(write_timeout, ws_tx.send(Message::Binary(frame))).await
                {
                    Ok(Ok(())) => {
                        writer_metrics.bytes_out(link_class, frame_len);
                        continue;
                    }
                    Ok(Err(err)) => {
                        exit_reason = DisconnectReason::IoError(err.to_string());
                        break;
                    }
                    Err(_) => {
                        exit_reason = DisconnectReason::WriteTimeout;
                        break;
                    }
                }
            }
            if is_closed {
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None)))
                    .await;
                let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
                break;
            }

            let notified = writer_notify.notified();
            tokio::pin!(notified);
            {
                let c = writer_control.lock().expect("control lock poisoned");
                if c.pong.is_some() || c.ping.is_some() || c.closed {
                    continue;
                }
            }

            tokio::select! {
                biased;
                () = &mut notified => continue,
                item = out_rx.recv() => {
                    let Some(mut item) = item else {
                        break;
                    };
                    let mut failed = false;
                    for frame in std::mem::take(&mut item.frames) {
                        let frame_len = frame.len();
                        match tokio::time::timeout(
                            write_timeout,
                            ws_tx.send(Message::Binary(frame)),
                        )
                        .await
                        {
                            Ok(Ok(())) => {
                                writer_metrics.bytes_out(link_class, frame_len);
                            }
                            Ok(Err(err)) => {
                                exit_reason = DisconnectReason::IoError(err.to_string());
                                failed = true;
                                break;
                            }
                            Err(_) => {
                                exit_reason = DisconnectReason::WriteTimeout;
                                failed = true;
                                break;
                            }
                        }
                    }
                    writer_bytes.fetch_sub(item.bytes, Ordering::AcqRel);
                    writer_msgs.fetch_sub(1, Ordering::AcqRel);
                    drop(item);
                    if failed {
                        break;
                    }
                }
            }
        }
        let _ = writer_done_tx.send(exit_reason);
    });
    guard.attach_writer(writer_handle);
    let rx_metrics = state.metrics();

    let mut shutdown_rx = state.subscribe_shutdown();
    let event_tx = state.event_sender(origin.class);
    let mut pending_event: Option<PeerEvent> = Some(PeerEvent::Up { origin });
    let mut up_sent = false;

    let mut decoder = FrameDecoder::new(origin.class);
    let mut ping_seq: u64 = 0;
    let mut last_rx = Instant::now();
    let keepalive = state.limits.keepalive_interval;
    let idle_timeout = state.limits.idle_timeout;
    let mut keepalive_tick = tokio::time::interval(keepalive);
    keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    keepalive_tick.tick().await;

    let reason = loop {
        // Check explicit close reasons (Blocked, Superseded, UrlChanged,
        // GenerationChanged, Replaced) BEFORE stop/shutdown signals so a
        // dialer worker stop triggered by the same update never masks the
        // real close reason as Shutdown.
        if let Some(reason) = close_rx.borrow().clone() {
            break reason;
        }
        if *shutdown_rx.borrow() || *extra_stop_rx.borrow() {
            break DisconnectReason::Shutdown;
        }

        tokio::select! {
            biased;
            changed = close_rx.changed() => {
                if let Some(reason) = close_rx.borrow().clone() {
                    break reason;
                }
                if changed.is_err() {
                    break DisconnectReason::Shutdown;
                }
            }
            _ = wait_for_true(&mut shutdown_rx) => {
                if let Some(reason) = close_rx.borrow().clone() {
                    break reason;
                }
                break DisconnectReason::Shutdown;
            }
            _ = wait_for_extra_stop(&mut extra_stop_rx, extra_stop_closes_on_drop) => {
                if let Some(reason) = close_rx.borrow().clone() {
                    break reason;
                }
                break DisconnectReason::Shutdown;
            }
            writer_res = &mut writer_done_rx => {
                break writer_res.unwrap_or(DisconnectReason::PeerClosed);
            }
            permit = event_tx.reserve(), if pending_event.is_some() => {
                let Ok(permit) = permit else {
                    break DisconnectReason::Shutdown;
                };
                if let Some(ev) = pending_event.take() {
                    if matches!(ev, PeerEvent::Up { .. }) {
                        // Mark announced only after owning an infallible channel
                        // permit so try_send never exposes an Origin whose Up
                        // was not queued, yet never returns Disconnected after
                        // the host reads Up.
                        state.mark_link_announced(origin.link);
                        up_sent = true;
                    }
                    permit.send(ev);
                    // Reset idle clock after draining backpressure so unread
                    // socket frames waiting during channel congestion do not
                    // immediately trip IdleTimeout.
                    last_rx = Instant::now();
                }
            }
            _ = keepalive_tick.tick() => {
                if pending_event.is_none() && last_rx.elapsed() >= idle_timeout {
                    break DisconnectReason::IdleTimeout;
                }
                ping_seq = ping_seq.wrapping_add(1);
                if !outbound.set_ping(ping_seq) {
                    break DisconnectReason::PeerClosed;
                }
            }
            frame = ws_rx.next(), if pending_event.is_none() => {
                let Some(frame_res) = frame else {
                    break DisconnectReason::PeerClosed;
                };
                let frame = match frame_res {
                    Ok(f) => f,
                    Err(err) => break DisconnectReason::IoError(err.to_string()),
                };
                last_rx = Instant::now();
                match frame {
                    Message::Binary(data) => {
                        rx_metrics.bytes_in(origin.class, data.len());
                        match decoder.feed(&data) {
                            Ok(DecodedFrame::Message(message)) => {
                                if origin.peer.boot.is_none() && !message.allowed_before_boot() {
                                    break DisconnectReason::ProtocolError(
                                        "message not allowed before peer boot".into(),
                                    );
                                }
                                pending_event = Some(PeerEvent::Message {
                                    origin,
                                    message,
                                    arrived: std::time::Instant::now(),
                                });
                            }
                            Ok(DecodedFrame::Partial) => {}
                            Ok(DecodedFrame::Ping(seq)) => {
                                if !outbound.set_pong(seq) {
                                    break DisconnectReason::PeerClosed;
                                }
                            }
                            Ok(DecodedFrame::Pong(_)) => {}
                            Err(err) => {
                                break DisconnectReason::ProtocolError(err.to_string());
                            }
                        }
                    }
                    // WebSocket-level Ping frames are answered by tungstenite's
                    // own single replaceable pong slot.
                    Message::Ping(_) | Message::Pong(_) => {}
                    Message::Close(_) => {
                        break DisconnectReason::PeerClosed;
                    }
                    Message::Text(_) | Message::Frame(_) => {
                        break DisconnectReason::ProtocolError(
                            "non-binary WebSocket frame on peer link".into(),
                        );
                    }
                }
            }
        }
    };

    state.unregister_link(origin);
    outbound.close();
    let writer_handle = guard.take_writer();
    guard.disarm();
    if let Some(handle) = writer_handle {
        finish_writer(outbound, handle).await;
    }
    if up_sent {
        state.deliver_down(
            origin.class,
            PeerEvent::Down {
                origin,
                reason: reason.clone(),
            },
        );
    }
    reason
}

async fn finish_writer(outbound: LinkOutbound, mut writer_handle: JoinHandle<()>) {
    drop(outbound);
    if tokio::time::timeout(WRITER_FLUSH_GRACE, &mut writer_handle)
        .await
        .is_err()
    {
        writer_handle.abort();
        let _ = writer_handle.await;
    }
}
