//! Per-connection peer WebSocket handshake, framed send/receive loops,
//! keepalive, and bounded teardown.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{NodeId, NodeKey, Slot};
use autobus_core::peer::{FRAME_BYTES, LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{NodeState, RegistryView};
use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{Connector, connect_async_tls_with_config};

use crate::peer::manager::PeerState;
use crate::peer::proto::{
    ClientAuth, ClientHello, ConnectHello, DecodedFrame, FrameDecoder, HandshakeReject,
    HandshakeRole, LOCAL_CAPABILITIES, PeerFrame, ProbeHello, ProbeReply, ServerAuthAck,
    ServerHandshakeMsg, ServerHello, TranscriptInput, build_link_transcript,
    build_probe_transcript, encode_message_frames, negotiate_version, peer_endpoint_url,
};
use crate::peer::signer::{NodeSigner, verify_node_signature};
use crate::peer::{DisconnectReason, PeerEvent, PeerSendError};

/// Grace period granted to a link's writer task to flush final close frames
/// before aborting it on teardown.
const WRITER_FLUSH_GRACE: Duration = Duration::from_millis(250);

/// Why a peer handshake failed before the link reached `Up`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandshakeError {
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
            Self::Timeout => f.write_str("peer handshake timed out"),
            Self::Rejected(r) => write!(f, "peer rejected handshake: {r}"),
            Self::LocalReject(r) => write!(f, "rejected peer handshake: {r}"),
            Self::Transport(msg) => write!(f, "peer handshake transport error: {msg}"),
        }
    }
}

enum OutboundItem {
    Frames { frames: Vec<Bytes>, bytes: usize },
    Control(Bytes),
    WsPong(Bytes),
    Close,
}

/// Non-blocking bounded sender for one active peer link.
#[derive(Clone)]
pub(crate) struct LinkOutbound {
    class: LinkClass,
    tx: mpsc::UnboundedSender<OutboundItem>,
    queued_bytes: Arc<AtomicUsize>,
    queued_msgs: Arc<AtomicUsize>,
    max_bytes: usize,
    max_msgs: usize,
    next_stream_id: Arc<AtomicU32>,
}

impl LinkOutbound {
    fn new(
        class: LinkClass,
        tx: mpsc::UnboundedSender<OutboundItem>,
        max_bytes: usize,
        max_msgs: usize,
    ) -> Self {
        Self {
            class,
            tx,
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            queued_msgs: Arc::new(AtomicUsize::new(0)),
            max_bytes,
            max_msgs,
            next_stream_id: Arc::new(AtomicU32::new(1)),
        }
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
            return Err(PeerSendError::Full {
                class: self.class,
                queued_bytes: self.queued_bytes.load(Ordering::Acquire),
            });
        }
        let prev_bytes = self.queued_bytes.fetch_add(bytes, Ordering::AcqRel);
        if prev_msgs > 0 && prev_bytes.saturating_add(bytes) > self.max_bytes {
            self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
            self.queued_msgs.fetch_sub(1, Ordering::AcqRel);
            return Err(PeerSendError::Full {
                class: self.class,
                queued_bytes: prev_bytes,
            });
        }

        if self
            .tx
            .send(OutboundItem::Frames { frames, bytes })
            .is_err()
        {
            self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
            self.queued_msgs.fetch_sub(1, Ordering::AcqRel);
            return Err(PeerSendError::Disconnected);
        }
        Ok(())
    }

    fn send_control(&self, frame: Bytes) -> bool {
        self.tx.send(OutboundItem::Control(frame)).is_ok()
    }

    fn send_ws_pong(&self, data: Bytes) -> bool {
        self.tx.send(OutboundItem::WsPong(data)).is_ok()
    }

    fn close(&self) {
        let _ = self.tx.send(OutboundItem::Close);
    }
}

fn random_nonce_32() -> Result<[u8; 32], HandshakeError> {
    let mut nonce = [0u8; 32];
    getrandom::fill(&mut nonce).map_err(|e| HandshakeError::Transport(format!("entropy: {e}")))?;
    Ok(nonce)
}

async fn recv_binary_frame<S>(ws_rx: &mut S, deadline: Instant) -> Result<Bytes, HandshakeError>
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
                if data.len() > FRAME_BYTES {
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
) -> Arc<RegistryView> {
    let needs_catchup = match view.nodes.get(&remote_node) {
        None => true,
        Some(node) => {
            remote_boot.is_some_and(|claimed| node.boot.is_none_or(|cur| claimed > cur))
                || (remote_slot > view.applied
                    && !matches!(node.state, NodeState::Active | NodeState::Draining))
        }
    };
    if !needs_catchup {
        return view;
    }
    let target = remote_slot.max(remote_boot.unwrap_or(Slot(0)));
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return view;
    }
    if let Some(refreshed) = state.run_catch_up(target, rem).await {
        return refreshed;
    }
    state.snapshot().0
}

fn validate_peer_in_view(
    view: &RegistryView,
    local: PeerId,
    remote_node: NodeId,
    remote_boot: Option<Slot>,
    class: LinkClass,
) -> Result<autobus_core::id::NodeKey, HandshakeReject> {
    if remote_node == local.node {
        return Err(HandshakeReject::Protocol("self peer connection".into()));
    }
    if (remote_boot.is_none() || local.boot.is_none()) && class == LinkClass::Data {
        return Err(HandshakeReject::ClassNotAllowedBeforeBoot);
    }
    let Some(node_view) = view.nodes.get(&remote_node) else {
        return Err(HandshakeReject::UnknownNode);
    };
    if !matches!(node_view.state, NodeState::Active | NodeState::Draining) {
        return Err(HandshakeReject::NodeNotAllowed);
    }
    if let (Some(claimed), Some(current)) = (remote_boot, node_view.boot)
        && claimed < current
    {
        return Err(HandshakeReject::StaleBoot { current });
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
    let deadline = Instant::now() + timeout;

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(FRAME_BYTES);
    ws_cfg.max_frame_size = Some(FRAME_BYTES);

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

    let raw_reply = recv_binary_frame(&mut ws_rx, deadline)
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
pub(crate) async fn run_probe_only_connection<S>(ws: S, signer: NodeSigner, timeout: Duration)
where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Send + 'static,
{
    let (mut ws_tx, mut ws_rx) = ws.split();
    let deadline = Instant::now() + timeout;
    if let Ok(first) = recv_binary_frame(&mut ws_rx, deadline).await
        && let Ok(ConnectHello::Probe(probe)) = ConnectHello::from_slice(&first)
    {
        let _ = answer_probe(&mut ws_tx, &signer, None, &probe, deadline).await;
    }
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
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

/// Runs an accepted `/_autobus/peer` WebSocket connection through either a
/// `Probe` response or the 3-step link handshake and active message loop.
pub(crate) async fn run_inbound_connection<S>(ws: S, state: Arc<PeerState>)
where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Send + 'static,
{
    let (mut ws_tx, mut ws_rx) = ws.split();
    let deadline = Instant::now() + state.limits.handshake_timeout;

    let first = match recv_binary_frame(&mut ws_rx, deadline).await {
        Ok(bytes) => bytes,
        Err(_) => {
            let _ =
                tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
            return;
        }
    };

    let hello = match ConnectHello::from_slice(&first) {
        Ok(ConnectHello::Probe(probe)) => {
            let (_, local) = state.snapshot();
            let _ = answer_probe(&mut ws_tx, &state.signer, Some(local), &probe, deadline).await;
            let _ =
                tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
            return;
        }
        Ok(ConnectHello::Link(hello)) => hello,
        Err(err) => {
            let reject = HandshakeReject::Protocol(err.to_string());
            let _ = send_binary_frame(
                &mut ws_tx,
                ServerHandshakeMsg::Reject(reject).to_bytes(),
                deadline,
            )
            .await;
            let _ =
                tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
            return;
        }
    };

    let admitted = match handshake_inbound(&mut ws_tx, &mut ws_rx, &state, hello, deadline).await {
        Ok(admitted) => admitted,
        Err(_) => {
            let _ =
                tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None))).await;
            let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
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
    run_active_link(ws_tx, ws_rx, state, origin).await;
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
    let reason = run_active_link(ws_tx, ws_rx, state, origin).await;
    Ok(reason)
}

struct AdmittedPeer {
    peer: PeerId,
    class: LinkClass,
}

async fn handshake_inbound<Tx, Rx>(
    ws_tx: &mut Tx,
    ws_rx: &mut Rx,
    state: &PeerState,
    hello: ClientHello,
    deadline: Instant,
) -> Result<AdmittedPeer, HandshakeError>
where
    Tx: Sink<Message, Error = WsError> + Unpin,
    Rx: Stream<Item = Result<Message, WsError>> + Unpin,
{
    let (view, local) = state.snapshot();
    if hello.cluster_id != view.cluster.cluster_id {
        let reject = HandshakeReject::ClusterMismatch;
        let _ = send_binary_frame(
            ws_tx,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    let Some(local_gen) = view.active_generation() else {
        let reject = HandshakeReject::Protocol("local node has no active generation".into());
        let _ = send_binary_frame(
            ws_tx,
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
            ws_tx,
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
            ws_tx,
            ServerHandshakeMsg::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    };
    let capabilities = LOCAL_CAPABILITIES & hello.capabilities;

    let view = maybe_catch_up(
        state,
        view,
        hello.node,
        hello.boot_slot,
        hello.registry_slot,
        deadline,
    )
    .await;
    let peer_key =
        match validate_peer_in_view(&view, local, hello.node, hello.boot_slot, hello.class) {
            Ok(key) => key,
            Err(reject) => {
                let _ = send_binary_frame(
                    ws_tx,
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
        recovery_generation: local_gen,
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
        recovery_generation: local_gen,
        node: local.node,
        boot_slot: local.boot,
        nonce: acceptor_nonce,
        registry_slot: acceptor_slot,
        signature: server_sig,
    };
    send_binary_frame(
        ws_tx,
        ServerHandshakeMsg::Hello(Box::new(server_hello)).to_bytes(),
        deadline,
    )
    .await?;

    let third = recv_binary_frame(ws_rx, deadline).await?;
    let auth = match ClientAuth::from_slice(&third) {
        Ok(auth) => auth,
        Err(err) => {
            let reject = HandshakeReject::Protocol(err.to_string());
            let _ = send_binary_frame(
                ws_tx,
                ServerAuthAck::Reject(reject.clone()).to_bytes(),
                deadline,
            )
            .await;
            return Err(HandshakeError::LocalReject(reject));
        }
    };

    let dialer_transcript = build_link_transcript(&TranscriptInput {
        cluster_id: view.cluster.cluster_id,
        recovery_generation: local_gen,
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
            ws_tx,
            ServerAuthAck::Reject(reject.clone()).to_bytes(),
            deadline,
        )
        .await;
        return Err(HandshakeError::LocalReject(reject));
    }

    send_binary_frame(ws_tx, ServerAuthAck::Ok.to_bytes(), deadline).await?;

    Ok(AdmittedPeer {
        peer: PeerId {
            node: hello.node,
            boot: hello.boot_slot,
        },
        class: hello.class,
    })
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

    let second = recv_binary_frame(ws_rx, deadline).await?;
    let server_hello = match ServerHandshakeMsg::from_slice(&second) {
        Ok(ServerHandshakeMsg::Hello(h)) => *h,
        Ok(ServerHandshakeMsg::Reject(reason)) => return Err(HandshakeError::Rejected(reason)),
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

    let view = maybe_catch_up(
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
    .map_err(HandshakeError::LocalReject)?;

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
    if verify_node_signature(peer_key, &server_transcript, &server_hello.signature).is_err() {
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

    let ack_bytes = recv_binary_frame(ws_rx, deadline).await?;
    match ServerAuthAck::from_slice(&ack_bytes) {
        Ok(ServerAuthAck::Ok) => Ok(AdmittedPeer {
            peer: PeerId {
                node: server_hello.node,
                boot: server_hello.boot_slot,
            },
            class,
        }),
        Ok(ServerAuthAck::Reject(reason)) => Err(HandshakeError::Rejected(reason)),
        Err(err) => Err(HandshakeError::LocalReject(HandshakeReject::Protocol(
            err.to_string(),
        ))),
    }
}

async fn run_active_link<Tx, Rx>(
    mut ws_tx: Tx,
    mut ws_rx: Rx,
    state: Arc<PeerState>,
    origin: Origin,
) -> DisconnectReason
where
    Tx: Sink<Message, Error = WsError> + Send + Unpin + 'static,
    Rx: Stream<Item = Result<Message, WsError>> + Unpin,
{
    let (max_bytes, max_msgs) = state.limits.queue_bounds(origin.class);
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<OutboundItem>();
    let outbound = LinkOutbound::new(origin.class, out_tx, max_bytes, max_msgs);
    let writer_bytes = Arc::clone(&outbound.queued_bytes);
    let writer_msgs = Arc::clone(&outbound.queued_msgs);
    let write_timeout = state.limits.write_timeout;

    let (writer_done_tx, mut writer_done_rx) = tokio::sync::oneshot::channel::<DisconnectReason>();
    let writer_handle = tokio::spawn(async move {
        let mut exit_reason = DisconnectReason::PeerClosed;
        while let Some(item) = out_rx.recv().await {
            match item {
                OutboundItem::Frames { frames, bytes } => {
                    let mut failed = false;
                    for frame in frames {
                        match tokio::time::timeout(
                            write_timeout,
                            ws_tx.send(Message::Binary(frame)),
                        )
                        .await
                        {
                            Ok(Ok(())) => {}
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
                    writer_bytes.fetch_sub(bytes, Ordering::AcqRel);
                    writer_msgs.fetch_sub(1, Ordering::AcqRel);
                    if failed {
                        break;
                    }
                }
                OutboundItem::Control(frame) => {
                    match tokio::time::timeout(write_timeout, ws_tx.send(Message::Binary(frame)))
                        .await
                    {
                        Ok(Ok(())) => {}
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
                OutboundItem::WsPong(data) => {
                    match tokio::time::timeout(write_timeout, ws_tx.send(Message::Pong(data))).await
                    {
                        Ok(Ok(())) => {}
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
                OutboundItem::Close => {
                    let _ =
                        tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None)))
                            .await;
                    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
                    break;
                }
            }
        }
        let _ = writer_done_tx.send(exit_reason);
    });

    let (close_tx, mut close_rx) = watch::channel::<Option<DisconnectReason>>(None);
    let mut shutdown_rx = state.subscribe_shutdown();
    if !state.register_link(origin, outbound.clone(), close_tx) {
        outbound.close();
        finish_writer(outbound, writer_handle).await;
        return DisconnectReason::Shutdown;
    }

    let event_tx = state.event_sender(origin.class);
    let _ = event_tx.send(PeerEvent::Up { origin }).await;

    let mut decoder = FrameDecoder::new(origin.class);
    let mut ping_seq: u64 = 0;
    let mut last_rx = Instant::now();
    let keepalive = state.limits.keepalive_interval;
    let idle_timeout = state.limits.idle_timeout;
    let mut keepalive_tick = tokio::time::interval(keepalive);
    keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    keepalive_tick.tick().await;

    let reason = loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break DisconnectReason::Shutdown;
                }
            }
            changed = close_rx.changed() => {
                if changed.is_err() {
                    break DisconnectReason::Shutdown;
                }
                if let Some(reason) = close_rx.borrow().clone() {
                    break reason;
                }
            }
            writer_res = &mut writer_done_rx => {
                break writer_res.unwrap_or(DisconnectReason::PeerClosed);
            }
            _ = keepalive_tick.tick() => {
                if last_rx.elapsed() >= idle_timeout {
                    break DisconnectReason::IdleTimeout;
                }
                ping_seq = ping_seq.wrapping_add(1);
                let ping_bytes = Bytes::from(PeerFrame::Ping { seq: ping_seq }.to_bytes());
                if !outbound.send_control(ping_bytes) {
                    break DisconnectReason::PeerClosed;
                }
            }
            frame = ws_rx.next() => {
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
                        match decoder.feed(&data) {
                            Ok(DecodedFrame::Message(message)) => {
                                if origin.peer.boot.is_none() && !message.allowed_before_boot() {
                                    break DisconnectReason::ProtocolError(
                                        "message not allowed before peer boot".into(),
                                    );
                                }
                                // Bounded send pauses ws_rx polling when the class
                                // receiver is full, applying TCP backpressure only
                                // to this link class.
                                if event_tx.send(PeerEvent::Message { origin, message }).await.is_err() {
                                    break DisconnectReason::Shutdown;
                                }
                            }
                            Ok(DecodedFrame::Partial) => {}
                            Ok(DecodedFrame::Ping(seq)) => {
                                let pong = Bytes::from(PeerFrame::Pong { seq }.to_bytes());
                                if !outbound.send_control(pong) {
                                    break DisconnectReason::PeerClosed;
                                }
                            }
                            Ok(DecodedFrame::Pong(_)) => {}
                            Err(err) => {
                                break DisconnectReason::ProtocolError(err.to_string());
                            }
                        }
                    }
                    Message::Ping(data) => {
                        if !outbound.send_ws_pong(data) {
                            break DisconnectReason::PeerClosed;
                        }
                    }
                    Message::Pong(_) => {}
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
    finish_writer(outbound, writer_handle).await;
    let _ = event_tx
        .send(PeerEvent::Down {
            origin,
            reason: reason.clone(),
        })
        .await;
    reason
}

async fn finish_writer(outbound: LinkOutbound, mut writer_handle: tokio::task::JoinHandle<()>) {
    drop(outbound);
    if tokio::time::timeout(WRITER_FLUSH_GRACE, &mut writer_handle)
        .await
        .is_err()
    {
        writer_handle.abort();
        let _ = writer_handle.await;
    }
}
