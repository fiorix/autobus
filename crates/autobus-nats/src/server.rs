//! Async HTTP/1.1 + WebSocket NATS client edge server.
//!
//! Serves `/_autobus/health`, `/_autobus/ready` and binary WebSocket upgrades
//! for the NATS client protocol on any path outside `/_autobus/`.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use autobus_core::id::{ClientKey, NodeId, Permissions, ShardId, Slot};
use autobus_core::ingress::{AdminError, Backend, InvalidPublish, Publish, ReadError};
use autobus_core::queue::{QueueName, QueueNameError};
use autobus_core::registry::{Applied, Command, Outcome, Phase, Rejected, StopEvidence};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use hyper::body::{Body, Frame, Incoming};
use hyper::header::{
    CONNECTION, HeaderValue, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION,
    UPGRADE,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use crate::admin::{
    AdminBuildError, ClusterCancelVotersRequest, ClusterCancelVotersResponse, ConfigSetRequest,
    ConfigSetResponse, ForceEndPlanError, ForceEndReviewError, KeyListRequest, LossRangeInfo,
    NodeDemoteRequest, NodeDemoteResponse, NodeDrainRequest, NodeDrainResponse, NodeListRequest,
    NodePromoteRequest, NodePromoteResponse, NodeUndrainRequest, NodeUndrainResponse,
    OffsetRangeInfo, ShardAbandonEpochRequest, ShardAbandonEpochResponse, ShardConfirmStopRequest,
    ShardConfirmStopResponse, ShardForceEndPlanRequest, ShardForceEndRequest,
    ShardForceEndResponse, ShardInfoRequest, ShardListRequest, TokenCreateRequest,
    TokenCreateResponse, TokenListRequest, build_cluster_info, build_force_end_plan,
    build_force_end_review, build_key_list, build_node_list, build_shard_info, build_shard_list,
    build_token_list, format_missing_gone_description, parse_canonical_u32,
    parse_empty_json_request, parse_optional_json_request, phase_str, roles_to_strings,
};
use crate::envelope::{
    ERR_CODE_CONFLICT, ErrorBody, ErrorEnvelope, PublishInfoResponse, PublishReply,
    ReadRequestPayload, invalid_publish_envelope,
};
use crate::headers::{
    MAX_RECORD_DELIVERY_OVERHEAD, encode_eob_headers, frame_read_batch, parse_publish_headers,
};
use crate::inbox::{InboxTable, SubscribeError, is_valid_reply_subject};
use crate::nkey::{UserPublicKey, generate_nonce};
use crate::peer::PeerAcceptor;
use crate::peer::manager::wait_for_true;
use crate::peer::proto::MAX_HANDSHAKE_FRAME_BYTES;
use crate::proto::{
    ClientOp, ClientParser, ERR_AUTHORIZATION, ERR_AUTHORIZATION_TIMEOUT, ERR_INVALID_SUBJECT,
    ERR_MAX_CONTROL_LINE, ERR_PARSER, ERR_SLOW_CONSUMER, ERR_STALE_CONNECTION, EdgeLimits,
    WireServerInfo, encode_err, encode_hmsg, encode_info, encode_msg, encode_ok, encode_ping,
    encode_pong, err_permissions_publish, err_permissions_subscription,
};

const API_PUB_INFO_PREFIX: &str = "$AB.API.PUB.INFO.";
const API_READ_PREFIX: &str = "$AB.API.READ.";
const API_INFO: &str = "$AB.API.INFO";
const API_CONFIG_SET: &str = "$AB.API.CONFIG.SET";
const API_NODE_LIST: &str = "$AB.API.NODE.LIST";
const API_NODE_DRAIN: &str = "$AB.API.NODE.DRAIN";
const API_NODE_UNDRAIN: &str = "$AB.API.NODE.UNDRAIN";
const API_NODE_PROMOTE: &str = "$AB.API.NODE.PROMOTE";
const API_NODE_DEMOTE: &str = "$AB.API.NODE.DEMOTE";
const API_CLUSTER_CANCEL_VOTERS: &str = "$AB.API.CLUSTER.CANCEL_VOTERS";
const API_SHARD_LIST: &str = "$AB.API.SHARD.LIST";
const API_SHARD_INFO: &str = "$AB.API.SHARD.INFO";
const API_SHARD_INFO_PREFIX: &str = "$AB.API.SHARD.INFO.";
const API_SHARD_CONFIRM_STOP: &str = "$AB.API.SHARD.CONFIRM_STOP";
const API_SHARD_FORCE_END: &str = "$AB.API.SHARD.FORCE_END";
const API_SHARD_ABANDON_EPOCH: &str = "$AB.API.SHARD.ABANDON_EPOCH";
const API_TOKEN_CREATE: &str = "$AB.API.TOKEN.CREATE";
const API_TOKEN_LIST: &str = "$AB.API.TOKEN.LIST";
const API_KEY_LIST: &str = "$AB.API.KEY.LIST";
const API_PREFIX: &str = "$AB.API.";

/// Grace given to the outbound WebSocket writer task to flush final `-ERR` or
/// `Close` frames before aborting it on connection teardown.
const WRITER_FLUSH_GRACE: Duration = Duration::from_millis(250);

/// Extra WebSocket framing headroom added above `max_payload + max_control_line`
/// so valid coalesced frames fit while preventing 64 MiB unauthenticated
/// message buffering.
const WS_MESSAGE_HEADROOM: usize = 64 * 1024;

/// Optional callback answering `/_autobus/health`.
pub type HealthCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// Configuration for [`Server`].
#[derive(Clone, Default)]
pub struct ServerConfig {
    /// Per-connection protocol and resource limits.
    pub limits: EdgeLimits,
    /// Optional predicate for `/_autobus/health`. When `None`, health returns
    /// HTTP 200 while the server is running.
    pub health_check: Option<HealthCheck>,
    /// Optional peer acceptor enabling `/_autobus/peer` WebSocket upgrades on
    /// the shared listener with an independent connection limit.
    pub peer: Option<PeerAcceptor>,
}

#[derive(Clone, Debug)]
enum ControlEvent {
    CloseAll { max_jitter: Duration },
    RevokeKey(ClientKey),
    UpdateConnectUrls,
    Shutdown,
}

struct SharedState<B: Backend> {
    backend: Arc<B>,
    limits: EdgeLimits,
    health_check: Option<HealthCheck>,
    peer: Option<PeerAcceptor>,
    client_limit: Arc<Semaphore>,
    peer_limit: Option<Arc<Semaphore>>,
    control_tx: broadcast::Sender<ControlEvent>,
    server_shutdown_rx: watch::Receiver<bool>,
    shutting_down: AtomicBool,
    connect_urls_override: Mutex<Option<Vec<String>>>,
    ws_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl<B: Backend> SharedState<B> {
    fn is_healthy(&self) -> bool {
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        self.health_check.as_ref().is_none_or(|f| f())
    }

    fn is_ready(&self) -> bool {
        !self.shutting_down.load(Ordering::Acquire) && self.backend.is_ready()
    }

    fn register_ws_task(&self, handle: tokio::task::JoinHandle<()>) {
        let mut list = self.ws_tasks.lock().expect("ws_tasks lock poisoned");
        list.retain(|h| !h.is_finished());
        if self.shutting_down.load(Ordering::Acquire) {
            handle.abort();
        } else {
            list.push(handle);
        }
    }

    fn take_ws_tasks(&self) -> Vec<tokio::task::JoinHandle<()>> {
        let mut list = self.ws_tasks.lock().expect("ws_tasks lock poisoned");
        std::mem::take(&mut *list)
    }

    fn build_wire_info(&self, nonce: Option<String>) -> WireServerInfo {
        let info = self.backend.server_info();
        let override_urls = self
            .connect_urls_override
            .lock()
            .expect("connect_urls lock poisoned")
            .clone();
        let connect_urls = override_urls.unwrap_or(info.connect_urls);
        WireServerInfo {
            server_id: info.server_id,
            server_name: info.server_name,
            version: info.version,
            proto: 1,
            max_payload: info.max_payload,
            headers: true,
            auth_required: true,
            nonce,
            connect_urls,
            cluster: Some(info.cluster_id.to_string()),
        }
    }
}

/// Host-side handle to control a running [`Server`].
#[derive(Clone)]
pub struct IngressHandle {
    local_addr: SocketAddr,
    control_tx: broadcast::Sender<ControlEvent>,
    shutdown_tx: watch::Sender<bool>,
    update_urls: Arc<dyn Fn(Vec<String>) + Send + Sync>,
    mark_shutting_down: Arc<dyn Fn() + Send + Sync>,
}

impl IngressHandle {
    /// Local address the server is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Refuses further client commands immediately and closes every open client
    /// WebSocket connection over uniform random jitter up to `max_jitter`.
    pub fn close_all_clients(&self, max_jitter: Duration) {
        let _ = self.control_tx.send(ControlEvent::CloseAll { max_jitter });
    }

    /// Closes every authenticated client connection belonging to `key`.
    pub fn revoke_key(&self, key: ClientKey) {
        let _ = self.control_tx.send(ControlEvent::RevokeKey(key));
    }

    /// Updates advertised `connect_urls` and sends a refreshed `INFO` to all
    /// authenticated clients.
    pub fn update_connect_urls(&self, connect_urls: Vec<String>) {
        (self.update_urls)(connect_urls);
        let _ = self.control_tx.send(ControlEvent::UpdateConnectUrls);
    }

    /// Stops accepting new connections and closes all active clients.
    pub fn shutdown(&self) {
        (self.mark_shutting_down)();
        let _ = self.shutdown_tx.send(true);
        let _ = self.control_tx.send(ControlEvent::Shutdown);
    }
}

/// HTTP/1.1 + WebSocket NATS client edge server backed by `B`.
pub struct Server<B: Backend> {
    listener: TcpListener,
    shared: Arc<SharedState<B>>,
    shutdown_rx: watch::Receiver<bool>,
}

impl<B: Backend> Server<B> {
    /// Binds a TCP listener at `addr` and returns the server and its
    /// [`IngressHandle`].
    pub async fn bind(
        addr: SocketAddr,
        backend: Arc<B>,
        config: ServerConfig,
    ) -> io::Result<(Self, IngressHandle)> {
        let listener = TcpListener::bind(addr).await?;
        Self::from_listener(listener, backend, config)
    }

    /// Wraps an already-bound `TcpListener` and returns the server and its
    /// [`IngressHandle`].
    pub fn from_listener(
        listener: TcpListener,
        backend: Arc<B>,
        config: ServerConfig,
    ) -> io::Result<(Self, IngressHandle)> {
        let local_addr = listener.local_addr()?;
        let (control_tx, _) = broadcast::channel(64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let client_limit = Arc::new(Semaphore::new(config.limits.max_connections.max(1)));
        let peer_limit = config
            .peer
            .as_ref()
            .map(|p| Arc::new(Semaphore::new(p.max_peer_connections().max(1))));

        let shared = Arc::new(SharedState {
            backend,
            limits: config.limits,
            health_check: config.health_check,
            peer: config.peer,
            client_limit,
            peer_limit,
            control_tx: control_tx.clone(),
            server_shutdown_rx: shutdown_rx.clone(),
            shutting_down: AtomicBool::new(false),
            connect_urls_override: Mutex::new(None),
            ws_tasks: Mutex::new(Vec::new()),
        });

        let shared_urls = Arc::clone(&shared);
        let update_urls = Arc::new(move |urls: Vec<String>| {
            *shared_urls
                .connect_urls_override
                .lock()
                .expect("connect_urls lock poisoned") = Some(urls);
        });
        let shared_shut = Arc::clone(&shared);
        let mark_shutting_down = Arc::new(move || {
            shared_shut.shutting_down.store(true, Ordering::Release);
        });

        let handle = IngressHandle {
            local_addr,
            control_tx,
            shutdown_tx,
            update_urls,
            mark_shutting_down,
        };

        Ok((
            Self {
                listener,
                shared,
                shutdown_rx,
            },
            handle,
        ))
    }

    /// Runs the accept loop until [`IngressHandle::shutdown`] is called, then
    /// awaits active HTTP and WebSocket tasks up to `limits.shutdown_timeout`
    /// and aborts any stragglers so shutdown always returns within a bound.
    pub async fn run(mut self) -> io::Result<()> {
        let mut http_tasks = JoinSet::new();
        let peer_cap = self
            .shared
            .peer
            .as_ref()
            .map_or(0, |p| p.max_peer_connections().max(1));
        let accept_cap = self
            .shared
            .limits
            .max_connections
            .max(1)
            .saturating_add(peer_cap);
        let conn_limit = Arc::new(Semaphore::new(accept_cap));

        loop {
            tokio::select! {
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = self.listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let Ok(permit) = Arc::clone(&conn_limit).try_acquire_owned() else {
                                drop(stream);
                                continue;
                            };
                            let _ = stream.set_nodelay(true);
                            let shared = Arc::clone(&self.shared);
                            let mut conn_shutdown = self.shutdown_rx.clone();
                            let header_timeout = shared.limits.http_header_timeout;
                            http_tasks.spawn(async move {
                                let permit_slot = Arc::new(Mutex::new(Some(permit)));
                                let io = TokioIo::new(stream);
                                let svc_shared = Arc::clone(&shared);
                                let svc_permit = Arc::clone(&permit_slot);
                                let svc = service_fn(move |req| {
                                    handle_http(
                                        req,
                                        Arc::clone(&svc_shared),
                                        Arc::clone(&svc_permit),
                                    )
                                });
                                let mut conn = std::pin::pin!(
                                    http1::Builder::new()
                                        .timer(TokioTimer::new())
                                        .header_read_timeout(header_timeout)
                                        .serve_connection(io, svc)
                                        .with_upgrades()
                                );
                                tokio::select! {
                                    _ = conn.as_mut() => {}
                                    _ = wait_for_true(&mut conn_shutdown) => {
                                        conn.as_mut().graceful_shutdown();
                                        let _ = tokio::time::timeout(
                                            WRITER_FLUSH_GRACE,
                                            conn,
                                        ).await;
                                    }
                                }
                            });
                        }
                        Err(err) => {
                            if is_fatal_listener_err(&err) {
                                return Err(err);
                            }
                            // Treat EMFILE, ENFILE, ENOBUFS, ENOMEM and peer
                            // reset errors as transient so a surge of idle
                            // connections never terminates client ingress.
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
                Some(_) = http_tasks.join_next(), if !http_tasks.is_empty() => {}
            }
        }

        let deadline = tokio::time::Instant::now() + self.shared.limits.shutdown_timeout;
        let _ = tokio::time::timeout_at(deadline, async {
            while http_tasks.join_next().await.is_some() {}
        })
        .await;
        http_tasks.abort_all();
        while http_tasks.join_next().await.is_some() {}

        let mut ws_handles = VecDeque::from(self.shared.take_ws_tasks());
        let _ = tokio::time::timeout_at(deadline, async {
            while let Some(handle) = ws_handles.front_mut() {
                let _ = handle.await;
                ws_handles.pop_front();
            }
        })
        .await;
        for handle in ws_handles {
            handle.abort();
            let _ = handle.await;
        }
        Ok(())
    }
}

fn is_fatal_listener_err(err: &io::Error) -> bool {
    // EBADF (9) or EINVAL (22) mean the listener socket itself is closed/invalid.
    matches!(err.raw_os_error(), Some(9 | 22))
}

struct BytesBody(Option<Bytes>);

impl BytesBody {
    fn empty() -> Self {
        Self(None)
    }

    fn from_static(bytes: &'static [u8]) -> Self {
        Self(Some(Bytes::from_static(bytes)))
    }
}

impl Body for BytesBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(self.0.take().map(|b| Ok(Frame::data(b))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_none()
    }
}

fn plain_response(status: StatusCode, body: &'static [u8]) -> Response<BytesBody> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(BytesBody::from_static(body))
        .expect("static response headers are valid")
}

async fn handle_http<B: Backend>(
    req: Request<Incoming>,
    shared: Arc<SharedState<B>>,
    permit_slot: Arc<Mutex<Option<OwnedSemaphorePermit>>>,
) -> Result<Response<BytesBody>, Infallible> {
    let path = req.uri().path();
    if path == "/_autobus/health" {
        if shared.is_healthy() {
            return Ok(plain_response(StatusCode::OK, b"ok\n"));
        }
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"unhealthy\n",
        ));
    }
    if path == "/_autobus/ready" {
        if shared.is_ready() {
            return Ok(plain_response(StatusCode::OK, b"ready\n"));
        }
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"not ready\n",
        ));
    }
    if path == "/_autobus/peer"
        && let Some(ref peer_acceptor) = shared.peer
    {
        return handle_peer_upgrade(req, &shared, peer_acceptor, &permit_slot);
    }
    if path == "/_autobus" || path.starts_with("/_autobus/") {
        return Ok(plain_response(StatusCode::NOT_FOUND, b"not found\n"));
    }

    // Subscribe to control events before re-checking readiness so a Shutdown
    // or CloseAll racing the HTTP upgrade cannot be missed.
    let control_rx = shared.control_tx.subscribe();
    if !shared.is_ready() {
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"not ready\n",
        ));
    }

    let accept_val = match validate_ws_upgrade(&req) {
        Ok(val) => val,
        Err(resp) => return Ok(resp),
    };

    let Ok(client_permit) = Arc::clone(&shared.client_limit).try_acquire_owned() else {
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"client connection limit reached\n",
        ));
    };
    // Release the temporary HTTP accept permit now that the connection is
    // accounted under the client WebSocket limit.
    let _ = permit_slot.lock().expect("permit lock poisoned").take();

    let on_upgrade = hyper::upgrade::on(req);
    let task_shared = Arc::clone(&shared);
    let max_payload = shared.backend.server_info().max_payload;
    let max_ws_msg = (max_payload as usize)
        .saturating_add(shared.limits.max_control_line)
        .saturating_add(WS_MESSAGE_HEADROOM);
    let handle = tokio::spawn(async move {
        let _permit = client_permit;
        let Ok(upgraded) = tokio::time::timeout(task_shared.limits.auth_timeout, on_upgrade).await
        else {
            return;
        };
        let Ok(upgraded) = upgraded else {
            return;
        };
        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(max_ws_msg);
        ws_cfg.max_frame_size = Some(max_ws_msg);
        let ws =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(ws_cfg))
                .await;
        run_ws_connection(ws, task_shared, control_rx).await;
    });
    shared.register_ws_task(handle);

    let resp = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "Upgrade")
        .header(SEC_WEBSOCKET_ACCEPT, accept_val)
        .body(BytesBody::empty())
        .expect("101 response headers are valid");
    Ok(resp)
}

fn handle_peer_upgrade<B: Backend>(
    req: Request<Incoming>,
    shared: &Arc<SharedState<B>>,
    peer_acceptor: &PeerAcceptor,
    permit_slot: &Arc<Mutex<Option<OwnedSemaphorePermit>>>,
) -> Result<Response<BytesBody>, Infallible> {
    // Peer traffic stays reachable whenever the daemon is healthy (including
    // startup before Boot, quorum isolation, draining, and shutdown seal grace).
    if !shared.is_healthy() || peer_acceptor.is_shutting_down() {
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"unhealthy\n",
        ));
    }

    let accept_val = match validate_ws_upgrade(&req) {
        Ok(val) => val,
        Err(resp) => return Ok(resp),
    };

    let Some(ref peer_limit) = shared.peer_limit else {
        return Ok(plain_response(StatusCode::NOT_FOUND, b"not found\n"));
    };
    let Ok(peer_permit) = Arc::clone(peer_limit).try_acquire_owned() else {
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"peer connection limit reached\n",
        ));
    };
    let Some(mut handshake_permit) = peer_acceptor.acquire_handshake() else {
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"peer handshake limit reached\n",
        ));
    };
    let _ = permit_slot.lock().expect("permit lock poisoned").take();

    let on_upgrade = hyper::upgrade::on(req);
    let acceptor = peer_acceptor.clone();
    let upgrade_timeout = shared.limits.auth_timeout;
    let server_shutdown_rx = shared.server_shutdown_rx.clone();
    let handle = tokio::spawn(async move {
        let _permit = peer_permit;
        let upgraded = tokio::select! {
            biased;
            _ = handshake_permit.wait_evicted() => return,
            res = tokio::time::timeout(upgrade_timeout, on_upgrade) => match res {
                Ok(Ok(u)) => u,
                _ => return,
            },
        };
        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(MAX_HANDSHAKE_FRAME_BYTES);
        ws_cfg.max_frame_size = Some(MAX_HANDSHAKE_FRAME_BYTES);
        let ws =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(ws_cfg))
                .await;
        acceptor
            .accept_ws(ws, server_shutdown_rx, handshake_permit)
            .await;
    });
    shared.register_ws_task(handle);

    let resp = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "Upgrade")
        .header(SEC_WEBSOCKET_ACCEPT, accept_val)
        .body(BytesBody::empty())
        .expect("101 response headers are valid");
    Ok(resp)
}

fn validate_ws_upgrade(req: &Request<Incoming>) -> Result<HeaderValue, Response<BytesBody>> {
    if req.method() != Method::GET {
        return Err(plain_response(
            StatusCode::METHOD_NOT_ALLOWED,
            b"method not allowed\n",
        ));
    }

    let upgrade_ok = req
        .headers()
        .get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let conn_ok = req
        .headers()
        .get(CONNECTION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("upgrade"))
        });
    let version_ok = req
        .headers()
        .get(SEC_WEBSOCKET_VERSION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == "13");
    let Some(ws_key) = req
        .headers()
        .get(SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
    else {
        return Err(plain_response(
            StatusCode::UPGRADE_REQUIRED,
            b"websocket upgrade required\n",
        ));
    };

    if !upgrade_ok || !conn_ok || !version_ok {
        return Err(plain_response(
            StatusCode::UPGRADE_REQUIRED,
            b"websocket upgrade required\n",
        ));
    }

    let accept = derive_accept_key(ws_key.as_bytes());
    HeaderValue::from_str(&accept)
        .map_err(|_| plain_response(StatusCode::BAD_REQUEST, b"bad websocket key\n"))
}

enum OutboundFrame {
    Wire(Bytes),
    WsPong { data: Bytes, charge: usize },
    Close,
}

struct OutboundQueue {
    tx: mpsc::UnboundedSender<OutboundFrame>,
    queued_bytes: Arc<AtomicUsize>,
    max_bytes: usize,
}

impl OutboundQueue {
    fn send_wire(&self, bytes: Bytes) -> bool {
        let len = bytes.len();
        let prev = self.queued_bytes.fetch_add(len, Ordering::AcqRel);
        if prev.saturating_add(len) > self.max_bytes {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            return false;
        }
        if self.tx.send(OutboundFrame::Wire(bytes)).is_err() {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            return false;
        }
        true
    }

    fn send_fatal_err(&self, err_text: &str) {
        let _ = self.tx.send(OutboundFrame::Wire(encode_err(err_text)));
        let _ = self.tx.send(OutboundFrame::Close);
    }

    fn send_pong(&self, data: Bytes) -> bool {
        let charge = data.len().max(64);
        let prev = self.queued_bytes.fetch_add(charge, Ordering::AcqRel);
        if prev.saturating_add(charge) > self.max_bytes {
            self.queued_bytes.fetch_sub(charge, Ordering::AcqRel);
            return false;
        }
        if self
            .tx
            .send(OutboundFrame::WsPong { data, charge })
            .is_err()
        {
            self.queued_bytes.fetch_sub(charge, Ordering::AcqRel);
            return false;
        }
        true
    }

    fn close(&self) {
        let _ = self.tx.send(OutboundFrame::Close);
    }
}

enum ReplyPayload {
    Msg(Bytes),
    Hmsg { headers: Bytes, payload: Bytes },
}

struct CompletedOp {
    reply: String,
    inflight_bytes: usize,
    messages: Vec<ReplyPayload>,
}

struct AuthState {
    key: ClientKey,
    perms: Permissions,
    verbose: bool,
}

enum DispatchResult {
    Continue,
    Backpressured(ClientOp),
    Fatal,
}

struct ConnRuntime<'a, B: Backend> {
    shared: &'a Arc<SharedState<B>>,
    out: &'a OutboundQueue,
    inboxes: &'a mut InboxTable,
    inflight: &'a mut JoinSet<CompletedOp>,
    noreply_inflight: &'a mut JoinSet<usize>,
    inflight_msgs: &'a mut usize,
    inflight_bytes: &'a mut usize,
    auth: &'a mut Option<AuthState>,
    nonce: &'a str,
    pings_out: &'a mut usize,
    closing: &'a mut bool,
    jitter_armed: &'a mut bool,
}

async fn run_ws_connection<B: Backend>(
    ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    shared: Arc<SharedState<B>>,
    mut control_rx: broadcast::Receiver<ControlEvent>,
) {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<OutboundFrame>();
    let queued_bytes = Arc::new(AtomicUsize::new(0));
    let writer_queued = Arc::clone(&queued_bytes);
    let write_timeout = shared.limits.write_timeout;

    let writer_handle = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            match frame {
                OutboundFrame::Wire(bytes) => {
                    let len = bytes.len();
                    writer_queued.fetch_sub(len, Ordering::AcqRel);
                    let res =
                        tokio::time::timeout(write_timeout, ws_tx.send(Message::Binary(bytes)))
                            .await;
                    if !matches!(res, Ok(Ok(()))) {
                        break;
                    }
                }
                OutboundFrame::WsPong { data, charge } => {
                    writer_queued.fetch_sub(charge, Ordering::AcqRel);
                    let res =
                        tokio::time::timeout(write_timeout, ws_tx.send(Message::Pong(data))).await;
                    if !matches!(res, Ok(Ok(()))) {
                        break;
                    }
                }
                OutboundFrame::Close => {
                    let _ =
                        tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.send(Message::Close(None)))
                            .await;
                    let _ = tokio::time::timeout(WRITER_FLUSH_GRACE, ws_tx.close()).await;
                    break;
                }
            }
        }
    });

    let out = OutboundQueue {
        tx: out_tx,
        queued_bytes,
        max_bytes: shared.limits.max_outbound_bytes_per_conn,
    };

    if !shared.is_ready() {
        out.close();
        finish_writer(out, writer_handle).await;
        return;
    }

    let Ok(nonce) = generate_nonce() else {
        out.close();
        finish_writer(out, writer_handle).await;
        return;
    };

    let wire_info = shared.build_wire_info(Some(nonce.clone()));
    let max_payload = wire_info.max_payload;
    if !out.send_wire(encode_info(&wire_info)) {
        out.close();
        finish_writer(out, writer_handle).await;
        return;
    }

    let mut parser = ClientParser::new(shared.limits.max_control_line, max_payload);
    let mut inboxes = InboxTable::new(shared.limits.max_subs_per_conn);
    let mut auth: Option<AuthState> = None;
    let mut inflight: JoinSet<CompletedOp> = JoinSet::new();
    let mut noreply_inflight: JoinSet<usize> = JoinSet::new();
    let mut inflight_msgs: usize = 0;
    let mut inflight_bytes: usize = 0;
    let mut pings_out: usize = 0;
    let mut closing = false;
    let mut pending_op: Option<ClientOp> = None;
    let unauth_frame_limit = shared.limits.max_control_line.saturating_add(4096);

    let auth_deadline = tokio::time::sleep(shared.limits.auth_timeout);
    tokio::pin!(auth_deadline);

    let mut ping_ticker = tokio::time::interval(shared.limits.ping_interval);
    ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so pings wait a full interval.
    ping_ticker.tick().await;

    let jitter_sleep = tokio::time::sleep(Duration::MAX);
    tokio::pin!(jitter_sleep);
    let mut jitter_armed = false;

    loop {
        let backpressured = pending_op.is_some();

        tokio::select! {
            _ = &mut auth_deadline, if auth.is_none() && !closing => {
                out.send_fatal_err(ERR_AUTHORIZATION_TIMEOUT);
                break;
            }
            _ = &mut jitter_sleep, if jitter_armed => {
                out.close();
                break;
            }
            _ = ping_ticker.tick(), if auth.is_some() && !closing => {
                if pings_out >= shared.limits.max_pings_out {
                    out.send_fatal_err(ERR_STALE_CONNECTION);
                    break;
                }
                pings_out += 1;
                if !out.send_wire(encode_ping()) {
                    out.send_fatal_err(ERR_SLOW_CONSUMER);
                    break;
                }
            }
            ctrl = control_rx.recv() => {
                match ctrl {
                    Ok(ControlEvent::Shutdown) => {
                        refuse_pending_if_closing(&mut pending_op, &mut inboxes, &out);
                        out.close();
                        break;
                    }
                    Ok(ControlEvent::RevokeKey(revoked)) => {
                        if auth.as_ref().is_some_and(|a| a.key == revoked) {
                            refuse_pending_if_closing(&mut pending_op, &mut inboxes, &out);
                            out.close();
                            break;
                        }
                    }
                    Ok(ControlEvent::CloseAll { max_jitter }) => {
                        closing = true;
                        refuse_pending_if_closing(&mut pending_op, &mut inboxes, &out);
                        let delay = random_jitter(max_jitter);
                        if delay.is_zero() {
                            out.close();
                            break;
                        }
                        jitter_sleep.as_mut().reset(tokio::time::Instant::now() + delay);
                        jitter_armed = true;
                    }
                    Ok(ControlEvent::UpdateConnectUrls) => {
                        if auth.is_some() && !closing {
                            let refreshed = shared.build_wire_info(None);
                            if !out.send_wire(encode_info(&refreshed)) {
                                out.send_fatal_err(ERR_SLOW_CONSUMER);
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_))
                    | Err(broadcast::error::RecvError::Closed) => {
                        refuse_pending_if_closing(&mut pending_op, &mut inboxes, &out);
                        out.close();
                        break;
                    }
                }
            }
            Some(done) = inflight.join_next(), if !inflight.is_empty() => {
                if let Ok(completed) = done {
                    inflight_msgs = inflight_msgs.saturating_sub(1);
                    inflight_bytes = inflight_bytes.saturating_sub(completed.inflight_bytes);
                    if !deliver_replies(&mut inboxes, &completed.reply, completed.messages, &out) {
                        out.send_fatal_err(ERR_SLOW_CONSUMER);
                        break;
                    }
                }
                let mut rt = ConnRuntime {
                    shared: &shared,
                    out: &out,
                    inboxes: &mut inboxes,
                    inflight: &mut inflight,
                    noreply_inflight: &mut noreply_inflight,
                    inflight_msgs: &mut inflight_msgs,
                    inflight_bytes: &mut inflight_bytes,
                    auth: &mut auth,
                    nonce: &nonce,
                    pings_out: &mut pings_out,
                    closing: &mut closing,
                    jitter_armed: &mut jitter_armed,
                };
                if !drain_parser_and_pending(&mut rt, &mut parser, &mut pending_op, jitter_sleep.as_mut()).await {
                    break;
                }
            }
            Some(done) = noreply_inflight.join_next(), if !noreply_inflight.is_empty() => {
                if let Ok(bytes) = done {
                    inflight_msgs = inflight_msgs.saturating_sub(1);
                    inflight_bytes = inflight_bytes.saturating_sub(bytes);
                }
                let mut rt = ConnRuntime {
                    shared: &shared,
                    out: &out,
                    inboxes: &mut inboxes,
                    inflight: &mut inflight,
                    noreply_inflight: &mut noreply_inflight,
                    inflight_msgs: &mut inflight_msgs,
                    inflight_bytes: &mut inflight_bytes,
                    auth: &mut auth,
                    nonce: &nonce,
                    pings_out: &mut pings_out,
                    closing: &mut closing,
                    jitter_armed: &mut jitter_armed,
                };
                if !drain_parser_and_pending(&mut rt, &mut parser, &mut pending_op, jitter_sleep.as_mut()).await {
                    break;
                }
            }
            ws_item = ws_rx.next(), if !backpressured => {
                let Some(frame_res) = ws_item else {
                    break;
                };
                let Ok(frame) = frame_res else {
                    break;
                };
                match frame {
                    Message::Binary(data) => {
                        if auth.is_none() && data.len() > unauth_frame_limit {
                            out.send_fatal_err(ERR_MAX_CONTROL_LINE);
                            break;
                        }
                        parser.feed(&data);
                        let mut rt = ConnRuntime {
                            shared: &shared,
                            out: &out,
                            inboxes: &mut inboxes,
                            inflight: &mut inflight,
                            noreply_inflight: &mut noreply_inflight,
                            inflight_msgs: &mut inflight_msgs,
                            inflight_bytes: &mut inflight_bytes,
                            auth: &mut auth,
                            nonce: &nonce,
                            pings_out: &mut pings_out,
                            closing: &mut closing,
                            jitter_armed: &mut jitter_armed,
                        };
                        if !drain_parser_and_pending(&mut rt, &mut parser, &mut pending_op, jitter_sleep.as_mut()).await {
                            break;
                        }
                    }
                    Message::Ping(data) => {
                        if !out.send_pong(data) {
                            out.send_fatal_err(ERR_SLOW_CONSUMER);
                            break;
                        }
                    }
                    Message::Pong(_) => {}
                    Message::Close(_) => {
                        break;
                    }
                    Message::Text(_) | Message::Frame(_) => {
                        out.send_fatal_err(ERR_PARSER);
                        break;
                    }
                }
            }
        }
    }

    // Deliver any reply-bearing ops that already finished before aborting waits.
    while let Some(Ok(completed)) = inflight.try_join_next() {
        let _ = deliver_replies(&mut inboxes, &completed.reply, completed.messages, &out);
    }
    inflight.abort_all();
    while inflight.join_next().await.is_some() {}

    // Flush and stop the outbound writer within a bounded grace.
    finish_writer(out, writer_handle).await;

    // Do not abort publishes without a reply at teardown; let them finish
    // within a bound so handoff to the backend is not lost on client close.
    if !noreply_inflight.is_empty() {
        let _ = tokio::time::timeout(shared.limits.noreply_drain_timeout, async {
            while noreply_inflight.join_next().await.is_some() {}
        })
        .await;
        noreply_inflight.abort_all();
        while noreply_inflight.join_next().await.is_some() {}
    }
}

async fn finish_writer(out: OutboundQueue, writer_handle: tokio::task::JoinHandle<()>) {
    drop(out);
    let mut writer_handle = writer_handle;
    if tokio::time::timeout(WRITER_FLUSH_GRACE, &mut writer_handle)
        .await
        .is_err()
    {
        writer_handle.abort();
        let _ = writer_handle.await;
    }
}

fn refuse_pending_if_closing(
    pending_op: &mut Option<ClientOp>,
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
) {
    let Some(op) = pending_op.take() else {
        return;
    };
    let reply = match op {
        ClientOp::Pub { reply, .. } | ClientOp::Hpub { reply, .. } => reply,
        _ => None,
    };
    if let Some(reply_subj) = reply
        && is_valid_reply_subject(&reply_subj)
    {
        let _ = deliver_error(
            inboxes,
            out,
            &reply_subj,
            ErrorEnvelope::ingress_not_ready(),
        );
    }
}

async fn drain_parser_and_pending<B: Backend>(
    rt: &mut ConnRuntime<'_, B>,
    parser: &mut ClientParser,
    pending_op: &mut Option<ClientOp>,
    mut jitter_sleep: Pin<&mut tokio::time::Sleep>,
) -> bool {
    loop {
        let op = if let Some(op) = pending_op.take() {
            op
        } else {
            match parser.next_op() {
                Ok(Some(op)) => op,
                Ok(None) => return true,
                Err(err) => {
                    rt.out.send_fatal_err(err.nats_err_text());
                    return false;
                }
            }
        };

        match process_op(rt, op, jitter_sleep.as_mut()).await {
            DispatchResult::Continue => continue,
            DispatchResult::Backpressured(op) => {
                *pending_op = Some(op);
                return true;
            }
            DispatchResult::Fatal => return false,
        }
    }
}

async fn process_op<B: Backend>(
    rt: &mut ConnRuntime<'_, B>,
    op: ClientOp,
    mut jitter_sleep: Pin<&mut tokio::time::Sleep>,
) -> DispatchResult {
    if rt.auth.is_none() {
        if *rt.closing || !rt.shared.is_ready() {
            rt.out.close();
            return DispatchResult::Fatal;
        }
        return match op {
            ClientOp::Ping => {
                if !rt.out.send_wire(encode_pong()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                DispatchResult::Continue
            }
            ClientOp::Pong => {
                *rt.pings_out = 0;
                DispatchResult::Continue
            }
            ClientOp::Connect(connect) => {
                let Some(nkey_str) = connect.nkey.as_deref() else {
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                };
                let Some(sig_str) = connect.sig.as_deref() else {
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                };
                let Ok(user_pk) = UserPublicKey::parse(nkey_str) else {
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                };
                if user_pk.verify_nonce(rt.nonce, sig_str).is_err() {
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                }
                if !rt.shared.is_ready() {
                    rt.out.close();
                    return DispatchResult::Fatal;
                }
                let client_key = user_pk.client_key();
                let auth_res = tokio::time::timeout(
                    rt.shared.limits.auth_timeout,
                    rt.shared.backend.authorize(client_key),
                )
                .await;
                match auth_res {
                    Ok(Ok(perms)) if perms != Permissions::NONE => {
                        if !rt.shared.is_ready() {
                            rt.out.close();
                            return DispatchResult::Fatal;
                        }
                        if connect.verbose && !rt.out.send_wire(encode_ok()) {
                            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                            return DispatchResult::Fatal;
                        }
                        *rt.auth = Some(AuthState {
                            key: client_key,
                            perms,
                            verbose: connect.verbose,
                        });
                        DispatchResult::Continue
                    }
                    Ok(Ok(_)) => {
                        rt.out.send_fatal_err(ERR_AUTHORIZATION);
                        DispatchResult::Fatal
                    }
                    Ok(Err(_)) | Err(_) => {
                        rt.out.close();
                        DispatchResult::Fatal
                    }
                }
            }
            _ => {
                rt.out.send_fatal_err(ERR_AUTHORIZATION);
                DispatchResult::Fatal
            }
        };
    }

    // Refuse new commands while closing or after ingress loses readiness,
    // answering reply-bearing ops with a retryable 503 instead of silently
    // dropping them into an ambiguous timeout.
    if *rt.closing || !rt.shared.is_ready() {
        let was_closing = *rt.closing;
        *rt.closing = true;
        match op {
            ClientOp::Pub { reply, .. } | ClientOp::Hpub { reply, .. } => {
                if let Some(reply_subj) = reply
                    && is_valid_reply_subject(&reply_subj)
                    && !deliver_error(
                        rt.inboxes,
                        rt.out,
                        &reply_subj,
                        ErrorEnvelope::ingress_not_ready(),
                    )
                {
                    return DispatchResult::Fatal;
                }
            }
            ClientOp::Ping => {
                let _ = rt.out.send_wire(encode_pong());
            }
            ClientOp::Pong => {
                *rt.pings_out = 0;
            }
            ClientOp::Connect(_) | ClientOp::Sub { .. } | ClientOp::Unsub { .. } => {}
        }
        if !was_closing && !*rt.jitter_armed {
            // Give the 503 reply a brief chance to reach the peer before close.
            jitter_sleep
                .as_mut()
                .reset(tokio::time::Instant::now() + Duration::from_millis(20));
            *rt.jitter_armed = true;
        }
        return DispatchResult::Continue;
    }

    let Some(auth_ref) = rt.auth.as_ref() else {
        unreachable!("checked above");
    };
    let perms = auth_ref.perms;
    let verbose = auth_ref.verbose;

    match op {
        ClientOp::Connect(_) => {
            rt.out.send_fatal_err(ERR_PARSER);
            DispatchResult::Fatal
        }
        ClientOp::Ping => {
            if !rt.out.send_wire(encode_pong()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            DispatchResult::Continue
        }
        ClientOp::Pong => {
            *rt.pings_out = 0;
            DispatchResult::Continue
        }
        ClientOp::Sub {
            subject,
            queue,
            sid,
        } => match rt.inboxes.subscribe(sid, &subject, queue.as_deref()) {
            Ok(()) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                DispatchResult::Continue
            }
            Err(SubscribeError::PermissionDenied) => {
                let err_msg = err_permissions_subscription(&subject);
                if !rt.out.send_wire(encode_err(&err_msg)) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                DispatchResult::Continue
            }
            Err(SubscribeError::LimitExceeded) => {
                rt.out.send_fatal_err("Maximum Subscriptions Exceeded");
                DispatchResult::Fatal
            }
        },
        ClientOp::Unsub { sid, max_msgs } => {
            rt.inboxes.unsubscribe(&sid, max_msgs);
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            DispatchResult::Continue
        }
        ClientOp::Pub {
            subject,
            reply,
            payload,
        } => handle_publish_op(
            rt,
            perms,
            verbose,
            subject,
            reply,
            Bytes::new(),
            payload,
            false,
        ),
        ClientOp::Hpub {
            subject,
            reply,
            headers,
            payload,
        } => handle_publish_op(rt, perms, verbose, subject, reply, headers, payload, true),
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_publish_op<B: Backend>(
    rt: &mut ConnRuntime<'_, B>,
    perms: Permissions,
    verbose: bool,
    subject: String,
    reply: Option<String>,
    raw_headers: Bytes,
    payload: Bytes,
    is_hpub: bool,
) -> DispatchResult {
    if let Some(ref reply_subj) = reply
        && !is_valid_reply_subject(reply_subj)
    {
        rt.out.send_fatal_err(ERR_INVALID_SUBJECT);
        return DispatchResult::Fatal;
    }

    let op_bytes = raw_headers.len().saturating_add(payload.len());

    // $AB.API.PUB.INFO.<queue>
    if let Some(queue_str) = subject.strip_prefix(API_PUB_INFO_PREFIX) {
        if !perms.contains(Permissions::PUBLISH) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let queue = match QueueName::new(queue_str) {
            Ok(q) => q,
            Err(_) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = invalid_publish_envelope(InvalidPublish::Subject);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let body = match backend.publish_info(queue).await {
                Ok(info) => serde_json::to_vec(&PublishInfoResponse::from(info))
                    .expect("PublishInfoResponse serialization cannot fail"),
                Err(err) => ErrorEnvelope::from_publish_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.READ.<queue>
    if let Some(queue_str) = subject.strip_prefix(API_READ_PREFIX) {
        if !perms.contains(Permissions::READ) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let queue = match QueueName::new(queue_str) {
            Ok(q) => q,
            Err(_) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::from_read_error(ReadError::InvalidRequest);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let request =
            match ReadRequestPayload::parse_and_validate(&payload, queue, &rt.shared.limits) {
                Ok(req) => req,
                Err(err) => {
                    if verbose && !rt.out.send_wire(encode_ok()) {
                        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                        return DispatchResult::Fatal;
                    }
                    let env = ErrorEnvelope::from_read_error(err);
                    return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
                }
            };

        // Charge the read's requested max_bytes against the connection's
        // in-flight byte budget so concurrent reads cannot materialize
        // unbounded response buffers.
        let read_charge = usize::try_from(request.max_bytes)
            .unwrap_or(rt.shared.limits.max_inflight_bytes_per_conn)
            .min(rt.shared.limits.max_inflight_bytes_per_conn);
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            read_charge,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let client_max_bytes = request.max_bytes;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let messages = match backend.read(request).await {
                Ok(batch) => match frame_read_batch(batch, client_max_bytes) {
                    Ok(framed) => {
                        let count = framed.items.len();
                        let mut replies = Vec::with_capacity(count + 1);
                        for item in framed.items {
                            replies.push(ReplyPayload::Hmsg {
                                headers: item.headers,
                                payload: item.payload,
                            });
                        }
                        replies.push(ReplyPayload::Hmsg {
                            headers: encode_eob_headers(framed.next_after, count),
                            payload: Bytes::new(),
                        });
                        replies
                    }
                    Err(required_wire) => vec![ReplyPayload::Msg(Bytes::from(
                        ErrorEnvelope::from_read_error(ReadError::TooLarge {
                            required: required_wire,
                        })
                        .to_json_bytes(),
                    ))],
                },
                Err(ReadError::TooLarge { required }) => vec![ReplyPayload::Msg(Bytes::from(
                    ErrorEnvelope::from_read_error(ReadError::TooLarge {
                        required: required.saturating_add(MAX_RECORD_DELIVERY_OVERHEAD),
                    })
                    .to_json_bytes(),
                ))],
                Err(err) => vec![ReplyPayload::Msg(Bytes::from(
                    ErrorEnvelope::from_read_error(err).to_json_bytes(),
                ))],
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: read_charge,
                messages,
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.INFO
    if subject == API_INFO {
        if !perms.contains(Permissions::READ) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        if let Err(msg) = parse_empty_json_request(&payload) {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            let env = ErrorEnvelope::invalid_request(msg);
            return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
        }
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.inflight.spawn(async move {
            let body = match backend.registry().await {
                Ok(view) => {
                    let bytes = serde_json::to_vec(&build_cluster_info(&view))
                        .expect("ClusterInfoResponse serialization cannot fail");
                    if bytes.len() > max_payload {
                        ErrorEnvelope::too_large(
                            "cluster info reply exceeds max_payload",
                            bytes.len() as u64,
                        )
                        .to_json_bytes()
                    } else {
                        bytes
                    }
                }
                Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.NODE.LIST
    if subject == API_NODE_LIST {
        if !perms.contains(Permissions::READ) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: NodeListRequest = match parse_optional_json_request(&payload) {
            Ok(req) => req,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.inflight.spawn(async move {
            let body = match backend.registry().await {
                Ok(view) => match build_node_list(&view, &req, max_payload) {
                    Ok(resp) => serde_json::to_vec(&resp)
                        .expect("NodeListResponse serialization cannot fail"),
                    Err(err) => admin_build_error_envelope(err).to_json_bytes(),
                },
                Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.SHARD.LIST
    if subject == API_SHARD_LIST {
        if !perms.contains(Permissions::READ) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: ShardListRequest = match parse_optional_json_request(&payload) {
            Ok(req) => req,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.inflight.spawn(async move {
            let body = match backend.registry().await {
                Ok(view) => match build_shard_list(&view, &req, max_payload) {
                    Ok(resp) => serde_json::to_vec(&resp)
                        .expect("ShardListResponse serialization cannot fail"),
                    Err(err) => admin_build_error_envelope(err).to_json_bytes(),
                },
                Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.SHARD.INFO and $AB.API.SHARD.INFO.<shard>
    if subject == API_SHARD_INFO || subject.starts_with(API_SHARD_INFO_PREFIX) {
        if !perms.contains(Permissions::READ) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let shard_res = if let Some(suffix) = subject.strip_prefix(API_SHARD_INFO_PREFIX) {
            match parse_canonical_u32(suffix) {
                Some(id) => {
                    if payload.iter().all(u8::is_ascii_whitespace) {
                        Ok(ShardId(id))
                    } else {
                        match serde_json::from_slice::<ShardInfoRequest>(&payload) {
                            Ok(req) if req.shard == id => Ok(ShardId(id)),
                            Ok(_) => Err("payload shard does not match subject shard".to_owned()),
                            Err(e) => Err(format!("invalid shard info payload: {e}")),
                        }
                    }
                }
                None => Err(format!("invalid shard identifier {suffix:?}")),
            }
        } else {
            serde_json::from_slice::<ShardInfoRequest>(&payload)
                .map(|req| ShardId(req.shard))
                .map_err(|e| format!("invalid shard info payload: {e}"))
        };
        let shard_id = match shard_res {
            Ok(id) => id,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        let is_admin = perms.contains(Permissions::ADMIN);
        rt.inflight.spawn(async move {
            let body = match backend.registry().await {
                Ok(view) => match build_shard_info(&view, shard_id, is_admin) {
                    Ok(resp) => {
                        let bytes = serde_json::to_vec(&resp)
                            .expect("ShardInfoResponse serialization cannot fail");
                        if bytes.len() > max_payload {
                            ErrorEnvelope::too_large(
                                "shard info reply exceeds max_payload",
                                bytes.len() as u64,
                            )
                            .to_json_bytes()
                        } else {
                            bytes
                        }
                    }
                    Err(err) => admin_build_error_envelope(err).to_json_bytes(),
                },
                Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.SHARD.CONFIRM_STOP
    if subject == API_SHARD_CONFIRM_STOP {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: ShardConfirmStopRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(format!(
                    "invalid shard confirm-stop payload: {err}"
                ));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let parsed = match req.parse_and_validate() {
            Ok(parsed) => parsed,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let cmd = Command::StopSequencer {
            key: parsed.key,
            sequencer: parsed.sequencer,
            evidence: StopEvidence::Operator {
                key: caller,
                reason: parsed.reason,
            },
        };
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let body = match backend.admin(caller, cmd).await {
                Ok(Ok(Applied::StopSequencer)) => serde_json::to_vec(&ShardConfirmStopResponse {
                    shard: parsed.key.shard.0,
                    generation: parsed.key.generation.to_string(),
                    epoch: parsed.key.epoch.get(),
                    sequencer: parsed.sequencer.to_string(),
                    stopped: true,
                })
                .expect("ShardConfirmStopResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for StopSequencer: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(Rejected::WrongState {
                    phase: Phase::Open, ..
                })) => ErrorEnvelope::from_body(ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    "epoch is still open (not superseded); only a superseded epoch can have its sequencer stop confirmed",
                    false,
                    "wrong_state",
                ))
                .to_json_bytes(),
                Ok(Err(Rejected::Invalid)) => ErrorEnvelope::invalid_request(
                    "sequencer incarnation does not match this epoch's sequencer (or request is invalid)",
                )
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.SHARD.FORCE_END
    if subject == API_SHARD_FORCE_END {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let is_plan = serde_json::from_slice::<serde_json::Value>(&payload)
            .ok()
            .and_then(|v| v.as_object().map(|m| m.contains_key("destroyed_node")))
            .unwrap_or(false);
        if is_plan {
            let plan_req: ShardForceEndPlanRequest = match serde_json::from_slice(&payload) {
                Ok(req) => req,
                Err(err) => {
                    if verbose && !rt.out.send_wire(encode_ok()) {
                        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                        return DispatchResult::Fatal;
                    }
                    let env = ErrorEnvelope::invalid_request(format!(
                        "invalid shard force-end plan payload: {err}"
                    ));
                    return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
                }
            };
            let parsed_plan = match plan_req.parse_and_validate() {
                Ok(parsed) => parsed,
                Err(msg) => {
                    if verbose && !rt.out.send_wire(encode_ok()) {
                        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                        return DispatchResult::Fatal;
                    }
                    let env = ErrorEnvelope::invalid_request(msg);
                    return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
                }
            };
            if !try_reserve_inflight(
                &rt.shared.limits,
                rt.inflight_msgs,
                rt.inflight_bytes,
                op_bytes,
            ) {
                return DispatchResult::Backpressured(reconstruct_pub_op(
                    subject,
                    Some(reply_subj),
                    raw_headers,
                    payload,
                    is_hpub,
                ));
            }
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            let backend = Arc::clone(&rt.shared.backend);
            let max_payload = rt.shared.backend.server_info().max_payload as usize;
            rt.inflight.spawn(async move {
                let body = match backend.registry().await {
                    Ok(view) => match build_force_end_plan(&view, &parsed_plan, max_payload) {
                        Ok(resp) => serde_json::to_vec(&resp)
                            .expect("ShardForceEndPlanResponse serialization cannot fail"),
                        Err(ForceEndPlanError::NodeIsUp { node }) => {
                            ErrorEnvelope::from_body(ErrorBody::new(
                                409,
                                ERR_CODE_CONFLICT,
                                format!(
                                    "node {} is currently up in the registry view and may still answer; cannot build a destroyed-node plan for a live node",
                                    node.0
                                ),
                                false,
                                "node_is_up",
                            ))
                            .to_json_bytes()
                        }
                        Err(ForceEndPlanError::TooLarge { required_bytes }) => {
                            ErrorEnvelope::too_large(
                                "force-end plan entry exceeds max_payload",
                                required_bytes,
                            )
                            .to_json_bytes()
                        }
                        Err(ForceEndPlanError::Rejected(rejected)) => {
                            force_end_rejected_envelope(rejected).to_json_bytes()
                        }
                    },
                    Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                };
                CompletedOp {
                    reply: reply_subj,
                    inflight_bytes: op_bytes,
                    messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                }
            });
            return DispatchResult::Continue;
        }

        let req: ShardForceEndRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(format!(
                    "invalid shard force-end payload: {err}"
                ));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let parsed = match req.parse_and_validate() {
            Ok(parsed) => parsed,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        if parsed.dry_run {
            rt.inflight.spawn(async move {
                let body = match backend.registry().await {
                    Ok(view) => match build_force_end_review(&view, &parsed) {
                        Ok(resp) => serde_json::to_vec(&resp)
                            .expect("ShardForceEndResponse serialization cannot fail"),
                        Err(ForceEndReviewError::MissingGone {
                            range_form,
                            missing,
                        }) => {
                            let desc = format_missing_gone_description(range_form, &missing);
                            ErrorEnvelope::from_body(ErrorBody::new(
                                409,
                                ERR_CODE_CONFLICT,
                                desc,
                                false,
                                "incomplete_evidence",
                            ))
                            .to_json_bytes()
                        }
                        Err(ForceEndReviewError::InvalidRange(msg)) => {
                            ErrorEnvelope::invalid_request(msg).to_json_bytes()
                        }
                        Err(ForceEndReviewError::Rejected(rejected)) => {
                            force_end_rejected_envelope(rejected).to_json_bytes()
                        }
                    },
                    Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                };
                CompletedOp {
                    reply: reply_subj,
                    inflight_bytes: op_bytes,
                    messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                }
            });
            return DispatchResult::Continue;
        }

        let request_id = match parsed.request_id {
            Some(id) => id,
            None => {
                let mut id = [0u8; 16];
                if let Err(err) = getrandom::fill(&mut id) {
                    let env =
                        ErrorEnvelope::internal(format!("failed to generate request_id: {err}"));
                    rt.inflight.spawn(async move {
                        CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(env.to_json_bytes()))],
                        }
                    });
                    return DispatchResult::Continue;
                }
                id
            }
        };
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let gone_strings: Vec<String> = parsed.gone.iter().map(ToString::to_string).collect();
        let resulting_phase = if parsed.expect.phase == Phase::Fenced {
            Phase::Decided
        } else {
            parsed.expect.phase
        };
        let reviewed_end = parsed.reviewed.as_ref().map(|r| r.end.get());
        let cmd = Command::ForceEnd {
            request_id,
            by: caller,
            key: parsed.key,
            expect: parsed.expect,
            range: parsed.range,
            reviewed: parsed.reviewed,
            gone: parsed.gone,
            answers: Vec::new(),
            accept_loss: true,
            reason: parsed.reason,
        };
        rt.inflight.spawn(async move {
            let body = match backend.admin(caller, cmd).await {
                Ok(Ok(Applied::ForceEnd { version, losses })) => {
                    serde_json::to_vec(&ShardForceEndResponse {
                        dry_run: false,
                        shard: parsed.key.shard.0,
                        generation: parsed.key.generation.to_string(),
                        epoch: parsed.key.epoch.get(),
                        phase: phase_str(resulting_phase).to_owned(),
                        decision_version: Some(version),
                        end: reviewed_end,
                        loss_range: parsed.range.map(OffsetRangeInfo::from),
                        losses: losses.into_iter().map(LossRangeInfo::from).collect(),
                        gone: gone_strings,
                        unheld_down_nodes: Vec::new(),
                    })
                    .expect("ShardForceEndResponse serialization cannot fail")
                }
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for ForceEnd: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => force_end_rejected_envelope(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.SHARD.ABANDON_EPOCH
    if subject == API_SHARD_ABANDON_EPOCH {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: ShardAbandonEpochRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(format!(
                    "invalid shard abandon-epoch payload: {err}"
                ));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let parsed = match req.parse_and_validate() {
            Ok(parsed) => parsed,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let request_id = match parsed.request_id {
            Some(id) => id,
            None => {
                let mut id = [0u8; 16];
                if let Err(err) = getrandom::fill(&mut id) {
                    if verbose && !rt.out.send_wire(encode_ok()) {
                        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                        return DispatchResult::Fatal;
                    }
                    let env =
                        ErrorEnvelope::internal(format!("failed to generate request_id: {err}"));
                    return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
                }
                id
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let cmd = Command::AbandonEpoch {
            request_id,
            by: caller,
            key: parsed.key,
            sequencer: parsed.sequencer,
            members: parsed.members,
            waive_order: true,
            accept_loss: true,
            reason: parsed.reason,
        };
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let body = match backend.admin(caller, cmd).await {
                Ok(Ok(Applied::AbandonEpoch { banned })) => {
                    serde_json::to_vec(&ShardAbandonEpochResponse {
                        shard: parsed.key.shard.0,
                        generation: parsed.key.generation.to_string(),
                        epoch: parsed.key.epoch.get(),
                        sequencer: parsed.sequencer.to_string(),
                        banned: banned.iter().map(ToString::to_string).collect(),
                    })
                    .expect("ShardAbandonEpochResponse serialization cannot fail")
                }
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for AbandonEpoch: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(Rejected::WrongState {
                    phase: Phase::Open, ..
                })) => ErrorEnvelope::from_body(ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    "epoch is still open; only a superseded unfenced epoch can be abandoned",
                    false,
                    "wrong_state",
                ))
                .to_json_bytes(),
                Ok(Err(Rejected::WrongState {
                    phase: Phase::Fenced,
                    ..
                })) => ErrorEnvelope::from_body(ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    "epoch already has a member fence on record; use force-end instead of abandon-epoch",
                    false,
                    "wrong_state",
                ))
                .to_json_bytes(),
                Ok(Err(Rejected::WrongState {
                    phase: phase @ (Phase::Decided | Phase::Recovered),
                    version,
                })) => {
                    let phase_name = crate::admin::phase_str(phase);
                    let description = match version {
                        Some(v) => format!(
                            "epoch already has an end (phase {phase_name}, decision version {v}); cannot abandon"
                        ),
                        None => {
                            format!("epoch already has an end (phase {phase_name}); cannot abandon")
                        }
                    };
                    ErrorEnvelope::from_body(ErrorBody::new(
                        409,
                        ERR_CODE_CONFLICT,
                        description,
                        false,
                        "wrong_state",
                    ))
                    .to_json_bytes()
                }
                Ok(Err(Rejected::Invalid)) => ErrorEnvelope::invalid_request(
                    "sequencer or member incarnations do not match this epoch (or request is invalid)",
                )
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.CONFIG.SET
    if subject == API_CONFIG_SET {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: ConfigSetRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env =
                    ErrorEnvelope::invalid_request(format!("invalid config set payload: {err}"));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let expect = match req.expect {
                Some(slot) => Slot(slot),
                None => match backend.registry().await {
                    Ok(view) => view.cluster.configured,
                    Err(_) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(
                                ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                            ))],
                        };
                    }
                },
            };
            let change = req.to_settings_change();
            let follow_changed = change.follow_interval_ms.is_some();
            let dry_run = req.dry_run;
            let cmd = Command::SetConfig {
                by: caller,
                expect,
                change: Box::new(change),
                force: req.force,
            };
            let body = match run_admin_command(&*backend, caller, cmd, dry_run).await {
                Ok(Ok(Applied::SetConfig { changed })) => serde_json::to_vec(&ConfigSetResponse {
                    dry_run,
                    expect: expect.0,
                    changed_slot: (!dry_run).then_some(changed.0),
                    restart_required: follow_changed,
                    note: follow_changed.then(|| {
                        "follow_interval_ms takes effect with the next start of each node"
                            .to_owned()
                    }),
                })
                .expect("ConfigSetResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for SetConfig: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.NODE.DRAIN
    if subject == API_NODE_DRAIN {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: NodeDrainRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env =
                    ErrorEnvelope::invalid_request(format!("invalid node drain payload: {err}"));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let node = NodeId(req.node);
            let expect = match req.expect {
                Some(slot) => Slot(slot),
                None => match backend.registry().await {
                    Ok(view) => view.nodes.get(&node).map_or(Slot(0), |n| n.changed),
                    Err(_) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(
                                ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                            ))],
                        };
                    }
                },
            };
            let dry_run = req.dry_run;
            let cmd = Command::Drain {
                by: caller,
                node,
                expect,
                force: req.force,
            };
            let body = match run_admin_command(&*backend, caller, cmd, dry_run).await {
                Ok(Ok(Applied::Drain { changed })) => serde_json::to_vec(&NodeDrainResponse {
                    dry_run,
                    node: node.0,
                    expect: expect.0,
                    changed_slot: (!dry_run).then_some(changed.0),
                })
                .expect("NodeDrainResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for Drain: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.NODE.UNDRAIN
    if subject == API_NODE_UNDRAIN {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: NodeUndrainRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env =
                    ErrorEnvelope::invalid_request(format!("invalid node undrain payload: {err}"));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let node = NodeId(req.node);
            let expect = match req.expect {
                Some(slot) => Slot(slot),
                None => match backend.registry().await {
                    Ok(view) => view.nodes.get(&node).map_or(Slot(0), |n| n.changed),
                    Err(_) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(
                                ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                            ))],
                        };
                    }
                },
            };
            let dry_run = req.dry_run;
            let cmd = Command::Undrain {
                by: caller,
                node,
                expect,
            };
            let body = match run_admin_command(&*backend, caller, cmd, dry_run).await {
                Ok(Ok(Applied::Undrain { changed })) => serde_json::to_vec(&NodeUndrainResponse {
                    dry_run,
                    node: node.0,
                    expect: expect.0,
                    changed_slot: (!dry_run).then_some(changed.0),
                })
                .expect("NodeUndrainResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for Undrain: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.NODE.PROMOTE
    if subject == API_NODE_PROMOTE {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: NodePromoteRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env =
                    ErrorEnvelope::invalid_request(format!("invalid node promote payload: {err}"));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let parsed = match req.parse_and_validate() {
            Ok(parsed) => parsed,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let expect = match parsed.expect {
                Some(slot) => slot,
                None => match backend.registry().await {
                    Ok(view) => view.cluster.elected,
                    Err(_) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(
                                ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                            ))],
                        };
                    }
                },
            };
            let dry_run = parsed.dry_run;
            let cmd = Command::Promote {
                by: caller,
                expect,
                nodes: parsed.nodes,
            };
            let body = match run_admin_command(&*backend, caller, cmd, dry_run).await {
                Ok(Ok(Applied::Promote { voters })) => serde_json::to_vec(&NodePromoteResponse {
                    dry_run,
                    expect: expect.0,
                    voters: voters.into_iter().map(|r| r.0).collect(),
                })
                .expect("NodePromoteResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for Promote: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.NODE.DEMOTE
    if subject == API_NODE_DEMOTE {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: NodeDemoteRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env =
                    ErrorEnvelope::invalid_request(format!("invalid node demote payload: {err}"));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let expect = match req.expect {
                Some(slot) => Slot(slot),
                None => match backend.registry().await {
                    Ok(view) => view.cluster.elected,
                    Err(_) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(
                                ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                            ))],
                        };
                    }
                },
            };
            let dry_run = req.dry_run;
            let node = NodeId(req.node);
            let cmd = Command::Demote {
                by: caller,
                expect,
                node,
            };
            let body = match run_admin_command(&*backend, caller, cmd, dry_run).await {
                Ok(Ok(Applied::Demote { voters })) => serde_json::to_vec(&NodeDemoteResponse {
                    dry_run,
                    node: node.0,
                    expect: expect.0,
                    voters: voters.into_iter().map(|r| r.0).collect(),
                })
                .expect("NodeDemoteResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for Demote: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.CLUSTER.CANCEL_VOTERS
    if subject == API_CLUSTER_CANCEL_VOTERS {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: ClusterCancelVotersRequest = match parse_optional_json_request(&payload) {
            Ok(req) => req,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let requested = match req.requested {
                Some(slot) => Slot(slot),
                None => match backend.registry().await {
                    Ok(view) => view
                        .cluster
                        .change
                        .as_ref()
                        .map_or(Slot(0), |c| c.requested),
                    Err(_) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(
                                ErrorEnvelope::ingress_not_ready().to_json_bytes(),
                            ))],
                        };
                    }
                },
            };
            let dry_run = req.dry_run;
            let cmd = Command::CancelVoters {
                by: caller,
                requested,
            };
            let body = match run_admin_command(&*backend, caller, cmd, dry_run).await {
                Ok(Ok(Applied::CancelVoters)) => serde_json::to_vec(&ClusterCancelVotersResponse {
                    dry_run,
                    requested: requested.0,
                })
                .expect("ClusterCancelVotersResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for CancelVoters: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.TOKEN.CREATE
    if subject == API_TOKEN_CREATE {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: TokenCreateRequest = match serde_json::from_slice(&payload) {
            Ok(req) => req,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env =
                    ErrorEnvelope::invalid_request(format!("invalid token create payload: {err}"));
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let parsed = match req.parse_and_validate() {
            Ok(parsed) => parsed,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let cmd = Command::TokenCreate {
            by: caller,
            token: parsed.token,
            secret_sha256: parsed.secret_sha256,
            expires_ms: parsed.expires_ms,
            uses: parsed.uses,
            roles: parsed.roles,
        };
        let backend = Arc::clone(&rt.shared.backend);
        rt.inflight.spawn(async move {
            let body = match backend.admin(caller, cmd).await {
                Ok(Ok(Applied::TokenCreate)) => serde_json::to_vec(&TokenCreateResponse {
                    token_id: parsed.token.to_string(),
                    expires_ms: parsed.expires_ms,
                    uses: parsed.uses,
                    roles: roles_to_strings(parsed.roles),
                })
                .expect("TokenCreateResponse serialization cannot fail"),
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for TokenCreate: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(autobus_core::registry::Rejected::TokenRefused)) => {
                    ErrorEnvelope::token_expired().to_json_bytes()
                }
                Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.TOKEN.LIST
    if subject == API_TOKEN_LIST {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: TokenListRequest = match parse_optional_json_request(&payload) {
            Ok(req) => req,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.inflight.spawn(async move {
            let body = match backend.registry().await {
                Ok(view) => match build_token_list(&view, &req, max_payload) {
                    Ok(resp) => serde_json::to_vec(&resp)
                        .expect("TokenListResponse serialization cannot fail"),
                    Err(err) => admin_build_error_envelope(err).to_json_bytes(),
                },
                Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.KEY.LIST
    if subject == API_KEY_LIST {
        if !perms.contains(Permissions::ADMIN) {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        let Some(reply_subj) = reply else {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        };
        let req: KeyListRequest = match parse_optional_json_request(&payload) {
            Ok(req) => req,
            Err(msg) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::invalid_request(msg);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        if !try_reserve_inflight(
            &rt.shared.limits,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        }
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.inflight.spawn(async move {
            let body = match backend.registry().await {
                Ok(view) => match build_key_list(&view, &req, max_payload) {
                    Ok(resp) => serde_json::to_vec(&resp)
                        .expect("KeyListResponse serialization cannot fail"),
                    Err(err) => admin_build_error_envelope(err).to_json_bytes(),
                },
                Err(_) => ErrorEnvelope::ingress_not_ready().to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return DispatchResult::Continue;
    }

    // Any other $AB.API.* subject: unsupported (501 with reply, -ERR without).
    if subject.starts_with(API_PREFIX) {
        if let Some(reply_subj) = reply {
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            let env = ErrorEnvelope::unsupported(format!("unsupported endpoint {subject}"));
            return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
        }
        let err_msg = err_permissions_publish(&subject);
        if !rt.out.send_wire(encode_err(&err_msg)) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        return DispatchResult::Continue;
    }

    // Queue publish.
    let queue = match QueueName::new(&subject) {
        Ok(q) => q,
        Err(QueueNameError::Reserved) => {
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        Err(_) => {
            if let Some(reply_subj) = reply {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = invalid_publish_envelope(InvalidPublish::Subject);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
            rt.out.send_fatal_err(ERR_INVALID_SUBJECT);
            return DispatchResult::Fatal;
        }
    };

    if !perms.contains(Permissions::PUBLISH) {
        return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
    }

    let parsed_headers = match parse_publish_headers(
        &raw_headers,
        rt.shared.limits.max_header_bytes,
        rt.shared.limits.max_headers,
    ) {
        Ok(parsed) => parsed,
        Err(invalid) => {
            if let Some(reply_subj) = reply {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = invalid_publish_envelope(invalid);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
            // Non-fatal refusal when no reply subject exists so the error is
            // visible instead of silently dropped.
            let err_msg = err_permissions_publish(&subject);
            if !rt.out.send_wire(encode_err(&err_msg)) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            return DispatchResult::Continue;
        }
    };

    // Reserve in-flight capacity before answering +OK or spawning so excess
    // publishes pause socket reads instead of being dropped.
    if !try_reserve_inflight(
        &rt.shared.limits,
        rt.inflight_msgs,
        rt.inflight_bytes,
        op_bytes,
    ) {
        return DispatchResult::Backpressured(reconstruct_pub_op(
            subject,
            reply,
            raw_headers,
            payload,
            is_hpub,
        ));
    }

    if verbose && !rt.out.send_wire(encode_ok()) {
        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
        return DispatchResult::Fatal;
    }

    let publish = Publish {
        queue,
        msg_id: parsed_headers.msg_id,
        headers: parsed_headers.stored,
        payload,
        expected_generation: parsed_headers.expected_generation,
        min_dedup_ms: parsed_headers.min_dedup_ms,
    };

    let backend = Arc::clone(&rt.shared.backend);
    if let Some(reply_subj) = reply {
        rt.inflight.spawn(async move {
            let body = match backend.publish(publish).await {
                Ok(ack) => serde_json::to_vec(&PublishReply::from(ack))
                    .expect("PublishReply serialization cannot fail"),
                Err(err) => ErrorEnvelope::from_publish_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
    } else {
        rt.noreply_inflight.spawn(async move {
            let _ = backend.publish(publish).await;
            op_bytes
        });
    }
    DispatchResult::Continue
}

fn admin_build_error_envelope(err: AdminBuildError) -> ErrorEnvelope {
    match err {
        AdminBuildError::InvalidRequest(msg) => ErrorEnvelope::invalid_request(msg),
        AdminBuildError::NotFound(msg) => ErrorEnvelope::not_found(msg),
        AdminBuildError::TooLarge { required_bytes } => {
            ErrorEnvelope::too_large(err.to_string(), required_bytes)
        }
    }
}

fn force_end_rejected_envelope(rejected: Rejected) -> ErrorEnvelope {
    match rejected {
        Rejected::WrongState {
            phase: Phase::Open | Phase::Closing,
            ..
        } => ErrorEnvelope::from_body(ErrorBody::new(
            409,
            ERR_CODE_CONFLICT,
            "epoch has no applied fence; force-end requires a fenced, decided, or recovered epoch (use abandon-epoch only if no member can ever fence)",
            false,
            "wrong_state",
        )),
        other => ErrorEnvelope::from_rejected(other),
    }
}

fn reconstruct_pub_op(
    subject: String,
    reply: Option<String>,
    headers: Bytes,
    payload: Bytes,
    is_hpub: bool,
) -> ClientOp {
    if is_hpub {
        ClientOp::Hpub {
            subject,
            reply,
            headers,
            payload,
        }
    } else {
        ClientOp::Pub {
            subject,
            reply,
            payload,
        }
    }
}

fn try_reserve_inflight(
    limits: &EdgeLimits,
    inflight_msgs: &mut usize,
    inflight_bytes: &mut usize,
    charge_bytes: usize,
) -> bool {
    if *inflight_msgs >= limits.max_inflight_msgs_per_conn {
        return false;
    }
    if *inflight_msgs > 0
        && inflight_bytes.saturating_add(charge_bytes) > limits.max_inflight_bytes_per_conn
    {
        return false;
    }
    *inflight_msgs += 1;
    *inflight_bytes = inflight_bytes.saturating_add(charge_bytes);
    true
}

fn refuse_publish_permission(
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
    subject: &str,
    reply: Option<&str>,
) -> DispatchResult {
    if let Some(reply_subj) = reply {
        let env = ErrorEnvelope::permission_denied(format!(
            "permission denied for publish to \"{subject}\""
        ));
        deliver_error_result(inboxes, out, reply_subj, env)
    } else {
        let err_msg = err_permissions_publish(subject);
        if !out.send_wire(encode_err(&err_msg)) {
            out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        DispatchResult::Continue
    }
}

fn deliver_error_result(
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
    reply_subj: &str,
    env: ErrorEnvelope,
) -> DispatchResult {
    if deliver_error(inboxes, out, reply_subj, env) {
        DispatchResult::Continue
    } else {
        DispatchResult::Fatal
    }
}

fn deliver_error(
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
    reply_subj: &str,
    env: ErrorEnvelope,
) -> bool {
    let body = Bytes::from(env.to_json_bytes());
    if !deliver_replies(inboxes, reply_subj, vec![ReplyPayload::Msg(body)], out) {
        out.send_fatal_err(ERR_SLOW_CONSUMER);
        return false;
    }
    true
}

fn deliver_replies(
    inboxes: &mut InboxTable,
    reply_subject: &str,
    messages: Vec<ReplyPayload>,
    out: &OutboundQueue,
) -> bool {
    for msg in messages {
        let sids = inboxes.take_matches(reply_subject);
        if sids.is_empty() {
            continue;
        }
        for sid in sids {
            let frame = match &msg {
                ReplyPayload::Msg(payload) => encode_msg(reply_subject, &sid, None, payload),
                ReplyPayload::Hmsg { headers, payload } => {
                    encode_hmsg(reply_subject, &sid, None, headers, payload)
                }
            };
            if !out.send_wire(frame) {
                return false;
            }
        }
    }
    true
}

async fn run_admin_command<B: Backend>(
    backend: &B,
    caller: ClientKey,
    cmd: Command,
    dry_run: bool,
) -> Result<Outcome, AdminError> {
    if dry_run {
        backend.rehearse(caller, cmd).await
    } else {
        backend.admin(caller, cmd).await
    }
}

fn random_jitter(max_jitter: Duration) -> Duration {
    let max_ms = max_jitter.as_millis();
    if max_ms == 0 {
        return Duration::ZERO;
    }
    let mut bytes = [0u8; 8];
    if getrandom::fill(&mut bytes).is_err() {
        return Duration::ZERO;
    }
    let sample = u64::from_le_bytes(bytes);
    let max_u64 = u64::try_from(max_ms).unwrap_or(u64::MAX);
    Duration::from_millis(sample % (max_u64.saturating_add(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fatal_listener_err_distinguishes_resource_exhaustion_from_bad_fd() {
        // EMFILE (24), ENFILE (23), ENOMEM (12) are transient; EBADF (9) and
        // EINVAL (22) mean the listener itself is broken.
        assert!(!is_fatal_listener_err(&io::Error::from_raw_os_error(24)));
        assert!(!is_fatal_listener_err(&io::Error::from_raw_os_error(23)));
        assert!(!is_fatal_listener_err(&io::Error::from_raw_os_error(12)));
        assert!(is_fatal_listener_err(&io::Error::from_raw_os_error(9)));
        assert!(is_fatal_listener_err(&io::Error::from_raw_os_error(22)));
    }
}
