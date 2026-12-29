//! Async HTTP/1.1 + WebSocket NATS client edge server.
//!
//! Serves `/_autobus/health`, `/_autobus/ready` and binary WebSocket upgrades
//! for the NATS client protocol on any path outside `/_autobus/`.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use autobus_core::id::{ClientKey, EpochKey, NodeId, Permissions, ShardId, Slot};
use autobus_core::ingress::{AdminError, Backend, Holding, InvalidPublish, Publish, ReadError};
use autobus_core::queue::{QueueName, QueueNameError};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{
    Applied, Command, Concern, NodeChange, Outcome, Phase, RegistryView, Rejected, StopEvidence,
};
use bytes::{Bytes, BytesMut};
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
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use crate::admin::{
    AdminBuildError, ClusterAdmitClientsRequest, ClusterAdmitClientsResponse,
    ClusterCancelVotersRequest, ClusterCancelVotersResponse, ClusterUpgradeFinalizeRequest,
    ClusterUpgradeFinalizeResponse, ConfigSetRequest, ConfigSetResponse, ForceEndPlanError,
    ForceEndReviewError, KeyAddRequest, KeyAddResponse, KeyListRequest, KeyRevokeRequest,
    KeyRevokeResponse, LossRangeInfo, NodeBlockRequest, NodeBlockResponse, NodeDemoteRequest,
    NodeDemoteResponse, NodeDrainRequest, NodeDrainResponse, NodeListRequest, NodePromoteRequest,
    NodePromoteResponse, NodeRemoveRequest, NodeRemoveResponse, NodeRolesRequest,
    NodeRolesResponse, NodeUnblockRequest, NodeUnblockResponse, NodeUndrainRequest,
    NodeUndrainResponse, NodeUpdateRequest, NodeUpdateResponse, OffsetRangeInfo,
    ParsedClusterAdmitClients, ParsedKeyAdd, ParsedKeyRevoke, ParsedNodePromote, ParsedNodeRoles,
    ParsedShardConfirmStop, ParsedTokenCreate, ParsedTokenRevoke, QueueInfoRequest,
    QueueInfoResponse, QueueListRequest, ShardAbandonEpochRequest, ShardAbandonEpochResponse,
    ShardConfirmStopRequest, ShardConfirmStopResponse, ShardForceEndPlanRequest,
    ShardForceEndRequest, ShardForceEndResponse, ShardInfoRequest, ShardListRequest,
    ShardRebalanceRequest, ShardRebalanceResponse, TokenCreateRequest, TokenCreateResponse,
    TokenListRequest, TokenRevokeRequest, TokenRevokeResponse, build_cluster_info,
    build_force_end_plan, build_force_end_range_review, build_force_end_review, build_key_list,
    build_node_list, build_shard_info, build_shard_list, build_token_list, describe_missing_gone,
    encode_queue_list_page, enrich_node_unsafe_concerns, evaluate_range_holdings,
    explain_invalid_demote, explain_invalid_promote, explain_invalid_settings,
    format_holder_no_answer_envelope, format_missing_gone_after_check,
    format_missing_gone_description, format_still_held_envelope, format_stop_required_description,
    parse_canonical_u32, parse_empty_json_request, parse_optional_json_request,
    permissions_to_strings, phase_str, plan_upgrade_finalize, roles_to_strings,
    validate_force_end_range_preview,
};
use crate::envelope::{
    ERR_CODE_CONFLICT, ErrorBody, ErrorEnvelope, PublishInfoResponse, PublishReply,
    ReadRequestPayload, invalid_publish_envelope,
};
use crate::headers::{
    MAX_RECORD_DELIVERY_OVERHEAD, encode_eob_headers, frame_read_batch, parse_publish_headers,
};
use crate::inbox::{InboxTable, SubscribeError, is_valid_reply_subject};
use crate::metrics::{
    CommandRejectReason, ConnRejectReason, EdgeMetrics, InflightGuard, PublishResult, ReadResult,
    bind_metrics, bind_metrics_std, check_loopback, run_metrics_listener,
};
use crate::nkey::{UserPublicKey, generate_nonce};
use crate::peer::PeerAcceptor;
use crate::peer::manager::wait_for_true;
use crate::peer::proto::MAX_HANDSHAKE_FRAME_BYTES;
use crate::proto::{
    ClientOp, ClientParser, ERR_AUTHORIZATION, ERR_AUTHORIZATION_TIMEOUT, ERR_INVALID_SUBJECT,
    ERR_MAX_CONTROL_LINE, ERR_PARSER, ERR_SLOW_CONSUMER, ERR_STALE_CONNECTION, EdgeLimits,
    WireServerInfo, encode_err, encode_hmsg, encode_hmsg_into, encode_info, encode_msg,
    encode_msg_into, encode_ok, encode_ping, encode_pong, err_permissions_publish,
    err_permissions_subscription,
};

const API_PUB_INFO_PREFIX: &str = "$AB.API.PUB.INFO.";
const API_READ_PREFIX: &str = "$AB.API.READ.";
const API_INFO: &str = "$AB.API.INFO";
const API_CONFIG_SET: &str = "$AB.API.CONFIG.SET";
const API_NODE_LIST: &str = "$AB.API.NODE.LIST";
const API_NODE_UPDATE: &str = "$AB.API.NODE.UPDATE";
const API_NODE_ROLES: &str = "$AB.API.NODE.ROLES";
const API_NODE_DRAIN: &str = "$AB.API.NODE.DRAIN";
const API_NODE_UNDRAIN: &str = "$AB.API.NODE.UNDRAIN";
const API_NODE_BLOCK: &str = "$AB.API.NODE.BLOCK";
const API_NODE_UNBLOCK: &str = "$AB.API.NODE.UNBLOCK";
const API_NODE_REMOVE: &str = "$AB.API.NODE.REMOVE";
const API_NODE_PROMOTE: &str = "$AB.API.NODE.PROMOTE";
const API_NODE_DEMOTE: &str = "$AB.API.NODE.DEMOTE";
const API_CLUSTER_CANCEL_VOTERS: &str = "$AB.API.CLUSTER.CANCEL_VOTERS";
const API_CLUSTER_ADMIT_CLIENTS: &str = "$AB.API.CLUSTER.ADMIT_CLIENTS";
const API_CLUSTER_UPGRADE_FINALIZE: &str = "$AB.API.CLUSTER.UPGRADE_FINALIZE";
const API_SHARD_LIST: &str = "$AB.API.SHARD.LIST";
const API_SHARD_INFO: &str = "$AB.API.SHARD.INFO";
const API_SHARD_INFO_PREFIX: &str = "$AB.API.SHARD.INFO.";
const API_SHARD_CONFIRM_STOP: &str = "$AB.API.SHARD.CONFIRM_STOP";
const API_SHARD_FORCE_END: &str = "$AB.API.SHARD.FORCE_END";
const API_SHARD_ABANDON_EPOCH: &str = "$AB.API.SHARD.ABANDON_EPOCH";
const API_SHARD_REBALANCE: &str = "$AB.API.SHARD.REBALANCE";
const API_QUEUE_LIST: &str = "$AB.API.QUEUE.LIST";
const API_QUEUE_INFO_PREFIX: &str = "$AB.API.QUEUE.INFO.";
const API_TOKEN_CREATE: &str = "$AB.API.TOKEN.CREATE";
const API_TOKEN_LIST: &str = "$AB.API.TOKEN.LIST";
const API_TOKEN_REVOKE: &str = "$AB.API.TOKEN.REVOKE";
const API_KEY_LIST: &str = "$AB.API.KEY.LIST";
const API_KEY_ADD: &str = "$AB.API.KEY.ADD";
const API_KEY_REVOKE: &str = "$AB.API.KEY.REVOKE";
const API_PREFIX: &str = "$AB.API.";

/// Grace given to the outbound WebSocket writer task to flush final `-ERR` or
/// `Close` frames before aborting it on connection teardown.
const WRITER_FLUSH_GRACE: Duration = Duration::from_millis(250);

/// Extra WebSocket framing headroom added above `max_payload + max_control_line`
/// so valid coalesced frames fit while preventing 64 MiB unauthenticated
/// message buffering.
const WS_MESSAGE_HEADROOM: usize = 64 * 1024;

/// Target upper bound when coalescing consecutive outbound NATS wire messages
/// into one binary WebSocket frame so batches do not leave as hundreds of small
/// writes. Single messages larger than this bound still leave intact as one
/// frame.
const WRITE_COALESCE_BYTES: usize = 64 * 1024;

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
    /// Optional loopback address serving HTTP `/metrics` independently of the
    /// public listener. Off (`None`) by default; non-loopback addresses are
    /// rejected.
    pub metrics_listen: Option<SocketAddr>,
}

#[derive(Clone, Debug)]
enum ControlEvent {
    CloseAll { max_jitter: Duration },
    UpdateConnectUrls,
    Shutdown,
}

/// Per-key revocation barrier shared between active/handshaking connections and
/// [`IngressHandle::revoke_key`].
///
/// Connections hold an `Arc<KeyGateEntry>` from before calling
/// `Backend::authorize` until teardown, keeping the `Weak` entry alive in
/// `SharedState::key_gates`. Synchronous command dispatch acquires
/// `epoch.read()`; `revoke_key` acquires `epoch.write()`, bumps the generation,
/// and publishes it via `watch_tx.send_replace` before returning.
struct KeyGateEntry {
    epoch: RwLock<u64>,
    watch_tx: watch::Sender<u64>,
}

#[derive(Clone)]
struct KeyGuard {
    entry: Arc<KeyGateEntry>,
    seen: u64,
}

impl KeyGuard {
    fn is_revoked(&self) -> bool {
        *self.entry.epoch.read().expect("key_gate lock poisoned") != self.seen
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.entry.watch_tx.subscribe()
    }
}

struct SharedState<B: Backend> {
    backend: Arc<B>,
    limits: EdgeLimits,
    health_check: Option<HealthCheck>,
    peer: Option<PeerAcceptor>,
    metrics: Arc<EdgeMetrics>,
    client_limit: Arc<Semaphore>,
    peer_limit: Option<Arc<Semaphore>>,
    control_tx: broadcast::Sender<ControlEvent>,
    server_shutdown_rx: watch::Receiver<bool>,
    shutting_down: AtomicBool,
    connect_urls_override: Mutex<Option<Vec<String>>>,
    key_gates: Mutex<HashMap<ClientKey, Weak<KeyGateEntry>>>,
    ws_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl<B: Backend> SharedState<B> {
    /// Registers interest in revocation events for `key` *before* calling
    /// `Backend::authorize(key)` so any `revoke_key(key)` running concurrently
    /// with authorization invalidates this guard.
    fn watch_key(&self, key: ClientKey) -> KeyGuard {
        let entry = {
            let mut map = self.key_gates.lock().expect("key_gates lock poisoned");
            if let Some(existing) = map.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                if map.len() >= 64 {
                    map.retain(|_, w| w.strong_count() > 0);
                }
                let (watch_tx, _) = watch::channel(0u64);
                let entry = Arc::new(KeyGateEntry {
                    epoch: RwLock::new(0),
                    watch_tx,
                });
                map.insert(key, Arc::downgrade(&entry));
                entry
            }
        };
        let seen = *entry.epoch.read().expect("key_gate lock poisoned");
        KeyGuard { entry, seen }
    }

    /// Synchronously invalidates every active and mid-handshake connection for
    /// `key`. Waits for any synchronous command dispatch holding `epoch.read()`
    /// to finish, increments `epoch`, and notifies all `watch` receivers before
    /// returning.
    fn revoke_key_now(&self, key: ClientKey) {
        let entry = {
            let map = self.key_gates.lock().expect("key_gates lock poisoned");
            map.get(&key).and_then(Weak::upgrade)
        };
        if let Some(entry) = entry {
            let mut epoch = entry.epoch.write().expect("key_gate lock poisoned");
            *epoch = epoch.wrapping_add(1);
            let next = *epoch;
            entry.watch_tx.send_replace(next);
        }
    }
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
    metrics_addr: Option<SocketAddr>,
    control_tx: broadcast::Sender<ControlEvent>,
    shutdown_tx: watch::Sender<bool>,
    update_urls: Arc<dyn Fn(Vec<String>) + Send + Sync>,
    revoke_key_barrier: Arc<dyn Fn(ClientKey) + Send + Sync>,
    mark_shutting_down: Arc<dyn Fn() + Send + Sync>,
}

impl IngressHandle {
    /// Local address the server is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Loopback address the `/metrics` listener is bound to, if enabled.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    /// Refuses further client commands immediately and closes every open client
    /// WebSocket connection over uniform random jitter up to `max_jitter`.
    pub fn close_all_clients(&self, max_jitter: Duration) {
        let _ = self.control_tx.send(ControlEvent::CloseAll { max_jitter });
    }

    /// Invalidates and closes every active or mid-handshake client connection
    /// belonging to `key`.
    ///
    /// Once this call returns, no connection authenticated (or being
    /// authenticated) under `key`'s prior permissions will dispatch any new
    /// operation, start any queued backend call, or receive further replies;
    /// in-flight reads and reply-bearing publishes are aborted and their
    /// connections closed so clients reconnect under the new permissions.
    pub fn revoke_key(&self, key: ClientKey) {
        (self.revoke_key_barrier)(key);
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

struct MetricsTaskGuard {
    shutdown_tx: watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl MetricsTaskGuard {
    async fn stop(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(mut handle) = self.handle.take()
            && tokio::time::timeout(Duration::from_secs(1), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for MetricsTaskGuard {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// HTTP/1.1 + WebSocket NATS client edge server backed by `B`.
pub struct Server<B: Backend> {
    listener: TcpListener,
    metrics_listener: Option<TcpListener>,
    shared: Arc<SharedState<B>>,
    shutdown_rx: watch::Receiver<bool>,
}

impl<B: Backend> Server<B> {
    /// Binds a TCP listener at `addr` (and an optional loopback `/metrics`
    /// listener when [`ServerConfig::metrics_listen`] is set) and returns the
    /// server and its [`IngressHandle`].
    ///
    /// Intended for tests and single-listener callers (`metrics_listen: None`):
    /// when `metrics_listen` is `Some`, a returned [`io::Error`] does not say
    /// which of the two addresses failed to bind. Callers that bind both and
    /// need distinct errors should bind `addr` themselves and call
    /// [`Self::from_listener`].
    pub async fn bind(
        addr: SocketAddr,
        backend: Arc<B>,
        config: ServerConfig,
    ) -> io::Result<(Self, IngressHandle)> {
        if let Some(metrics_addr) = config.metrics_listen {
            check_loopback(metrics_addr)?;
        }
        let listener = TcpListener::bind(addr).await?;
        let metrics_listener = match config.metrics_listen {
            Some(metrics_addr) => Some(bind_metrics(metrics_addr).await?),
            None => None,
        };
        Self::from_listeners(listener, metrics_listener, backend, config)
    }

    /// Wraps an already-bound `TcpListener` (binding the optional loopback
    /// `/metrics` listener if [`ServerConfig::metrics_listen`] is set) and
    /// returns the server and its [`IngressHandle`].
    pub fn from_listener(
        listener: TcpListener,
        backend: Arc<B>,
        config: ServerConfig,
    ) -> io::Result<(Self, IngressHandle)> {
        let metrics_listener = match config.metrics_listen {
            Some(metrics_addr) => Some(bind_metrics_std(metrics_addr)?),
            None => None,
        };
        Self::from_listeners(listener, metrics_listener, backend, config)
    }

    fn from_listeners(
        listener: TcpListener,
        metrics_listener: Option<TcpListener>,
        backend: Arc<B>,
        config: ServerConfig,
    ) -> io::Result<(Self, IngressHandle)> {
        let local_addr = listener.local_addr()?;
        let metrics_addr = metrics_listener
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()?;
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
            metrics: Arc::new(EdgeMetrics::default()),
            client_limit,
            peer_limit,
            control_tx: control_tx.clone(),
            server_shutdown_rx: shutdown_rx.clone(),
            shutting_down: AtomicBool::new(false),
            connect_urls_override: Mutex::new(None),
            key_gates: Mutex::new(HashMap::new()),
            ws_tasks: Mutex::new(Vec::new()),
        });

        let shared_urls = Arc::clone(&shared);
        let update_urls = Arc::new(move |urls: Vec<String>| {
            *shared_urls
                .connect_urls_override
                .lock()
                .expect("connect_urls lock poisoned") = Some(urls);
        });
        let shared_revoke = Arc::clone(&shared);
        let revoke_key_barrier = Arc::new(move |key: ClientKey| {
            shared_revoke.revoke_key_now(key);
        });
        let shared_shut = Arc::clone(&shared);
        let mark_shutting_down = Arc::new(move || {
            shared_shut.shutting_down.store(true, Ordering::Release);
        });

        let handle = IngressHandle {
            local_addr,
            metrics_addr,
            control_tx,
            shutdown_tx,
            update_urls,
            revoke_key_barrier,
            mark_shutting_down,
        };

        Ok((
            Self {
                listener,
                metrics_listener,
                shared,
                shutdown_rx,
            },
            handle,
        ))
    }

    /// Runs the accept loop until [`IngressHandle::shutdown`] is called, then
    /// awaits active HTTP and WebSocket tasks up to `limits.shutdown_timeout`
    /// and aborts any stragglers so shutdown always returns within a bound.
    /// When `/metrics` is enabled, it stays up throughout shutdown and stops
    /// last after all public HTTP and WebSocket tasks have finished.
    pub async fn run(mut self) -> io::Result<()> {
        let metrics_guard = self.metrics_listener.take().map(|metrics_listener| {
            let (metrics_shutdown_tx, metrics_shutdown_rx) = watch::channel(false);
            let backend = Arc::clone(&self.shared.backend);
            let edge = Arc::clone(&self.shared.metrics);
            let peer = self.shared.peer.clone();
            let header_timeout = self.shared.limits.http_header_timeout;
            let handle = tokio::spawn(run_metrics_listener(
                metrics_listener,
                backend,
                edge,
                peer,
                header_timeout,
                metrics_shutdown_rx,
            ));
            MetricsTaskGuard {
                shutdown_tx: metrics_shutdown_tx,
                handle: Some(handle),
            }
        });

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
        if let Some(guard) = metrics_guard {
            guard.stop().await;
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
        shared.metrics.conn_rejected(ConnRejectReason::NotReady);
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"not ready\n",
        ));
    }

    let accept_val = match validate_ws_upgrade(&req) {
        Ok(val) => val,
        Err(resp) => {
            shared.metrics.conn_rejected(ConnRejectReason::BadUpgrade);
            return Ok(resp);
        }
    };

    let Ok(client_permit) = Arc::clone(&shared.client_limit).try_acquire_owned() else {
        shared.metrics.conn_rejected(ConnRejectReason::Limit);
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
    let conn_guard = shared.metrics.open_connection();
    let max_payload = shared.backend.server_info().max_payload;
    let max_ws_msg = (max_payload as usize)
        .saturating_add(shared.limits.max_control_line)
        .saturating_add(WS_MESSAGE_HEADROOM);
    let handle = tokio::spawn(async move {
        let _permit = client_permit;
        let _conn_guard = conn_guard;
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
    metrics: Arc<EdgeMetrics>,
}

impl OutboundQueue {
    fn send_wire(&self, bytes: Bytes) -> bool {
        let len = bytes.len();
        let prev = self.queued_bytes.fetch_add(len, Ordering::AcqRel);
        if prev.saturating_add(len) > self.max_bytes {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            self.metrics.command_rejected(CommandRejectReason::Outbound);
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
            self.metrics.command_rejected(CommandRejectReason::Outbound);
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
    publish_started: Option<Instant>,
}

struct PendingOp {
    op: ClientOp,
    arrived: Instant,
}

struct AuthState {
    key: ClientKey,
    perms: Permissions,
    verbose: bool,
    key_guard: KeyGuard,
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
    inflight: &'a mut JoinSet<Option<CompletedOp>>,
    noreply_inflight: &'a mut JoinSet<usize>,
    inflight_msgs: &'a mut usize,
    inflight_bytes: &'a mut usize,
    auth: &'a mut Option<AuthState>,
    auth_watch: &'a mut Option<(u64, watch::Receiver<u64>)>,
    nonce: &'a str,
    pings_out: &'a mut usize,
    closing: &'a mut bool,
    jitter_armed: &'a mut bool,
}

impl<B: Backend> ConnRuntime<'_, B> {
    fn spawn_inflight<F>(&mut self, inflight_guard: InflightGuard, fut: F)
    where
        F: Future<Output = CompletedOp> + Send + 'static,
    {
        let guard = self.auth.as_ref().expect("authenticated").key_guard.clone();
        let mut rx = guard.subscribe();
        let seen = guard.seen;
        self.inflight.spawn(async move {
            let _inflight_guard = inflight_guard;
            tokio::select! {
                biased;
                _ = rx.wait_for(|&cur| cur != seen) => None,
                completed = fut => Some(completed),
            }
        });
    }

    fn spawn_noreply_inflight<F>(&mut self, inflight_guard: InflightGuard, op_bytes: usize, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let guard = self.auth.as_ref().expect("authenticated").key_guard.clone();
        let mut rx = guard.subscribe();
        let seen = guard.seen;
        self.noreply_inflight.spawn(async move {
            let _inflight_guard = inflight_guard;
            tokio::select! {
                biased;
                _ = rx.wait_for(|&cur| cur != seen) => op_bytes,
                () = fut => op_bytes,
            }
        });
    }
}

async fn wait_key_watch(watch: &mut Option<(u64, watch::Receiver<u64>)>) {
    match watch {
        Some((seen, rx)) => {
            let target = *seen;
            let _ = rx.wait_for(|&cur| cur != target).await;
        }
        None => std::future::pending().await,
    }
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
    let writer_metrics = Arc::clone(&shared.metrics);
    let write_timeout = shared.limits.write_timeout;

    let writer_handle = tokio::spawn(async move {
        let mut pending: Option<OutboundFrame> = None;
        while let Some(frame) = next_outbound_frame(&mut pending, &mut out_rx).await {
            match frame {
                OutboundFrame::Wire(first) => {
                    let mut total_len = first.len();
                    let payload = if total_len < WRITE_COALESCE_BYTES {
                        let mut coalesced: Option<BytesMut> = None;
                        while let Ok(next) = out_rx.try_recv() {
                            match next {
                                OutboundFrame::Wire(more)
                                    if total_len.saturating_add(more.len())
                                        <= WRITE_COALESCE_BYTES =>
                                {
                                    let buf = coalesced.get_or_insert_with(|| {
                                        let mut b = BytesMut::with_capacity(
                                            (total_len + more.len()).min(WRITE_COALESCE_BYTES),
                                        );
                                        b.extend_from_slice(&first);
                                        b
                                    });
                                    buf.extend_from_slice(&more);
                                    total_len += more.len();
                                }
                                other => {
                                    pending = Some(other);
                                    break;
                                }
                            }
                        }
                        coalesced.map_or(first, BytesMut::freeze)
                    } else {
                        first
                    };
                    writer_queued.fetch_sub(total_len, Ordering::AcqRel);
                    let res =
                        tokio::time::timeout(write_timeout, ws_tx.send(Message::Binary(payload)))
                            .await;
                    if !matches!(res, Ok(Ok(()))) {
                        break;
                    }
                    writer_metrics.bytes_out(total_len);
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
        metrics: Arc::clone(&shared.metrics),
    };

    if !shared.is_ready() {
        shared.metrics.conn_rejected(ConnRejectReason::NotReady);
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
    let mut auth_watch: Option<(u64, watch::Receiver<u64>)> = None;
    let mut inflight: JoinSet<Option<CompletedOp>> = JoinSet::new();
    let mut noreply_inflight: JoinSet<usize> = JoinSet::new();
    let mut inflight_msgs: usize = 0;
    let mut inflight_bytes: usize = 0;
    let mut pings_out: usize = 0;
    let mut closing = false;
    let mut pending_op: Option<PendingOp> = None;
    let mut last_frame_arrived = Instant::now();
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
        if auth.as_ref().is_some_and(|a| a.key_guard.is_revoked()) {
            out.close();
            break;
        }
        let backpressured = pending_op.is_some();

        tokio::select! {
            _ = wait_key_watch(&mut auth_watch), if auth_watch.is_some() => {
                out.close();
                break;
            }
            _ = &mut auth_deadline, if auth.is_none() && !closing => {
                shared.metrics.conn_rejected(ConnRejectReason::AuthTimeout);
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
                        if auth.is_none() && !closing {
                            shared.metrics.conn_rejected(ConnRejectReason::NotReady);
                        }
                        refuse_pending_if_closing(
                            &mut pending_op,
                            &mut inboxes,
                            &out,
                            &shared.metrics,
                        );
                        out.close();
                        break;
                    }
                    Ok(ControlEvent::CloseAll { max_jitter }) => {
                        if auth.is_none() && !closing {
                            shared.metrics.conn_rejected(ConnRejectReason::NotReady);
                        }
                        closing = true;
                        refuse_pending_if_closing(
                            &mut pending_op,
                            &mut inboxes,
                            &out,
                            &shared.metrics,
                        );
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
                        if auth.is_none() && !closing {
                            shared.metrics.conn_rejected(ConnRejectReason::NotReady);
                        }
                        refuse_pending_if_closing(
                            &mut pending_op,
                            &mut inboxes,
                            &out,
                            &shared.metrics,
                        );
                        out.close();
                        break;
                    }
                }
            }
            Some(done) = inflight.join_next(), if !inflight.is_empty() => {
                if auth.as_ref().is_some_and(|a| a.key_guard.is_revoked()) {
                    out.close();
                    break;
                }
                match done {
                    Ok(Some(completed)) => {
                        inflight_msgs = inflight_msgs.saturating_sub(1);
                        inflight_bytes = inflight_bytes.saturating_sub(completed.inflight_bytes);
                        if !deliver_replies(&mut inboxes, &completed.reply, completed.messages, &out) {
                            out.send_fatal_err(ERR_SLOW_CONSUMER);
                            break;
                        }
                        if let Some(started) = completed.publish_started {
                            shared.metrics.observe_publish(started.elapsed());
                        }
                    }
                    Ok(None) => {
                        out.close();
                        break;
                    }
                    Err(_) => {}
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
                    auth_watch: &mut auth_watch,
                    nonce: &nonce,
                    pings_out: &mut pings_out,
                    closing: &mut closing,
                    jitter_armed: &mut jitter_armed,
                };
                if !drain_parser_and_pending(
                    &mut rt,
                    &mut parser,
                    &mut pending_op,
                    last_frame_arrived,
                    jitter_sleep.as_mut(),
                )
                .await
                {
                    break;
                }
            }
            Some(done) = noreply_inflight.join_next(), if !noreply_inflight.is_empty() => {
                if auth.as_ref().is_some_and(|a| a.key_guard.is_revoked()) {
                    out.close();
                    break;
                }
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
                    auth_watch: &mut auth_watch,
                    nonce: &nonce,
                    pings_out: &mut pings_out,
                    closing: &mut closing,
                    jitter_armed: &mut jitter_armed,
                };
                if !drain_parser_and_pending(
                    &mut rt,
                    &mut parser,
                    &mut pending_op,
                    last_frame_arrived,
                    jitter_sleep.as_mut(),
                )
                .await
                {
                    break;
                }
            }
            ws_item = ws_rx.next(), if !backpressured => {
                if auth.as_ref().is_some_and(|a| a.key_guard.is_revoked()) {
                    out.close();
                    break;
                }
                let Some(frame_res) = ws_item else {
                    break;
                };
                let Ok(frame) = frame_res else {
                    break;
                };
                match frame {
                    Message::Binary(data) => {
                        let frame_arrived = Instant::now();
                        last_frame_arrived = frame_arrived;
                        shared.metrics.bytes_in(data.len());
                        if auth.is_none() && data.len() > unauth_frame_limit {
                            shared.metrics.conn_rejected(ConnRejectReason::Protocol);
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
                            auth_watch: &mut auth_watch,
                            nonce: &nonce,
                            pings_out: &mut pings_out,
                            closing: &mut closing,
                            jitter_armed: &mut jitter_armed,
                        };
                        if !drain_parser_and_pending(
                            &mut rt,
                            &mut parser,
                            &mut pending_op,
                            frame_arrived,
                            jitter_sleep.as_mut(),
                        )
                        .await
                        {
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
                        if auth.is_none() {
                            shared.metrics.conn_rejected(ConnRejectReason::Protocol);
                        }
                        out.send_fatal_err(ERR_PARSER);
                        break;
                    }
                }
            }
        }
    }

    let revoked = auth.as_ref().is_some_and(|a| a.key_guard.is_revoked());
    if !revoked {
        // Deliver any reply-bearing ops that already finished before aborting waits.
        while let Some(Ok(Some(completed))) = inflight.try_join_next() {
            if deliver_replies(&mut inboxes, &completed.reply, completed.messages, &out)
                && let Some(started) = completed.publish_started
            {
                shared.metrics.observe_publish(started.elapsed());
            }
        }
    }
    inflight.abort_all();
    while inflight.join_next().await.is_some() {}

    // Flush and stop the outbound writer within a bounded grace.
    finish_writer(out, writer_handle).await;

    // On key revocation abort noreply publishes immediately; on normal close
    // allow a bounded drain so handoff to the backend is not lost.
    if revoked {
        noreply_inflight.abort_all();
        while noreply_inflight.join_next().await.is_some() {}
    } else if !noreply_inflight.is_empty() {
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
    pending_op: &mut Option<PendingOp>,
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
    metrics: &EdgeMetrics,
) {
    let Some(pending) = pending_op.take() else {
        return;
    };
    let (subject, reply) = match pending.op {
        ClientOp::Pub { subject, reply, .. } | ClientOp::Hpub { subject, reply, .. } => {
            (Some(subject), reply)
        }
        _ => (None, None),
    };
    if let Some(ref subj) = subject {
        if subj.starts_with(API_READ_PREFIX) {
            metrics.read_result(ReadResult::NotReady);
        } else if !subj.starts_with(API_PREFIX) {
            metrics.publish_result(PublishResult::NotReady);
        }
    }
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
    pending_op: &mut Option<PendingOp>,
    frame_arrived: Instant,
    mut jitter_sleep: Pin<&mut tokio::time::Sleep>,
) -> bool {
    loop {
        let (op, arrived, from_pending) = if let Some(pending) = pending_op.take() {
            (pending.op, pending.arrived, true)
        } else {
            match parser.next_op() {
                Ok(Some(op)) => (op, frame_arrived, false),
                Ok(None) => return true,
                Err(err) => {
                    if rt.auth.is_none() {
                        rt.shared.metrics.conn_rejected(ConnRejectReason::Protocol);
                    }
                    rt.out.send_fatal_err(err.nats_err_text());
                    return false;
                }
            }
        };

        match process_op(rt, op, arrived, jitter_sleep.as_mut()).await {
            DispatchResult::Continue => continue,
            DispatchResult::Backpressured(op) => {
                if !from_pending {
                    rt.shared.metrics.command_delayed();
                }
                *pending_op = Some(PendingOp { op, arrived });
                return true;
            }
            DispatchResult::Fatal => return false,
        }
    }
}

async fn process_op<B: Backend>(
    rt: &mut ConnRuntime<'_, B>,
    op: ClientOp,
    arrived: Instant,
    jitter_sleep: Pin<&mut tokio::time::Sleep>,
) -> DispatchResult {
    if rt.auth.is_none() {
        if *rt.closing || !rt.shared.is_ready() {
            rt.shared.metrics.conn_rejected(ConnRejectReason::NotReady);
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
                    rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                };
                let Some(sig_str) = connect.sig.as_deref() else {
                    rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                };
                let Ok(user_pk) = UserPublicKey::parse(nkey_str) else {
                    rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                };
                if user_pk.verify_nonce(rt.nonce, sig_str).is_err() {
                    rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                    rt.out.send_fatal_err(ERR_AUTHORIZATION);
                    return DispatchResult::Fatal;
                }
                if !rt.shared.is_ready() {
                    rt.shared.metrics.conn_rejected(ConnRejectReason::NotReady);
                    rt.out.close();
                    return DispatchResult::Fatal;
                }
                let client_key = user_pk.client_key();
                let key_guard = rt.shared.watch_key(client_key);
                let mut revoke_rx = key_guard.subscribe();
                let seen = key_guard.seen;
                let auth_res = tokio::select! {
                    biased;
                    _ = revoke_rx.wait_for(|&cur| cur != seen) => {
                        rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                        rt.out.close();
                        return DispatchResult::Fatal;
                    }
                    res = tokio::time::timeout(
                        rt.shared.limits.auth_timeout,
                        rt.shared.backend.authorize(client_key),
                    ) => res,
                };
                match auth_res {
                    Ok(Ok(perms)) if perms != Permissions::NONE => {
                        let gate = key_guard
                            .entry
                            .epoch
                            .read()
                            .expect("key_gate lock poisoned");
                        if *gate != seen {
                            drop(gate);
                            rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                            rt.out.close();
                            return DispatchResult::Fatal;
                        }
                        if !rt.shared.is_ready() {
                            drop(gate);
                            rt.shared.metrics.conn_rejected(ConnRejectReason::NotReady);
                            rt.out.close();
                            return DispatchResult::Fatal;
                        }
                        if connect.verbose && !rt.out.send_wire(encode_ok()) {
                            drop(gate);
                            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                            return DispatchResult::Fatal;
                        }
                        *rt.auth = Some(AuthState {
                            key: client_key,
                            perms,
                            verbose: connect.verbose,
                            key_guard: key_guard.clone(),
                        });
                        *rt.auth_watch = Some((seen, revoke_rx));
                        drop(gate);
                        rt.shared.metrics.conn_accepted();
                        DispatchResult::Continue
                    }
                    Ok(Ok(_)) => {
                        rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                        rt.out.send_fatal_err(ERR_AUTHORIZATION);
                        DispatchResult::Fatal
                    }
                    Ok(Err(_)) => {
                        rt.shared.metrics.conn_rejected(ConnRejectReason::NotReady);
                        rt.out.close();
                        DispatchResult::Fatal
                    }
                    Err(_) => {
                        rt.shared
                            .metrics
                            .conn_rejected(ConnRejectReason::AuthTimeout);
                        rt.out.close();
                        DispatchResult::Fatal
                    }
                }
            }
            _ => {
                rt.shared.metrics.conn_rejected(ConnRejectReason::Auth);
                rt.out.send_fatal_err(ERR_AUTHORIZATION);
                DispatchResult::Fatal
            }
        };
    }

    process_authed_op(rt, op, arrived, jitter_sleep)
}

fn process_authed_op<B: Backend>(
    rt: &mut ConnRuntime<'_, B>,
    op: ClientOp,
    arrived: Instant,
    mut jitter_sleep: Pin<&mut tokio::time::Sleep>,
) -> DispatchResult {
    let (key_entry, key_seen, perms, verbose) = {
        let Some(auth_ref) = rt.auth.as_ref() else {
            unreachable!("checked by caller");
        };
        (
            Arc::clone(&auth_ref.key_guard.entry),
            auth_ref.key_guard.seen,
            auth_ref.perms,
            auth_ref.verbose,
        )
    };
    let key_gate = key_entry.epoch.read().expect("key_gate lock poisoned");
    if *key_gate != key_seen {
        drop(key_gate);
        rt.out.close();
        return DispatchResult::Fatal;
    }

    // Refuse new commands while closing or after ingress loses readiness,
    // answering reply-bearing ops with a retryable 503 instead of silently
    // dropping them into an ambiguous timeout.
    if *rt.closing || !rt.shared.is_ready() {
        let was_closing = *rt.closing;
        *rt.closing = true;
        match op {
            ClientOp::Pub { subject, reply, .. } | ClientOp::Hpub { subject, reply, .. } => {
                if subject.starts_with(API_READ_PREFIX) {
                    rt.shared.metrics.read_result(ReadResult::NotReady);
                } else if !subject.starts_with(API_PREFIX) {
                    rt.shared.metrics.publish_result(PublishResult::NotReady);
                }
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
                rt.shared.metrics.command_rejected(CommandRejectReason::Sub);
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
            arrived,
        ),
        ClientOp::Hpub {
            subject,
            reply,
            headers,
            payload,
        } => handle_publish_op(
            rt, perms, verbose, subject, reply, headers, payload, true, arrived,
        ),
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
    arrived: Instant,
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
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let backend = Arc::clone(&rt.shared.backend);
        rt.spawn_inflight(inflight_guard, async move {
            let body = match backend.publish_info(queue).await {
                Ok(info) => serde_json::to_vec(&PublishInfoResponse::from(info))
                    .expect("PublishInfoResponse serialization cannot fail"),
                Err(err) => ErrorEnvelope::from_publish_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                publish_started: None,
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.READ.<queue>
    if let Some(queue_str) = subject.strip_prefix(API_READ_PREFIX) {
        if !perms.contains(Permissions::READ) {
            rt.shared.metrics.read_result(ReadResult::PermissionDenied);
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
                rt.shared.metrics.read_result(ReadResult::Invalid);
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::from_read_error(ReadError::InvalidRequest);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let max_payload = rt.shared.backend.server_info().max_payload;
        let request = match ReadRequestPayload::parse_and_validate(
            &payload,
            queue,
            &rt.shared.limits,
            max_payload,
        ) {
            Ok(req) => req,
            Err(err) => {
                rt.shared
                    .metrics
                    .read_result(ReadResult::from_read_error(err));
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
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            read_charge,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let client_max_bytes = request.max_bytes;
        let backend = Arc::clone(&rt.shared.backend);
        let metrics = Arc::clone(&rt.shared.metrics);
        rt.spawn_inflight(inflight_guard, async move {
            let messages = match backend.read(request).await {
                Ok(batch) => match frame_read_batch(batch, client_max_bytes) {
                    Ok(framed) => {
                        metrics.read_result(ReadResult::Ok);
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
                    Err(required_wire) => {
                        metrics.read_result(ReadResult::TooLarge);
                        vec![ReplyPayload::Msg(Bytes::from(
                            ErrorEnvelope::from_read_error(ReadError::TooLarge {
                                required: required_wire,
                            })
                            .to_json_bytes(),
                        ))]
                    }
                },
                Err(ReadError::TooLarge { required }) => {
                    metrics.read_result(ReadResult::TooLarge);
                    vec![ReplyPayload::Msg(Bytes::from(
                        ErrorEnvelope::from_read_error(ReadError::TooLarge {
                            required: required.saturating_add(MAX_RECORD_DELIVERY_OVERHEAD),
                        })
                        .to_json_bytes(),
                    ))]
                }
                Err(err) => {
                    metrics.read_result(ReadResult::from_read_error(err));
                    vec![ReplyPayload::Msg(Bytes::from(
                        ErrorEnvelope::from_read_error(err).to_json_bytes(),
                    ))]
                }
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: read_charge,
                messages,
                publish_started: None,
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.QUEUE.INFO.<queue>
    if let Some(queue_str) = subject.strip_prefix(API_QUEUE_INFO_PREFIX) {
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
        let req: QueueInfoRequest = if payload.iter().all(u8::is_ascii_whitespace) {
            QueueInfoRequest::default()
        } else {
            match serde_json::from_slice(&payload) {
                Ok(req) => req,
                Err(_) => {
                    if verbose && !rt.out.send_wire(encode_ok()) {
                        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                        return DispatchResult::Fatal;
                    }
                    let env = ErrorEnvelope::from_read_error(ReadError::InvalidRequest);
                    return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
                }
            }
        };
        let after_cursor = match req.parse_and_validate() {
            Ok(cursor) => cursor,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::from_read_error(err);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        let after_echo = req.after;
        rt.spawn_inflight(inflight_guard, async move {
            let body = match fresh_authorized_view_or(
                &*backend,
                caller,
                &subject,
                Permissions::READ,
                read_unavailable_envelope,
            )
            .await
            {
                Ok(_view) => match backend.queue_info(queue.clone(), after_cursor).await {
                    Ok(info) => {
                        let resp = QueueInfoResponse::from_queue_info(&queue, info, after_echo);
                        let bytes = serde_json::to_vec(&resp)
                            .expect("QueueInfoResponse serialization cannot fail");
                        if bytes.len() > max_payload {
                            ErrorEnvelope::from_read_error(ReadError::TooLarge {
                                required: bytes.len() as u64,
                            })
                            .to_json_bytes()
                        } else {
                            bytes
                        }
                    }
                    Err(err) => ErrorEnvelope::from_read_error(err).to_json_bytes(),
                },
                Err(body) => body,
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                publish_started: None,
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.QUEUE.LIST
    if subject == API_QUEUE_LIST {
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
        let req: QueueListRequest = if payload.iter().all(u8::is_ascii_whitespace) {
            QueueListRequest::default()
        } else {
            match serde_json::from_slice(&payload) {
                Ok(req) => req,
                Err(_) => {
                    if verbose && !rt.out.send_wire(encode_ok()) {
                        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                        return DispatchResult::Fatal;
                    }
                    let env = ErrorEnvelope::from_read_error(ReadError::InvalidRequest);
                    return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
                }
            }
        };
        let (after_queue, max_items) = match req.parse_and_validate() {
            Ok(parsed) => parsed,
            Err(err) => {
                if verbose && !rt.out.send_wire(encode_ok()) {
                    rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return DispatchResult::Fatal;
                }
                let env = ErrorEnvelope::from_read_error(err);
                return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
            }
        };
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.spawn_inflight(inflight_guard, async move {
            let body = match fresh_authorized_view_or(
                &*backend,
                caller,
                API_QUEUE_LIST,
                Permissions::READ,
                read_unavailable_envelope,
            )
            .await
            {
                Ok(_view) => match backend.queues(after_queue, max_items).await {
                    Ok(page) => match encode_queue_list_page(page, max_payload) {
                        Ok(bytes) => bytes,
                        Err(err) => ErrorEnvelope::from_read_error(err).to_json_bytes(),
                    },
                    Err(err) => ErrorEnvelope::from_read_error(err).to_json_bytes(),
                },
                Err(body) => body,
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                publish_started: None,
            }
        });
        return DispatchResult::Continue;
    }

    // Standard request-reply $AB.API.* subjects sharing the same permission,
    // decode, in-flight reservation, +OK, and single-reply dispatch pipeline.
    let frame = PublishFrame {
        perms,
        verbose,
        subject,
        reply,
        raw_headers,
        payload,
        is_hpub,
        op_bytes,
    };
    match frame.subject.as_str() {
        API_INFO => {
            return dispatch_api(
                rt,
                frame,
                Permissions::READ,
                parse_empty_json_request,
                handle_api_info,
            );
        }
        API_NODE_LIST => {
            return dispatch_api(
                rt,
                frame,
                Permissions::READ,
                parse_optional_json_request,
                handle_api_node_list,
            );
        }
        API_NODE_UPDATE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeUpdateRequest>("node update", p),
                handle_api_node_update,
            );
        }
        API_NODE_ROLES => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeRolesRequest>("node roles", p)?.parse_and_validate(),
                handle_api_node_roles,
            );
        }
        API_SHARD_LIST => {
            return dispatch_api(
                rt,
                frame,
                Permissions::READ,
                parse_optional_json_request,
                handle_api_shard_list,
            );
        }
        API_SHARD_CONFIRM_STOP => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| {
                    decode_json_request::<ShardConfirmStopRequest>("shard confirm-stop", p)?
                        .parse_and_validate()
                },
                handle_api_shard_confirm_stop,
            );
        }
        API_SHARD_REBALANCE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                parse_optional_json_request,
                handle_api_shard_rebalance,
            );
        }
        API_CONFIG_SET => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<ConfigSetRequest>("config set", p),
                handle_api_config_set,
            );
        }
        API_NODE_DRAIN => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeDrainRequest>("node drain", p),
                handle_api_node_drain,
            );
        }
        API_NODE_UNDRAIN => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeUndrainRequest>("node undrain", p),
                handle_api_node_undrain,
            );
        }
        API_NODE_BLOCK => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeBlockRequest>("node block", p),
                handle_api_node_block,
            );
        }
        API_NODE_UNBLOCK => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeUnblockRequest>("node unblock", p),
                handle_api_node_unblock,
            );
        }
        API_NODE_REMOVE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeRemoveRequest>("node remove", p),
                handle_api_node_remove,
            );
        }
        API_NODE_PROMOTE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| {
                    decode_json_request::<NodePromoteRequest>("node promote", p)?
                        .parse_and_validate()
                },
                handle_api_node_promote,
            );
        }
        API_NODE_DEMOTE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<NodeDemoteRequest>("node demote", p),
                handle_api_node_demote,
            );
        }
        API_CLUSTER_CANCEL_VOTERS => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                parse_optional_json_request,
                handle_api_cluster_cancel_voters,
            );
        }
        API_CLUSTER_ADMIT_CLIENTS => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| {
                    parse_optional_json_request::<ClusterAdmitClientsRequest>(p)?
                        .parse_and_validate()
                },
                handle_api_cluster_admit_clients,
            );
        }
        API_CLUSTER_UPGRADE_FINALIZE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                parse_optional_json_request,
                handle_api_cluster_upgrade_finalize,
            );
        }
        API_TOKEN_CREATE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| {
                    decode_json_request::<TokenCreateRequest>("token create", p)?
                        .parse_and_validate()
                },
                handle_api_token_create,
            );
        }
        API_TOKEN_LIST => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                parse_optional_json_request,
                handle_api_token_list,
            );
        }
        API_TOKEN_REVOKE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| {
                    decode_json_request::<TokenRevokeRequest>("token revoke", p)?
                        .parse_and_validate()
                },
                handle_api_token_revoke,
            );
        }
        API_KEY_LIST => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                parse_optional_json_request,
                handle_api_key_list,
            );
        }
        API_KEY_ADD => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<KeyAddRequest>("key add", p)?.parse_and_validate(),
                handle_api_key_add,
            );
        }
        API_KEY_REVOKE => {
            return dispatch_api(
                rt,
                frame,
                Permissions::ADMIN,
                |p| decode_json_request::<KeyRevokeRequest>("key revoke", p)?.parse_and_validate(),
                handle_api_key_revoke,
            );
        }
        _ => {}
    }
    let PublishFrame {
        subject,
        reply,
        raw_headers,
        payload,
        ..
    } = frame;

    // $AB.API.SHARD.INFO and $AB.API.SHARD.INFO.<shard> (dual subject form + admin redaction)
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
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        let max_payload = rt.shared.backend.server_info().max_payload as usize;
        rt.spawn_inflight(inflight_guard, async move {
            let body =
                match fresh_authorized_view(&*backend, caller, &subject, Permissions::READ).await {
                    Ok(view) => {
                        let is_admin = view.permissions(&caller).contains(Permissions::ADMIN);
                        match build_shard_info(&view, shard_id, is_admin) {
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
                        }
                    }
                    Err(body) => body,
                };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                publish_started: None,
            }
        });
        return DispatchResult::Continue;
    }

    // $AB.API.SHARD.FORCE_END (branches on plan / dry-run review / apply)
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
            let Some(inflight_guard) = try_reserve_inflight(
                &rt.shared.limits,
                &rt.shared.metrics,
                rt.inflight_msgs,
                rt.inflight_bytes,
                op_bytes,
            ) else {
                return DispatchResult::Backpressured(reconstruct_pub_op(
                    subject,
                    Some(reply_subj),
                    raw_headers,
                    payload,
                    is_hpub,
                ));
            };
            if verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            let caller = rt.auth.as_ref().expect("authenticated").key;
            let backend = Arc::clone(&rt.shared.backend);
            let max_payload = rt.shared.backend.server_info().max_payload as usize;
            rt.spawn_inflight(inflight_guard, async move {
                let body = match fresh_authorized_view(
                    &*backend,
                    caller,
                    API_SHARD_FORCE_END,
                    Permissions::ADMIN,
                )
                .await
                {
                    Ok(view) => match build_force_end_plan(&view, &parsed_plan, max_payload) {
                        Ok(resp) => serde_json::to_vec(&resp)
                            .expect("ShardForceEndPlanResponse serialization cannot fail"),
                        Err(ForceEndPlanError::NodeIsUp { node }) => {
                            ErrorEnvelope::node_is_up(node).to_json_bytes()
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
                    Err(body) => body,
                };
                CompletedOp {
                    reply: reply_subj,
                    inflight_bytes: op_bytes,
                    messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                    publish_started: None,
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
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
        if verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        let caller = rt.auth.as_ref().expect("authenticated").key;
        let backend = Arc::clone(&rt.shared.backend);
        if parsed.dry_run {
            rt.spawn_inflight(inflight_guard, async move {
                let body = match fresh_authorized_view(
                    &*backend,
                    caller,
                    API_SHARD_FORCE_END,
                    Permissions::ADMIN,
                )
                .await
                {
                    Ok(view) => {
                        if let Some(range) = parsed.range {
                            match validate_force_end_range_preview(&view, &parsed) {
                                Ok(()) => match backend.who_has(parsed.key, range).await {
                                    Ok(holdings) => {
                                        match fresh_authorized_view(
                                            &*backend,
                                            caller,
                                            API_SHARD_FORCE_END,
                                            Permissions::ADMIN,
                                        )
                                        .await
                                        {
                                            Ok(after_view) => {
                                                match build_force_end_range_review(
                                                    &after_view,
                                                    &parsed,
                                                    &holdings,
                                                ) {
                                                    Ok(resp) => serde_json::to_vec(&resp).expect(
                                                        "ShardForceEndResponse serialization cannot fail",
                                                    ),
                                                    Err(err) => force_end_review_error_bytes(
                                                        err,
                                                        Some((
                                                            &after_view,
                                                            parsed.key,
                                                            range,
                                                            &holdings,
                                                        )),
                                                    ),
                                                }
                                            }
                                            Err(body) => body,
                                        }
                                    }
                                    Err(_) => ErrorEnvelope::from_admin_error(AdminError::NotReady)
                                        .to_json_bytes(),
                                },
                                Err(err) => force_end_review_error_bytes(err, None),
                            }
                        } else {
                            match build_force_end_review(&view, &parsed) {
                                Ok(resp) => serde_json::to_vec(&resp)
                                    .expect("ShardForceEndResponse serialization cannot fail"),
                                Err(err) => force_end_review_error_bytes(err, None),
                            }
                        }
                    }
                    Err(body) => body,
                };
                CompletedOp {
                    reply: reply_subj,
                    inflight_bytes: op_bytes,
                    messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                    publish_started: None,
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
                    rt.spawn_inflight(inflight_guard, async move {
                        CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(env.to_json_bytes()))],
                            publish_started: None,
                        }
                    });
                    return DispatchResult::Continue;
                }
                id
            }
        };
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
        rt.spawn_inflight(inflight_guard, async move {
            let mut checked_view: Option<Arc<RegistryView>> = None;
            let mut checked_holders = Vec::new();
            if let Some(range) = parsed.range {
                if let Err(body) = fresh_authorized_view(
                    &*backend,
                    caller,
                    API_SHARD_FORCE_END,
                    Permissions::ADMIN,
                )
                .await
                {
                    return CompletedOp {
                        reply: reply_subj,
                        inflight_bytes: op_bytes,
                        messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                        publish_started: None,
                    };
                }
                let holdings = match backend.who_has(parsed.key, range).await {
                    Ok(holdings) => holdings,
                    Err(_) => {
                        let body =
                            ErrorEnvelope::from_admin_error(AdminError::NotReady).to_json_bytes();
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                            publish_started: None,
                        };
                    }
                };
                // Re-read the registry view after who_has (which can take up
                // to 30 s) so a holder that returned with the same boot while
                // the others read is seen as up and refused as holder_no_answer.
                let after_view = match fresh_authorized_view(
                    &*backend,
                    caller,
                    API_SHARD_FORCE_END,
                    Permissions::ADMIN,
                )
                .await
                {
                    Ok(view) => view,
                    Err(body) => {
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                            publish_started: None,
                        };
                    }
                };
                match evaluate_range_holdings(&after_view, parsed.key, range, &holdings) {
                    Ok(holders) => {
                        checked_holders = holders;
                        checked_view = Some(after_view);
                    }
                    Err(err) => {
                        let body = force_end_review_error_bytes(err, None);
                        return CompletedOp {
                            reply: reply_subj,
                            inflight_bytes: op_bytes,
                            messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                            publish_started: None,
                        };
                    }
                }
            }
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
                        holders: checked_holders,
                        warnings: Vec::new(),
                        stop_required_sequencer: None,
                    })
                    .expect("ShardForceEndResponse serialization cannot fail")
                }
                Ok(Ok(other)) => ErrorEnvelope::internal(format!(
                    "unexpected registry outcome for ForceEnd: {other:?}"
                ))
                .to_json_bytes(),
                Ok(Err(Rejected::StopRequired)) => {
                    let view = match checked_view {
                        Some(view) => Ok(view),
                        None => {
                            fresh_authorized_view(
                                &*backend,
                                caller,
                                API_SHARD_FORCE_END,
                                Permissions::ADMIN,
                            )
                            .await
                        }
                    };
                    let env = match view {
                        Ok(view) => match view.epoch(parsed.key) {
                            Some(epoch) => ErrorEnvelope::from_body(ErrorBody::new(
                                409,
                                ERR_CODE_CONFLICT,
                                format_stop_required_description(parsed.key, epoch.sequencer),
                                false,
                                "stop_required",
                            )),
                            None => force_end_rejected_envelope(Rejected::StopRequired),
                        },
                        Err(_) => force_end_rejected_envelope(Rejected::StopRequired),
                    };
                    env.to_json_bytes()
                }
                Ok(Err(Rejected::IncompleteEvidence { missing })) => {
                    match fresh_authorized_view(
                        &*backend,
                        caller,
                        API_SHARD_FORCE_END,
                        Permissions::ADMIN,
                    )
                    .await
                    {
                        Ok(view) => {
                            let missing_nodes = describe_missing_gone(&view, &missing);
                            let desc = match parsed.range {
                                Some(range) => format_missing_gone_after_check(
                                    range,
                                    &missing_nodes,
                                    &view,
                                    &checked_holders,
                                ),
                                None => format_missing_gone_description(false, &missing_nodes),
                            };
                            ErrorEnvelope::from_body(ErrorBody::new(
                                409,
                                ERR_CODE_CONFLICT,
                                desc,
                                false,
                                "incomplete_evidence",
                            ))
                            .to_json_bytes()
                        }
                        Err(_) => {
                            force_end_rejected_envelope(Rejected::IncompleteEvidence { missing })
                                .to_json_bytes()
                        }
                    }
                }
                Ok(Err(rejected)) => force_end_rejected_envelope(rejected).to_json_bytes(),
                Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                publish_started: None,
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
        let Some(inflight_guard) = try_reserve_inflight(
            &rt.shared.limits,
            &rt.shared.metrics,
            rt.inflight_msgs,
            rt.inflight_bytes,
            op_bytes,
        ) else {
            return DispatchResult::Backpressured(reconstruct_pub_op(
                subject,
                Some(reply_subj),
                raw_headers,
                payload,
                is_hpub,
            ));
        };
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
        rt.spawn_inflight(inflight_guard, async move {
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
                publish_started: None,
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
            rt.shared
                .metrics
                .publish_result(PublishResult::PermissionDenied);
            return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
        }
        Err(_) => {
            rt.shared.metrics.publish_result(PublishResult::Invalid);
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
        rt.shared
            .metrics
            .publish_result(PublishResult::PermissionDenied);
        return refuse_publish_permission(rt.inboxes, rt.out, &subject, reply.as_deref());
    }

    let parsed_headers = match parse_publish_headers(
        &raw_headers,
        rt.shared.limits.max_header_bytes,
        rt.shared.limits.max_headers,
    ) {
        Ok(parsed) => parsed,
        Err(invalid) => {
            rt.shared.metrics.publish_result(PublishResult::Invalid);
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
    let Some(inflight_guard) = try_reserve_inflight(
        &rt.shared.limits,
        &rt.shared.metrics,
        rt.inflight_msgs,
        rt.inflight_bytes,
        op_bytes,
    ) else {
        return DispatchResult::Backpressured(reconstruct_pub_op(
            subject,
            reply,
            raw_headers,
            payload,
            is_hpub,
        ));
    };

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
    let metrics = Arc::clone(&rt.shared.metrics);
    if let Some(reply_subj) = reply {
        rt.spawn_inflight(inflight_guard, async move {
            let res = backend.publish(publish).await;
            metrics.publish_result(PublishResult::from_outcome(&res));
            let body = match res {
                Ok(ack) => serde_json::to_vec(&PublishReply::from(ack))
                    .expect("PublishReply serialization cannot fail"),
                Err(err) => ErrorEnvelope::from_publish_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: reply_subj,
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
                publish_started: Some(arrived),
            }
        });
    } else {
        rt.spawn_noreply_inflight(inflight_guard, op_bytes, async move {
            let res = backend.publish(publish).await;
            metrics.publish_result(PublishResult::from_outcome(&res));
            metrics.observe_publish(arrived.elapsed());
        });
    }
    DispatchResult::Continue
}

struct PublishFrame {
    perms: Permissions,
    verbose: bool,
    subject: String,
    reply: Option<String>,
    raw_headers: Bytes,
    payload: Bytes,
    is_hpub: bool,
    op_bytes: usize,
}

fn decode_json_request<T: DeserializeOwned>(name: &str, payload: &[u8]) -> Result<T, String> {
    serde_json::from_slice(payload).map_err(|err| format!("invalid {name} payload: {err}"))
}

fn dispatch_api<B, Req, Fut, Decode, Handle>(
    rt: &mut ConnRuntime<'_, B>,
    frame: PublishFrame,
    required_perm: Permissions,
    decode: Decode,
    handle: Handle,
) -> DispatchResult
where
    B: Backend,
    Req: Send + 'static,
    Fut: Future<Output = Vec<u8>> + Send + 'static,
    Decode: FnOnce(&[u8]) -> Result<Req, String>,
    Handle: FnOnce(ClientKey, Arc<B>, Req) -> Fut,
{
    if !frame.perms.contains(required_perm) {
        return refuse_publish_permission(
            rt.inboxes,
            rt.out,
            &frame.subject,
            frame.reply.as_deref(),
        );
    }
    let Some(reply_subj) = frame.reply else {
        if frame.verbose && !rt.out.send_wire(encode_ok()) {
            rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
            return DispatchResult::Fatal;
        }
        return DispatchResult::Continue;
    };
    let req = match decode(&frame.payload) {
        Ok(req) => req,
        Err(msg) => {
            if frame.verbose && !rt.out.send_wire(encode_ok()) {
                rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
                return DispatchResult::Fatal;
            }
            let env = ErrorEnvelope::invalid_request(msg);
            return deliver_error_result(rt.inboxes, rt.out, &reply_subj, env);
        }
    };
    let Some(inflight_guard) = try_reserve_inflight(
        &rt.shared.limits,
        &rt.shared.metrics,
        rt.inflight_msgs,
        rt.inflight_bytes,
        frame.op_bytes,
    ) else {
        return DispatchResult::Backpressured(reconstruct_pub_op(
            frame.subject,
            Some(reply_subj),
            frame.raw_headers,
            frame.payload,
            frame.is_hpub,
        ));
    };
    if frame.verbose && !rt.out.send_wire(encode_ok()) {
        rt.out.send_fatal_err(ERR_SLOW_CONSUMER);
        return DispatchResult::Fatal;
    }
    let caller = rt.auth.as_ref().expect("authenticated").key;
    let backend = Arc::clone(&rt.shared.backend);
    let fut = handle(caller, backend, req);
    let inflight_bytes = frame.op_bytes;
    rt.spawn_inflight(inflight_guard, async move {
        let body = fut.await;
        CompletedOp {
            reply: reply_subj,
            inflight_bytes,
            messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            publish_started: None,
        }
    });
    DispatchResult::Continue
}

fn read_unavailable_envelope() -> ErrorEnvelope {
    ErrorEnvelope::from_read_error(ReadError::Unavailable)
}

async fn fresh_authorized_view_or<B: Backend>(
    backend: &B,
    caller: ClientKey,
    subject: &str,
    required_perm: Permissions,
    on_not_ready: fn() -> ErrorEnvelope,
) -> Result<Arc<autobus_core::registry::RegistryView>, Vec<u8>> {
    match backend.registry().await {
        Ok(view) => {
            if view.cluster.admins_only && !view.permissions(&caller).contains(Permissions::ADMIN) {
                return Err(on_not_ready().to_json_bytes());
            }
            if view.permissions(&caller).contains(required_perm) {
                Ok(view)
            } else {
                Err(ErrorEnvelope::permission_denied(format!(
                    "permission denied for publish to \"{subject}\""
                ))
                .to_json_bytes())
            }
        }
        Err(_) => Err(on_not_ready().to_json_bytes()),
    }
}

async fn fresh_authorized_view<B: Backend>(
    backend: &B,
    caller: ClientKey,
    subject: &str,
    required_perm: Permissions,
) -> Result<Arc<autobus_core::registry::RegistryView>, Vec<u8>> {
    fresh_authorized_view_or(
        backend,
        caller,
        subject,
        required_perm,
        ErrorEnvelope::ingress_not_ready,
    )
    .await
}

async fn handle_api_info<B: Backend>(caller: ClientKey, backend: Arc<B>, _req: ()) -> Vec<u8> {
    let max_payload = backend.server_info().max_payload as usize;
    match fresh_authorized_view(&*backend, caller, API_INFO, Permissions::READ).await {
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
        Err(body) => body,
    }
}

async fn handle_api_node_list<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeListRequest,
) -> Vec<u8> {
    let max_payload = backend.server_info().max_payload as usize;
    match fresh_authorized_view(&*backend, caller, API_NODE_LIST, Permissions::READ).await {
        Ok(view) => match build_node_list(&view, &req, max_payload) {
            Ok(resp) => {
                serde_json::to_vec(&resp).expect("NodeListResponse serialization cannot fail")
            }
            Err(err) => admin_build_error_envelope(err).to_json_bytes(),
        },
        Err(body) => body,
    }
}

async fn handle_api_shard_list<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: ShardListRequest,
) -> Vec<u8> {
    let max_payload = backend.server_info().max_payload as usize;
    match fresh_authorized_view(&*backend, caller, API_SHARD_LIST, Permissions::READ).await {
        Ok(view) => match build_shard_list(&view, &req, max_payload) {
            Ok(resp) => {
                serde_json::to_vec(&resp).expect("ShardListResponse serialization cannot fail")
            }
            Err(err) => admin_build_error_envelope(err).to_json_bytes(),
        },
        Err(body) => body,
    }
}

async fn handle_api_shard_confirm_stop<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedShardConfirmStop,
) -> Vec<u8> {
    let cmd = Command::StopSequencer {
        key: parsed.key,
        sequencer: parsed.sequencer,
        evidence: StopEvidence::Operator {
            key: caller,
            reason: parsed.reason,
        },
    };
    match backend.admin(caller, cmd).await {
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
    }
}

async fn handle_api_config_set<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: ConfigSetRequest,
) -> Vec<u8> {
    let mut cached_view = None;
    let expect = match req.expect {
        Some(slot) => Slot(slot),
        None => {
            match fresh_authorized_view(&*backend, caller, API_CONFIG_SET, Permissions::ADMIN).await
            {
                Ok(view) => {
                    let configured = view.cluster.configured;
                    cached_view = Some(view);
                    configured
                }
                Err(body) => return body,
            }
        }
    };
    let change = req.to_settings_change();
    let follow_changed = change.follow_interval_ms.is_some();
    let dry_run = req.dry_run;
    let cmd = Command::SetConfig {
        by: caller,
        expect,
        change: Box::new(change.clone()),
        force: req.force,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::SetConfig { changed })) => serde_json::to_vec(&ConfigSetResponse {
            dry_run,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
            restart_required: follow_changed,
            note: follow_changed.then(|| {
                "follow_interval_ms takes effect with the next start of each node".to_owned()
            }),
        })
        .expect("ConfigSetResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for SetConfig: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(Rejected::Invalid)) => {
            let view = match cached_view {
                Some(view) => Some(view),
                None => {
                    fresh_authorized_view(&*backend, caller, API_CONFIG_SET, Permissions::ADMIN)
                        .await
                        .ok()
                }
            };
            let explanation = view
                .as_ref()
                .filter(|view| view.cluster.configured == expect)
                .and_then(|view| {
                    explain_invalid_settings(
                        &view.cluster.settings,
                        view.cluster.max_dedup_window_ms,
                        &change,
                    )
                });
            match explanation {
                Some(description) => ErrorEnvelope::invalid_request(description).to_json_bytes(),
                None => ErrorEnvelope::from_rejected(Rejected::Invalid).to_json_bytes(),
            }
        }
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn resolve_node_changed_slot<B: Backend>(
    backend: &B,
    caller: ClientKey,
    subject: &str,
    node: NodeId,
    expect: Option<u64>,
) -> Result<Slot, Vec<u8>> {
    match expect {
        Some(slot) => Ok(Slot(slot)),
        None => Ok(
            fresh_authorized_view(backend, caller, subject, Permissions::ADMIN)
                .await?
                .nodes
                .get(&node)
                .map_or(Slot(0), |n| n.changed),
        ),
    }
}

async fn resolve_key_changed_slot<B: Backend>(
    backend: &B,
    caller: ClientKey,
    subject: &str,
    key: ClientKey,
    expect: Option<Slot>,
) -> Result<Slot, Vec<u8>> {
    match expect {
        Some(slot) => Ok(slot),
        None => Ok(
            fresh_authorized_view(backend, caller, subject, Permissions::ADMIN)
                .await?
                .keys
                .get(&key)
                .map_or(Slot(0), |k| k.changed),
        ),
    }
}

async fn handle_api_node_update<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeUpdateRequest,
) -> Vec<u8> {
    let node = NodeId(req.node);
    let expect =
        match resolve_node_changed_slot(&*backend, caller, API_NODE_UPDATE, node, req.expect).await
        {
            Ok(slot) => slot,
            Err(body) => return body,
        };
    let change = req.to_node_change();
    let url_changed = change.url.is_some();
    let dry_run = req.dry_run;
    let cmd = Command::UpdateNode {
        by: caller,
        node,
        expect,
        change: Box::new(change),
        force: req.force,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::UpdateNode { changed })) => serde_json::to_vec(&NodeUpdateResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("NodeUpdateResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for UpdateNode: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(AdminError::NotReached { node }) if url_changed => {
            ErrorEnvelope::node_url_not_reached(node).to_json_bytes()
        }
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_roles<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedNodeRoles,
) -> Vec<u8> {
    let node = parsed.node;
    let expect = match resolve_node_changed_slot(
        &*backend,
        caller,
        API_NODE_ROLES,
        node,
        parsed.expect.map(|s| s.0),
    )
    .await
    {
        Ok(slot) => slot,
        Err(body) => return body,
    };
    let dry_run = parsed.dry_run;
    let cmd = Command::UpdateNode {
        by: caller,
        node,
        expect,
        change: Box::new(NodeChange {
            roles: Some(parsed.roles),
            ..NodeChange::default()
        }),
        force: parsed.force,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::UpdateNode { changed })) => serde_json::to_vec(&NodeRolesResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            roles: roles_to_strings(parsed.roles),
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("NodeRolesResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for UpdateNode(roles): {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_key_add<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedKeyAdd,
) -> Vec<u8> {
    let expect =
        match resolve_key_changed_slot(&*backend, caller, API_KEY_ADD, parsed.key, parsed.expect)
            .await
        {
            Ok(slot) => slot,
            Err(body) => return body,
        };
    let dry_run = parsed.dry_run;
    let cmd = Command::SetKey {
        by: caller,
        key: parsed.key,
        expect,
        permissions: parsed.permissions,
        name: parsed.name.clone(),
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::SetKey { changed })) => serde_json::to_vec(&KeyAddResponse {
            dry_run,
            key: parsed.encoded_key,
            permissions: permissions_to_strings(parsed.permissions),
            name: parsed.name,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("KeyAddResponse serialization cannot fail"),
        Ok(Ok(other)) => {
            ErrorEnvelope::internal(format!("unexpected registry outcome for SetKey: {other:?}"))
                .to_json_bytes()
        }
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_key_revoke<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedKeyRevoke,
) -> Vec<u8> {
    let expect = match resolve_key_changed_slot(
        &*backend,
        caller,
        API_KEY_REVOKE,
        parsed.key,
        parsed.expect,
    )
    .await
    {
        Ok(slot) => slot,
        Err(body) => return body,
    };
    let dry_run = parsed.dry_run;
    let cmd = Command::SetKey {
        by: caller,
        key: parsed.key,
        expect,
        permissions: Permissions::NONE,
        name: None,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::SetKey { changed })) => serde_json::to_vec(&KeyRevokeResponse {
            dry_run,
            key: parsed.encoded_key,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("KeyRevokeResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for SetKey(revoke): {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_token_revoke<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedTokenRevoke,
) -> Vec<u8> {
    let dry_run = parsed.dry_run;
    let cmd = Command::RevokeToken {
        by: caller,
        token: parsed.token,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::RevokeToken)) => serde_json::to_vec(&TokenRevokeResponse {
            dry_run,
            token_id: parsed.token.to_string(),
        })
        .expect("TokenRevokeResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for RevokeToken: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(Rejected::TokenRefused)) => ErrorEnvelope::not_found(format!(
            "join token {} was not found or has already expired",
            parsed.token
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_shard_rebalance<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: ShardRebalanceRequest,
) -> Vec<u8> {
    let expect = match req.expect {
        Some(slot) => Slot(slot),
        None => {
            match fresh_authorized_view(&*backend, caller, API_SHARD_REBALANCE, Permissions::ADMIN)
                .await
            {
                Ok(view) => view.cluster.rebalance.map_or(Slot(0), |r| r.started),
                Err(body) => return body,
            }
        }
    };
    let dry_run = req.dry_run;
    let cmd = Command::Rebalance { by: caller, expect };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Rebalance { started })) => serde_json::to_vec(&ShardRebalanceResponse {
            dry_run,
            expect: expect.0,
            started_slot: (!dry_run).then_some(started.0),
        })
        .expect("ShardRebalanceResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for Rebalance: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_drain<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeDrainRequest,
) -> Vec<u8> {
    let node = NodeId(req.node);
    let expect = match resolve_node_changed_slot(
        &*backend,
        caller,
        API_NODE_DRAIN,
        node,
        req.expect,
    )
    .await
    {
        Ok(slot) => slot,
        Err(body) => return body,
    };
    let dry_run = req.dry_run;
    let cmd = Command::Drain {
        by: caller,
        node,
        expect,
        force: req.force,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Drain { changed })) => serde_json::to_vec(&NodeDrainResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("NodeDrainResponse serialization cannot fail"),
        Ok(Ok(other)) => {
            ErrorEnvelope::internal(format!("unexpected registry outcome for Drain: {other:?}"))
                .to_json_bytes()
        }
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_undrain<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeUndrainRequest,
) -> Vec<u8> {
    let node = NodeId(req.node);
    let expect = match resolve_node_changed_slot(
        &*backend,
        caller,
        API_NODE_UNDRAIN,
        node,
        req.expect,
    )
    .await
    {
        Ok(slot) => slot,
        Err(body) => return body,
    };
    let dry_run = req.dry_run;
    let cmd = Command::Undrain {
        by: caller,
        node,
        expect,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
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
    }
}

async fn handle_api_node_block<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeBlockRequest,
) -> Vec<u8> {
    let node = NodeId(req.node);
    let expect = match resolve_node_changed_slot(
        &*backend,
        caller,
        API_NODE_BLOCK,
        node,
        req.expect,
    )
    .await
    {
        Ok(slot) => slot,
        Err(body) => return body,
    };
    let dry_run = req.dry_run;
    let cmd = Command::Block {
        by: caller,
        node,
        expect,
        force: req.force,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Block { changed })) => serde_json::to_vec(&NodeBlockResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("NodeBlockResponse serialization cannot fail"),
        Ok(Ok(other)) => {
            ErrorEnvelope::internal(format!("unexpected registry outcome for Block: {other:?}"))
                .to_json_bytes()
        }
        Ok(Err(rejected)) => {
            let needs_compare_check = matches!(
                &rejected,
                Rejected::Unsafe { concerns }
                    if concerns
                        .iter()
                        .any(|c| matches!(c, Concern::HidesLastCopy { .. }))
            );
            let mut env = ErrorEnvelope::from_rejected(rejected);
            if needs_compare_check
                && let Ok(view) =
                    fresh_authorized_view(&*backend, caller, API_NODE_BLOCK, Permissions::ADMIN)
                        .await
            {
                enrich_node_unsafe_concerns(&view, node, &mut env);
            }
            env.to_json_bytes()
        }
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_unblock<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeUnblockRequest,
) -> Vec<u8> {
    let node = NodeId(req.node);
    let expect = match resolve_node_changed_slot(
        &*backend,
        caller,
        API_NODE_UNBLOCK,
        node,
        req.expect,
    )
    .await
    {
        Ok(slot) => slot,
        Err(body) => return body,
    };
    let dry_run = req.dry_run;
    let cmd = Command::Unblock {
        by: caller,
        node,
        expect,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Unblock { changed })) => serde_json::to_vec(&NodeUnblockResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("NodeUnblockResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for Unblock: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => {
            let is_blocked = matches!(
                rejected,
                Rejected::NodeIs {
                    state: autobus_core::registry::NodeState::Blocked
                }
            );
            let mut env = ErrorEnvelope::from_rejected(rejected);
            if is_blocked
                && fresh_authorized_view(&*backend, caller, API_NODE_UNBLOCK, Permissions::ADMIN)
                    .await
                    .is_ok_and(|view| view.cluster.destroyed.contains(&node))
            {
                env.error.description = format!(
                    "node {} was declared destroyed in cluster recovery and cannot be unblocked; \
                     join a new node with empty directories and a fresh identity",
                    node.0
                );
            }
            env.to_json_bytes()
        }
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_remove<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeRemoveRequest,
) -> Vec<u8> {
    let node = NodeId(req.node);
    let expect =
        match resolve_node_changed_slot(&*backend, caller, API_NODE_REMOVE, node, req.expect).await
        {
            Ok(slot) => slot,
            Err(body) => return body,
        };
    let dry_run = req.dry_run;
    let cmd = Command::Remove {
        by: caller,
        node,
        expect,
        force: req.force,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Remove { changed })) => serde_json::to_vec(&NodeRemoveResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            changed_slot: (!dry_run).then_some(changed.0),
        })
        .expect("NodeRemoveResponse serialization cannot fail"),
        Ok(Ok(other)) => {
            ErrorEnvelope::internal(format!("unexpected registry outcome for Remove: {other:?}"))
                .to_json_bytes()
        }
        Ok(Err(rejected)) => {
            let needs_compare_check = matches!(
                &rejected,
                Rejected::Unsafe { concerns }
                    if concerns
                        .iter()
                        .any(|c| matches!(c, Concern::TakesLastCopy { .. }))
            );
            let mut env = ErrorEnvelope::from_rejected(rejected);
            if needs_compare_check
                && let Ok(view) =
                    fresh_authorized_view(&*backend, caller, API_NODE_REMOVE, Permissions::ADMIN)
                        .await
            {
                enrich_node_unsafe_concerns(&view, node, &mut env);
            }
            env.to_json_bytes()
        }
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_promote<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedNodePromote,
) -> Vec<u8> {
    let mut cached_view = None;
    let expect = match parsed.expect {
        Some(slot) => slot,
        None => {
            match fresh_authorized_view(&*backend, caller, API_NODE_PROMOTE, Permissions::ADMIN)
                .await
            {
                Ok(view) => {
                    let elected = view.cluster.elected;
                    cached_view = Some(view);
                    elected
                }
                Err(body) => return body,
            }
        }
    };
    let dry_run = parsed.dry_run;
    let nodes = parsed.nodes;
    let cmd = Command::Promote {
        by: caller,
        expect,
        nodes: nodes.clone(),
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Promote { voters })) => serde_json::to_vec(&NodePromoteResponse {
            dry_run,
            expect: expect.0,
            voter_replicas: voters.into_iter().map(|r| r.0).collect(),
        })
        .expect("NodePromoteResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for Promote: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(Rejected::Invalid)) => {
            let explanation = cached_view
                .as_ref()
                .filter(|view| view.cluster.elected == expect)
                .and_then(|view| explain_invalid_promote(view, &nodes));
            let explanation = match explanation {
                Some(desc) => Some(desc),
                None => {
                    fresh_authorized_view(&*backend, caller, API_NODE_PROMOTE, Permissions::ADMIN)
                        .await
                        .ok()
                        .as_ref()
                        .filter(|view| view.cluster.elected == expect)
                        .and_then(|view| explain_invalid_promote(view, &nodes))
                }
            };
            match explanation {
                Some(description) => ErrorEnvelope::invalid_request(description).to_json_bytes(),
                None => ErrorEnvelope::from_rejected(Rejected::Invalid).to_json_bytes(),
            }
        }
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_node_demote<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: NodeDemoteRequest,
) -> Vec<u8> {
    let mut cached_view = None;
    let expect = match req.expect {
        Some(slot) => Slot(slot),
        None => {
            match fresh_authorized_view(&*backend, caller, API_NODE_DEMOTE, Permissions::ADMIN)
                .await
            {
                Ok(view) => {
                    let elected = view.cluster.elected;
                    cached_view = Some(view);
                    elected
                }
                Err(body) => return body,
            }
        }
    };
    let dry_run = req.dry_run;
    let node = NodeId(req.node);
    let cmd = Command::Demote {
        by: caller,
        expect,
        node,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::Demote { voters })) => serde_json::to_vec(&NodeDemoteResponse {
            dry_run,
            node: node.0,
            expect: expect.0,
            voter_replicas: voters.into_iter().map(|r| r.0).collect(),
        })
        .expect("NodeDemoteResponse serialization cannot fail"),
        Ok(Ok(other)) => {
            ErrorEnvelope::internal(format!("unexpected registry outcome for Demote: {other:?}"))
                .to_json_bytes()
        }
        Ok(Err(Rejected::Invalid)) => {
            let explanation = cached_view
                .as_ref()
                .filter(|view| view.cluster.elected == expect)
                .and_then(|view| explain_invalid_demote(view, node));
            let explanation = match explanation {
                Some(desc) => Some(desc),
                None => {
                    fresh_authorized_view(&*backend, caller, API_NODE_DEMOTE, Permissions::ADMIN)
                        .await
                        .ok()
                        .as_ref()
                        .filter(|view| view.cluster.elected == expect)
                        .and_then(|view| explain_invalid_demote(view, node))
                }
            };
            match explanation {
                Some(description) => ErrorEnvelope::invalid_request(description).to_json_bytes(),
                None => ErrorEnvelope::from_rejected(Rejected::Invalid).to_json_bytes(),
            }
        }
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_cluster_cancel_voters<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: ClusterCancelVotersRequest,
) -> Vec<u8> {
    let requested = match req.requested_slot {
        Some(slot) => Slot(slot),
        None => match fresh_authorized_view(
            &*backend,
            caller,
            API_CLUSTER_CANCEL_VOTERS,
            Permissions::ADMIN,
        )
        .await
        {
            Ok(view) => view
                .cluster
                .change
                .as_ref()
                .map_or(Slot(0), |c| c.requested),
            Err(body) => return body,
        },
    };
    let dry_run = req.dry_run;
    let cmd = Command::CancelVoters {
        by: caller,
        requested,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::CancelVoters)) => serde_json::to_vec(&ClusterCancelVotersResponse {
            dry_run,
            requested_slot: requested.0,
        })
        .expect("ClusterCancelVotersResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for CancelVoters: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_cluster_admit_clients<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedClusterAdmitClients,
) -> Vec<u8> {
    let generation = match parsed.generation {
        Some(gen_id) => gen_id,
        None => match fresh_authorized_view(
            &*backend,
            caller,
            API_CLUSTER_ADMIT_CLIENTS,
            Permissions::ADMIN,
        )
        .await
        {
            Ok(view) => match view.active_generation() {
                Some(gen_id) => gen_id,
                None => {
                    return ErrorEnvelope::invalid_request("cluster has no active generation")
                        .to_json_bytes();
                }
            },
            Err(body) => return body,
        },
    };
    let dry_run = parsed.dry_run;
    let cmd = Command::AdmitClients {
        by: caller,
        generation,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::AdmitClients)) => serde_json::to_vec(&ClusterAdmitClientsResponse {
            dry_run,
            generation: generation.to_string(),
        })
        .expect("ClusterAdmitClientsResponse serialization cannot fail"),
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for AdmitClients: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(Rejected::Invalid)) => ErrorEnvelope::invalid_request(format!(
            "generation {generation} is not the active recovery generation (cluster may have recovered again)"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_cluster_upgrade_finalize<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: ClusterUpgradeFinalizeRequest,
) -> Vec<u8> {
    let view = match fresh_authorized_view(
        &*backend,
        caller,
        API_CLUSTER_UPGRADE_FINALIZE,
        Permissions::ADMIN,
    )
    .await
    {
        Ok(view) => view,
        Err(body) => return body,
    };
    let plan = plan_upgrade_finalize(&view);
    let dry_run = req.dry_run;
    if plan.target_version <= plan.current_version {
        return serde_json::to_vec(&ClusterUpgradeFinalizeResponse {
            dry_run,
            current_version: plan.current_version,
            target_version: plan.target_version,
            changed: false,
            nodes: plan.nodes,
        })
        .expect("ClusterUpgradeFinalizeResponse serialization cannot fail");
    }
    let cmd = Command::UpgradeFinalize {
        by: caller,
        target: plan.target_version,
    };
    match run_admin_command(&*backend, caller, cmd, dry_run).await {
        Ok(Ok(Applied::UpgradeFinalize { is_new })) => {
            let current_version = if is_new {
                plan.current_version
            } else {
                plan.target_version
            };
            serde_json::to_vec(&ClusterUpgradeFinalizeResponse {
                dry_run,
                current_version,
                target_version: plan.target_version,
                changed: !dry_run && is_new,
                nodes: plan.nodes,
            })
            .expect("ClusterUpgradeFinalizeResponse serialization cannot fail")
        }
        Ok(Ok(other)) => ErrorEnvelope::internal(format!(
            "unexpected registry outcome for UpgradeFinalize: {other:?}"
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_token_create<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    parsed: ParsedTokenCreate,
) -> Vec<u8> {
    let cmd = Command::TokenCreate {
        by: caller,
        token: parsed.token,
        secret_sha256: parsed.secret_sha256,
        expires_ms: parsed.expires_ms,
        uses: parsed.uses,
        roles: parsed.roles,
    };
    match backend.admin(caller, cmd).await {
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
        Ok(Err(Rejected::TokenRefused)) => ErrorEnvelope::token_expired().to_json_bytes(),
        Ok(Err(Rejected::Invalid)) => ErrorEnvelope::invalid_request(format!(
            "token create rejected as invalid (expires_ms must be at most {} ms / 365 days ahead of registry time, uses >= 1, and token_id must not conflict with an existing token)",
            autobus_core::registry::MAX_TOKEN_LIFE_MS
        ))
        .to_json_bytes(),
        Ok(Err(rejected)) => ErrorEnvelope::from_rejected(rejected).to_json_bytes(),
        Err(err) => ErrorEnvelope::from_admin_error(err).to_json_bytes(),
    }
}

async fn handle_api_token_list<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: TokenListRequest,
) -> Vec<u8> {
    let max_payload = backend.server_info().max_payload as usize;
    match fresh_authorized_view(&*backend, caller, API_TOKEN_LIST, Permissions::ADMIN).await {
        Ok(view) => match build_token_list(&view, &req, max_payload) {
            Ok(resp) => {
                serde_json::to_vec(&resp).expect("TokenListResponse serialization cannot fail")
            }
            Err(err) => admin_build_error_envelope(err).to_json_bytes(),
        },
        Err(body) => body,
    }
}

async fn handle_api_key_list<B: Backend>(
    caller: ClientKey,
    backend: Arc<B>,
    req: KeyListRequest,
) -> Vec<u8> {
    let max_payload = backend.server_info().max_payload as usize;
    match fresh_authorized_view(&*backend, caller, API_KEY_LIST, Permissions::ADMIN).await {
        Ok(view) => match build_key_list(&view, &req, max_payload) {
            Ok(resp) => {
                serde_json::to_vec(&resp).expect("KeyListResponse serialization cannot fail")
            }
            Err(err) => admin_build_error_envelope(err).to_json_bytes(),
        },
        Err(body) => body,
    }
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

fn force_end_review_error_bytes(
    err: ForceEndReviewError,
    checked: Option<(&RegistryView, EpochKey, OffsetRange, &[Holding])>,
) -> Vec<u8> {
    match err {
        ForceEndReviewError::StillHeld {
            range,
            holders,
            unheld_ranges,
        } => format_still_held_envelope(range, holders, unheld_ranges).to_json_bytes(),
        ForceEndReviewError::HolderNoAnswer { range, holders } => {
            format_holder_no_answer_envelope(range, holders).to_json_bytes()
        }
        ForceEndReviewError::MissingGone {
            range_form,
            missing,
        } => {
            let desc = match checked {
                Some((view, key, range, holdings)) => {
                    let holders =
                        evaluate_range_holdings(view, key, range, holdings).unwrap_or_default();
                    format_missing_gone_after_check(range, &missing, view, &holders)
                }
                None => format_missing_gone_description(range_form, &missing),
            };
            ErrorEnvelope::from_body(ErrorBody::new(
                409,
                ERR_CODE_CONFLICT,
                desc,
                false,
                "incomplete_evidence",
            ))
            .to_json_bytes()
        }
        ForceEndReviewError::InvalidRange(msg) => {
            ErrorEnvelope::invalid_request(msg).to_json_bytes()
        }
        ForceEndReviewError::Rejected(rejected) => {
            force_end_rejected_envelope(rejected).to_json_bytes()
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
    metrics: &Arc<EdgeMetrics>,
    inflight_msgs: &mut usize,
    inflight_bytes: &mut usize,
    charge_bytes: usize,
) -> Option<InflightGuard> {
    if *inflight_msgs >= limits.max_inflight_msgs_per_conn {
        return None;
    }
    if *inflight_msgs > 0
        && inflight_bytes.saturating_add(charge_bytes) > limits.max_inflight_bytes_per_conn
    {
        return None;
    }
    *inflight_msgs += 1;
    *inflight_bytes = inflight_bytes.saturating_add(charge_bytes);
    Some(metrics.enter_inflight())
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

async fn next_outbound_frame(
    pending: &mut Option<OutboundFrame>,
    rx: &mut mpsc::UnboundedReceiver<OutboundFrame>,
) -> Option<OutboundFrame> {
    if let Some(frame) = pending.take() {
        return Some(frame);
    }
    rx.recv().await
}

fn deliver_replies(
    inboxes: &mut InboxTable,
    reply_subject: &str,
    messages: Vec<ReplyPayload>,
    out: &OutboundQueue,
) -> bool {
    if messages.len() <= 1 {
        for msg in messages {
            let sids = inboxes.take_matches(reply_subject);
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
        return true;
    }

    let chunk_limit = WRITE_COALESCE_BYTES.min(out.max_bytes.max(1));
    let mut buf = BytesMut::new();
    for msg in messages {
        let sids = inboxes.take_matches(reply_subject);
        if sids.is_empty() {
            continue;
        }
        for sid in sids {
            let est = match &msg {
                ReplyPayload::Msg(payload) => 32 + reply_subject.len() + sid.len() + payload.len(),
                ReplyPayload::Hmsg { headers, payload } => {
                    48 + reply_subject.len() + sid.len() + headers.len() + payload.len()
                }
            };
            if !buf.is_empty()
                && buf.len().saturating_add(est) > chunk_limit
                && !out.send_wire(buf.split().freeze())
            {
                return false;
            }
            match &msg {
                ReplyPayload::Msg(payload) => {
                    encode_msg_into(&mut buf, reply_subject, &sid, None, payload);
                }
                ReplyPayload::Hmsg { headers, payload } => {
                    encode_hmsg_into(&mut buf, reply_subject, &sid, None, headers, payload);
                }
            }
            if buf.len() >= chunk_limit && !out.send_wire(buf.split().freeze()) {
                return false;
            }
        }
    }
    if !buf.is_empty() && !out.send_wire(buf.freeze()) {
        return false;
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

    #[test]
    fn every_registry_read_in_server_goes_through_fresh_authorized_view() {
        let source = include_str!("server.rs").replace("\r\n", "\n");
        let prod_code = source
            .split("#[cfg(test)]")
            .next()
            .expect("server.rs has #[cfg(test)]");
        let calls: Vec<(usize, &str)> = prod_code
            .lines()
            .enumerate()
            .filter(|(_, line)| line.contains(".registry("))
            .collect();
        assert_eq!(
            calls.len(),
            1,
            "every registry read barrier in server.rs must go through fresh_authorized_view; found: {calls:?}"
        );
        assert!(
            calls[0].1.contains("backend.registry().await"),
            "unexpected .registry( call site: {:?}",
            calls[0]
        );
        let helper_start = prod_code
            .find("async fn fresh_authorized_view")
            .expect("fresh_authorized_view exists");
        let helper_body = &prod_code[helper_start..];
        let helper_end = helper_body
            .find("\n}\n")
            .expect("fresh_authorized_view closing brace");
        let helper = &helper_body[..helper_end];
        assert!(helper.contains("backend.registry().await"));
        assert!(helper.contains("view.permissions(&caller).contains(required_perm)"));
    }
}
