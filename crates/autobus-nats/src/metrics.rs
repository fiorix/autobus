//! Loopback `/metrics` HTTP listener and in-process edge and peer counters.
//!
//! All metric names and label values are fixed at build time so no queue name,
//! key, or node identifier ever appears on a scraped page and scraping does
//! constant work regardless of cluster size.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use autobus_core::ingress::{Backend, PublishAck, PublishError, ReadError};
use autobus_core::metrics::{Histogram, Page};
use autobus_core::peer::LinkClass;
use bytes::Bytes;
use hyper::body::{Body, Frame, Incoming};
use hyper::header::{ALLOW, CONTENT_LENGTH, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use crate::peer::PeerAcceptor;
use crate::peer::manager::wait_for_true;

/// Content-Type returned for Prometheus text format scrapes of `/metrics`.
pub const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Maximum time the `/metrics` handler waits for [`Backend::metrics`] before
/// answering with the edge and peer page alone and `autobus_node_answers 0`.
pub const BACKEND_METRICS_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum simultaneous `/metrics` scrapes served at once; excess requests
/// receive HTTP 503 immediately.
const MAX_CONCURRENT_SCRAPES: usize = 4;

/// Maximum concurrent open TCP connections on the loopback metrics listener.
const MAX_METRICS_CONNECTIONS: usize = 32;

/// Grace given to in-flight metrics connections when shutting down the metrics
/// listener at the end of server shutdown.
const METRICS_SHUTDOWN_GRACE: Duration = Duration::from_millis(250);

/// Validates that `addr` is a loopback address (`127.0.0.0/8` or `::1`).
///
/// Internal node metrics must never be exposed on a public or catch-all
/// listener; non-loopback addresses are rejected with
/// [`io::ErrorKind::InvalidInput`].
pub fn check_loopback(addr: SocketAddr) -> io::Result<()> {
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "metrics listener address {addr} is not loopback; /metrics must bind to a loopback address only because internal node metrics are not for the public listener"
            ),
        ));
    }
    Ok(())
}

/// Validates loopback and binds an async TCP listener for `/metrics`.
pub(crate) async fn bind_metrics(addr: SocketAddr) -> io::Result<TcpListener> {
    check_loopback(addr)?;
    TcpListener::bind(addr).await
}

/// Validates loopback and binds a non-blocking TCP listener for `/metrics`
/// from synchronous contexts such as [`crate::Server::from_listener`].
pub(crate) fn bind_metrics_std(addr: SocketAddr) -> io::Result<TcpListener> {
    check_loopback(addr)?;
    let std_listener = std::net::TcpListener::bind(addr)?;
    std_listener.set_nonblocking(true)?;
    TcpListener::from_std(std_listener)
}

/// Why a client connection was turned away before reaching an authenticated
/// session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnRejectReason {
    NotReady,
    Limit,
    BadUpgrade,
    Auth,
    AuthTimeout,
    Protocol,
}

/// Why a client command was turned away for lack of room.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandRejectReason {
    Outbound,
    Sub,
}

/// Outcome bucket of a client queue publish.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PublishResult {
    Ok,
    Duplicate,
    Invalid,
    PermissionDenied,
    ConditionFailed,
    NotReady,
    Unavailable,
    Overloaded,
    UnknownOutcome,
}

impl PublishResult {
    pub(crate) fn from_outcome(res: &Result<PublishAck, PublishError>) -> Self {
        match res {
            Ok(ack) if ack.duplicate => Self::Duplicate,
            Ok(_) => Self::Ok,
            Err(PublishError::Invalid(_)) => Self::Invalid,
            Err(
                PublishError::GenerationChanged { .. } | PublishError::DedupWindowTooShort { .. },
            ) => Self::ConditionFailed,
            Err(
                PublishError::ShardUnavailable
                | PublishError::RecoveryInProgress
                | PublishError::IdNotReady
                | PublishError::WriteCapReached,
            ) => Self::Unavailable,
            Err(PublishError::CapacityExhausted) => Self::Overloaded,
            Err(PublishError::UnknownOutcome) => Self::UnknownOutcome,
        }
    }
}

/// Outcome bucket of a client queue read (`$AB.API.READ.*`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReadResult {
    Ok,
    Invalid,
    PermissionDenied,
    NotReady,
    Unavailable,
    HistoryUnavailable,
    TooLarge,
}

impl ReadResult {
    pub(crate) fn from_read_error(err: ReadError) -> Self {
        match err {
            ReadError::InvalidRequest | ReadError::InvalidCursor => Self::Invalid,
            ReadError::HistoryUnavailable => Self::HistoryUnavailable,
            ReadError::Unavailable | ReadError::OutOfReach { .. } => Self::Unavailable,
            ReadError::TooLarge { .. } => Self::TooLarge,
        }
    }
}

/// RAII guard keeping `autobus_edge_connections` balanced across normal exits,
/// cancellations, and task aborts.
pub(crate) struct ClientConnGuard {
    metrics: Arc<EdgeMetrics>,
}

impl Drop for ClientConnGuard {
    fn drop(&mut self) {
        self.metrics.connections.fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII guard keeping `autobus_edge_commands_inflight` balanced across
/// completions, key revocations, and task aborts.
pub(crate) struct InflightGuard {
    metrics: Arc<EdgeMetrics>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.metrics
            .commands_inflight
            .fetch_sub(1, Ordering::AcqRel);
    }
}

/// In-process metrics for the NATS WebSocket client edge (`autobus_edge_*`).
#[derive(Default)]
pub(crate) struct EdgeMetrics {
    connections: AtomicU64,
    connections_accepted: AtomicU64,
    conn_rejected_not_ready: AtomicU64,
    conn_rejected_limit: AtomicU64,
    conn_rejected_bad_upgrade: AtomicU64,
    conn_rejected_auth: AtomicU64,
    conn_rejected_auth_timeout: AtomicU64,
    conn_rejected_protocol: AtomicU64,

    commands_inflight: AtomicU64,
    commands_delayed: AtomicU64,
    cmd_rejected_outbound_limit: AtomicU64,
    cmd_rejected_sub_limit: AtomicU64,

    pub_ok: AtomicU64,
    pub_duplicate: AtomicU64,
    pub_invalid: AtomicU64,
    pub_permission_denied: AtomicU64,
    pub_condition_failed: AtomicU64,
    pub_not_ready: AtomicU64,
    pub_unavailable: AtomicU64,
    pub_overloaded: AtomicU64,
    pub_unknown_outcome: AtomicU64,
    publish_latency: Mutex<Histogram>,

    read_ok: AtomicU64,
    read_invalid: AtomicU64,
    read_permission_denied: AtomicU64,
    read_not_ready: AtomicU64,
    read_unavailable: AtomicU64,
    read_history_unavailable: AtomicU64,
    read_too_large: AtomicU64,

    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
}

impl EdgeMetrics {
    pub(crate) fn open_connection(self: &Arc<Self>) -> ClientConnGuard {
        self.connections.fetch_add(1, Ordering::AcqRel);
        ClientConnGuard {
            metrics: Arc::clone(self),
        }
    }

    pub(crate) fn conn_accepted(&self) {
        self.connections_accepted.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn conn_rejected(&self, reason: ConnRejectReason) {
        let counter = match reason {
            ConnRejectReason::NotReady => &self.conn_rejected_not_ready,
            ConnRejectReason::Limit => &self.conn_rejected_limit,
            ConnRejectReason::BadUpgrade => &self.conn_rejected_bad_upgrade,
            ConnRejectReason::Auth => &self.conn_rejected_auth,
            ConnRejectReason::AuthTimeout => &self.conn_rejected_auth_timeout,
            ConnRejectReason::Protocol => &self.conn_rejected_protocol,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn enter_inflight(self: &Arc<Self>) -> InflightGuard {
        self.commands_inflight.fetch_add(1, Ordering::AcqRel);
        InflightGuard {
            metrics: Arc::clone(self),
        }
    }

    pub(crate) fn command_delayed(&self) {
        self.commands_delayed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn command_rejected(&self, reason: CommandRejectReason) {
        let counter = match reason {
            CommandRejectReason::Outbound => &self.cmd_rejected_outbound_limit,
            CommandRejectReason::Sub => &self.cmd_rejected_sub_limit,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn publish_result(&self, result: PublishResult) {
        let counter = match result {
            PublishResult::Ok => &self.pub_ok,
            PublishResult::Duplicate => &self.pub_duplicate,
            PublishResult::Invalid => &self.pub_invalid,
            PublishResult::PermissionDenied => &self.pub_permission_denied,
            PublishResult::ConditionFailed => &self.pub_condition_failed,
            PublishResult::NotReady => &self.pub_not_ready,
            PublishResult::Unavailable => &self.pub_unavailable,
            PublishResult::Overloaded => &self.pub_overloaded,
            PublishResult::UnknownOutcome => &self.pub_unknown_outcome,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn observe_publish(&self, took: Duration) {
        self.publish_latency
            .lock()
            .expect("publish_latency lock poisoned")
            .observe(took);
    }

    pub(crate) fn read_result(&self, result: ReadResult) {
        let counter = match result {
            ReadResult::Ok => &self.read_ok,
            ReadResult::Invalid => &self.read_invalid,
            ReadResult::PermissionDenied => &self.read_permission_denied,
            ReadResult::NotReady => &self.read_not_ready,
            ReadResult::Unavailable => &self.read_unavailable,
            ReadResult::HistoryUnavailable => &self.read_history_unavailable,
            ReadResult::TooLarge => &self.read_too_large,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn bytes_in(&self, bytes: usize) {
        self.bytes_in.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn bytes_out(&self, bytes: usize) {
        self.bytes_out.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn write_to(&self, page: &mut Page) {
        page.gauge(
            "autobus_edge_connections",
            "Open client WebSocket connections now.",
            self.connections.load(Ordering::Acquire),
        );
        page.counter(
            "autobus_edge_connections_accepted_total",
            "Client connections that completed authentication.",
            self.connections_accepted.load(Ordering::Relaxed),
        );
        page.counters(
            "autobus_edge_connections_rejected_total",
            "Client connections turned away before or during authentication, by reason.",
            "reason",
            [
                (
                    "not_ready",
                    self.conn_rejected_not_ready.load(Ordering::Relaxed),
                ),
                ("limit", self.conn_rejected_limit.load(Ordering::Relaxed)),
                (
                    "bad_upgrade",
                    self.conn_rejected_bad_upgrade.load(Ordering::Relaxed),
                ),
                ("auth", self.conn_rejected_auth.load(Ordering::Relaxed)),
                (
                    "auth_timeout",
                    self.conn_rejected_auth_timeout.load(Ordering::Relaxed),
                ),
                (
                    "protocol",
                    self.conn_rejected_protocol.load(Ordering::Relaxed),
                ),
            ],
        );
        page.gauge(
            "autobus_edge_commands_inflight",
            "Client commands currently running in the backend.",
            self.commands_inflight.load(Ordering::Acquire),
        );
        page.counter(
            "autobus_edge_commands_delayed_total",
            "Client commands delayed by the per-connection in-flight limit before running.",
            self.commands_delayed.load(Ordering::Relaxed),
        );
        page.counters(
            "autobus_edge_commands_rejected_total",
            "Client commands turned away for lack of room, by reason.",
            "reason",
            [
                (
                    "outbound_limit",
                    self.cmd_rejected_outbound_limit.load(Ordering::Relaxed),
                ),
                (
                    "sub_limit",
                    self.cmd_rejected_sub_limit.load(Ordering::Relaxed),
                ),
            ],
        );
        page.counters(
            "autobus_edge_publishes_total",
            "Client queue publishes by result.",
            "result",
            [
                ("ok", self.pub_ok.load(Ordering::Relaxed)),
                ("duplicate", self.pub_duplicate.load(Ordering::Relaxed)),
                ("invalid", self.pub_invalid.load(Ordering::Relaxed)),
                (
                    "permission_denied",
                    self.pub_permission_denied.load(Ordering::Relaxed),
                ),
                (
                    "condition_failed",
                    self.pub_condition_failed.load(Ordering::Relaxed),
                ),
                ("not_ready", self.pub_not_ready.load(Ordering::Relaxed)),
                ("unavailable", self.pub_unavailable.load(Ordering::Relaxed)),
                ("overloaded", self.pub_overloaded.load(Ordering::Relaxed)),
                (
                    "unknown_outcome",
                    self.pub_unknown_outcome.load(Ordering::Relaxed),
                ),
            ],
        );
        let hist = self
            .publish_latency
            .lock()
            .expect("publish_latency lock poisoned")
            .clone();
        page.histogram(
            "autobus_edge_publish_seconds",
            "Time from a publish WebSocket frame arriving to its answer.",
            &hist,
        );
        page.counters(
            "autobus_edge_reads_total",
            "Client queue reads by result.",
            "result",
            [
                ("ok", self.read_ok.load(Ordering::Relaxed)),
                ("invalid", self.read_invalid.load(Ordering::Relaxed)),
                (
                    "permission_denied",
                    self.read_permission_denied.load(Ordering::Relaxed),
                ),
                ("not_ready", self.read_not_ready.load(Ordering::Relaxed)),
                ("unavailable", self.read_unavailable.load(Ordering::Relaxed)),
                (
                    "history_unavailable",
                    self.read_history_unavailable.load(Ordering::Relaxed),
                ),
                ("too_large", self.read_too_large.load(Ordering::Relaxed)),
            ],
        );
        page.counter(
            "autobus_edge_bytes_in_total",
            "WebSocket payload bytes received from clients.",
            self.bytes_in.load(Ordering::Relaxed),
        );
        page.counter(
            "autobus_edge_bytes_out_total",
            "WebSocket payload bytes sent to clients.",
            self.bytes_out.load(Ordering::Relaxed),
        );
    }
}

#[derive(Default)]
struct PerClassAtomics {
    control: AtomicU64,
    data: AtomicU64,
    bulk: AtomicU64,
}

impl PerClassAtomics {
    fn slot(&self, class: LinkClass) -> &AtomicU64 {
        match class {
            LinkClass::Control => &self.control,
            LinkClass::Data => &self.data,
            LinkClass::Bulk => &self.bulk,
        }
    }

    fn snapshot(&self, ordering: Ordering) -> [(&'static str, u64); 3] {
        [
            ("control", self.control.load(ordering)),
            ("data", self.data.load(ordering)),
            ("bulk", self.bulk.load(ordering)),
        ]
    }
}

/// In-process metrics for inter-node peer links (`autobus_peer_*`).
#[derive(Default)]
pub(crate) struct PeerMetrics {
    connections: PerClassAtomics,
    dial_failures: PerClassAtomics,
    queue_messages: PerClassAtomics,
    queue_bytes: PerClassAtomics,
    queue_full: PerClassAtomics,
    bytes_in: PerClassAtomics,
    bytes_out: PerClassAtomics,
}

impl PeerMetrics {
    pub(crate) fn conn_inc(&self, class: LinkClass) {
        self.connections.slot(class).fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn conn_dec(&self, class: LinkClass) {
        self.connections.slot(class).fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn dial_failure(&self, class: LinkClass) {
        self.dial_failures
            .slot(class)
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn queue_inc(&self, class: LinkClass, bytes: usize) {
        self.queue_messages
            .slot(class)
            .fetch_add(1, Ordering::AcqRel);
        self.queue_bytes
            .slot(class)
            .fetch_add(bytes as u64, Ordering::AcqRel);
    }

    pub(crate) fn queue_dec(&self, class: LinkClass, bytes: usize) {
        self.queue_messages
            .slot(class)
            .fetch_sub(1, Ordering::AcqRel);
        self.queue_bytes
            .slot(class)
            .fetch_sub(bytes as u64, Ordering::AcqRel);
    }

    pub(crate) fn queue_full(&self, class: LinkClass) {
        self.queue_full.slot(class).fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn bytes_in(&self, class: LinkClass, bytes: usize) {
        self.bytes_in
            .slot(class)
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn bytes_out(&self, class: LinkClass, bytes: usize) {
        self.bytes_out
            .slot(class)
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn write_to(&self, page: &mut Page) {
        page.gauges(
            "autobus_peer_connections",
            "Active authenticated peer links by class.",
            "class",
            self.connections.snapshot(Ordering::Acquire),
        );
        page.counters(
            "autobus_peer_dial_failures_total",
            "Outbound peer link dial attempts that failed, by class.",
            "class",
            self.dial_failures.snapshot(Ordering::Relaxed),
        );
        page.gauges(
            "autobus_peer_queue_messages",
            "Messages waiting in peer outbound send queues, by class.",
            "class",
            self.queue_messages.snapshot(Ordering::Acquire),
        );
        page.gauges(
            "autobus_peer_queue_bytes",
            "Encoded bytes waiting in peer outbound send queues, by class.",
            "class",
            self.queue_bytes.snapshot(Ordering::Acquire),
        );
        page.counters(
            "autobus_peer_queue_full_total",
            "Peer sends rejected because the outbound send queue was full, by class.",
            "class",
            self.queue_full.snapshot(Ordering::Relaxed),
        );
        page.counters(
            "autobus_peer_bytes_in_total",
            "WebSocket payload bytes received on active peer links, by class.",
            "class",
            self.bytes_in.snapshot(Ordering::Relaxed),
        );
        page.counters(
            "autobus_peer_bytes_out_total",
            "WebSocket payload bytes sent on active peer links, by class.",
            "class",
            self.bytes_out.snapshot(Ordering::Relaxed),
        );
    }
}

struct MetricsBody(Option<Bytes>);

impl MetricsBody {
    fn empty() -> Self {
        Self(None)
    }

    fn from_static(bytes: &'static [u8]) -> Self {
        Self(Some(Bytes::from_static(bytes)))
    }

    fn from_bytes(bytes: Bytes) -> Self {
        Self(Some(bytes))
    }
}

impl Body for MetricsBody {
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

fn plain_metrics_response(
    status: StatusCode,
    body: &'static [u8],
    is_head: bool,
) -> Response<MetricsBody> {
    let payload = if is_head {
        MetricsBody::empty()
    } else {
        MetricsBody::from_static(body)
    };
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(CONTENT_LENGTH, body.len())
        .body(payload)
        .expect("static response headers are valid")
}

async fn handle_metrics_request<B: Backend>(
    req: Request<Incoming>,
    backend: Arc<B>,
    edge: Arc<EdgeMetrics>,
    peer: Option<PeerAcceptor>,
    scrape_limit: Arc<Semaphore>,
) -> Result<Response<MetricsBody>, Infallible> {
    let method = req.method();
    let is_head = *method == Method::HEAD;

    if req.uri().path() != "/metrics" {
        return Ok(plain_metrics_response(
            StatusCode::NOT_FOUND,
            b"not found\n",
            is_head,
        ));
    }
    if *method != Method::GET && !is_head {
        return Ok(Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(ALLOW, "GET, HEAD")
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .header(CONTENT_LENGTH, b"method not allowed\n".len())
            .body(MetricsBody::from_static(b"method not allowed\n"))
            .expect("405 response headers are valid"));
    }

    let Ok(_scrape_permit) = Arc::clone(&scrape_limit).try_acquire_owned() else {
        return Ok(plain_metrics_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"too many metrics requests\n",
            is_head,
        ));
    };

    let (mut page, answered) =
        match tokio::time::timeout(BACKEND_METRICS_TIMEOUT, backend.metrics()).await {
            Ok(Ok(page)) => (page, 1u64),
            Ok(Err(_)) | Err(_) => (Page::default(), 0u64),
        };

    let mut local = Page::default();
    local.gauge(
        "autobus_node_answers",
        "Whether the node backend answered this scrape (1) or timed out or was not ready (0).",
        answered,
    );
    edge.write_to(&mut local);
    if let Some(ref peer) = peer {
        peer.write_metrics(&mut local);
    }
    page.append(local);

    let text = page.into_text();
    let len = text.len();
    let body = if is_head {
        MetricsBody::empty()
    } else {
        MetricsBody::from_bytes(Bytes::from(text))
    };
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, METRICS_CONTENT_TYPE)
        .header(CONTENT_LENGTH, len)
        .body(body)
        .expect("metrics response headers are valid"))
}

fn is_fatal_listener_err(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(9 | 22))
}

/// Runs the loopback `/metrics` HTTP/1.1 listener until `shutdown_rx` becomes
/// `true`, answering requests even while the node drains or admits no clients.
pub(crate) async fn run_metrics_listener<B: Backend>(
    listener: TcpListener,
    backend: Arc<B>,
    edge: Arc<EdgeMetrics>,
    peer: Option<PeerAcceptor>,
    header_timeout: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    let conn_limit = Arc::new(Semaphore::new(MAX_METRICS_CONNECTIONS));
    let scrape_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_SCRAPES));

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _peer)) => {
                        let Ok(conn_permit) = Arc::clone(&conn_limit).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let backend = Arc::clone(&backend);
                        let edge = Arc::clone(&edge);
                        let peer = peer.clone();
                        let scrape_limit = Arc::clone(&scrape_limit);
                        let mut conn_shutdown = shutdown_rx.clone();
                        tasks.spawn(async move {
                            let _permit = conn_permit;
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                handle_metrics_request(
                                    req,
                                    Arc::clone(&backend),
                                    Arc::clone(&edge),
                                    peer.clone(),
                                    Arc::clone(&scrape_limit),
                                )
                            });
                            let mut conn = std::pin::pin!(
                                http1::Builder::new()
                                    .timer(TokioTimer::new())
                                    .header_read_timeout(header_timeout)
                                    .serve_connection(io, svc)
                            );
                            tokio::select! {
                                _ = conn.as_mut() => {}
                                _ = wait_for_true(&mut conn_shutdown) => {
                                    conn.as_mut().graceful_shutdown();
                                    let _ = tokio::time::timeout(
                                        METRICS_SHUTDOWN_GRACE,
                                        conn,
                                    )
                                    .await;
                                }
                            }
                        });
                    }
                    Err(err) => {
                        if is_fatal_listener_err(&err) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }

    drop(listener);
    let _ = tokio::time::timeout(METRICS_SHUTDOWN_GRACE * 2, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_loopback_accepts_ipv4_and_ipv6_loopback_and_rejects_public() {
        assert!(check_loopback("127.0.0.1:0".parse().expect("addr")).is_ok());
        assert!(check_loopback("127.0.0.42:9090".parse().expect("addr")).is_ok());
        assert!(check_loopback("[::1]:9090".parse().expect("addr")).is_ok());

        for bad in [
            "0.0.0.0:9090",
            "192.0.2.1:9090",
            "10.0.0.1:9090",
            "[::]:9090",
        ] {
            let err = check_loopback(bad.parse().expect("addr"))
                .expect_err("non-loopback address must be refused");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            let msg = err.to_string();
            assert!(
                msg.contains("loopback") && msg.contains("public listener"),
                "expected clear explanation in error message, got: {msg}"
            );
        }
    }

    #[test]
    fn edge_and_peer_pages_pass_all_page_invariants() {
        let edge = Arc::new(EdgeMetrics::default());
        let g = edge.open_connection();
        edge.conn_accepted();
        edge.conn_rejected(ConnRejectReason::Auth);
        let inf = edge.enter_inflight();
        edge.command_delayed();
        edge.command_rejected(CommandRejectReason::Outbound);
        edge.publish_result(PublishResult::Ok);
        edge.observe_publish(Duration::from_millis(3));
        edge.read_result(ReadResult::Ok);
        edge.bytes_in(128);
        edge.bytes_out(256);

        let peer = Arc::new(PeerMetrics::default());
        peer.conn_inc(LinkClass::Control);
        peer.dial_failure(LinkClass::Data);
        peer.queue_inc(LinkClass::Bulk, 512);
        peer.queue_full(LinkClass::Bulk);
        peer.bytes_in(LinkClass::Control, 64);
        peer.bytes_out(LinkClass::Control, 32);

        let mut page = Page::default();
        page.gauge(
            "autobus_node_answers",
            "Whether the node backend answered this scrape (1) or timed out or was not ready (0).",
            1,
        );
        edge.write_to(&mut page);
        peer.write_to(&mut page);
        let text = page.into_text();
        assert!(text.contains("autobus_node_answers 1\n"));
        assert!(text.contains("autobus_edge_connections 1\n"));
        assert!(text.contains("autobus_edge_commands_inflight 1\n"));
        assert!(text.contains("autobus_edge_commands_delayed_total 1\n"));
        assert!(
            text.contains("autobus_edge_commands_rejected_total{reason=\"outbound_limit\"} 1\n")
        );
        assert!(!text.contains("inflight_limit"));
        assert!(text.contains("autobus_edge_publish_seconds_count 1\n"));
        assert!(text.contains("autobus_peer_connections{class=\"control\"} 1\n"));
        assert!(text.contains("autobus_peer_queue_messages{class=\"bulk\"} 1\n"));
        assert!(text.contains("autobus_peer_queue_bytes{class=\"bulk\"} 512\n"));

        drop(g);
        drop(inf);
        peer.conn_dec(LinkClass::Control);
        peer.queue_dec(LinkClass::Bulk, 512);

        let mut after = Page::default();
        edge.write_to(&mut after);
        peer.write_to(&mut after);
        let after_text = after.into_text();
        assert!(after_text.contains("autobus_edge_connections 0\n"));
        assert!(after_text.contains("autobus_edge_commands_inflight 0\n"));
        assert!(after_text.contains("autobus_peer_connections{class=\"control\"} 0\n"));
        assert!(after_text.contains("autobus_peer_queue_messages{class=\"bulk\"} 0\n"));
        assert!(after_text.contains("autobus_peer_queue_bytes{class=\"bulk\"} 0\n"));
    }
}
