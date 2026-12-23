//! Async HTTP/1.1 + WebSocket NATS client edge server.
//!
//! Serves `/_autobus/health`, `/_autobus/ready` and binary WebSocket upgrades
//! for the NATS client protocol on any path outside `/_autobus/`.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use autobus_core::id::{ClientKey, Permissions};
use autobus_core::ingress::{Backend, InvalidPublish, Publish, PublishError, ReadError, ReadItem};
use autobus_core::queue::{QueueName, QueueNameError};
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
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use crate::envelope::{
    ErrorEnvelope, PublishInfoResponse, PublishReply, ReadRequestPayload, invalid_publish_envelope,
};
use crate::headers::{
    encode_eob_headers, encode_gap_headers, encode_record_headers, parse_publish_headers,
};
use crate::inbox::{InboxTable, SubscribeError, is_valid_reply_subject};
use crate::nkey::{UserPublicKey, generate_nonce};
use crate::proto::{
    ClientOp, ClientParser, ERR_AUTHORIZATION, ERR_AUTHORIZATION_TIMEOUT, ERR_INVALID_SUBJECT,
    ERR_PARSER, ERR_SLOW_CONSUMER, ERR_STALE_CONNECTION, EdgeLimits, WireServerInfo, encode_err,
    encode_hmsg, encode_info, encode_msg, encode_ok, encode_ping, encode_pong,
    err_permissions_publish, err_permissions_subscription,
};

const API_PUB_INFO_PREFIX: &str = "$AB.API.PUB.INFO.";
const API_READ_PREFIX: &str = "$AB.API.READ.";
const API_PREFIX: &str = "$AB.API.";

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
    control_tx: broadcast::Sender<ControlEvent>,
    shutting_down: AtomicBool,
    connect_urls_override: Mutex<Option<Vec<String>>>,
    ws_tasks_tx: mpsc::UnboundedSender<tokio::task::JoinHandle<()>>,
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
    ws_tasks_rx: mpsc::UnboundedReceiver<tokio::task::JoinHandle<()>>,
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
        let (ws_tasks_tx, ws_tasks_rx) = mpsc::unbounded_channel();

        let shared = Arc::new(SharedState {
            backend,
            limits: config.limits,
            health_check: config.health_check,
            control_tx: control_tx.clone(),
            shutting_down: AtomicBool::new(false),
            connect_urls_override: Mutex::new(None),
            ws_tasks_tx,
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
                ws_tasks_rx,
            },
            handle,
        ))
    }

    /// Runs the accept loop until [`IngressHandle::shutdown`] is called, then
    /// waits for all active HTTP and WebSocket connection tasks to exit.
    pub async fn run(mut self) -> io::Result<()> {
        let mut http_tasks = JoinSet::new();
        let mut ws_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();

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
                            let _ = stream.set_nodelay(true);
                            let shared = Arc::clone(&self.shared);
                            let mut conn_shutdown = self.shutdown_rx.clone();
                            http_tasks.spawn(async move {
                                let io = TokioIo::new(stream);
                                let svc = service_fn(move |req| {
                                    handle_http(req, Arc::clone(&shared))
                                });
                                let mut conn = std::pin::pin!(
                                    http1::Builder::new()
                                        .serve_connection(io, svc)
                                        .with_upgrades()
                                );
                                tokio::select! {
                                    _ = conn.as_mut() => {}
                                    _ = conn_shutdown.changed() => {
                                        conn.as_mut().graceful_shutdown();
                                        let _ = tokio::time::timeout(
                                            Duration::from_millis(250),
                                            conn,
                                        ).await;
                                    }
                                }
                            });
                        }
                        Err(err) => {
                            if is_transient_accept_err(&err) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                                continue;
                            }
                            return Err(err);
                        }
                    }
                }
                Some(ws_handle) = self.ws_tasks_rx.recv() => {
                    ws_tasks.retain(|h| !h.is_finished());
                    ws_tasks.push(ws_handle);
                }
                Some(_) = http_tasks.join_next(), if !http_tasks.is_empty() => {}
            }
        }

        // Drain any WebSocket tasks spawned just before shutdown.
        while let Ok(ws_handle) = self.ws_tasks_rx.try_recv() {
            ws_tasks.push(ws_handle);
        }
        while http_tasks.join_next().await.is_some() {}
        for handle in ws_tasks {
            let _ = handle.await;
        }
        Ok(())
    }
}

fn is_transient_accept_err(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
    )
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
    if path == "/_autobus" || path.starts_with("/_autobus/") {
        return Ok(plain_response(StatusCode::NOT_FOUND, b"not found\n"));
    }

    if !shared.is_ready() {
        return Ok(plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            b"not ready\n",
        ));
    }

    if req.method() != Method::GET {
        return Ok(plain_response(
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
        return Ok(plain_response(
            StatusCode::UPGRADE_REQUIRED,
            b"websocket upgrade required\n",
        ));
    };

    if !upgrade_ok || !conn_ok || !version_ok {
        return Ok(plain_response(
            StatusCode::UPGRADE_REQUIRED,
            b"websocket upgrade required\n",
        ));
    }

    let accept = derive_accept_key(ws_key.as_bytes());
    let Ok(accept_val) = HeaderValue::from_str(&accept) else {
        return Ok(plain_response(
            StatusCode::BAD_REQUEST,
            b"bad websocket key\n",
        ));
    };

    let on_upgrade = hyper::upgrade::on(req);
    let task_shared = Arc::clone(&shared);
    let handle = tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let ws_cfg = WebSocketConfig::default();
        let ws =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(ws_cfg))
                .await;
        run_ws_connection(ws, task_shared).await;
    });
    let _ = shared.ws_tasks_tx.send(handle);

    let resp = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "Upgrade")
        .header(SEC_WEBSOCKET_ACCEPT, accept_val)
        .body(BytesBody::empty())
        .expect("101 response headers are valid");
    Ok(resp)
}

enum OutboundFrame {
    Wire(Bytes),
    WsPong(Bytes),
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

    fn send_pong(&self, data: Bytes) {
        let _ = self.tx.send(OutboundFrame::WsPong(data));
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
    reply: Option<String>,
    inflight_bytes: usize,
    messages: Vec<ReplyPayload>,
}

struct AuthState {
    key: ClientKey,
    perms: Permissions,
    verbose: bool,
}

async fn run_ws_connection<B: Backend>(
    ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    shared: Arc<SharedState<B>>,
) {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<OutboundFrame>();
    let queued_bytes = Arc::new(AtomicUsize::new(0));
    let writer_queued = Arc::clone(&queued_bytes);

    let writer_handle = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            match frame {
                OutboundFrame::Wire(bytes) => {
                    let len = bytes.len();
                    writer_queued.fetch_sub(len, Ordering::AcqRel);
                    if ws_tx.send(Message::Binary(bytes)).await.is_err() {
                        break;
                    }
                }
                OutboundFrame::WsPong(data) => {
                    if ws_tx.send(Message::Pong(data)).await.is_err() {
                        break;
                    }
                }
                OutboundFrame::Close => {
                    let _ = ws_tx.send(Message::Close(None)).await;
                    let _ = ws_tx.close().await;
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

    let mut control_rx = shared.control_tx.subscribe();
    let Ok(nonce) = generate_nonce() else {
        out.close();
        let _ = writer_handle.await;
        return;
    };

    let wire_info = shared.build_wire_info(Some(nonce.clone()));
    let max_payload = wire_info.max_payload;
    if !out.send_wire(encode_info(&wire_info)) {
        out.close();
        let _ = writer_handle.await;
        return;
    }

    let mut parser = ClientParser::new(shared.limits.max_control_line, max_payload);
    let mut inboxes = InboxTable::new(shared.limits.max_subs_per_conn);
    let mut auth: Option<AuthState> = None;
    let mut inflight: JoinSet<CompletedOp> = JoinSet::new();
    let mut inflight_msgs: usize = 0;
    let mut inflight_bytes: usize = 0;
    let mut pings_out: usize = 0;
    let mut closing = false;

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
                        out.close();
                        break;
                    }
                    Ok(ControlEvent::RevokeKey(revoked)) => {
                        if auth.as_ref().is_some_and(|a| a.key == revoked) {
                            out.close();
                            break;
                        }
                    }
                    Ok(ControlEvent::CloseAll { max_jitter }) => {
                        closing = true;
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
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // A missed revocation or shutdown must close conservatively.
                        out.close();
                        break;
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        out.close();
                        break;
                    }
                }
            }
            Some(done) = inflight.join_next(), if !inflight.is_empty() => {
                if let Ok(completed) = done {
                    inflight_msgs = inflight_msgs.saturating_sub(1);
                    inflight_bytes = inflight_bytes.saturating_sub(completed.inflight_bytes);
                    if let Some(reply_subject) = completed.reply
                        && !deliver_replies(&mut inboxes, &reply_subject, completed.messages, &out)
                    {
                        out.send_fatal_err(ERR_SLOW_CONSUMER);
                        break;
                    }
                }
            }
            ws_item = ws_rx.next() => {
                let Some(frame_res) = ws_item else {
                    break;
                };
                let Ok(frame) = frame_res else {
                    break;
                };
                match frame {
                    Message::Binary(data) => {
                        parser.feed(&data);
                        let mut fatal = false;
                        loop {
                            let op = match parser.next_op() {
                                Ok(Some(op)) => op,
                                Ok(None) => break,
                                Err(err) => {
                                    out.send_fatal_err(err.nats_err_text());
                                    fatal = true;
                                    break;
                                }
                            };

                            if closing {
                                continue;
                            }

                            if auth.is_none() {
                                match op {
                                    ClientOp::Ping => {
                                        if !out.send_wire(encode_pong()) {
                                            out.send_fatal_err(ERR_SLOW_CONSUMER);
                                            fatal = true;
                                            break;
                                        }
                                    }
                                    ClientOp::Pong => {
                                        pings_out = 0;
                                    }
                                    ClientOp::Connect(connect) => {
                                        let Some(nkey_str) = connect.nkey.as_deref() else {
                                            out.send_fatal_err(ERR_AUTHORIZATION);
                                            fatal = true;
                                            break;
                                        };
                                        let Some(sig_str) = connect.sig.as_deref() else {
                                            out.send_fatal_err(ERR_AUTHORIZATION);
                                            fatal = true;
                                            break;
                                        };
                                        let Ok(user_pk) = UserPublicKey::parse(nkey_str) else {
                                            out.send_fatal_err(ERR_AUTHORIZATION);
                                            fatal = true;
                                            break;
                                        };
                                        if user_pk.verify_nonce(&nonce, sig_str).is_err() {
                                            out.send_fatal_err(ERR_AUTHORIZATION);
                                            fatal = true;
                                            break;
                                        }
                                        let client_key = user_pk.client_key();
                                        let auth_res = tokio::time::timeout(
                                            shared.limits.auth_timeout,
                                            shared.backend.authorize(client_key),
                                        )
                                        .await;
                                        match auth_res {
                                            Ok(Ok(perms)) if perms != Permissions::NONE => {
                                                if connect.verbose && !out.send_wire(encode_ok()) {
                                                    out.send_fatal_err(ERR_SLOW_CONSUMER);
                                                    fatal = true;
                                                    break;
                                                }
                                                auth = Some(AuthState {
                                                    key: client_key,
                                                    perms,
                                                    verbose: connect.verbose,
                                                });
                                            }
                                            Ok(Ok(_)) => {
                                                out.send_fatal_err(ERR_AUTHORIZATION);
                                                fatal = true;
                                                break;
                                            }
                                            Ok(Err(_)) | Err(_) => {
                                                out.close();
                                                fatal = true;
                                                break;
                                            }
                                        }
                                    }
                                    _ => {
                                        out.send_fatal_err(ERR_AUTHORIZATION);
                                        fatal = true;
                                        break;
                                    }
                                }
                                continue;
                            }

                            let Some(auth_ref) = auth.as_ref() else {
                                unreachable!("checked above");
                            };
                            if !shared.is_ready() {
                                closing = true;
                                out.close();
                                fatal = true;
                                break;
                            }

                            match op {
                                ClientOp::Connect(_) => {
                                    out.send_fatal_err(ERR_PARSER);
                                    fatal = true;
                                    break;
                                }
                                ClientOp::Ping => {
                                    if !out.send_wire(encode_pong()) {
                                        out.send_fatal_err(ERR_SLOW_CONSUMER);
                                        fatal = true;
                                        break;
                                    }
                                }
                                ClientOp::Pong => {
                                    pings_out = 0;
                                }
                                ClientOp::Sub { subject, queue, sid } => {
                                    match inboxes.subscribe(sid, &subject, queue.as_deref()) {
                                        Ok(()) => {
                                            if auth_ref.verbose && !out.send_wire(encode_ok()) {
                                                out.send_fatal_err(ERR_SLOW_CONSUMER);
                                                fatal = true;
                                                break;
                                            }
                                        }
                                        Err(SubscribeError::PermissionDenied) => {
                                            let err_msg = err_permissions_subscription(&subject);
                                            if !out.send_wire(encode_err(&err_msg)) {
                                                out.send_fatal_err(ERR_SLOW_CONSUMER);
                                                fatal = true;
                                                break;
                                            }
                                        }
                                        Err(SubscribeError::LimitExceeded) => {
                                            out.send_fatal_err("Maximum Subscriptions Exceeded");
                                            fatal = true;
                                            break;
                                        }
                                    }
                                }
                                ClientOp::Unsub { sid, max_msgs } => {
                                    inboxes.unsubscribe(&sid, max_msgs);
                                    if auth_ref.verbose && !out.send_wire(encode_ok()) {
                                        out.send_fatal_err(ERR_SLOW_CONSUMER);
                                        fatal = true;
                                        break;
                                    }
                                }
                                ClientOp::Pub {
                                    subject,
                                    reply,
                                    payload,
                                } => {
                                    if !handle_publish_op(
                                        &shared,
                                        auth_ref,
                                        &mut inboxes,
                                        &mut inflight,
                                        &mut inflight_msgs,
                                        &mut inflight_bytes,
                                        &out,
                                        subject,
                                        reply,
                                        Bytes::new(),
                                        payload,
                                    ) {
                                        fatal = true;
                                        break;
                                    }
                                }
                                ClientOp::Hpub {
                                    subject,
                                    reply,
                                    headers,
                                    payload,
                                } => {
                                    if !handle_publish_op(
                                        &shared,
                                        auth_ref,
                                        &mut inboxes,
                                        &mut inflight,
                                        &mut inflight_msgs,
                                        &mut inflight_bytes,
                                        &out,
                                        subject,
                                        reply,
                                        headers,
                                        payload,
                                    ) {
                                        fatal = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if fatal {
                            break;
                        }
                    }
                    Message::Ping(data) => {
                        out.send_pong(data);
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

    // Abort in-flight waits (backend guarantees accepted appends are unaffected)
    // and shut down the writer task cleanly.
    inflight.abort_all();
    while inflight.join_next().await.is_some() {}
    drop(out);
    let _ = writer_handle.await;
}

#[allow(clippy::too_many_arguments)]
fn handle_publish_op<B: Backend>(
    shared: &Arc<SharedState<B>>,
    auth: &AuthState,
    inboxes: &mut InboxTable,
    inflight: &mut JoinSet<CompletedOp>,
    inflight_msgs: &mut usize,
    inflight_bytes: &mut usize,
    out: &OutboundQueue,
    subject: String,
    reply: Option<String>,
    raw_headers: Bytes,
    payload: Bytes,
) -> bool {
    if let Some(ref reply_subj) = reply
        && !is_valid_reply_subject(reply_subj)
    {
        out.send_fatal_err(ERR_INVALID_SUBJECT);
        return false;
    }

    let op_bytes = raw_headers.len().saturating_add(payload.len());

    // $AB.API.PUB.INFO.<queue>
    if let Some(queue_str) = subject.strip_prefix(API_PUB_INFO_PREFIX) {
        if !auth.perms.contains(Permissions::PUBLISH) {
            return refuse_publish_permission(inboxes, out, &subject, reply.as_deref());
        }
        if auth.verbose && !out.send_wire(encode_ok()) {
            out.send_fatal_err(ERR_SLOW_CONSUMER);
            return false;
        }
        let Some(reply_subj) = reply else {
            return true;
        };
        let queue = match QueueName::new(queue_str) {
            Ok(q) => q,
            Err(_) => {
                let env = invalid_publish_envelope(InvalidPublish::Subject);
                return deliver_error(inboxes, out, &reply_subj, env);
            }
        };
        if !reserve_inflight(
            &shared.limits,
            inflight_msgs,
            inflight_bytes,
            op_bytes,
            inboxes,
            out,
            Some(&reply_subj),
        ) {
            return true;
        }
        let backend = Arc::clone(&shared.backend);
        inflight.spawn(async move {
            let body = match backend.publish_info(queue).await {
                Ok(info) => serde_json::to_vec(&PublishInfoResponse::from(info))
                    .expect("PublishInfoResponse serialization cannot fail"),
                Err(err) => ErrorEnvelope::from_publish_error(err).to_json_bytes(),
            };
            CompletedOp {
                reply: Some(reply_subj),
                inflight_bytes: op_bytes,
                messages: vec![ReplyPayload::Msg(Bytes::from(body))],
            }
        });
        return true;
    }

    // $AB.API.READ.<queue>
    if let Some(queue_str) = subject.strip_prefix(API_READ_PREFIX) {
        if !auth.perms.contains(Permissions::READ) {
            return refuse_publish_permission(inboxes, out, &subject, reply.as_deref());
        }
        if auth.verbose && !out.send_wire(encode_ok()) {
            out.send_fatal_err(ERR_SLOW_CONSUMER);
            return false;
        }
        let Some(reply_subj) = reply else {
            return true;
        };
        let queue = match QueueName::new(queue_str) {
            Ok(q) => q,
            Err(_) => {
                let env = ErrorEnvelope::from_read_error(ReadError::InvalidRequest);
                return deliver_error(inboxes, out, &reply_subj, env);
            }
        };
        let request = match ReadRequestPayload::parse_and_validate(&payload, queue, &shared.limits)
        {
            Ok(req) => req,
            Err(err) => {
                let env = ErrorEnvelope::from_read_error(err);
                return deliver_error(inboxes, out, &reply_subj, env);
            }
        };
        if !reserve_inflight(
            &shared.limits,
            inflight_msgs,
            inflight_bytes,
            op_bytes,
            inboxes,
            out,
            Some(&reply_subj),
        ) {
            return true;
        }
        let backend = Arc::clone(&shared.backend);
        inflight.spawn(async move {
            let messages = match backend.read(request).await {
                Ok(batch) => {
                    let count = batch.items.len();
                    let mut replies = Vec::with_capacity(count + 1);
                    for item in batch.items {
                        match item {
                            ReadItem::Record(record) => {
                                let headers = encode_record_headers(&record);
                                let payload = record.payload().clone();
                                replies.push(ReplyPayload::Hmsg { headers, payload });
                            }
                            ReadItem::Gap(gap) => {
                                let headers = encode_gap_headers(&gap);
                                replies.push(ReplyPayload::Hmsg {
                                    headers,
                                    payload: Bytes::new(),
                                });
                            }
                        }
                    }
                    replies.push(ReplyPayload::Hmsg {
                        headers: encode_eob_headers(batch.next_after, count),
                        payload: Bytes::new(),
                    });
                    replies
                }
                Err(err) => vec![ReplyPayload::Msg(Bytes::from(
                    ErrorEnvelope::from_read_error(err).to_json_bytes(),
                ))],
            };
            CompletedOp {
                reply: Some(reply_subj),
                inflight_bytes: op_bytes,
                messages,
            }
        });
        return true;
    }

    // Any other $AB.API.* subject: unsupported (501 with reply, -ERR without).
    if subject.starts_with(API_PREFIX) {
        if let Some(reply_subj) = reply {
            if auth.verbose && !out.send_wire(encode_ok()) {
                out.send_fatal_err(ERR_SLOW_CONSUMER);
                return false;
            }
            let env = ErrorEnvelope::unsupported(format!("unsupported endpoint {subject}"));
            return deliver_error(inboxes, out, &reply_subj, env);
        }
        let err_msg = err_permissions_publish(&subject);
        if !out.send_wire(encode_err(&err_msg)) {
            out.send_fatal_err(ERR_SLOW_CONSUMER);
            return false;
        }
        return true;
    }

    // Queue publish.
    let queue = match QueueName::new(&subject) {
        Ok(q) => q,
        Err(QueueNameError::Reserved) => {
            return refuse_publish_permission(inboxes, out, &subject, reply.as_deref());
        }
        Err(_) => {
            if let Some(reply_subj) = reply {
                if auth.verbose && !out.send_wire(encode_ok()) {
                    out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return false;
                }
                let env = invalid_publish_envelope(InvalidPublish::Subject);
                return deliver_error(inboxes, out, &reply_subj, env);
            }
            out.send_fatal_err(ERR_INVALID_SUBJECT);
            return false;
        }
    };

    if !auth.perms.contains(Permissions::PUBLISH) {
        return refuse_publish_permission(inboxes, out, &subject, reply.as_deref());
    }

    let parsed_headers = match parse_publish_headers(
        &raw_headers,
        shared.limits.max_header_bytes,
        shared.limits.max_headers,
    ) {
        Ok(parsed) => parsed,
        Err(invalid) => {
            if let Some(reply_subj) = reply {
                if auth.verbose && !out.send_wire(encode_ok()) {
                    out.send_fatal_err(ERR_SLOW_CONSUMER);
                    return false;
                }
                let env = invalid_publish_envelope(invalid);
                return deliver_error(inboxes, out, &reply_subj, env);
            }
            return true;
        }
    };

    if auth.verbose && !out.send_wire(encode_ok()) {
        out.send_fatal_err(ERR_SLOW_CONSUMER);
        return false;
    }

    if !reserve_inflight(
        &shared.limits,
        inflight_msgs,
        inflight_bytes,
        op_bytes,
        inboxes,
        out,
        reply.as_deref(),
    ) {
        return true;
    }

    let publish = Publish {
        queue,
        msg_id: parsed_headers.msg_id,
        headers: parsed_headers.stored,
        payload,
        expected_generation: parsed_headers.expected_generation,
        min_dedup_ms: parsed_headers.min_dedup_ms,
    };

    let backend = Arc::clone(&shared.backend);
    inflight.spawn(async move {
        let result = backend.publish(publish).await;
        let messages = if reply.is_some() {
            let body = match result {
                Ok(ack) => serde_json::to_vec(&PublishReply::from(ack))
                    .expect("PublishReply serialization cannot fail"),
                Err(err) => ErrorEnvelope::from_publish_error(err).to_json_bytes(),
            };
            vec![ReplyPayload::Msg(Bytes::from(body))]
        } else {
            Vec::new()
        };
        CompletedOp {
            reply,
            inflight_bytes: op_bytes,
            messages,
        }
    });
    true
}

fn refuse_publish_permission(
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
    subject: &str,
    reply: Option<&str>,
) -> bool {
    if let Some(reply_subj) = reply {
        let env = ErrorEnvelope::permission_denied(format!(
            "permission denied for publish to \"{subject}\""
        ));
        deliver_error(inboxes, out, reply_subj, env)
    } else {
        let err_msg = err_permissions_publish(subject);
        if !out.send_wire(encode_err(&err_msg)) {
            out.send_fatal_err(ERR_SLOW_CONSUMER);
            return false;
        }
        true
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

fn reserve_inflight(
    limits: &EdgeLimits,
    inflight_msgs: &mut usize,
    inflight_bytes: &mut usize,
    op_bytes: usize,
    inboxes: &mut InboxTable,
    out: &OutboundQueue,
    reply: Option<&str>,
) -> bool {
    if *inflight_msgs >= limits.max_inflight_msgs_per_conn
        || inflight_bytes.saturating_add(op_bytes) > limits.max_inflight_bytes_per_conn
    {
        if let Some(reply_subj) = reply {
            let env = ErrorEnvelope::from_publish_error(PublishError::CapacityExhausted);
            let _ = deliver_error(inboxes, out, reply_subj, env);
        }
        return false;
    }
    *inflight_msgs += 1;
    *inflight_bytes = inflight_bytes.saturating_add(op_bytes);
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
