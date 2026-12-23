//! Async NATS-over-WebSocket client used by the CLI.
//!
//! Supports `ws://` and `wss://` (rustls with the `ring` provider), NKey nonce
//! login, `INFO.connect_urls` discovery and failover, multiplexed publishes and
//! fresh-inbox verified read batches.

use std::collections::HashMap;
use std::fmt;
use std::io::Cursor as IoCursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autobus_core::id::GenerationId;
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use rustls::RootCertStore;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{Connector, connect_async_tls_with_config};

use crate::batch::{BatchVerifier, BatchVerifyError, VerifiedBatch};
use crate::envelope::{ErrorEnvelope, PublishInfoResponse, PublishReply, ReadRequestPayload};
use crate::headers::encode_publish_headers;
use crate::nkey::{NKeySeed, generate_token};
use crate::proto::{
    ConnectInfo, ServerOp, ServerParser, encode_connect, encode_hpub, encode_ping, encode_pong,
    encode_pub, encode_sub, encode_unsub, is_non_fatal_permission_err,
};

const DEFAULT_CONTROL_LINE_LIMIT: usize = 64 * 1024;
const EXTRA_READ_FRAME_HEADROOM: usize = 256 * 1024;

/// Configuration for [`Client`].
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Initial `ws://` or `wss://` endpoints to try.
    pub servers: Vec<String>,
    /// NATS user NKey seed for authentication.
    pub seed: NKeySeed,
    /// Optional custom PEM CA bundle for outgoing `wss://` connections.
    pub ca_pem: Option<Vec<u8>>,
    /// Per-request timeout (also used for connect/auth handshake).
    pub request_timeout: Duration,
    /// Emit connection and failover diagnostics via `eprintln!` when true.
    pub verbose: bool,
}

/// Parameters for one client publish.
#[derive(Clone, Debug)]
pub struct ClientPublish {
    /// Target queue.
    pub queue: QueueName,
    /// Optional `Nats-Msg-Id`.
    pub msg_id: Option<String>,
    /// Optional `Autobus-Expected-Generation`.
    pub expected_generation: Option<GenerationId>,
    /// Optional `Autobus-Min-Dedup-Ms`.
    pub min_dedup_ms: Option<u64>,
    /// User headers `(Name, Value)`.
    pub headers: Vec<(String, String)>,
    /// Record payload.
    pub payload: Bytes,
}

/// Failure returned by [`Client`] operations.
#[derive(Clone, Debug)]
pub enum ClientError {
    /// Invalid configuration, URL or custom CA bundle.
    Config(String),
    /// Authentication or authorization failed.
    Auth(String),
    /// The server returned a JetStream-shaped JSON error envelope.
    Server(ErrorEnvelope),
    /// A read batch failed verification (dropped item, bad count, disorder or
    /// missing EOB) and was discarded.
    BatchVerify(BatchVerifyError),
    /// Request timed out waiting for a reply.
    Timeout,
    /// Connection failed or closed mid-operation.
    Disconnected(String),
    /// Server sent an unexpected or unparseable protocol response.
    Protocol(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(msg) => write!(f, "client configuration error: {msg}"),
            Self::Auth(msg) => write!(f, "authentication error: {msg}"),
            Self::Server(env) => write!(
                f,
                "server error {} ({}): {}",
                env.error.code, env.error.reason, env.error.description
            ),
            Self::BatchVerify(err) => err.fmt(f),
            Self::Timeout => f.write_str("request timed out"),
            Self::Disconnected(msg) => write!(f, "disconnected: {msg}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
        }
    }
}

impl std::error::Error for ClientError {}

type PendingMap = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<ServerOp>>>>;

struct ActiveConnection {
    out_tx: mpsc::UnboundedSender<Bytes>,
    pending: PendingMap,
    mux_prefix: String,
    cluster_id: String,
    max_payload: u32,
    next_id: AtomicU64,
    shutdown_tx: watch::Sender<bool>,
    io_task: tokio::task::JoinHandle<()>,
}

impl ActiveConnection {
    fn next_seq(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn close(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.io_task.await;
    }
}

/// Pending inbox guard that removes its entry on drop so timeouts or canceled
/// futures never leak entries or deliver late replies to a later attempt.
struct PendingGuard {
    pending: PendingMap,
    inbox: String,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.pending.lock() {
            map.remove(&self.inbox);
        }
    }
}

/// Authenticated NATS-over-WebSocket client with discovery and failover.
pub struct Client {
    config: ClientConfig,
    tls_config: Arc<rustls::ClientConfig>,
    known_servers: Arc<Mutex<Vec<String>>>,
    next_server_idx: usize,
    conn: Option<ActiveConnection>,
}

impl Client {
    /// Connects to the first reachable server in `config.servers` and
    /// completes NKey authentication.
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        if config.servers.is_empty() {
            return Err(ClientError::Config(
                "at least one server URL is required".into(),
            ));
        }
        let tls_config = build_tls_config(config.ca_pem.as_deref())?;
        let known_servers = Arc::new(Mutex::new(config.servers.clone()));
        let mut client = Self {
            config,
            tls_config,
            known_servers,
            next_server_idx: 0,
            conn: None,
        };
        client.reconnect().await?;
        Ok(client)
    }

    /// Closes any existing connection and dials the next reachable endpoint
    /// across configured servers and discovered `INFO.connect_urls`.
    pub async fn reconnect(&mut self) -> Result<(), ClientError> {
        if let Some(old) = self.conn.take() {
            old.close().await;
        }
        let servers = self
            .known_servers
            .lock()
            .expect("known_servers lock poisoned")
            .clone();
        if servers.is_empty() {
            return Err(ClientError::Config("no server URLs available".into()));
        }

        let mut last_err = ClientError::Disconnected("no servers tried".into());
        for offset in 0..servers.len() {
            let idx = (self.next_server_idx + offset) % servers.len();
            let url = &servers[idx];
            if self.config.verbose {
                eprintln!("autobus: connecting to {url}");
            }
            match dial_and_auth(
                url,
                &self.config,
                Arc::clone(&self.tls_config),
                Arc::clone(&self.known_servers),
            )
            .await
            {
                Ok(active) => {
                    let total = self
                        .known_servers
                        .lock()
                        .expect("known_servers lock poisoned")
                        .len();
                    self.next_server_idx = if total == 0 { 0 } else { (idx + 1) % total };
                    self.conn = Some(active);
                    return Ok(());
                }
                Err(err @ ClientError::Auth(_)) => return Err(err),
                Err(err) => {
                    if self.config.verbose {
                        eprintln!("autobus: connect to {url} failed: {err}");
                    }
                    last_err = err;
                }
            }
        }
        Err(last_err)
    }

    /// Gracefully closes the underlying connection and stops its background I/O
    /// task.
    pub async fn close(mut self) {
        if let Some(conn) = self.conn.take() {
            conn.close().await;
        }
    }

    /// Logical cluster identifier learned from `INFO.cluster`.
    pub fn cluster_id(&self) -> Option<&str> {
        self.conn
            .as_ref()
            .map(|c| c.cluster_id.as_str())
            .filter(|s| !s.is_empty())
    }

    /// Maximum payload size advertised by the connected node.
    pub fn max_payload(&self) -> u32 {
        self.conn.as_ref().map_or(1024 * 1024, |c| c.max_payload)
    }

    /// Current list of known server URLs, including addresses discovered from
    /// `INFO.connect_urls`.
    pub fn known_servers(&self) -> Vec<String> {
        self.known_servers
            .lock()
            .expect("known_servers lock poisoned")
            .clone()
    }

    /// Fetches `$AB.API.PUB.INFO.<queue>`.
    pub async fn publish_info(
        &self,
        queue: &QueueName,
    ) -> Result<PublishInfoResponse, ClientError> {
        let subject = format!("$AB.API.PUB.INFO.{queue}");
        let payload = self
            .request_single(&subject, Bytes::new(), Bytes::new())
            .await?;
        parse_json_or_error::<PublishInfoResponse>(&payload)
    }

    /// Publishes one record with a reply inbox and awaits the JetStream-shaped
    /// acknowledgement or error envelope.
    pub async fn publish(&self, req: &ClientPublish) -> Result<PublishReply, ClientError> {
        let headers = encode_publish_headers(
            req.msg_id.as_deref(),
            req.expected_generation,
            req.min_dedup_ms,
            &req.headers,
        );
        let payload = self
            .request_single(req.queue.as_str(), headers, req.payload.clone())
            .await?;
        parse_json_or_error::<PublishReply>(&payload)
    }

    /// Publishes one record without a reply subject (`--no-ack`).
    pub async fn publish_no_ack(&self, req: &ClientPublish) -> Result<(), ClientError> {
        let conn = self
            .conn
            .as_ref()
            .ok_or_else(|| ClientError::Disconnected("not connected".into()))?;
        let headers = encode_publish_headers(
            req.msg_id.as_deref(),
            req.expected_generation,
            req.min_dedup_ms,
            &req.headers,
        );
        let frame = if headers.is_empty() {
            encode_pub(req.queue.as_str(), None, &req.payload)
        } else {
            encode_hpub(req.queue.as_str(), None, &headers, &req.payload)
        };
        conn.out_tx
            .send(frame)
            .map_err(|_| ClientError::Disconnected("connection closed".into()))
    }

    /// Flushes prior fire-and-forget commands by executing a `PING`/`PONG`
    /// round-trip through a lightweight subscription or waiting briefly on the
    /// outbound queue.
    pub async fn flush(&self) -> Result<(), ClientError> {
        let conn = self
            .conn
            .as_ref()
            .ok_or_else(|| ClientError::Disconnected("not connected".into()))?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let key = "__flush_pong__".to_owned();
        {
            let mut map = conn.pending.lock().expect("pending lock poisoned");
            map.insert(key.clone(), tx);
        }
        let _guard = PendingGuard {
            pending: Arc::clone(&conn.pending),
            inbox: key,
        };
        conn.out_tx
            .send(encode_ping())
            .map_err(|_| ClientError::Disconnected("connection closed".into()))?;
        match tokio::time::timeout(self.config.request_timeout, rx.recv()).await {
            Ok(Some(ServerOp::Pong)) => Ok(()),
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(ClientError::Disconnected("connection closed".into())),
            Err(_) => Err(ClientError::Timeout),
        }
    }

    /// Executes one `$AB.API.READ.<queue>` attempt on a fresh literal inbox and
    /// verifies the complete batch before returning it.
    pub async fn read_batch(
        &self,
        queue: &QueueName,
        request: &ReadRequestPayload,
        input_cursor: Option<Cursor>,
        max_items: u32,
        max_bytes: u64,
    ) -> Result<VerifiedBatch, ClientError> {
        let conn = self
            .conn
            .as_ref()
            .ok_or_else(|| ClientError::Disconnected("not connected".into()))?;
        let token = generate_token().map_err(|e| ClientError::Config(e.to_string()))?;
        let inbox = format!("_INBOX.{token}");
        let sid = format!("r{}", conn.next_seq());
        let (tx, mut rx) = mpsc::unbounded_channel();
        {
            let mut map = conn.pending.lock().expect("pending lock poisoned");
            map.insert(inbox.clone(), tx);
        }
        let _guard = PendingGuard {
            pending: Arc::clone(&conn.pending),
            inbox: inbox.clone(),
        };

        let body = serde_json::to_vec(request).expect("ReadRequestPayload serialization");
        let subject = format!("$AB.API.READ.{queue}");

        let mut combined = Vec::new();
        combined.extend_from_slice(&encode_sub(&inbox, &sid));
        combined.extend_from_slice(&encode_pub(&subject, Some(&inbox), &body));
        conn.out_tx
            .send(Bytes::from(combined))
            .map_err(|_| ClientError::Disconnected("connection closed".into()))?;

        let mut verifier =
            BatchVerifier::new(inbox, queue.clone(), input_cursor, max_items, max_bytes);
        let wait = Duration::from_millis(request.wait_ms.unwrap_or(0));
        let deadline = tokio::time::Instant::now() + self.config.request_timeout + wait;

        let result = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break Err(ClientError::Timeout);
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Some(op)) => match verifier.push(op) {
                    Ok(Some(batch)) => break Ok(batch),
                    Ok(None) => continue,
                    Err(BatchVerifyError::ServerError(env)) => {
                        break Err(ClientError::Server(env));
                    }
                    Err(err) => break Err(ClientError::BatchVerify(err)),
                },
                Ok(None) => break Err(ClientError::BatchVerify(verifier.finish_without_eob())),
                Err(_) => break Err(ClientError::Timeout),
            }
        };

        let _ = conn.out_tx.send(encode_unsub(&sid, None));
        result
    }

    async fn request_single(
        &self,
        subject: &str,
        headers: Bytes,
        payload: Bytes,
    ) -> Result<Bytes, ClientError> {
        let conn = self
            .conn
            .as_ref()
            .ok_or_else(|| ClientError::Disconnected("not connected".into()))?;
        let reply = format!("{}.{}", conn.mux_prefix, conn.next_seq());
        let (tx, mut rx) = mpsc::unbounded_channel();
        {
            let mut map = conn.pending.lock().expect("pending lock poisoned");
            map.insert(reply.clone(), tx);
        }
        let _guard = PendingGuard {
            pending: Arc::clone(&conn.pending),
            inbox: reply.clone(),
        };

        let frame = if headers.is_empty() {
            encode_pub(subject, Some(&reply), &payload)
        } else {
            encode_hpub(subject, Some(&reply), &headers, &payload)
        };
        conn.out_tx
            .send(frame)
            .map_err(|_| ClientError::Disconnected("connection closed".into()))?;

        match tokio::time::timeout(self.config.request_timeout, rx.recv()).await {
            Ok(Some(ServerOp::Msg { payload, .. })) => Ok(payload),
            Ok(Some(ServerOp::Hmsg { payload, .. })) => Ok(payload),
            Ok(Some(ServerOp::Err(msg))) => Err(ClientError::Protocol(msg)),
            Ok(Some(_)) => Err(ClientError::Protocol("unexpected reply operation".into())),
            Ok(None) => Err(ClientError::Disconnected("connection closed".into())),
            Err(_) => Err(ClientError::Timeout),
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let _ = conn.shutdown_tx.send(true);
            conn.io_task.abort();
        }
    }
}

fn parse_json_or_error<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ClientError> {
    if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(bytes) {
        return Err(ClientError::Server(env));
    }
    serde_json::from_slice::<T>(bytes)
        .map_err(|e| ClientError::Protocol(format!("invalid JSON reply: {e}")))
}

fn build_tls_config(ca_pem: Option<&[u8]>) -> Result<Arc<rustls::ClientConfig>, ClientError> {
    let mut roots = RootCertStore::empty();
    if let Some(pem) = ca_pem {
        let mut reader = IoCursor::new(pem);
        let certs: Vec<_> = rustls_pemfile::certs(&mut reader)
            .collect::<Result<_, _>>()
            .map_err(|e| ClientError::Config(format!("invalid CA PEM: {e}")))?;
        if certs.is_empty() {
            return Err(ClientError::Config(
                "CA bundle contained no PEM certificates".into(),
            ));
        }
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(ClientError::Config(
                "no valid certificates found in CA bundle".into(),
            ));
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    // Explicitly select the ring provider so static musl builds avoid aws-lc-rs.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| ClientError::Config(format!("TLS config error: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

async fn dial_and_auth(
    url: &str,
    config: &ClientConfig,
    tls_config: Arc<rustls::ClientConfig>,
    known_servers: Arc<Mutex<Vec<String>>>,
) -> Result<ActiveConnection, ClientError> {
    let scheme = if url.starts_with("wss://") {
        "wss"
    } else if url.starts_with("ws://") {
        "ws"
    } else {
        return Err(ClientError::Config(format!(
            "server URL must start with ws:// or wss://: {url}"
        )));
    };

    let ws_cfg = WebSocketConfig::default();
    let (ws, _) = tokio::time::timeout(
        config.request_timeout,
        connect_async_tls_with_config(
            url,
            Some(ws_cfg),
            false,
            Some(Connector::Rustls(tls_config)),
        ),
    )
    .await
    .map_err(|_| ClientError::Timeout)?
    .map_err(|e| ClientError::Disconnected(e.to_string()))?;

    let (mut ws_tx, mut ws_rx) = ws.split();
    let mut parser = ServerParser::new(DEFAULT_CONTROL_LINE_LIMIT, 8 * 1024 * 1024);

    // Wait for initial INFO.
    let info = tokio::time::timeout(config.request_timeout, async {
        loop {
            while let Some(op) = parser
                .next_op()
                .map_err(|e| ClientError::Protocol(e.to_string()))?
            {
                if let ServerOp::Info(info) = op {
                    return Ok(info);
                }
            }
            let Some(frame) = ws_rx.next().await else {
                return Err(ClientError::Disconnected("EOF before INFO".into()));
            };
            match frame.map_err(|e| ClientError::Disconnected(e.to_string()))? {
                Message::Binary(data) => parser.feed(&data),
                Message::Ping(data) => {
                    let _ = ws_tx.send(Message::Pong(data)).await;
                }
                Message::Close(_) => {
                    return Err(ClientError::Disconnected("closed before INFO".into()));
                }
                _ => {}
            }
        }
    })
    .await
    .map_err(|_| ClientError::Timeout)??;

    merge_connect_urls(&known_servers, scheme, &info.connect_urls);
    let max_frame = (info.max_payload as usize).saturating_add(EXTRA_READ_FRAME_HEADROOM);
    parser.set_max_frame_bytes(max_frame.max(4 * 1024 * 1024));

    let sig = if let Some(ref nonce) = info.nonce {
        Some(
            config
                .seed
                .sign_nonce(nonce)
                .map_err(|e| ClientError::Auth(e.to_string()))?,
        )
    } else if info.auth_required {
        return Err(ClientError::Protocol(
            "server requires auth but omitted INFO.nonce".into(),
        ));
    } else {
        None
    };

    let mux_token = generate_token().map_err(|e| ClientError::Config(e.to_string()))?;
    let mux_prefix = format!("_INBOX.{mux_token}");
    let mux_pattern = format!("{mux_prefix}.*");

    let connect = ConnectInfo {
        verbose: false,
        pedantic: false,
        nkey: Some(config.seed.public_key()),
        sig,
        headers: true,
        name: Some("autobus-cli".into()),
        lang: Some("rust".into()),
        version: Some(env!("CARGO_PKG_VERSION").into()),
        protocol: Some(1),
        echo: Some(false),
        no_responders: Some(true),
    };

    let mut handshake = Vec::new();
    handshake.extend_from_slice(&encode_connect(&connect));
    handshake.extend_from_slice(&encode_ping());
    handshake.extend_from_slice(&encode_sub(&mux_pattern, "1"));
    ws_tx
        .send(Message::Binary(Bytes::from(handshake)))
        .await
        .map_err(|e| ClientError::Disconnected(e.to_string()))?;

    // Wait for PONG confirming authentication succeeded.
    tokio::time::timeout(config.request_timeout, async {
        loop {
            while let Some(op) = parser
                .next_op()
                .map_err(|e| ClientError::Protocol(e.to_string()))?
            {
                match op {
                    ServerOp::Pong => return Ok(()),
                    ServerOp::Ping => {
                        ws_tx
                            .send(Message::Binary(encode_pong()))
                            .await
                            .map_err(|e| ClientError::Disconnected(e.to_string()))?;
                    }
                    ServerOp::Err(msg) => {
                        if msg.contains("Authorization") {
                            return Err(ClientError::Auth(msg));
                        }
                        return Err(ClientError::Protocol(msg));
                    }
                    ServerOp::Info(updated) => {
                        merge_connect_urls(&known_servers, scheme, &updated.connect_urls);
                    }
                    ServerOp::Ok | ServerOp::Msg { .. } | ServerOp::Hmsg { .. } => {}
                }
            }
            let Some(frame) = ws_rx.next().await else {
                return Err(ClientError::Disconnected(
                    "closed during authentication".into(),
                ));
            };
            match frame.map_err(|e| ClientError::Disconnected(e.to_string()))? {
                Message::Binary(data) => parser.feed(&data),
                Message::Ping(data) => {
                    let _ = ws_tx.send(Message::Pong(data)).await;
                }
                Message::Close(_) => {
                    return Err(ClientError::Disconnected(
                        "closed during authentication".into(),
                    ));
                }
                _ => {}
            }
        }
    })
    .await
    .map_err(|_| ClientError::Timeout)??;

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Bytes>();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
    let io_pending = Arc::clone(&pending);
    let io_servers = Arc::clone(&known_servers);
    let scheme_owned = scheme.to_owned();
    let verbose = config.verbose;

    let io_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        let _ = ws_tx.send(Message::Close(None)).await;
                        let _ = ws_tx.close().await;
                        break;
                    }
                }
                Some(wire) = out_rx.recv() => {
                    if ws_tx.send(Message::Binary(wire)).await.is_err() {
                        break;
                    }
                }
                frame = ws_rx.next() => {
                    let Some(Ok(frame)) = frame else {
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
                                    Err(_) => {
                                        fatal = true;
                                        break;
                                    }
                                };
                                match op {
                                    ServerOp::Ping => {
                                        if ws_tx.send(Message::Binary(encode_pong())).await.is_err() {
                                            fatal = true;
                                            break;
                                        }
                                    }
                                    ServerOp::Pong => {
                                        let waiter = io_pending
                                            .lock()
                                            .expect("pending lock poisoned")
                                            .remove("__flush_pong__");
                                        if let Some(tx) = waiter {
                                            let _ = tx.send(ServerOp::Pong);
                                        }
                                    }
                                    ServerOp::Info(updated) => {
                                        merge_connect_urls(&io_servers, &scheme_owned, &updated.connect_urls);
                                    }
                                    ServerOp::Ok => {}
                                    ServerOp::Err(msg) => {
                                        if is_non_fatal_permission_err(&msg) {
                                            if verbose {
                                                eprintln!("autobus: server notice: {msg}");
                                            }
                                        } else {
                                            fatal = true;
                                            break;
                                        }
                                    }
                                    ServerOp::Msg { ref subject, .. }
                                    | ServerOp::Hmsg { ref subject, .. } => {
                                        let sender = io_pending
                                            .lock()
                                            .expect("pending lock poisoned")
                                            .get(subject)
                                            .cloned();
                                        if let Some(tx) = sender {
                                            let _ = tx.send(op);
                                        }
                                    }
                                }
                            }
                            if fatal {
                                break;
                            }
                        }
                        Message::Ping(data) => {
                            if ws_tx.send(Message::Pong(data)).await.is_err() {
                                break;
                            }
                        }
                        Message::Pong(_) => {}
                        Message::Close(_) | Message::Text(_) | Message::Frame(_) => break,
                    }
                }
            }
        }
        // Wake all pending waiters on disconnect.
        if let Ok(mut map) = io_pending.lock() {
            map.clear();
        }
    });

    Ok(ActiveConnection {
        out_tx,
        pending,
        mux_prefix,
        cluster_id: info.cluster.unwrap_or_default(),
        max_payload: info.max_payload,
        next_id: AtomicU64::new(1),
        shutdown_tx,
        io_task,
    })
}

fn merge_connect_urls(known: &Arc<Mutex<Vec<String>>>, scheme: &str, advertised: &[String]) {
    let mut list = known.lock().expect("known_servers lock poisoned");
    for addr in advertised {
        let normalized = if addr.starts_with("ws://") || addr.starts_with("wss://") {
            addr.clone()
        } else {
            format!("{scheme}://{addr}")
        };
        if !list.contains(&normalized) {
            list.push(normalized);
        }
    }
}
